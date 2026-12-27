"""Асинхронный HTTP-клиент, очередь URL и обход сайта."""

from __future__ import annotations

import asyncio
import logging
import re
import ssl
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass
from itertools import count
from urllib.parse import urlparse

import aiohttp
import certifi

from html_parser import HTMLParser

logger = logging.getLogger("async_crawler")
logger.setLevel(logging.INFO)

DEFAULT_USER_AGENT = "AsyncCrawler/0.1 (educational; politeness-aware)"
DEFAULT_MAX_RESPONSE_BYTES = 5_000_000

HTML_CONTENT_TYPES = frozenset(
    {
        "text/html",
        "application/xhtml+xml",
        "text/xml",
        "application/xml",
    }
)
BINARY_CONTENT_PREFIXES = ("image/", "audio/", "video/")
BINARY_CONTENT_TYPES = frozenset(
    {
        "application/pdf",
        "application/octet-stream",
    }
)


class FetchError(Exception):
    """Загрузка одного URL не удалась.

    Исключение выбрасывает ``fetch_url`` после записи в лог.
    Пакетная загрузка ловит его и продолжает остальные адреса.
    """

    def __init__(
        self,
        url: str,
        error_type: str,
        message: str,
        *,
        status: int | None = None,
    ) -> None:
        self.url = url
        self.error_type = error_type
        self.status = status
        super().__init__(f"{error_type}: {message} ({url})")


@dataclass(slots=True)
class RequestRecord:
    """Итог одной попытки загрузки."""

    url: str
    ok: bool
    status: int | None = None
    error_type: str | None = None
    error_message: str | None = None
    elapsed: float = 0.0
    size: int = 0


@dataclass(slots=True)
class DownloadResult:
    """Успешная загрузка с метаданными ответа."""

    body: str
    status: int
    final_url: str
    content_type: str
    size: int


def normalize_url_key(url: str) -> str:
    """Ключ дедупа: lower scheme/host, без fragment и default port, без хвостового /."""
    parsed = urlparse(url.strip())
    if not parsed.scheme or not parsed.netloc:
        return url.strip()

    scheme = parsed.scheme.lower()
    host = (parsed.hostname or "").lower()
    port = parsed.port
    if port is None or (scheme == "http" and port == 80) or (scheme == "https" and port == 443):
        netloc = host
    else:
        netloc = f"{host}:{port}"

    path = parsed.path or "/"
    if path != "/" and path.endswith("/"):
        path = path[:-1]

    cleaned = parsed._replace(scheme=scheme, netloc=netloc, path=path, fragment="")
    return cleaned.geturl()


def _host_key(url: str) -> str:
    return urlparse(normalize_url_key(url)).netloc.lower()


class CrawlerQueue:
    """Приоритетная очередь URL с дедупом и учётом in-flight.

    ``get_next`` возвращает ``(url, depth)``: глубина должна ехать вместе
    с адресом, иначе воркеры гоняются за общим словарём глубин.
    """

    def __init__(self) -> None:
        self._queue: asyncio.PriorityQueue[tuple[int, int, str, int]] = asyncio.PriorityQueue()
        self._seq = count()
        self._queued: set[str] = set()
        self._in_flight: set[str] = set()
        self._visited: set[str] = set()
        self._processed: dict[str, str] = {}
        self._failed: dict[str, str] = {}

    def add_url(self, url: str, priority: int = 0, depth: int = 0) -> bool:
        key = normalize_url_key(url)
        if key in self._visited or key in self._queued or key in self._in_flight:
            return False
        self._queued.add(key)
        self._queue.put_nowait((-priority, next(self._seq), url, depth))
        return True

    async def get_next(self) -> tuple[str, int] | None:
        """Следующий URL и его глубина, либо ``None``, если очередь пуста."""
        if self._queue.empty():
            return None
        try:
            _priority, _seq, url, depth = self._queue.get_nowait()
        except asyncio.QueueEmpty:
            return None
        key = normalize_url_key(url)
        self._queued.discard(key)
        self._in_flight.add(key)
        self._visited.add(key)
        return url, depth

    def mark_processed(self, url: str) -> None:
        key = normalize_url_key(url)
        self._in_flight.discard(key)
        self._processed[key] = url

    def mark_failed(self, url: str, error: str) -> None:
        key = normalize_url_key(url)
        self._in_flight.discard(key)
        self._failed[key] = error

    def mark_seen(self, url: str) -> None:
        self._visited.add(normalize_url_key(url))

    def is_seen(self, url: str) -> bool:
        return normalize_url_key(url) in self._visited

    def get_stats(self) -> dict:
        return {
            "queued": len(self._queued),
            "visited": len(self._visited),
            "processed": len(self._processed),
            "failed": len(self._failed),
            "in_flight": len(self._in_flight),
        }

    @property
    def in_flight_count(self) -> int:
        return len(self._in_flight)

    @property
    def visited_urls(self) -> set[str]:
        return set(self._visited)

    @property
    def processed_keys(self) -> set[str]:
        return set(self._processed)


class SemaphoreManager:
    """Глобальный лимит запросов и отдельный потолок на домен."""

    def __init__(self, max_global: int, max_per_domain: int) -> None:
        if max_global < 1:
            raise ValueError("max_global должен быть не меньше 1")
        if max_per_domain < 1:
            raise ValueError("max_per_domain должен быть не меньше 1")
        self.max_global = max_global
        self.max_per_domain = max_per_domain
        self._global = asyncio.Semaphore(max_global)
        self._per_domain: dict[str, asyncio.Semaphore] = {}
        self.active = 0
        self.active_by_domain: dict[str, int] = {}
        self.peak_by_domain: dict[str, int] = {}
        self.peak_active = 0

    def _domain(self, url: str) -> str:
        return _host_key(url) or urlparse(url).netloc.lower()

    def _domain_semaphore(self, domain: str) -> asyncio.Semaphore:
        if domain not in self._per_domain:
            self._per_domain[domain] = asyncio.Semaphore(self.max_per_domain)
        return self._per_domain[domain]

    @asynccontextmanager
    async def limit(self, url: str):
        domain = self._domain(url) or "_"
        domain_sem = self._domain_semaphore(domain)
        async with domain_sem:
            async with self._global:
                self.active += 1
                self.peak_active = max(self.peak_active, self.active)
                self.active_by_domain[domain] = self.active_by_domain.get(domain, 0) + 1
                self.peak_by_domain[domain] = max(
                    self.peak_by_domain.get(domain, 0),
                    self.active_by_domain[domain],
                )
                try:
                    yield
                finally:
                    self.active -= 1
                    self.active_by_domain[domain] -= 1
                    if self.active_by_domain[domain] <= 0:
                        self.active_by_domain.pop(domain, None)

    def get_stats(self) -> dict:
        return {
            "active": self.active,
            "peak_active": self.peak_active,
            "active_by_domain": dict(self.active_by_domain),
            "peak_by_domain": dict(self.peak_by_domain),
        }


class AsyncCrawler:
    """Загружает страницы и обходит сайт через очередь и семафоры."""

    def __init__(
        self,
        max_concurrent: int = 10,
        *,
        total_timeout: float = 30.0,
        connect_timeout: float = 10.0,
        read_timeout: float = 20.0,
        user_agent: str = DEFAULT_USER_AGENT,
        parser: HTMLParser | None = None,
        max_response_bytes: int = DEFAULT_MAX_RESPONSE_BYTES,
        max_depth: int = 2,
        max_per_domain: int | None = None,
    ) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent должен быть не меньше 1")
        if min(total_timeout, connect_timeout, read_timeout) <= 0:
            raise ValueError("таймауты должны быть больше 0")
        if max_response_bytes < 1:
            raise ValueError("max_response_bytes должен быть не меньше 1")
        if max_depth < 0:
            raise ValueError("max_depth не может быть отрицательным")
        if max_per_domain is None:
            max_per_domain = max_concurrent
        if max_per_domain < 1:
            raise ValueError("max_per_domain должен быть не меньше 1")

        self.max_concurrent = max_concurrent
        self.max_depth = max_depth
        self.max_per_domain = max_per_domain
        self._total_timeout = total_timeout
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout
        self._user_agent = user_agent
        self._max_response_bytes = max_response_bytes
        self.parser = parser or HTMLParser()
        self._semaphores = SemaphoreManager(max_concurrent, max_per_domain)
        self._queue = CrawlerQueue()
        self._ssl = ssl.create_default_context(cafile=certifi.where())
        self._session: aiohttp.ClientSession | None = None
        self.history: list[RequestRecord] = []
        self.visited_urls: set[str] = set()
        self.failed_urls: dict[str, str] = {}
        self.processed_urls: dict[str, dict] = {}
        self._pages_reserved = 0
        self._budget_lock = asyncio.Lock()
        self._crawl_lock = asyncio.Lock()
        self._crawl_running = False
        self._crawl_started = 0.0
        self._crawl_depth = max_depth

    async def __aenter__(self) -> "AsyncCrawler":
        self._ensure_session()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

    def get_queue_stats(self) -> dict:
        stats = self._queue.get_stats()
        sem = self._semaphores.get_stats()
        stats["active"] = sem["active"]
        stats["peak_active"] = sem["peak_active"]
        stats["peak_by_domain"] = sem["peak_by_domain"]
        return stats

    def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is not None and not self._session.closed:
            return self._session

        timeout = aiohttp.ClientTimeout(
            total=self._total_timeout,
            connect=self._connect_timeout,
            sock_connect=self._connect_timeout,
            sock_read=self._read_timeout,
        )
        connector = aiohttp.TCPConnector(
            limit=self.max_concurrent,
            limit_per_host=min(self.max_concurrent, self.max_per_domain),
            ttl_dns_cache=300,
            enable_cleanup_closed=True,
            ssl=self._ssl,
        )
        self._session = aiohttp.ClientSession(
            timeout=timeout,
            connector=connector,
            headers={"User-Agent": self._user_agent, "Accept": "text/html,application/xhtml+xml,*/*"},
            trust_env=True,
        )
        return self._session

    def _reject_if_crawling(self) -> None:
        if self._crawl_running:
            raise RuntimeError("fetch недоступен, пока выполняется crawl")

    async def fetch_url(self, url: str) -> str:
        """Загружает одну страницу и возвращает её текст."""
        self._reject_if_crawling()
        downloaded = await self._download(url)
        return downloaded.body

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        """Загружает список URL параллельно, не останавливаясь на ошибках."""
        self._reject_if_crawling()
        if not urls:
            return {}

        logger.info("Параллельная загрузка: %s URL, лимит %s", len(urls), self.max_concurrent)
        loaded = await asyncio.gather(*(self._fetch_safe(url) for url in urls))
        return {url: body for url, body in loaded if body is not None}

    async def fetch_and_parse(self, url: str) -> dict:
        """Загружает страницу и возвращает разобранную структуру."""
        self._reject_if_crawling()
        return await self._fetch_and_parse(url)

    async def _fetch_and_parse(self, url: str) -> dict:
        downloaded = await self._download(url)
        logger.info("Парсинг: %s", url)

        if downloaded.content_type == "application/json":
            page = self.parser._blank(url)
            page["final_url"] = downloaded.final_url
            self.parser._warn(
                page,
                url,
                "content_type",
                f"ответ {downloaded.content_type}, HTML не разбирался",
            )
            return page

        page = await self.parser.parse_html(downloaded.body, downloaded.final_url)
        page["url"] = url
        page["final_url"] = downloaded.final_url
        if downloaded.content_type and not _looks_like_html_type(downloaded.content_type):
            self.parser._warn(
                page,
                url,
                "content_type",
                f"ожидался HTML, получен {downloaded.content_type}",
            )
        return page

    async def crawl(
        self,
        start_urls: list[str],
        max_pages: int = 100,
        *,
        same_domain_only: bool = False,
        include_patterns: list[str] | None = None,
        exclude_patterns: list[str] | None = None,
        max_depth: int | None = None,
    ) -> dict[str, dict]:
        """Обходит сайт от стартовых URL через очередь с ограничением глубины."""
        if max_pages < 1:
            raise ValueError("max_pages должен быть не меньше 1")

        depth_limit = self.max_depth if max_depth is None else max_depth
        if depth_limit < 0:
            raise ValueError("max_depth не может быть отрицательным")

        include = self._compile_patterns(include_patterns, "include_patterns")
        exclude = self._compile_patterns(exclude_patterns, "exclude_patterns")

        async with self._crawl_lock:
            if self._crawl_running:
                raise RuntimeError("crawl уже выполняется")
            self._crawl_running = True

        try:
            self._queue = CrawlerQueue()
            self.visited_urls = set()
            self.failed_urls = {}
            self.processed_urls = {}
            self.history = []
            self._pages_reserved = 0
            self._crawl_started = time.perf_counter()
            self._crawl_depth = depth_limit

            seed_domains = {_host_key(url) for url in start_urls if urlparse(url).netloc}

            queued_any = False
            for url in start_urls:
                if self._accept_url(
                    url,
                    seed_domains=seed_domains,
                    same_domain_only=same_domain_only,
                    include_patterns=include,
                    exclude_patterns=exclude,
                ):
                    if self._queue.add_url(url, priority=1, depth=0):
                        queued_any = True

            if not queued_any:
                raise ValueError("нет валидных стартовых URL")

            workers = max(1, min(self.max_concurrent, max_pages))
            logger.info(
                "Crawl: start=%s workers=%s max_pages=%s max_depth=%s",
                len(start_urls),
                workers,
                max_pages,
                depth_limit,
            )
            await asyncio.gather(
                *(
                    self._crawl_worker(
                        max_pages=max_pages,
                        seed_domains=seed_domains,
                        same_domain_only=same_domain_only,
                        include_patterns=include,
                        exclude_patterns=exclude,
                    )
                    for _ in range(workers)
                )
            )
            self.visited_urls = self._queue.visited_urls
            return self.processed_urls
        finally:
            async with self._crawl_lock:
                self._crawl_running = False

    async def close(self) -> None:
        """Закрывает сессию и освобождает соединения пула."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def _crawl_worker(
        self,
        *,
        max_pages: int,
        seed_domains: set[str],
        same_domain_only: bool,
        include_patterns: list[re.Pattern[str]],
        exclude_patterns: list[re.Pattern[str]],
    ) -> None:
        while True:
            stats = self._queue.get_stats()
            async with self._budget_lock:
                budget_full = self._pages_reserved >= max_pages

            if budget_full:
                if stats["in_flight"] == 0:
                    return
                await asyncio.sleep(0.05)
                continue

            if stats["queued"] == 0:
                if stats["in_flight"] == 0:
                    return
                await asyncio.sleep(0.05)
                continue

            async with self._budget_lock:
                if self._pages_reserved >= max_pages:
                    continue
                self._pages_reserved += 1

            item = await self._queue.get_next()
            if item is None:
                async with self._budget_lock:
                    self._pages_reserved -= 1
                continue

            url, depth = item
            key = normalize_url_key(url)
            try:
                page = await self._fetch_and_parse(url)
            except FetchError as exc:
                self._record_crawl_failure(url, str(exc))
                continue
            except Exception as exc:
                self._record_crawl_failure(url, f"{exc.__class__.__name__}: {exc}")
                continue

            final_url = page.get("final_url") or url
            if same_domain_only and _host_key(final_url) not in seed_domains:
                self._record_crawl_failure(url, "off-domain redirect")
                continue

            if _is_non_html_page(page):
                self._record_crawl_failure(url, "ответ не HTML")
                continue

            if same_domain_only:
                page["links"] = [
                    link
                    for link in (page.get("links") or [])
                    if _host_key(link) in seed_domains
                ]

            async with self._budget_lock:
                already_final = self._final_already_processed(final_url)
                self._queue.mark_processed(url)
                self._queue.mark_seen(final_url)
                self.visited_urls = self._queue.visited_urls
                if not already_final:
                    self.processed_urls[key] = page

            if not already_final:
                child_depth = depth + 1
                if child_depth <= self._crawl_depth:
                    for link in page.get("links") or []:
                        if self._accept_url(
                            link,
                            seed_domains=seed_domains,
                            same_domain_only=same_domain_only,
                            include_patterns=include_patterns,
                            exclude_patterns=exclude_patterns,
                        ):
                            self._queue.add_url(link, priority=0, depth=child_depth)

            self._log_progress()

    def _final_already_processed(self, final_url: str) -> bool:
        final_key = normalize_url_key(final_url)
        if final_key in self._queue.processed_keys:
            return True
        return any(
            normalize_url_key(saved.get("final_url") or saved.get("url") or "") == final_key
            for saved in self.processed_urls.values()
        )

    def _record_crawl_failure(self, url: str, message: str) -> None:
        key = normalize_url_key(url)
        self._queue.mark_failed(url, message)
        self.failed_urls[key] = message
        self.visited_urls = self._queue.visited_urls
        self._log_progress()

    def _log_progress(self) -> None:
        stats = self.get_queue_stats()
        elapsed = max(time.perf_counter() - self._crawl_started, 1e-9)
        done = stats["processed"] + stats["failed"]
        speed = done / elapsed
        logger.info(
            "Прогресс: processed=%s queued=%s failed=%s in_flight=%s active=%s speed=%.2f стр/с",
            stats["processed"],
            stats["queued"],
            stats["failed"],
            stats["in_flight"],
            stats["active"],
            speed,
        )

    def _compile_patterns(
        self,
        patterns: list[str] | None,
        label: str,
    ) -> list[re.Pattern[str]]:
        compiled: list[re.Pattern[str]] = []
        for pattern in patterns or []:
            if not pattern:
                continue
            try:
                compiled.append(re.compile(pattern))
            except re.error as exc:
                raise ValueError(f"некорректный {label}: {pattern}") from exc
        return compiled

    def _accept_url(
        self,
        url: str,
        *,
        seed_domains: set[str],
        same_domain_only: bool,
        include_patterns: list[re.Pattern[str]],
        exclude_patterns: list[re.Pattern[str]],
    ) -> bool:
        parsed = urlparse(url)
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            return False
        host = _host_key(url)
        if same_domain_only and host not in seed_domains:
            return False
        for pattern in exclude_patterns:
            if pattern.search(url):
                return False
        if include_patterns and not any(pattern.search(url) for pattern in include_patterns):
            return False
        return True

    async def _download(self, url: str) -> DownloadResult:
        session = self._ensure_session()
        async with self._semaphores.limit(url):
            logger.info("Начало загрузки: %s", url)
            started = time.perf_counter()
            try:
                async with session.get(url) as response:
                    response.raise_for_status()
                    content_type = _normalize_content_type(response.headers.get("Content-Type"))
                    if _is_binary_content_type(content_type):
                        raise self._fail(
                            url,
                            "UnsupportedContentType",
                            f"тип содержимого не поддерживается: {content_type or 'неизвестно'}",
                            time.perf_counter() - started,
                            status=response.status,
                        )

                    raw = await response.content.read(self._max_response_bytes + 1)
                    if len(raw) > self._max_response_bytes:
                        raise self._fail(
                            url,
                            "ResponseTooLarge",
                            f"тело больше {self._max_response_bytes} байт",
                            time.perf_counter() - started,
                            status=response.status,
                        )

                    body = raw.decode(response.charset or "utf-8", errors="replace")
                    status = response.status
                    final_url = str(response.url)
            except FetchError:
                raise
            except aiohttp.ClientResponseError as exc:
                raise self._fail(
                    url,
                    "ClientResponseError",
                    f"HTTP {exc.status} {exc.message}",
                    time.perf_counter() - started,
                    status=exc.status,
                ) from exc
            except TimeoutError as exc:
                raise self._fail(
                    url,
                    "TimeoutError",
                    "превышено время ожидания ответа",
                    time.perf_counter() - started,
                ) from exc
            except aiohttp.ClientError as exc:
                raise self._fail(
                    url,
                    "ClientError",
                    str(exc) or exc.__class__.__name__,
                    time.perf_counter() - started,
                ) from exc
            except Exception as exc:
                raise self._fail(
                    url,
                    exc.__class__.__name__,
                    str(exc) or exc.__class__.__name__,
                    time.perf_counter() - started,
                ) from exc

            elapsed = time.perf_counter() - started
            size = len(raw)
            self.history.append(
                RequestRecord(
                    url=url,
                    ok=True,
                    status=status,
                    elapsed=elapsed,
                    size=size,
                )
            )
            logger.info(
                "Успешно: %s | HTTP %s | %s байт | %.3f с",
                url,
                status,
                size,
                elapsed,
            )
            return DownloadResult(
                body=body,
                status=status,
                final_url=final_url,
                content_type=content_type,
                size=size,
            )

    async def _fetch_safe(self, url: str) -> tuple[str, str | None]:
        try:
            downloaded = await self._download(url)
            return url, downloaded.body
        except FetchError:
            return url, None

    def _fail(
        self,
        url: str,
        error_type: str,
        message: str,
        elapsed: float,
        *,
        status: int | None = None,
    ) -> FetchError:
        logger.warning("Ошибка: %s | %s | %s | %.3f с", url, error_type, message, elapsed)
        self.history.append(
            RequestRecord(
                url=url,
                ok=False,
                status=status,
                error_type=error_type,
                error_message=message,
                elapsed=elapsed,
            )
        )
        return FetchError(url, error_type, message, status=status)


def _normalize_content_type(value: str | None) -> str:
    if not value:
        return ""
    return value.split(";", 1)[0].strip().lower()


def _is_binary_content_type(content_type: str) -> bool:
    if not content_type:
        return False
    if content_type in BINARY_CONTENT_TYPES:
        return True
    return content_type.startswith(BINARY_CONTENT_PREFIXES)


def _looks_like_html_type(content_type: str) -> bool:
    return content_type in HTML_CONTENT_TYPES


def _is_non_html_page(page: dict) -> bool:
    warnings = page.get("warnings") or []
    return any("application/json" in warning or "HTML не разбирался" in warning for warning in warnings)
