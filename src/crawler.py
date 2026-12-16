"""Базовый асинхронный HTTP-клиент."""

import asyncio
import logging
import ssl
import time
from dataclasses import dataclass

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


class AsyncCrawler:
    """Загружает страницы через одну ``aiohttp.ClientSession``.

    Сессия держит пул TCP-соединений. Число одновременных запросов
    ограничено и семафором, и лимитом коннектора.
    """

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
    ) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent должен быть не меньше 1")
        if min(total_timeout, connect_timeout, read_timeout) <= 0:
            raise ValueError("таймауты должны быть больше 0")
        if max_response_bytes < 1:
            raise ValueError("max_response_bytes должен быть не меньше 1")

        self.max_concurrent = max_concurrent
        self._total_timeout = total_timeout
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout
        self._user_agent = user_agent
        self._max_response_bytes = max_response_bytes
        self.parser = parser or HTMLParser()
        self._semaphore = asyncio.Semaphore(max_concurrent)
        self._ssl = ssl.create_default_context(cafile=certifi.where())
        self._session: aiohttp.ClientSession | None = None
        self.history: list[RequestRecord] = []

    async def __aenter__(self) -> "AsyncCrawler":
        self._ensure_session()
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        await self.close()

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
            limit_per_host=self.max_concurrent,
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

    async def fetch_url(self, url: str) -> str:
        """Загружает одну страницу и возвращает её текст.

        Сетевая ошибка, таймаут и HTTP-ошибка логируются и превращаются
        в ``FetchError``. Успешный ответ — строка тела страницы.
        """
        downloaded = await self._download(url)
        return downloaded.body

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        """Загружает список URL параллельно, не останавливаясь на ошибках.

        В результате только успешные страницы. Ключ словаря — URL из списка:
        повтор одного адреса оставляет последнее успешное тело, а каждая
        попытка всё равно попадает в ``history``. Неудачные адреса описаны
        там же и в логе.
        """
        if not urls:
            return {}

        logger.info("Параллельная загрузка: %s URL, лимит %s", len(urls), self.max_concurrent)
        loaded = await asyncio.gather(*(self._fetch_safe(url) for url in urls))
        return {url: body for url, body in loaded if body is not None}

    async def fetch_and_parse(self, url: str) -> dict:
        """Загружает страницу и возвращает разобранную структуру.

        Сетевая ошибка по-прежнему выбрасывает ``FetchError``.
        Ошибка разбора HTML остаётся внутри словаря, в поле ``warnings``.
        База для относительных ссылок — финальный URL после редиректов.
        """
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

    async def close(self) -> None:
        """Закрывает сессию и освобождает соединения пула."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

    async def _download(self, url: str) -> DownloadResult:
        session = self._ensure_session()
        async with self._semaphore:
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
            size = len(body)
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
                "Успешно: %s | HTTP %s | %s симв. | %.3f с",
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
            return url, await self.fetch_url(url)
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
