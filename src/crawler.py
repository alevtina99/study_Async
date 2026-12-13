"""Базовый асинхронный HTTP-клиент."""

import asyncio
import logging
import ssl
import time
from dataclasses import dataclass

import aiohttp
import certifi

logger = logging.getLogger("async_crawler")
logger.setLevel(logging.INFO)

DEFAULT_USER_AGENT = "AsyncCrawler/0.1 (educational; politeness-aware)"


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
    ) -> None:
        if max_concurrent < 1:
            raise ValueError("max_concurrent должен быть не меньше 1")
        if min(total_timeout, connect_timeout, read_timeout) <= 0:
            raise ValueError("таймауты должны быть больше 0")

        self.max_concurrent = max_concurrent
        self._total_timeout = total_timeout
        self._connect_timeout = connect_timeout
        self._read_timeout = read_timeout
        self._user_agent = user_agent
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
        session = self._ensure_session()
        async with self._semaphore:
            logger.info("Начало загрузки: %s", url)
            started = time.perf_counter()
            try:
                async with session.get(url) as response:
                    response.raise_for_status()
                    body = await response.text()
                    status = response.status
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
            self.history.append(
                RequestRecord(
                    url=url,
                    ok=True,
                    status=status,
                    elapsed=elapsed,
                    size=len(body),
                )
            )
            logger.info(
                "Успешно: %s | HTTP %s | %s симв. | %.3f с",
                url,
                status,
                len(body),
                elapsed,
            )
            return body

    async def fetch_urls(self, urls: list[str]) -> dict[str, str]:
        """Загружает список URL параллельно, не останавливаясь на ошибках.

        В результате только успешные страницы. Ключ словаря — URL, поэтому
        повтор одного и того же адреса сохраняет последнее тело, а каждая
        попытка всё равно остаётся в ``history``. Неудачные адреса описаны
        там же и в логе.
        """
        if not urls:
            return {}

        logger.info("Параллельная загрузка: %s URL, лимит %s", len(urls), self.max_concurrent)
        loaded = await asyncio.gather(*(self._fetch_safe(url) for url in urls))
        return {url: body for url, body in loaded if body is not None}

    async def close(self) -> None:
        """Закрывает сессию и освобождает соединения пула."""
        if self._session is not None and not self._session.closed:
            await self._session.close()
        self._session = None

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
