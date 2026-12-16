"""День 1: успешные загрузки, HTTP-ошибки, таймауты и параллелизм."""

import logging
import socket
import time

import pytest

from crawler import AsyncCrawler, FetchError
from main import fetch_urls_sequential


@pytest.fixture
async def crawler():
    client = AsyncCrawler(max_concurrent=5)
    try:
        yield client
    finally:
        await client.close()


async def test_fetch_valid_url(crawler: AsyncCrawler, base_url: str):
    body = await crawler.fetch_url(f"{base_url}/ok")

    assert "hello" in body
    assert crawler.history[-1].ok is True
    assert crawler.history[-1].status == 200


async def test_fetch_urls_returns_only_successes(crawler: AsyncCrawler, base_url: str):
    urls = [f"{base_url}/ok", f"{base_url}/missing", f"{base_url}/ok?copy=1"]

    results = await crawler.fetch_urls(urls)

    assert len(results) == 2
    assert all("hello" in body for body in results.values())
    assert f"{base_url}/missing" not in results


async def test_missing_url_raises_and_is_logged(crawler: AsyncCrawler, base_url: str, caplog):
    caplog.set_level(logging.INFO, logger="async_crawler")
    url = f"{base_url}/missing"

    with pytest.raises(FetchError) as caught:
        await crawler.fetch_url(url)

    assert caught.value.error_type == "ClientResponseError"
    assert caught.value.status == 404
    assert crawler.history[-1].ok is False
    text = " ".join(caplog.messages)
    assert "Начало загрузки" in text
    assert "Ошибка" in text
    assert "404" in text


async def test_connection_error_does_not_abort_batch(crawler: AsyncCrawler, base_url: str):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        closed_port = sock.getsockname()[1]

    urls = [
        f"{base_url}/ok",
        f"http://127.0.0.1:{closed_port}/nope",
    ]
    results = await crawler.fetch_urls(urls)

    assert list(results) == [f"{base_url}/ok"]
    failure = next(record for record in crawler.history if not record.ok)
    assert failure.error_type == "ClientError"


async def test_timeout(base_url: str):
    client = AsyncCrawler(
        max_concurrent=2,
        total_timeout=0.3,
        connect_timeout=0.3,
        read_timeout=0.3,
    )
    try:
        with pytest.raises(FetchError) as caught:
            await client.fetch_url(f"{base_url}/slow")
    finally:
        await client.close()

    assert caught.value.error_type == "TimeoutError"
    assert client.history[-1].error_type == "TimeoutError"


async def test_parallel_is_faster_than_sequential(base_url: str):
    urls = [f"{base_url}/delay?seconds=0.4&n={index}" for index in range(4)]
    client = AsyncCrawler(max_concurrent=4, total_timeout=10, read_timeout=10)
    try:
        started = time.perf_counter()
        sequential = await fetch_urls_sequential(client, urls)
        sequential_time = time.perf_counter() - started

        started = time.perf_counter()
        parallel = await client.fetch_urls(urls)
        parallel_time = time.perf_counter() - started
    finally:
        await client.close()

    assert len(sequential) == 4
    assert len(parallel) == 4
    assert sequential_time > 1.2
    assert parallel_time < sequential_time * 0.7


async def test_concurrency_limit(server, base_url: str):
    urls = [f"{base_url}/gate?n={index}" for index in range(8)]
    client = AsyncCrawler(max_concurrent=2, total_timeout=10, read_timeout=10)
    try:
        results = await client.fetch_urls(urls)
    finally:
        await client.close()

    assert len(results) == 8
    assert server.gate_state["peak"] == 2


async def test_context_manager_closes_session(base_url: str):
    async with AsyncCrawler(max_concurrent=2) as client:
        body = await client.fetch_url(f"{base_url}/ok")
        session = client._session

    assert "hello" in body
    assert session is not None
    assert session.closed


async def test_empty_url_list(crawler: AsyncCrawler):
    assert await crawler.fetch_urls([]) == {}


def test_rejects_invalid_limits():
    with pytest.raises(ValueError):
        AsyncCrawler(max_concurrent=0)
    with pytest.raises(ValueError):
        AsyncCrawler(total_timeout=0)
    with pytest.raises(ValueError):
        AsyncCrawler(max_response_bytes=0)
