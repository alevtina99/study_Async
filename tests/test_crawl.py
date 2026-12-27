"""День 3: обход с глубиной, фильтрами и лимитами."""

import asyncio

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer

from crawler import AsyncCrawler, normalize_url_key


def key(url: str) -> str:
    return normalize_url_key(url)


async def test_max_depth_zero(base_url: str):
    crawler = AsyncCrawler(max_concurrent=3, max_depth=0, max_per_domain=3)
    try:
        results = await crawler.crawl([f"{base_url}/crawl/"], max_pages=20, same_domain_only=True)
    finally:
        await crawler.close()

    assert set(results) == {key(f"{base_url}/crawl/")}
    assert key(f"{base_url}/crawl/a") not in results


async def test_max_depth_one(base_url: str):
    crawler = AsyncCrawler(max_concurrent=3, max_depth=1, max_per_domain=3)
    try:
        results = await crawler.crawl([f"{base_url}/crawl/"], max_pages=20, same_domain_only=True)
    finally:
        await crawler.close()

    assert key(f"{base_url}/crawl/") in results
    assert key(f"{base_url}/crawl/a") in results
    assert key(f"{base_url}/crawl/b") not in results


async def test_same_domain_only(base_url: str):
    crawler = AsyncCrawler(max_concurrent=3, max_depth=2, max_per_domain=3)
    try:
        results = await crawler.crawl([f"{base_url}/crawl/"], max_pages=20, same_domain_only=True)
    finally:
        await crawler.close()

    assert all("outside.example" not in url for url in results)
    assert all("outside.example" not in url for url in crawler.visited_urls)
    root = results[key(f"{base_url}/crawl/")]
    assert all("outside.example" not in link for link in root["links"])


async def test_exclude_patterns(base_url: str):
    crawler = AsyncCrawler(max_concurrent=3, max_depth=2, max_per_domain=3)
    try:
        results = await crawler.crawl(
            [f"{base_url}/crawl/"],
            max_pages=20,
            same_domain_only=True,
            exclude_patterns=[r"skip-me"],
        )
    finally:
        await crawler.close()

    assert key(f"{base_url}/crawl/skip-me") not in results
    assert key(f"{base_url}/crawl/skip-me") not in crawler.visited_urls


async def test_include_patterns(base_url: str):
    crawler = AsyncCrawler(max_concurrent=3, max_depth=2, max_per_domain=3)
    try:
        results = await crawler.crawl(
            [f"{base_url}/crawl/", f"{base_url}/crawl/a"],
            max_pages=20,
            same_domain_only=True,
            include_patterns=[r"/crawl/a$"],
        )
    finally:
        await crawler.close()

    assert set(results) == {key(f"{base_url}/crawl/a")}
    assert key(f"{base_url}/crawl/") not in results


async def test_no_duplicate_visits(base_url: str):
    crawler = AsyncCrawler(max_concurrent=4, max_depth=2, max_per_domain=4)
    try:
        await crawler.crawl(
            [f"{base_url}/crawl/", f"{base_url}/crawl/"],
            max_pages=20,
            same_domain_only=True,
        )
    finally:
        await crawler.close()

    assert len(crawler.visited_urls) == len(set(crawler.visited_urls))
    keys = list(crawler.processed_urls)
    assert len(keys) == len(set(keys))
    assert set(crawler.processed_urls) <= crawler.visited_urls


async def test_duplicate_start_urls_processed_once(base_url: str):
    crawler = AsyncCrawler(max_concurrent=3, max_depth=0, max_per_domain=3)
    start = f"{base_url}/ok"
    try:
        results = await crawler.crawl([start, start, start], max_pages=10)
    finally:
        await crawler.close()

    assert list(results) == [key(start)]
    assert crawler.get_queue_stats()["processed"] == 1


async def test_max_pages_respected(base_url: str):
    crawler = AsyncCrawler(max_concurrent=4, max_depth=2, max_per_domain=4)
    try:
        await crawler.crawl([f"{base_url}/crawl/"], max_pages=2, same_domain_only=True)
    finally:
        await crawler.close()

    done = len(crawler.processed_urls) + len(crawler.failed_urls)
    assert done == 2
    assert crawler._pages_reserved == 2


async def test_per_domain_limit(server, base_url: str):
    urls = [f"{base_url}/gate?n={index}" for index in range(6)]
    crawler = AsyncCrawler(max_concurrent=6, max_depth=0, max_per_domain=1)
    try:
        await crawler.crawl(urls, max_pages=6)
    finally:
        await crawler.close()

    assert server.gate_state["peak"] == 1
    assert crawler.get_queue_stats()["peak_active"] == 1


async def test_slow_page_links_still_crawled(base_url: str):
    crawler = AsyncCrawler(max_concurrent=3, max_depth=1, max_per_domain=3)
    try:
        results = await crawler.crawl(
            [f"{base_url}/crawl/slow"],
            max_pages=10,
            same_domain_only=True,
        )
    finally:
        await crawler.close()

    assert key(f"{base_url}/crawl/slow") in results
    assert key(f"{base_url}/crawl/after-slow") in results


async def test_default_max_per_domain_matches_concurrent(server, base_url: str):
    server.gate_state["current"] = 0
    server.gate_state["peak"] = 0
    urls = [f"{base_url}/gate?n={index}" for index in range(4)]
    crawler = AsyncCrawler(max_concurrent=4)
    try:
        await crawler.fetch_urls(urls)
    finally:
        await crawler.close()

    assert server.gate_state["peak"] == 4


async def test_explicit_per_domain_above_global_still_capped(server, base_url: str):
    server.gate_state["current"] = 0
    server.gate_state["peak"] = 0
    urls = [f"{base_url}/gate?n={index}" for index in range(4)]
    crawler = AsyncCrawler(max_concurrent=2, max_per_domain=10)
    try:
        await crawler.fetch_urls(urls)
    finally:
        await crawler.close()

    assert crawler.max_per_domain == 10
    assert server.gate_state["peak"] == 2


async def test_processed_and_visited_share_normalized_keys(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2, max_depth=0)
    start = f"{base_url}/ok"
    try:
        results = await crawler.crawl([start], max_pages=5)
    finally:
        await crawler.close()

    assert set(results) <= crawler.visited_urls
    assert key(start) in crawler.visited_urls


async def test_trailing_slash_start_urls_deduped(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2, max_depth=0)
    try:
        results = await crawler.crawl(
            [f"{base_url}/crawl", f"{base_url}/crawl/"],
            max_pages=5,
        )
    finally:
        await crawler.close()

    assert len(results) == 1


async def test_invalid_regex_raises_value_error(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2)
    try:
        with pytest.raises(ValueError, match="pattern"):
            await crawler.crawl([f"{base_url}/ok"], exclude_patterns=["("])
    finally:
        await crawler.close()


async def test_history_size_is_bytes(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2)
    try:
        body = await crawler.fetch_url(f"{base_url}/utf8")
    finally:
        await crawler.close()

    raw = body.encode("utf-8")
    assert crawler.history[-1].size == len(raw)
    assert crawler.history[-1].size > len(body)


async def test_crawl_clears_history(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2, max_depth=0)
    try:
        await crawler.fetch_url(f"{base_url}/ok")
        await crawler.crawl([f"{base_url}/article"], max_pages=1)
    finally:
        await crawler.close()

    assert all("/ok" not in record.url for record in crawler.history)
    assert any("/article" in record.url for record in crawler.history)


async def test_empty_start_urls_raise(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2)
    try:
        with pytest.raises(ValueError, match="стартовых"):
            await crawler.crawl([])
        with pytest.raises(ValueError, match="стартовых"):
            await crawler.crawl(["not-a-url"])
    finally:
        await crawler.close()


async def test_fetch_blocked_during_crawl(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2, max_depth=1)
    task = asyncio.create_task(
        crawler.crawl([f"{base_url}/crawl/slow"], max_pages=5, same_domain_only=True)
    )
    await asyncio.sleep(0.05)
    try:
        with pytest.raises(RuntimeError, match="crawl"):
            await crawler.fetch_url(f"{base_url}/ok")
        await task
        body = await crawler.fetch_url(f"{base_url}/ok")
        assert "hello" in body
    finally:
        await crawler.close()


async def test_queue_is_not_public(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2)
    try:
        assert not hasattr(crawler, "queue")
        stats = crawler.get_queue_stats()
        assert "queued" in stats
        assert "active" in stats
    finally:
        await crawler.close()


async def test_parallel_crawl_rejected(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2, max_depth=1)
    first = asyncio.create_task(
        crawler.crawl([f"{base_url}/crawl/slow"], max_pages=5, same_domain_only=True)
    )
    await asyncio.sleep(0.05)
    try:
        with pytest.raises(RuntimeError, match="уже выполняется"):
            await crawler.crawl([f"{base_url}/ok"], max_pages=1)
        await first
        again = await crawler.crawl([f"{base_url}/ok"], max_pages=1)
        assert key(f"{base_url}/ok") in again
    finally:
        await crawler.close()


async def test_off_domain_redirect_not_processed(base_url: str):
    app = web.Application()

    async def foreign(_request: web.Request) -> web.Response:
        return web.Response(
            text="<html><head><title>Foreign</title></head><body>nope</body></html>",
            content_type="text/html",
        )

    app.router.add_get("/foreign", foreign)
    other = TestServer(app)
    await other.start_server()
    foreign_url = str(other.make_url("/foreign"))

    local = web.Application()

    async def bounce(_request: web.Request) -> web.Response:
        raise web.HTTPFound(foreign_url)

    local.router.add_get("/bounce", bounce)
    origin = TestServer(local)
    await origin.start_server()
    start = str(origin.make_url("/bounce"))

    crawler = AsyncCrawler(max_concurrent=2, max_depth=1)
    try:
        results = await crawler.crawl([start], max_pages=5, same_domain_only=True)
    finally:
        await crawler.close()
        await origin.close()
        await other.close()

    assert results == {}
    assert key(start) in crawler.failed_urls


async def test_worker_survives_unexpected_error(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2, max_depth=0)

    async def boom(url: str) -> dict:
        raise RuntimeError("parser exploded")

    crawler._fetch_and_parse = boom  # type: ignore[method-assign]
    try:
        results = await asyncio.wait_for(
            crawler.crawl([f"{base_url}/ok"], max_pages=2),
            timeout=5,
        )
    finally:
        await crawler.close()

    assert results == {}
    assert key(f"{base_url}/ok") in crawler.failed_urls
    assert crawler.get_queue_stats()["in_flight"] == 0


async def test_json_is_crawl_failure(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2, max_depth=0)
    try:
        results = await crawler.crawl([f"{base_url}/json"], max_pages=2)
    finally:
        await crawler.close()

    assert results == {}
    assert key(f"{base_url}/json") in crawler.failed_urls


async def test_redirect_final_url_not_crawled_twice(server, base_url: str):
    server.gate_state["redirect_target_hits"] = 0
    crawler = AsyncCrawler(max_concurrent=2, max_depth=1)
    try:
        results = await crawler.crawl(
            [f"{base_url}/redirect-away", f"{base_url}/redirect-target/"],
            max_pages=5,
        )
    finally:
        await crawler.close()

    finals = [normalize_url_key(page.get("final_url") or "") for page in results.values()]
    assert finals.count(key(f"{base_url}/redirect-target/")) == 1


async def test_crawl_max_depth_override(base_url: str):
    crawler = AsyncCrawler(max_concurrent=3, max_depth=2, max_per_domain=3)
    try:
        results = await crawler.crawl(
            [f"{base_url}/crawl/"],
            max_pages=20,
            same_domain_only=True,
            max_depth=0,
        )
    finally:
        await crawler.close()

    assert set(results) == {key(f"{base_url}/crawl/")}


async def test_base_href_foreign_links_filtered(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2, max_depth=1)
    start = f"{base_url}/base-href"
    try:
        results = await crawler.crawl([start], max_pages=5, same_domain_only=True)
    finally:
        await crawler.close()

    page = results[key(start)]
    assert all("evil.example" not in link for link in page["links"])
    assert all("evil.example" not in url for url in results)
