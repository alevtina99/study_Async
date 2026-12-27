"""День 3: приоритетная очередь URL."""

from crawler import CrawlerQueue, normalize_url_key


async def test_priority_orders_urls():
    queue = CrawlerQueue()
    queue.add_url("https://example.com/low", priority=0)
    queue.add_url("https://example.com/high", priority=10)

    first = await queue.get_next()
    second = await queue.get_next()

    assert first is not None and first[0].endswith("/high")
    assert second is not None and second[0].endswith("/low")


async def test_dedup_on_add():
    queue = CrawlerQueue()
    assert queue.add_url("https://Example.com/a#x") is True
    assert queue.add_url("https://example.com/a") is False
    assert queue.get_stats()["queued"] == 1


async def test_dedup_trailing_slash_and_default_port():
    queue = CrawlerQueue()
    assert queue.add_url("https://Example.com/a") is True
    assert queue.add_url("https://example.com/a/") is False
    assert queue.add_url("https://example.com:443/a") is False
    assert normalize_url_key("https://Example.com/a/") == "https://example.com/a"


async def test_get_next_empty_returns_none():
    queue = CrawlerQueue()
    assert await queue.get_next() is None


async def test_mark_processed_and_failed_stats():
    queue = CrawlerQueue()
    queue.add_url("https://example.com/ok", depth=0)
    queue.add_url("https://example.com/bad", depth=1)

    ok = await queue.get_next()
    bad = await queue.get_next()
    assert ok is not None and bad is not None

    queue.mark_processed(ok[0])
    queue.mark_failed(bad[0], "boom")

    stats = queue.get_stats()
    assert stats["processed"] == 1
    assert stats["failed"] == 1
    assert stats["in_flight"] == 0
    assert stats["visited"] == 2
    assert stats["queued"] == 0
