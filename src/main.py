"""Демонстрация параллельной загрузки и сравнение с последовательной."""

import asyncio
import time

from crawler import AsyncCrawler, FetchError
from utils import configure_stdio, format_parsed_page, format_report, setup_logging

DEMO_URLS = [
    "https://example.com",
    "https://example.org",
    "https://httpbin.org/html",
    "https://httpbin.org/get",
    "https://httpbin.org/uuid",
    "https://httpbin.org/user-agent",
    "https://httpbin.org/delay/1",
    "https://httpbin.org/status/404",
]

BENCHMARK_URLS = [
    "https://httpbin.org/delay/1?n=1",
    "https://httpbin.org/delay/1?n=2",
    "https://httpbin.org/delay/1?n=3",
]

PARSE_URLS = [
    "https://example.com",
    "https://httpbin.org/html",
    "https://quotes.toscrape.com/",
    "https://books.toscrape.com/",
]


async def fetch_urls_sequential(crawler: AsyncCrawler, urls: list[str]) -> dict[str, str]:
    """Грузит адреса по одному: следующий запрос начинается после ответа предыдущего."""
    results: dict[str, str] = {}
    for url in urls:
        try:
            results[url] = await crawler.fetch_url(url)
        except FetchError:
            continue
    return results


async def load_demo(crawler: AsyncCrawler, urls: list[str]) -> None:
    started = time.perf_counter()
    history_from = len(crawler.history)
    results = await crawler.fetch_urls(urls)
    elapsed = time.perf_counter() - started
    batch = crawler.history[history_from:]

    print("\nПараллельная загрузка")
    print(format_report(batch, elapsed))
    print(f"В словаре результатов: {len(results)} успешных страниц")


async def compare_modes(crawler: AsyncCrawler, urls: list[str]) -> None:
    started = time.perf_counter()
    sequential = await fetch_urls_sequential(crawler, urls)
    sequential_time = time.perf_counter() - started

    started = time.perf_counter()
    parallel = await crawler.fetch_urls(urls)
    parallel_time = time.perf_counter() - started

    print("\nСравнение на одинаковых URL с искусственной задержкой сервера")
    print(
        f"Последовательно: {sequential_time:.2f} с, успешно {len(sequential)} из {len(urls)}"
    )
    print(
        f"Параллельно:     {parallel_time:.2f} с, успешно {len(parallel)} из {len(urls)}"
    )
    if sequential and parallel and sequential_time > parallel_time:
        print(f"Ускорение: x{sequential_time / parallel_time:.2f}")
    elif not sequential or not parallel:
        print("Сравнение неполное: часть адресов не ответила, цифры времени не показательны.")


async def demo_parse(crawler: AsyncCrawler, urls: list[str]) -> None:
    print("\nПарсинг страниц")
    for url in urls:
        try:
            page = await crawler.fetch_and_parse(url)
        except FetchError as exc:
            print(f"Не загружено: {url}\n{exc}\n")
            continue
        print(format_parsed_page(page))
        print()


async def demo_crawl() -> None:
    print("\nОбход сайта (день 3)")
    crawler = AsyncCrawler(max_concurrent=8, max_depth=1, max_per_domain=2)
    try:
        results = await crawler.crawl(
            start_urls=["https://quotes.toscrape.com/"],
            max_pages=20,
            same_domain_only=True,
        )
    finally:
        await crawler.close()

    stats = crawler.get_queue_stats()
    print(f"Обработано: {len(results)} страниц")
    print(
        f"Очередь: visited={stats['visited']} processed={stats['processed']} "
        f"failed={stats['failed']} queued={stats['queued']}"
    )
    for url, page in list(results.items())[:5]:
        print(f"- {page.get('title') or '(без title)'} | links={len(page.get('links') or [])} | {url}")


async def main() -> None:
    setup_logging()
    crawler = AsyncCrawler(max_concurrent=5)
    try:
        await load_demo(crawler, DEMO_URLS)
        await compare_modes(crawler, BENCHMARK_URLS)
        await demo_parse(crawler, PARSE_URLS)
    finally:
        await crawler.close()
    await demo_crawl()


if __name__ == "__main__":
    configure_stdio()
    asyncio.run(main())
