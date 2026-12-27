"""День 2: разбор HTML, ссылки и частичный результат при ошибке."""

import logging

import pytest

from crawler import AsyncCrawler, FetchError
from html_parser import HTMLParser

BASE = "https://example.com/docs/index.html"

PAGE = """<!DOCTYPE html>
<html>
<head>
  <title>Hello</title>
  <meta name="description" content="Short description">
  <meta name="keywords" content="alpha, beta">
  <base href="https://example.com/docs/">
</head>
<body>
  <h1>Title</h1>
  <h2>Section</h2>
  <h3>Detail</h3>
  <script>var hidden = 1;</script>
  <style>body { color: red; }</style>
  <p class="lead">Visible text</p>
  <a href="/about">About</a>
  <a href="guide.html">Guide</a>
  <a href="guide.html">Guide again</a>
  <a href="../root.html">Up</a>
  <a href="https://other.test/x">External</a>
  <a href="//cdn.test/a">CDN</a>
  <a href="javascript:alert(1)">Script</a>
  <a href="mailto:a@b.c">Mail</a>
  <a href="#section">Fragment</a>
  <a href="">Empty</a>
  <img src="/img/a.png" alt="A">
  <img src="b.png" alt="B">
  <img alt="no source">
  <ul>
    <li>one</li>
    <li>two<ul><li>nested</li></ul></li>
  </ul>
  <ol><li>first</li></ol>
  <table>
    <tr><th>Name</th><th>Qty</th></tr>
    <tr><td>apple</td><td>2</td></tr>
  </table>
</body>
</html>
"""

BROKEN = "<html><head><title>Broken</title><body><a href='/rel'>link<p>tail text"


@pytest.fixture
def parser() -> HTMLParser:
    return HTMLParser()


async def test_parse_valid_html(parser: HTMLParser):
    page = await parser.parse_html(PAGE, BASE)

    assert page["title"] == "Hello"
    assert page["metadata"] == {
        "title": "Hello",
        "description": "Short description",
        "keywords": "alpha, beta",
    }
    assert "Visible text" in page["text"]
    assert "hidden" not in page["text"]
    assert "color" not in page["text"]
    assert page["headings"] == [
        {"level": "h1", "text": "Title"},
        {"level": "h2", "text": "Section"},
        {"level": "h3", "text": "Detail"},
    ]
    assert page["images"] == [
        {"src": "https://example.com/img/a.png", "alt": "A"},
        {"src": "https://example.com/docs/b.png", "alt": "B"},
    ]
    assert page["lists"] == [
        {"type": "ul", "items": ["one", "two"]},
        {"type": "ul", "items": ["nested"]},
        {"type": "ol", "items": ["first"]},
    ]
    assert page["tables"] == [{"headers": ["Name", "Qty"], "rows": [["apple", "2"]]}]
    assert page["warnings"] == []


async def test_extract_links_makes_them_absolute(parser: HTMLParser):
    page = await parser.parse_html(PAGE, BASE)

    assert page["links"] == [
        "https://example.com/about",
        "https://example.com/docs/guide.html",
        "https://example.com/root.html",
        "https://other.test/x",
        "https://cdn.test/a",
    ]


async def test_base_href_overrides_page_url(parser: HTMLParser):
    html = """<html><head><base href="https://cdn.example/assets/"></head>
    <body><a href="file.html">x</a></body></html>"""
    page = await parser.parse_html(html, "https://example.com/page")

    assert page["links"] == ["https://cdn.example/assets/file.html"]


async def test_same_host_filter():
    parser = HTMLParser(same_host_only=True)
    page = await parser.parse_html(PAGE, BASE)

    assert page["links"] == [
        "https://example.com/about",
        "https://example.com/docs/guide.html",
        "https://example.com/root.html",
    ]
    assert {image["src"] for image in page["images"]} == {
        "https://example.com/img/a.png",
        "https://example.com/docs/b.png",
    }


async def test_selector_text(parser: HTMLParser):
    page_soup_html = PAGE
    page = await parser.parse_html(page_soup_html, BASE)
    from bs4 import BeautifulSoup

    soup = BeautifulSoup(PAGE, "lxml")
    assert parser.extract_text(soup, "p.lead") == "Visible text"
    assert parser.extract_text(soup, "no-such-tag") == ""
    assert parser.extract_text(soup, "[[[") == ""
    assert page["text"]


async def test_broken_html_returns_partial_page(parser: HTMLParser):
    page = await parser.parse_html(BROKEN, "https://example.com/docs/index.html")

    assert page["title"] == "Broken"
    assert page["links"] == ["https://example.com/rel"]
    assert "tail text" in page["text"]

    garbage = await parser.parse_html("<<<", "https://example.com/")
    assert garbage["links"] == []
    assert garbage["warnings"] == []

    not_html = await parser.parse_html(None, "https://example.com/")
    assert not_html["title"] == ""
    assert not_html["warnings"]


async def test_extractor_error_keeps_other_fields(parser: HTMLParser, caplog):
    caplog.set_level(logging.WARNING, logger="async_crawler.parser")

    def boom(soup, base_url):
        raise RuntimeError("links failed")

    parser.extract_links = boom
    page = await parser.parse_html(PAGE, BASE)

    assert page["title"] == "Hello"
    assert page["links"] == []
    assert "Visible text" in page["text"]
    assert any("links" in warning for warning in page["warnings"])
    assert "links failed" in " ".join(caplog.messages)


async def test_empty_html_adds_warning(parser: HTMLParser):
    page = await parser.parse_html("   ", "https://example.com/")

    assert page["title"] == ""
    assert page["links"] == []
    assert any("пустой документ" in warning for warning in page["warnings"])


async def test_images_from_data_src_and_srcset(parser: HTMLParser):
    html = """<html><body>
      <img data-src="/lazy.png" alt="lazy">
      <img srcset="/a.png 1x, /b.png 2x" alt="set">
      <img src="/prefer.png" data-src="/ignore.png" alt="prefer">
    </body></html>"""
    page = await parser.parse_html(html, "https://example.com/page")

    assert page["images"] == [
        {"src": "https://example.com/lazy.png", "alt": "lazy"},
        {"src": "https://example.com/a.png", "alt": "set"},
        {"src": "https://example.com/prefer.png", "alt": "prefer"},
    ]


async def test_fetch_and_parse(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2)
    try:
        page = await crawler.fetch_and_parse(f"{base_url}/article")
    finally:
        await crawler.close()

    assert page["title"] == "Story"
    assert page["metadata"]["description"] == "About a story"
    assert page["url"] == f"{base_url}/article"
    assert page["final_url"] == f"{base_url}/article"
    assert f"{base_url}/ok" in page["links"]
    assert f"{base_url}/more.html" in page["links"]
    assert page["images"] == [{"src": f"{base_url}/pic.png", "alt": "pic"}]
    assert page["headings"] == [{"level": "h1", "text": "Main"}]
    assert "Hello body" in page["text"]


async def test_fetch_and_parse_missing_raises(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2)
    try:
        with pytest.raises(FetchError) as caught:
            await crawler.fetch_and_parse(f"{base_url}/missing")
    finally:
        await crawler.close()

    assert caught.value.error_type == "ClientResponseError"
    assert caught.value.status == 404


async def test_fetch_and_parse_json_skips_html(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2)
    try:
        page = await crawler.fetch_and_parse(f"{base_url}/json")
    finally:
        await crawler.close()

    assert page["title"] == ""
    assert page["links"] == []
    assert any("application/json" in warning for warning in page["warnings"])


async def test_fetch_url_rejects_pdf(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2)
    try:
        with pytest.raises(FetchError) as caught:
            await crawler.fetch_url(f"{base_url}/pdf")
    finally:
        await crawler.close()

    assert caught.value.error_type == "UnsupportedContentType"


async def test_fetch_url_rejects_huge_body(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2, max_response_bytes=100)
    try:
        with pytest.raises(FetchError) as caught:
            await crawler.fetch_url(f"{base_url}/huge")
    finally:
        await crawler.close()

    assert caught.value.error_type == "ResponseTooLarge"
    assert crawler.history[-1].ok is False


async def test_fetch_and_parse_follows_redirect_base(base_url: str):
    crawler = AsyncCrawler(max_concurrent=2)
    try:
        page = await crawler.fetch_and_parse(f"{base_url}/redirect-away")
    finally:
        await crawler.close()

    assert page["url"] == f"{base_url}/redirect-away"
    assert page["final_url"].rstrip("/") == f"{base_url}/redirect-target"
    assert f"{base_url}/redirect-target/next.html" in page["links"]
    assert page["images"] == [
        {"src": f"{base_url}/redirect-target/photo.png", "alt": "photo"}
    ]
