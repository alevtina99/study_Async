"""Локальный HTTP-сервер: тесты не ходят во внешнюю сеть."""

import asyncio

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer


def build_app() -> tuple[web.Application, dict[str, int]]:
    app = web.Application()
    gate_state = {"current": 0, "peak": 0, "redirect_target_hits": 0}

    async def ok(_request: web.Request) -> web.Response:
        return web.Response(text="<html><body>hello</body></html>", content_type="text/html")

    async def article(_request: web.Request) -> web.Response:
        html = """<!DOCTYPE html>
<html>
<head>
  <title>Story</title>
  <meta name="description" content="About a story">
  <meta name="keywords" content="story, test">
</head>
<body>
  <h1>Main</h1>
  <p>Hello body</p>
  <a href="/ok">home</a>
  <a href="more.html">more</a>
  <img src="/pic.png" alt="pic">
</body>
</html>"""
        return web.Response(text=html, content_type="text/html")

    async def missing(_request: web.Request) -> web.Response:
        raise web.HTTPNotFound(text="missing")

    async def delay(request: web.Request) -> web.Response:
        seconds = float(request.query.get("seconds", "0.4"))
        await asyncio.sleep(seconds)
        return web.Response(text=f"slept {seconds}")

    async def slow(_request: web.Request) -> web.Response:
        await asyncio.sleep(2)
        return web.Response(text="too late")

    async def gate(_request: web.Request) -> web.Response:
        gate_state["current"] += 1
        gate_state["peak"] = max(gate_state["peak"], gate_state["current"])
        try:
            await asyncio.sleep(0.25)
        finally:
            gate_state["current"] -= 1
        return web.Response(text="gated")

    async def json_payload(_request: web.Request) -> web.Response:
        return web.json_response({"ok": True})

    async def pdf_payload(_request: web.Request) -> web.Response:
        return web.Response(body=b"%PDF-1.4 fake", content_type="application/pdf")

    async def huge(_request: web.Request) -> web.Response:
        return web.Response(text="x" * 2000, content_type="text/html")

    async def redirect_away(_request: web.Request) -> web.Response:
        raise web.HTTPFound("/redirect-target/")

    async def redirect_target(_request: web.Request) -> web.Response:
        gate_state["redirect_target_hits"] += 1
        html = """<!DOCTYPE html>
<html><head><title>Landed</title></head>
<body>
  <a href="next.html">next</a>
  <img src="photo.png" alt="photo">
</body></html>"""
        return web.Response(text=html, content_type="text/html")

    async def crawl_root(_request: web.Request) -> web.Response:
        html = """<!DOCTYPE html>
<html><head><title>Root</title></head>
<body>
  <a href="/crawl/a">A</a>
  <a href="/crawl/skip-me">Skip</a>
  <a href="https://outside.example/x">Outside</a>
</body></html>"""
        return web.Response(text=html, content_type="text/html")

    async def crawl_a(_request: web.Request) -> web.Response:
        html = """<!DOCTYPE html>
<html><head><title>A</title></head>
<body>
  <a href="/crawl/b">B</a>
</body></html>"""
        return web.Response(text=html, content_type="text/html")

    async def crawl_b(_request: web.Request) -> web.Response:
        return web.Response(
            text="<html><head><title>B</title></head><body>leaf</body></html>",
            content_type="text/html",
        )

    async def crawl_skip(_request: web.Request) -> web.Response:
        return web.Response(
            text="<html><head><title>Skip</title></head><body>no</body></html>",
            content_type="text/html",
        )

    async def crawl_slow(_request: web.Request) -> web.Response:
        await asyncio.sleep(0.4)
        html = """<!DOCTYPE html>
<html><head><title>Slow</title></head>
<body>
  <a href="/crawl/after-slow">After</a>
</body></html>"""
        return web.Response(text=html, content_type="text/html")

    async def crawl_after_slow(_request: web.Request) -> web.Response:
        return web.Response(
            text="<html><head><title>After</title></head><body>ok</body></html>",
            content_type="text/html",
        )

    async def crawl_noslash(_request: web.Request) -> web.Response:
        return await crawl_root(_request)

    async def utf8_page(_request: web.Request) -> web.Response:
        return web.Response(text="<html><body>привет</body></html>", content_type="text/html")

    async def base_href_page(_request: web.Request) -> web.Response:
        html = """<!DOCTYPE html>
<html><head><base href="https://evil.example/"></head>
<body><a href="x">x</a></body></html>"""
        return web.Response(text=html, content_type="text/html")

    app.router.add_get("/ok", ok)
    app.router.add_get("/article", article)
    app.router.add_get("/missing", missing)
    app.router.add_get("/delay", delay)
    app.router.add_get("/slow", slow)
    app.router.add_get("/gate", gate)
    app.router.add_get("/json", json_payload)
    app.router.add_get("/pdf", pdf_payload)
    app.router.add_get("/huge", huge)
    app.router.add_get("/redirect-away", redirect_away)
    app.router.add_get("/redirect-target/", redirect_target)
    app.router.add_get("/crawl/", crawl_root)
    app.router.add_get("/crawl", crawl_noslash)
    app.router.add_get("/utf8", utf8_page)
    app.router.add_get("/base-href", base_href_page)
    app.router.add_get("/crawl/a", crawl_a)
    app.router.add_get("/crawl/b", crawl_b)
    app.router.add_get("/crawl/skip-me", crawl_skip)
    app.router.add_get("/crawl/slow", crawl_slow)
    app.router.add_get("/crawl/after-slow", crawl_after_slow)
    return app, gate_state


@pytest.fixture
async def server():
    app, gate_state = build_app()
    test_server = TestServer(app)
    test_server.gate_state = gate_state
    await test_server.start_server()
    try:
        yield test_server
    finally:
        await test_server.close()


@pytest.fixture
async def base_url(server: TestServer) -> str:
    return str(server.make_url("")).rstrip("/")
