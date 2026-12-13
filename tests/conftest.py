"""Локальный HTTP-сервер: тесты не ходят во внешнюю сеть."""

import asyncio

import pytest
from aiohttp import web
from aiohttp.test_utils import TestServer


def build_app() -> tuple[web.Application, dict[str, int]]:
    app = web.Application()
    gate_state = {"current": 0, "peak": 0}

    async def ok(_request: web.Request) -> web.Response:
        return web.Response(text="<html><body>hello</body></html>", content_type="text/html")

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

    app.router.add_get("/ok", ok)
    app.router.add_get("/missing", missing)
    app.router.add_get("/delay", delay)
    app.router.add_get("/slow", slow)
    app.router.add_get("/gate", gate)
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
