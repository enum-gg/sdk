"""An API made of one HTTP server, for the tests here."""

import asyncio
import json
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from typing import Any

from aiohttp import WSMsgType, web

from enum_gg import EnumClient

Say = dict[str, Any]
OnSubscribe = Callable[["Socket", Say, int], Awaitable[None]]


def id_of(n: int) -> str:
    return f"evt_{n:013d}"


def at(seconds: float) -> str:
    when = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(seconds=seconds)
    return when.isoformat().replace("+00:00", "Z")


def event(
    n: int, kind: str = "server.map_changed", data: Say | None = None, s: float = 0, on: str = "s"
) -> Say:
    return {
        "type": "event",
        "event": {
            "id": id_of(n),
            "type": kind,
            "occurredAt": at(s),
            "recordedAt": at(s),
            "projectId": "p",
            "server": {"id": on, "label": None, "name": "S"},
            "data": {"previous": None, "current": f"m{n}"} if data is None else data,
        },
    }


def subscribed(m: Say) -> Say:
    return {"type": "subscribed", "cursor": m["after"] or id_of(0)}


def server(**over: Any) -> Say:
    return {
        "id": "s",
        "label": None,
        "address": "a2s://198.51.100.7:27015",
        "addedAt": at(0),
        "name": "S",
        "url": "https://enum.gg/server/s",
        "join": {"url": None, "launchUrl": None, "address": None},
        "game": None,
        "protocol": "a2s",
        "status": "online",
        "players": {"current": 2, "max": 10},
        "password": None,
        "map": "now",
        "mode": None,
        "version": "1",
        "country": None,
        "lastCheckedAt": at(10),
        "lastOnlineAt": at(10),
        "capabilities": [],
        "chartUrl": "https://api.enum.gg/v1/charts/abc.png",
        **over,
    }


def page(*servers: Say) -> Say:
    return {"servers": list(servers), "nextCursor": None}


class Socket:
    def __init__(self, ws: web.WebSocketResponse) -> None:
        self._ws = ws

    async def send(self, *messages: Say) -> None:
        for message in messages:
            await self._ws.send_json(message)

    async def close(self, code: int) -> None:
        await self._ws.close(code=code)

    async def drop(self) -> None:
        """Without a goodbye, as when a machine loses its power."""
        transport = self._ws._req.transport if self._ws._req else None
        assert transport
        transport.abort()


class Api:
    """``status`` is for everything. ``reads`` is for all but the stream, when it differs."""

    def __init__(self, on_subscribe: OnSubscribe | None) -> None:
        self.on_subscribe = on_subscribe
        self.status = 200
        self.reads: int | None = None
        self.retry_after = 60
        self.body: Callable[[str], Any] = lambda path: page()
        self.mute = False
        self.keys: list[str | None] = []  # one per connection
        self.asked: list[Say] = []  # every subscribe
        self.calls: list[str] = []
        self.sent: list[Any] = []  # bodies
        self.client = EnumClient("enum_test", base_url="http://127.0.0.1:1")

    async def handle(self, request: web.Request) -> web.StreamResponse:
        if self.mute:
            await asyncio.sleep(3600)
        if request.headers.get("Upgrade", "").lower() == "websocket":
            return await self._stream(request)
        path = str(request.rel_url)
        if path == "/v1/stream":
            status = 426 if self.status == 200 else self.status
        else:
            self.calls.append(f"{request.method} {path}")
            status = self.reads or self.status
        if request.can_read_body:
            self.sent.append(await request.json())
        headers = {"Retry-After": str(self.retry_after)}
        if status == 204:
            return web.Response(status=204)
        body = self.body(path)
        text = body if isinstance(body, str) else json.dumps(body)
        return web.Response(status=status, text=text, headers=headers, content_type="application/json")

    async def _stream(self, request: web.Request) -> web.StreamResponse:
        self.keys.append(request.headers.get("Authorization"))
        if self.status != 200:
            return web.Response(status=self.status)
        connection = len(self.keys)
        ws = web.WebSocketResponse(timeout=1)
        await ws.prepare(request)
        async for frame in ws:
            if frame.type is WSMsgType.TEXT:
                message = json.loads(frame.data)
                self.asked.append(message)
                if self.on_subscribe:
                    try:
                        await self.on_subscribe(Socket(ws), message, connection)
                    except ConnectionError:  # it left while we were talking
                        break
        return ws


@asynccontextmanager
async def running(on_subscribe: OnSubscribe | None = None) -> AsyncIterator[Api]:
    api = Api(on_subscribe)
    app = web.Application()
    app.router.add_route("*", "/{path:.*}", api.handle)
    runner = web.AppRunner(app, shutdown_timeout=0.1)
    await runner.setup()
    site = web.TCPSite(runner, "127.0.0.1", 0)
    await site.start()
    port = runner.addresses[0][1]
    api.client = EnumClient("enum_test", base_url=f"http://127.0.0.1:{port}")
    try:
        yield api
    finally:
        async with asyncio.timeout(5):
            await api.client.close()
        await runner.cleanup()


async def until(check: Callable[[], object], within: float = 8) -> None:
    end = time.monotonic() + within
    while not check():
        assert time.monotonic() < end, "timed out"
        await asyncio.sleep(0.005)
