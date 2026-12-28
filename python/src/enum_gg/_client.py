import asyncio
import json
import os
import random
from collections.abc import Callable, Sequence
from types import TracebackType
from typing import Any, Self, TypeVar
from urllib.parse import quote, urlencode, urlsplit

import aiohttp
from yarl import URL

from ._cursor import CursorStore
from ._error import EnumError, without_key
from ._models import (
    EventPage,
    PlayerList,
    Server,
    Uptime,
    to_event_page,
    to_player_list,
    to_server,
    to_uptime,
)
from ._stream import EventStream

VERSION = "0.6.0"  # pyproject.toml reads it here
TIMEOUT = 60  # adding a server waits for it to answer
TRIES = 3

T = TypeVar("T")


class EnumClient:
    """The Enum API, for one project.

    ``key`` is a project key from https://enum.gg/console/developers. Left out, it
    is read from ENUM_KEY. Keep it on your server.

    Use it with ``async with``, or call ``close()`` when you are done.
    """

    def __init__(self, key: str | None = None, *, base_url: str | None = None) -> None:
        # A key that is passed but empty is a mistake to report, so no "or" here.
        key = os.environ.get("ENUM_KEY") if key is None else key
        if not key:
            raise ValueError("No Enum API key. Set ENUM_KEY, or pass one: EnumClient(key).")
        base = urlsplit(base_url or os.environ.get("ENUM_URL") or "https://api.enum.gg")
        local = base.scheme == "http" and base.hostname in ("localhost", "127.0.0.1", "::1")
        if base.scheme != "https" and not local:
            raise ValueError("base_url must be https, or your key would be sent in the clear.")
        self._base = f"{base.scheme}://{base.netloc}"
        self._headers = {"Authorization": f"Bearer {key}", "User-Agent": f"enum-sdk-python/{VERSION}"}
        self._session: aiohttp.ClientSession | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._streams: set[EventStream] = set()  # running
        self._calls = 0  # being answered

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, kind: type[BaseException] | None, err: BaseException | None, trace: TracebackType | None
    ) -> None:
        if isinstance(err, asyncio.CancelledError):
            # Somebody wants to stop now, not after a slow handler.
            for stream in tuple(self._streams):
                await stream._abort()
        await self.close()

    async def close(self) -> None:
        """Closes the streams, each after the event being handled, and the connections."""
        for stream in tuple(self._streams):
            await stream.close()
        await self._disconnect()

    async def list_servers(self) -> list[Server]:
        """Every server in the project, with its latest state."""
        servers: list[Server] = []
        query = {"limit": "200"}
        while True:
            page = await self._call("GET", f"/v1/servers?{urlencode(query)}", _to_servers)
            servers += page[0]
            if not page[1]:
                return servers
            query["cursor"] = page[1]

    async def get_server(self, server_id: str) -> Server:
        return await self._call("GET", _path(server_id), to_server)

    async def add_server(self, address: str, *, label: str | None = None) -> Server:
        """Adds a server by the address players join.

        Waits for it to answer, so this can take up to half a minute, and fails
        with code "no_answer" when nothing does.
        """
        return await self._call("POST", "/v1/servers", to_server, {"address": address, "label": label})

    async def remove_server(self, server_id: str) -> None:
        await self._call("DELETE", _path(server_id), lambda _: None)

    async def get_uptime(self, server_id: str) -> Uptime:
        return await self._call("GET", _path(server_id) + "/uptime", to_uptime)

    async def get_players(self, server_id: str) -> PlayerList:
        """Who is on now.

        To follow it, use ``stream(track=True, players=True)``, which reads this
        once and then changes with events.
        """
        return await self._call("GET", _path(server_id) + "/players", to_player_list)

    async def list_events(self, *, after: str | None = None, limit: int | None = None) -> EventPage:
        """Events after an id you have, up to 7 days old.

        Without ``after`` you get only a cursor for now. For live ones use ``stream()``.
        """
        query = {"after": after, "limit": limit}
        return await self._call(
            "GET", f"/v1/events?{urlencode({k: v for k, v in query.items() if v})}", to_event_page
        )

    def stream(
        self,
        *,
        servers: Sequence[str] | None = None,
        events: Sequence[str] | None = None,
        cursor: CursorStore | None = None,
        track: bool = False,
        players: bool = False,
        scores: bool = False,
    ) -> EventStream:
        """Live events. Add handlers with ``@stream.on(...)``, then ``await stream.run()``.

        ``servers``: server ids. Leave out for every server in the project,
        including ones added later.

        ``events``: leave out for every kind. Player names come only if you add a
        handler for ``server.players_joined``, ``server.players_left`` or
        ``server.scoreboard_changed``, or name them here.

        ``cursor``: where to remember the last finished event, for example
        ``FileCursor("cursor.txt")``.

        ``track``: keep ``stream.servers`` up to date, so your bot can always show
        the current state without asking for it. The key must be allowed to read
        servers.

        ``players``: with ``track``, also keep ``stream.players``, who is on each
        server.

        ``scores``: with ``players``, also keep each player's score, ping, team and
        whether it is a bot, as far as the game says. Without it those are None. It
        is a message per server per check, so leave it out if you only show names.
        """
        return EventStream(
            self, servers=servers, events=events, cursor=cursor, track=track, players=players, scores=scores
        )

    def _http(self) -> aiohttp.ClientSession:
        # Made here and not in __init__, which may run before there is a loop. A
        # client that outlives its loop gets a new one.
        loop = asyncio.get_running_loop()
        if self._session is None or self._loop is not loop:
            self._session = aiohttp.ClientSession(
                cookie_jar=aiohttp.DummyCookieJar(), timeout=aiohttp.ClientTimeout(total=TIMEOUT)
            )
            self._loop = loop
        return self._session

    async def _disconnect(self) -> None:
        session, self._session = self._session, None
        if session is not None:
            await session.close()

    async def _left(self, stream: EventStream) -> None:
        """A stream has ended. That is often the end of the program, and not everybody closes the
        client, so do it for them. If it is not the end, the next call connects again."""
        self._streams.discard(stream)
        if not self._streams and not self._calls:
            await self._disconnect()

    async def _connect(self) -> aiohttp.ClientWebSocketResponse:
        return await self._http().ws_connect(
            self._base.replace("http", "ws", 1) + "/v1/stream", headers=self._headers
        )

    async def _check_stream(self) -> None:
        """Fails with the reason a stream is refused, which a failed WebSocket does not have.

        The same address without the upgrade answers with what is wrong, or with
        426 when nothing is.
        """
        try:
            await self._call("GET", "/v1/stream", lambda _: None)
        except EnumError as err:
            if err.status != 426:
                raise

    async def _call(
        self, method: str, path: str, make: Callable[[Any], T], body: dict[str, str | None] | None = None
    ) -> T:
        self._calls += 1
        try:
            status, text = await self._ask(method, path, body)
        finally:
            self._calls -= 1
        return _read(status, text, make)

    async def _ask(self, method: str, path: str, body: dict[str, str | None] | None) -> tuple[int, bytes]:
        attempt = 0
        while True:
            attempt += 1
            last = attempt == TRIES
            lost: Exception
            try:
                async with self._http().request(
                    method,
                    URL(self._base + path, encoded=True),
                    headers=self._headers,
                    json=body,
                    allow_redirects=False,
                ) as res:
                    status, text = res.status, await res.read()
                    after = res.headers.get("Retry-After", "")
            except (aiohttp.ClientError, OSError) as err:  # a TimeoutError is an OSError
                lost = err
            else:
                if 200 <= status < 300:
                    return status, text
                wait = int(after) if after.isdecimal() else 0
                # A 429 did nothing, so even a write may be sent again.
                again = status == 429 or (status >= 500 and method == "GET")
                if last or not again or wait > 30:
                    code, message = _problem(text)
                    raise EnumError(
                        status,
                        code or "internal",
                        message or f"The Enum API answered {status}.",
                        wait or None,
                    )
                # Spread out, so calls refused together do not come back together.
                await asyncio.sleep(max(wait, 0.5 * attempt) + random.random() * 0.5)
                continue
            # A repeated write could do its work twice.
            if last or method != "GET":
                raise EnumError(0, "unreachable", "Could not reach the Enum API.") from without_key(lost)
            await asyncio.sleep(0.5 * attempt)


def _path(server_id: str) -> str:
    return "/v1/servers/" + quote(server_id, safe="")


def _to_servers(page: Any) -> tuple[list[Server], str | None]:
    return [to_server(one) for one in page["servers"]], page.get("nextCursor")


def _read(status: int, text: bytes, make: Callable[[Any], T]) -> T:
    try:
        return make(None if status == 204 else json.loads(text))
    except (KeyError, TypeError, ValueError, AttributeError) as err:
        raise EnumError(status, "internal", "The Enum API sent an answer we could not read.") from err


def _problem(text: bytes) -> tuple[str | None, str | None]:
    try:
        said = json.loads(text)
        return said.get("error"), said.get("message")
    except (ValueError, AttributeError):
        return None, None
