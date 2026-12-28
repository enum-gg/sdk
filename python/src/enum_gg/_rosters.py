"""Who is on each server: read once, then changed by events."""

import asyncio
import time
from collections.abc import Awaitable, Callable, Iterable
from dataclasses import replace
from datetime import datetime

from ._error import EnumError
from ._models import (
    Event,
    OfflineEvent,
    OnlineEvent,
    Player,
    PlayerList,
    PlayersEvent,
    RosterEvent,
    ScoreboardEvent,
    Server,
)
from ._timing import timing

# How many lists are read at once after connecting.
TOGETHER = 5

UNKNOWN = PlayerList(state="unknown", count=None, max=None, players=(), as_of=None)


class Rosters:
    """An event without names (more than 20 moved at once, or they were hidden) is the one time a
    list is read again."""

    def __init__(
        self,
        fetch: Callable[[str], Awaitable[PlayerList]],
        failed: Callable[[Exception], Awaitable[None]],
        scores: bool,
    ) -> None:
        self.lists: dict[str, PlayerList] = {}  # replaced and never changed, see Current in _stream.py
        self._fetch = fetch
        self._failed = failed
        self._scores = scores
        # When each list we read was from. An event from before that is in it already.
        self._read_from: dict[str, datetime | None] = {}
        self._long_read_at: dict[str, float] = {}

    async def read(self, servers: Iterable[Server]) -> None:
        """Every list, for the servers there are now. Only one with somebody on it is asked about."""
        gone = set(self.lists)
        ask: list[str] = []
        for server in servers:
            gone.discard(server.id)
            if server.status != "online":
                self._take(server.id, _blank("unknown" if server.status == "unknown" else "offline", server))
            elif server.players and server.players.current == 0:
                self._take(server.id, _blank("empty", server))
            else:
                ask.append(server.id)
        for server_id in gone:
            self._forget(server_id)
        while ask:
            now, ask = ask[:TOGETHER], ask[TOGETHER:]
            for err in await asyncio.gather(*map(self._try, now)):
                if err:
                    await self._failed(err)

    async def apply(self, event: Event, server: Server | None) -> None:
        server_id = event.server.id
        if server is None:
            return self._forget(server_id)  # no longer in the project
        if isinstance(event, OnlineEvent | OfflineEvent):
            # One from before a break can be old news, so go by the server as we
            # hold it now, which knows.
            if server.status != "online":
                return self._set(server_id, _blank("offline", server))
            held = self.lists.get(server_id, UNKNOWN)
            if isinstance(event, OnlineEvent) and not _covers(held, event.occurred_at):
                await self._read_since(server_id, event.occurred_at)
            return
        if server_id not in self.lists:
            await self._read(server_id)
        held = self.lists[server_id]
        match event:
            case PlayersEvent() if held.state == "count_only":
                self._set(server_id, replace(held, count=event.data.players))
            case ScoreboardEvent():
                await self._scored(event, held)
            case RosterEvent():
                await self._moved(event, held)

    async def _moved(self, event: RosterEvent, held: PlayerList) -> None:
        server_id, at, names = event.server.id, event.occurred_at, event.data.names
        if self._is_old(server_id, at):
            return
        if names is None and held.state in ("count_only", "hidden"):
            return self._set(server_id, replace(held, count=event.data.players, as_of=at))
        if names is None or held.state not in ("known", "empty"):
            return await self._read_since(server_id, at)
        if event.type == "server.players_left":
            rows = tuple(row for row in held.players if row.name not in names)
        else:
            # The API has one row for a name, so a second one would never leave.
            # The count can be more than the rows.
            on = {row.name for row in held.players}
            rows = held.players + tuple(
                Player(name=name, joined_at=at, score=None, ping_ms=None, team=None, bot=None)
                for name in names
                if name not in on
            )
        self._set(server_id, _with(held, rows, event.data.players, at))

    async def _scored(self, event: ScoreboardEvent, held: PlayerList) -> None:
        """A scoreboard is the whole list. Without rows it was too long to send."""
        server_id, at = event.server.id, event.occurred_at
        if not self._scores or self._is_old(server_id, at):
            return
        if event.data.rows is not None:
            self._read_from[server_id] = at
            return self._set(server_id, _with(held, event.data.rows, event.data.players, at))
        last = self._long_read_at.get(server_id)
        if last is not None and time.monotonic() - last < timing.long_list:
            return
        self._long_read_at[server_id] = time.monotonic()
        await self._read_since(server_id, at)

    async def _read_since(self, server_id: str, at: datetime) -> None:
        """The list from the check an event is about. The one we read can be a moment behind it."""
        wait = timing.early
        while True:
            try:
                new = await self._fetch(server_id)
            except EnumError as err:
                self._set(server_id, UNKNOWN)  # the next event reads it again
                return await self._failed(err)
            if _covers(new, at):
                return self._take(server_id, new)
            if wait > timing.early * 4:
                return self._set(server_id, UNKNOWN)
            await asyncio.sleep(wait)
            wait *= 2

    async def _read(self, server_id: str) -> None:
        if err := await self._try(server_id):
            await self._failed(err)

    async def _try(self, server_id: str) -> EnumError | None:
        try:
            self._take(server_id, await self._fetch(server_id))
        except EnumError as err:
            if server_id not in self.lists:
                self._set(server_id, UNKNOWN)
            return err
        return None

    def _take(self, server_id: str, new: PlayerList) -> None:
        """Keeps a list we read, unless events have taken ours further already."""
        held = self.lists.get(server_id)
        if new.as_of and held and held.as_of and _second(new.as_of) < _second(held.as_of):
            return
        if not self._scores:
            # Joins and leaves keep the names right and say nothing about the
            # rest, so without scoreboards the rest would be old.
            new = replace(
                new,
                players=tuple(
                    replace(row, score=None, ping_ms=None, team=None, bot=None)
                    for row in new.players
                    if not row.bot
                ),
            )
        self._set(server_id, new)
        self._read_from[server_id] = new.as_of

    def _is_old(self, server_id: str, at: datetime) -> bool:
        since = self._read_from.get(server_id)
        return since is not None and _second(at) <= _second(since)

    def _set(self, server_id: str, new: PlayerList) -> None:
        self.lists = {**self.lists, server_id: new}

    def _forget(self, server_id: str) -> None:
        self.lists = {key: held for key, held in self.lists.items() if key != server_id}
        self._read_from.pop(server_id, None)
        self._long_read_at.pop(server_id, None)


def _second(at: datetime) -> datetime:
    """The API gives the time of a list in whole seconds, and that of an event more exactly."""
    return at.replace(microsecond=0)


def _covers(who: PlayerList, at: datetime) -> bool:
    """Whether a list says who is on, and is from that moment or later."""
    if who.state in ("offline", "unknown"):
        return False
    return who.as_of is None or _second(who.as_of) >= _second(at)


def _with(held: PlayerList, rows: tuple[Player, ...], count: int, at: datetime) -> PlayerList:
    return replace(
        held, state="known" if count else "empty", count=count, players=rows if count else (), as_of=at
    )


def _blank(state: str, server: Server) -> PlayerList:
    return PlayerList(
        state=state,
        count=0 if state == "empty" else None,
        max=server.players.max if server.players else None,
        players=(),
        as_of=server.last_checked_at,
    )
