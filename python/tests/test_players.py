import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Any

import pytest
from fake import Api, Say, Socket, at, event, page, running, server, subscribed, until

from enum_gg._timing import timing


def row(name: str, **over: Any) -> Say:
    return {"name": name, "joinedAt": None, "score": None, "pingMs": None, "team": None, "bot": None, **over}


def who(names: list[str], s: int, **over: Any) -> Say:
    rows = [row(name) for name in names]
    return {"state": "known", "count": len(names), "max": 10, "players": rows, "asOf": at(s), **over}


class World:
    """An API with one server, whose events you send."""

    def __init__(self, api: Api, servers: list[Say], lists: dict[str, Say], scores: bool) -> None:
        self.api, self.servers, self.lists = api, servers, lists
        self.stream = api.client.stream(track=True, players=True, scores=scores)
        self.sockets: list[Socket] = []
        self.reads: list[str] = []
        self.sent = self.seen = 0

        @self.stream.on("event")
        def count(_: object) -> None:
            self.seen += 1

    def body(self, path: str) -> Say:
        parts = path.split("?")[0].split("/")
        if parts[-1] == "players":
            self.reads.append(parts[-2])
            return self.lists[parts[-2]]
        return page(*self.servers) if "?" in path else self.servers[0]

    async def say(self, s: float, kind: str, data: Say) -> None:
        self.sent += 1
        await self.sockets[-1].send(event(self.sent, kind, data, s))

    async def joined(self, s: float, names: list[str] | None, players: int, count: int = 1) -> None:
        data = {"names": names, "count": len(names) if names else count, "players": players}
        await self.say(s, "server.players_joined", data)

    async def left(self, s: float, names: list[str] | None, players: int, count: int = 1) -> None:
        data = {"names": names, "count": len(names) if names else count, "players": players}
        await self.say(s, "server.players_left", data)

    async def scored(self, s: float, rows: list[Say] | None, players: int) -> None:
        await self.say(s, "server.scoreboard_changed", {"rows": rows, "players": players})

    async def settle(self) -> None:
        await until(lambda: self.seen == self.sent)

    def now(self) -> tuple[str, int | None, list[str]]:
        held = self.stream.players["s"]
        return held.state, held.count, [player.name for player in held.players]

    def scores(self) -> list[tuple[str, int | None]]:
        return [(player.name, player.score) for player in self.stream.players["s"].players]


@asynccontextmanager
async def world(servers: list[Say], lists: dict[str, Say], scores: bool = False) -> AsyncIterator[World]:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        w.sockets.append(ws)
        await ws.send(subscribed(m))

    async with running(talk) as api:
        w = World(api, servers, lists, scores)
        api.body = w.body
        await w.stream.connect()
        yield w


async def test_players_are_read_once_and_then_changed_by_events() -> None:
    empty = server(id="empty", players={"current": 0, "max": 10})
    off = server(id="off", status="offline", players=None)
    async with world([server(), empty, off], {"s": who(["ann", "bob"], 10)}) as w:
        assert w.now() == ("known", 2, ["ann", "bob"]), "filled before connect() returns"
        assert (w.stream.players["empty"].state, w.stream.players["empty"].count) == ("empty", 0)
        assert (w.stream.players["off"].state, w.stream.players["off"].count) == ("offline", None)
        assert w.reads == ["s"], "nothing to ask about the others"
        assert {"server.players_joined", "server.offline"} <= set(w.api.asked[0]["events"])
        assert "server.scoreboard_changed" not in w.api.asked[0]["events"]

        await w.joined(10, ["bob"], 2)  # in the list already
        await w.joined(20, ["cid"], 3)
        # One check, two events.
        await w.left(30, ["ann"], 3)
        await w.joined(30, ["dan"], 3)
        await w.settle()
        assert w.now() == ("known", 3, ["bob", "cid", "dan"])
        assert (when := w.stream.players["s"].players[-1].joined_at) and when.second == 30
        # The API has one row for a name. A second one would never leave.
        await w.joined(35, ["dan"], 4)
        await w.settle()
        assert w.now() == ("known", 4, ["bob", "cid", "dan"]), "the count can be more than the rows"
        await w.left(40, ["dan"], 2)
        await w.settle()
        assert w.now() == ("known", 2, ["bob", "cid"])
        await w.left(50, ["bob", "cid"], 0)
        await w.settle()
        assert w.now() == ("empty", 0, [])
        assert w.reads == ["s"], "no reads for any of that"


async def test_an_event_without_names_makes_it_read_the_list_again() -> None:
    async with world([server()], {"s": who(["ann"], 10)}) as w:
        w.lists["s"] = who([f"p{i}" for i in range(30)], 20)
        await w.left(20, None, 30, count=25)
        await w.joined(20, None, 30, count=30)
        await w.settle()
        assert len(w.now()[2]) == 30
        assert len(w.reads) == 2, "once for both"

        w.lists["s"] = who([], 30, state="hidden", count=31)
        await w.joined(30, None, 31)
        await w.joined(40, None, 32)
        await w.settle()
        assert w.now() == ("hidden", 32, [])
        assert len(w.reads) == 3, "hidden names are not asked for with every event"

        # They may be shown again. Then we hold no list to add to, so we read it.
        w.lists["s"] = who(["ann", "bob"], 50)
        await w.joined(50, ["bob"], 2)
        await w.settle()
        assert w.now() == ("known", 2, ["ann", "bob"])


async def test_a_game_without_names_has_a_count() -> None:
    async with world([server()], {"s": who([], 10, state="count_only", count=2)}) as w:
        await w.say(20, "server.players_changed", {"previousPlayers": 2, "players": 7})
        await w.settle()
        assert w.now() == ("count_only", 7, [])
        assert w.reads == ["s"]


async def test_a_server_that_comes_back_has_its_new_list_and_not_the_old_one() -> None:
    timing.early = 0.01
    async with world([server()], {"s": who(["ann"], 10)}) as w:
        await w.say(20, "server.offline", {"reason": "unreachable"})
        await w.settle()
        assert w.now() == ("offline", None, [])

        w.servers[0] = server(lastCheckedAt=at(60))
        new = asyncio.get_running_loop().call_later(0.02, w.lists.update, {"s": who(["bob"], 60)})
        await w.say(60, "server.online", {})  # the list comes a moment after it
        await w.settle()
        assert w.now() == ("known", 1, ["bob"])
        new.cancel()

        # It never comes: unknown, and not whoever was on before.
        await w.say(70, "server.offline", {"reason": "unreachable"})
        w.servers[0] = server(lastCheckedAt=at(80))
        await w.say(80, "server.online", {})
        await w.settle()
        assert w.now() == ("unknown", None, [])


async def test_scores_are_kept_when_you_ask_for_them() -> None:
    rows = [row("ann", score=3), row("Sarge", bot=True)]
    async with world([server()], {"s": who([], 10, players=rows, count=1)}, scores=True) as w:
        assert "server.scoreboard_changed" in w.api.asked[0]["events"]
        assert w.scores() == [("ann", 3), ("Sarge", None)]

        # Everything of one check, in the order it is sent.
        await w.joined(20, ["bob"], 2)
        await w.scored(20, [row("bob", score=0), row("ann", score=9)], 2)
        await w.scored(15, [row("ann", score=4)], 1)  # older than what we hold
        await w.settle()
        assert w.scores() == [("bob", 0), ("ann", 9)]
        assert w.stream.players["s"].count == 2
        assert w.reads == ["s"], "no reads for any of that"

        # Too long to send: read, but not with every check.
        w.lists["s"] = who([f"p{i}" for i in range(120)], 30)
        await w.scored(30, None, 120)
        await w.scored(40, None, 120)
        await w.settle()
        assert len(w.scores()) == 120
        assert len(w.reads) == 2

        await w.scored(50, [], 0)
        await w.settle()
        assert w.now() == ("empty", 0, [])


async def test_without_scores_a_list_has_names_only_and_never_old_scores() -> None:
    rows = [row("ann", score=3, pingMs=20), row("Sarge", bot=True)]
    async with world([server()], {"s": who([], 10, players=rows, count=1)}) as w:
        assert w.now() == ("known", 1, ["ann"])
        held = w.stream.players["s"].players[0]
        assert (held.score, held.ping_ms, held.bot) == (None, None, None)


async def test_a_list_that_cannot_be_read_is_reported_and_read_with_the_next_event(
    caplog: pytest.LogCaptureFixture,
) -> None:
    async with world([server()], {"s": {"error": "?"}}) as w:
        assert w.now() == ("unknown", None, [])
        assert "could not read" in caplog.text
        errors: list[Exception] = []
        w.stream.on("error")(errors.append)
        w.lists["s"] = who(["ann", "bob"], 20)
        await w.joined(20, ["bob"], 2)
        await w.settle()
        assert w.now() == ("known", 2, ["ann", "bob"])
        assert not errors


async def test_players_are_read_again_after_a_drop() -> None:
    async with world([server()], {"s": who(["ann"], 10)}) as w:
        w.lists["s"] = who(["bob"], 40)  # no event says so
        w.servers[0] = server(lastCheckedAt=at(40))
        await w.sockets[0].drop()
        await until(lambda: len(w.sockets) == 2)
        await until(lambda: w.now()[2] == ["bob"])


async def test_a_list_that_lags_its_event_is_read_until_it_has_it() -> None:
    timing.early = 0.01
    async with world([server()], {"s": who(["ann"], 10)}) as w:
        # The time of a list has no fraction, so this one is from the same check.
        await w.joined(10.9, ["ann"], 1)
        newer = who([f"p{i}" for i in range(30)], 40)
        asyncio.get_running_loop().call_later(0.02, w.lists.update, {"s": newer})
        # One check, two events. The first moves the time of what we hold.
        await w.left(40.5, ["ann"], 30)
        await w.joined(40.5, None, 30, count=30)
        await w.settle()
        assert w.now() == ("known", 30, [f"p{i}" for i in range(30)])
        assert len(w.reads) > 2

        # It never comes: unknown, and the next event reads it again.
        await w.joined(70.5, None, 60, count=30)
        await w.settle()
        assert w.now() == ("unknown", None, [])
        w.lists["s"] = who(["eve"], 100)
        await w.left(100.5, ["bob"], 1)
        await w.settle()
        assert w.now() == ("known", 1, ["eve"])


async def test_old_news_does_not_blank_a_server_that_is_online_now() -> None:
    async with world([server(lastCheckedAt=at(300))], {"s": who(["ann"], 300)}) as w:
        # What a resumed stream sends first: it went down and came back before we looked.
        await w.say(100, "server.offline", {"reason": "unreachable"})
        await w.say(200, "server.online", {})
        await w.settle()
        assert w.now() == ("known", 1, ["ann"])
        assert w.stream.servers["s"].status == "online"
        assert w.reads == ["s"]


async def test_old_news_does_not_bring_back_a_server_that_is_offline_now() -> None:
    async with world([server(status="offline", players=None, lastCheckedAt=at(300))], {}) as w:
        await w.say(200, "server.online", {})
        await w.settle()
        assert w.now() == ("offline", None, [])
        assert w.stream.servers["s"].status == "offline"
        assert w.reads == []


async def test_lists_are_read_again_with_the_servers() -> None:
    """A server can stop or start naming people while nobody moves, and no event says so."""
    timing.heartbeat, timing.read_again = 0.03, 0.05
    async with world([server()], {"s": who(["ann"], 10)}) as w:
        w.lists["s"] = who([], 20, state="hidden", count=1)
        await until(lambda: w.now() == ("hidden", 1, []))
        w.lists["s"] = who(["ann"], 30)
        await until(lambda: w.now() == ("known", 1, ["ann"]))
        # What an event said is newer than what a read says now.
        await w.joined(60, ["bob"], 2)
        await w.settle()
        reads = len(w.reads)
        await until(lambda: len(w.reads) > reads + 2)
        assert w.now() == ("known", 2, ["ann", "bob"])
