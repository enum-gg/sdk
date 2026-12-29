import asyncio
import json
import logging
import os
import random
import time
from pathlib import Path
from typing import Any

import pytest
from fake import Api, Say, Socket, at, event, id_of, page, running, server, subscribed, until

from enum_gg import (
    ChangeEvent,
    EnumClient,
    EnumError,
    Event,
    FileCursor,
    OnlineEvent,
    Server,
    UnknownEvent,
)
from enum_gg._timing import Timing, timing


async def test_resumes_from_the_last_finished_event_across_a_drop_and_a_restart(tmp_path: Path) -> None:
    async def talk(ws: Socket, m: Say, connection: int) -> None:
        await ws.send(subscribed(m))
        if connection == 1:
            await ws.send(event(1), event(2))
            await ws.close(1001)
        elif connection == 2:
            await ws.send(event(3))

    path = tmp_path / "cursor.txt"
    async with running(talk) as api:
        got: list[str | None] = []
        stream = api.client.stream(cursor=FileCursor(path))

        @stream.on("server.map_changed")
        async def changed(e: ChangeEvent) -> None:
            await asyncio.sleep(0.03)  # slower than the drop: the reconnect must wait for it
            got.append(e.data.current)

        await stream.connect()
        await until(lambda: len(got) == 3)
        await stream.close()
        assert got == ["m1", "m2", "m3"]
        assert path.read_text() == id_of(3)
        assert api.keys[0] == "Bearer enum_test"

        await api.client.stream(cursor=FileCursor(path)).connect()
        assert [m["after"] for m in api.asked] == [None, id_of(2), id_of(3)]
        assert os.listdir(tmp_path) == ["cursor.txt"]


async def test_a_link_that_is_cut_is_made_again() -> None:
    async def talk(ws: Socket, m: Say, connection: int) -> None:
        await ws.send(subscribed(m), event(connection))
        if connection == 1:
            await until(lambda: got)
            await ws.drop()

    async with running(talk) as api:
        got: list[str] = []
        said: list[str] = []
        stream = api.client.stream()
        stream.on("event")(lambda e: got.append(e.id))
        stream.on("connected")(lambda: said.append("connected"))
        stream.on("disconnected")(lambda: said.append("disconnected"))
        await stream.connect()
        await until(lambda: len(got) == 2)
        assert said == ["connected", "disconnected", "connected"]
        assert api.asked[1]["after"] == id_of(1)


async def test_an_event_that_is_sent_twice_is_handled_once() -> None:
    async def talk(ws: Socket, m: Say, connection: int) -> None:
        await ws.send(subscribed(m), event(1), event(2), event(1), event(2), event(3))

    async with running(talk) as api:
        got: list[str] = []
        stream = api.client.stream()
        stream.on("event")(lambda e: got.append(e.id))
        await stream.connect()
        await until(lambda: stream.cursor == id_of(3))
        assert got == [id_of(1), id_of(2), id_of(3)]


async def test_what_is_new_to_us_does_not_stop_it() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        new = event(1, "server.exploded", {"how": "loudly"})
        nowhere = event(2, "project.renamed", {})
        del nowhere["event"]["server"], nowhere["event"]["data"]
        more = event(3)
        more["event"]["brandNew"] = more["event"]["data"]["brandNew"] = 1
        odd = event(4, "server.offline", {"reason": "abducted"}, s=20)
        await ws.send({"type": "greeting"}, subscribed(m), {"type": "weather"}, new, nowhere, more, odd)

    async with running(talk) as api:
        api.body = lambda _: page(server())
        got: list[Event] = []
        exploded: list[Any] = []
        stream = api.client.stream(track=True)
        stream.on("event")(got.append)
        stream.on("server.exploded")(exploded.append)
        stream.on("error")(lambda err: pytest.fail(str(err)))
        await stream.connect()
        await until(lambda: len(got) == 4)
        assert isinstance(got[0], UnknownEvent)
        assert (got[0].type, got[0].data, got[0].server.id) == ("server.exploded", {"how": "loudly"}, "s")
        assert exploded == [got[0]]
        assert (got[1].server.id, got[1].data) == ("", None)
        assert isinstance(got[2], ChangeEvent) and got[2].data.current == "m3"
        assert stream.servers["s"].status == "offline"
        assert api.calls == ["GET /v1/servers?limit=200"], "no reads for any of that"


async def test_an_event_we_cannot_read_is_reported_and_skipped() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m), event(1, "server.players_changed", {}), event(2))

    async with running(talk) as api:
        errors: list[Exception] = []
        stream = api.client.stream()
        stream.on("error")(errors.append)
        await stream.connect()
        await until(lambda: stream.cursor == id_of(2))
        assert len(errors) == 1 and id_of(1) in str(errors[0])


async def test_a_handler_that_raises_is_reported_and_does_not_stop_the_next_event() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m), event(1), event(2), event(3))

    async with running(talk) as api:
        errors: list[Exception] = []
        got: list[str] = []
        stream = api.client.stream()
        stream.on("error")(errors.append)

        @stream.on("event")
        async def handle(e: Event) -> None:
            if e.id == id_of(1):
                raise ValueError("boom")
            if e.id == id_of(2):
                # Something of theirs was cancelled. We were not.
                theirs = asyncio.create_task(asyncio.sleep(9))
                theirs.cancel()
                await theirs
            got.append(e.id)

        await stream.connect()
        await until(lambda: stream.cursor == id_of(3))
        assert got == [id_of(3)]
        assert str(errors[0]) == "boom"
        assert isinstance(errors[1], asyncio.CancelledError)


async def test_errors_nobody_handles_are_logged(caplog: pytest.LogCaptureFixture) -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m), event(1))

    async with running(talk) as api:
        stream = api.client.stream()

        @stream.on("event")
        def broken(e: Event) -> None:
            raise ValueError("boom")

        await stream.connect()
        await until(lambda: stream.cursor == id_of(1))
        assert [(r.name, r.levelno, r.getMessage()) for r in caplog.records if r.name == "enum_gg"] == [
            ("enum_gg", logging.ERROR, "boom")
        ]
        assert "broken" in caplog.text, "with where it was"


async def test_hands_over_every_server_when_the_cursor_is_too_old() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send({"type": "resync_required", "cursor": id_of(9)})

    async with running(talk) as api:
        api.body = lambda _: page(server(), server(id="other"))
        now: list[Server] = []
        stream = api.client.stream()
        stream.on("resync")(now.extend)
        await stream.connect()
        await until(lambda: stream.cursor == id_of(9))
        assert [one.id for one in now] == ["s", "other"]

        only = api.client.stream(servers=["other"])
        only.on("resync")(lambda servers: now.append(servers[0]))
        await only.connect()
        await until(lambda: only.cursor == id_of(9))
        assert [one.id for one in now[2:]] == ["other"]


async def test_a_cursor_can_turn_out_too_old_halfway_through_catching_up() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m), event(1), {"type": "resync_required", "cursor": id_of(9)}, event(10))

    async with running(talk) as api:
        api.body = lambda _: page(server())
        said: list[str | None] = []
        stream = api.client.stream()
        stream.on("event")(lambda e: said.append(e.id))
        stream.on("resync")(lambda servers: said.extend([servers[0].id, stream.cursor]))
        await stream.connect()
        await until(lambda: stream.cursor == id_of(10))
        assert said == [id_of(1), "s", id_of(1), id_of(10)]
        assert len(api.keys) == 1


async def test_keeps_its_place_until_the_servers_were_read_after_a_gap() -> None:
    async def talk(ws: Socket, m: Say, connection: int) -> None:
        if connection > 1:
            api.reads = 200
        await ws.send({"type": "resync_required", "cursor": id_of(9)})

    class Memory:
        cursor = id_of(3)

        async def load(self) -> str | None:
            return self.cursor

        async def save(self, cursor: str, /) -> None:
            self.cursor = cursor

    async with running(talk) as api:
        api.reads = 503
        api.body = lambda _: page(server())
        memory = Memory()
        errors: list[Exception] = []
        got: list[tuple[str, str]] = []
        stream = api.client.stream(cursor=memory)
        stream.on("error")(errors.append)
        stream.on("resync")(lambda servers: got.append((servers[0].id, memory.cursor)))
        await stream.connect()
        await until(lambda: got)
        assert got == [("s", id_of(3))]
        assert [m["after"] for m in api.asked] == [id_of(3), id_of(3)]
        assert isinstance(errors[0], EnumError) and errors[0].status == 503
        await until(lambda: memory.cursor == id_of(9))


async def test_a_key_that_may_not_read_servers_does_not_reconnect_for_ever_after_a_gap() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send({"type": "resync_required", "cursor": id_of(9)})

    async with running(talk) as api:
        api.reads = 403
        api.body = lambda _: {"error": "missing_scope", "message": "no"}
        errors: list[Exception] = []
        stream = api.client.stream()
        stream.on("error")(errors.append)
        stream.on("resync")(lambda _: pytest.fail("there was nothing to give"))
        await stream.connect()
        await until(lambda: stream.cursor == id_of(9))
        assert isinstance(errors[0], EnumError) and errors[0].code == "missing_scope"
        assert len(api.keys) == 1


async def test_notices_a_connection_that_died_in_silence() -> None:
    timing.heartbeat = timing.silence = 0.06
    answers = 0

    async def talk(ws: Socket, m: Say, connection: int) -> None:
        nonlocal answers
        answers += 1
        if answers == 1 or connection > 1:
            await ws.send(subscribed(m))

    async with running(talk) as api:
        await api.client.stream().connect()
        await until(lambda: len(api.keys) == 2)
        # One that answers stays, and the answer moves the cursor along.
        beats = len(api.asked)
        await until(lambda: len(api.asked) > beats + 5)
        assert len(api.keys) == 2
        assert api.asked[-1]["after"] is None


async def test_a_refused_key_is_an_error_and_not_an_endless_retry() -> None:
    async with running() as api:
        api.status = 401
        api.body = lambda _: {"error": "invalid_key", "message": "No such key."}
        for start in ("connect", "run"):
            with pytest.raises(EnumError, match="No such key") as err:
                await getattr(api.client.stream(), start)()
            assert err.value.code == "invalid_key"
        assert len(api.keys) == 2


async def test_a_revoked_key_ends_the_stream_with_an_error() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m))
        await ws.close(4001)

    async with running(talk) as api:
        errors: list[Exception] = []
        stream = api.client.stream()
        stream.on("error")(errors.append)
        with pytest.raises(EnumError) as err:
            await stream.run()
        assert (err.value.status, err.value.code) == (401, "invalid_key")
        assert errors == [err.value], "told to a bot that only used connect()"
        assert len(api.keys) == 1


async def test_options_the_api_refuses_fail_connect_with_the_reason() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send({"type": "error", "error": "unknown_server", "message": "No such server: x"})

    async with running(talk) as api:
        with pytest.raises(EnumError, match="No such server: x") as err:
            await api.client.stream(servers=["x"]).connect()
        assert err.value.code == "unknown_server"
        assert len(api.keys) == 1


async def test_options_refused_after_a_drop_are_reported_and_tried_again() -> None:
    async def talk(ws: Socket, m: Say, connection: int) -> None:
        if connection == 2:
            return await ws.send({"type": "error", "error": "unknown_server", "message": "No such server: x"})
        await ws.send(subscribed(m))
        if connection == 1:
            await ws.close(1001)

    async with running(talk) as api:
        errors: list[Exception] = []
        stream = api.client.stream(servers=["x"])
        stream.on("error")(errors.append)
        await stream.connect()
        await until(lambda: len(api.keys) == 3)
        assert isinstance(errors[0], EnumError) and errors[0].code == "unknown_server"


async def test_says_why_it_cannot_connect_and_keeps_trying() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m))

    async with running(talk) as api:
        api.status, api.retry_after = 429, 1
        api.body = lambda _: {"error": "rate_limited", "message": "You have 50 open connections."}
        errors: list[Exception] = []
        stream = api.client.stream()

        @stream.on("error")
        def failed(err: Exception) -> None:
            errors.append(err)
            api.status = 200

        await stream.connect()
        assert "50 open connections" in str(errors[0])
        assert len(api.keys) == 2


async def test_waits_longer_when_the_api_says_it_is_busy(monkeypatch: pytest.MonkeyPatch) -> None:
    usual = Timing()
    assert (usual.try_later, usual.try_later_spread) == (10, 5), "10 seconds plus a random few"
    timing.try_later, timing.try_later_spread = 0.3, 0.8
    monkeypatch.setattr(random, "random", lambda: 0.5)
    came: list[float] = []

    async def talk(ws: Socket, m: Say, _: int) -> None:
        came.append(time.monotonic())
        await ws.send(subscribed(m))
        if len(came) == 1:
            await ws.close(1013)

    async with running(talk) as api:
        await api.client.stream().connect()
        await until(lambda: len(came) == 2)
        assert came[1] - came[0] >= 0.7


async def test_a_slow_handler_is_reported_once_and_nothing_is_lost() -> None:
    timing.slow_handler, timing.max_waiting = 0.03, 5

    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m))
        done = int((m["after"] or id_of(0)).removeprefix("evt_"))
        await ws.send(*(event(n) for n in range(done + 1, 13)))

    async with running(talk) as api:
        got: list[str] = []
        errors: list[str] = []
        stream = api.client.stream()
        stream.on("error")(lambda err: errors.append(str(err)))

        @stream.on("event")
        async def slow(e: Event) -> None:
            if len(got) < 2:
                await asyncio.sleep(0.08)
            got.append(e.id)

        await stream.connect()
        await until(lambda: len(got) == 12)
        assert got == [id_of(n) for n in range(1, 13)]
        assert len(api.keys) > 1
        assert len([m for m in errors if "has been running" in m]) == 1
        assert len([m for m in errors if "slower than" in m]) == 1


async def test_warns_about_an_event_name_that_does_not_exist(caplog: pytest.LogCaptureFixture) -> None:
    stream = EnumClient("k").stream()
    stream.on("server.offline")(print)
    assert not caplog.records
    stream.on("server.ofline")(print)
    assert "server.ofline" in caplog.text


async def test_names_are_asked_for_only_when_somebody_wants_them() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m))

    async with running(talk) as api:
        await api.client.stream().connect()
        left = api.client.stream()
        left.on("server.players_left")(print)
        await left.connect()
        await api.client.stream(events=["server.offline"]).connect()
        board = api.client.stream()
        board.on("server.scoreboard_changed")(print)
        await board.connect()
        asked = [m["events"] for m in api.asked]
        assert asked[0] is None
        assert "server.players_left" in asked[1] and "server.map_changed" in asked[1], (
            "and the rest still come"
        )
        assert asked[2] == ["server.offline"]
        assert "server.scoreboard_changed" in asked[3] and "server.players_left" not in asked[3]


def test_options_that_make_no_sense() -> None:
    client = EnumClient("k")
    with pytest.raises(TypeError, match="lists"):
        client.stream(events="server.offline")
    with pytest.raises(ValueError, match="leave out events"):
        client.stream(track=True, events=["server.offline"])
    with pytest.raises(ValueError, match="track=True"):
        client.stream(players=True)
    with pytest.raises(ValueError, match="players=True"):
        client.stream(track=True, scores=True)
    with pytest.raises(RuntimeError, match="track=True"):
        _ = client.stream().servers
    with pytest.raises(RuntimeError, match="players=True"):
        _ = client.stream(track=True).players


# --- track -------------------------------------------------------------------


async def test_track_keeps_the_servers_up_to_date_from_events_reading_them_once() -> None:
    sockets: list[Socket] = []

    async def talk(ws: Socket, m: Say, _: int) -> None:
        sockets.append(ws)
        # Older than the read below: it must not put the old map back.
        await ws.send(subscribed(m), event(1, data={"previous": None, "current": "old"}, s=5))

    def body(path: str) -> Say:
        if "?" in path:
            return page(server(players={"current": 1, "max": 10}))
        return server(id=path.split("/")[-1], players={"current": 5, "max": 10}, lastCheckedAt=at(30))

    async with running(talk) as api:
        api.body = body
        seen: list[str] = []
        stream = api.client.stream(track=True)
        servers = stream.servers
        stream.on("event")(lambda e: seen.append(e.id))
        await stream.connect()
        assert servers["s"].map == "now", "filled before connect() returns"
        await until(lambda: len(seen) == 1)
        assert servers["s"].map == "now"

        ws = sockets[0]
        await ws.send(
            event(2, "server.players_changed", {"previousPlayers": 1, "players": 4}, s=11),
            event(3, data={"previous": "now", "current": "next"}, s=12),
        )
        await until(lambda: len(seen) == 3)
        players = servers["s"].players
        assert players and (players.current, players.max) == (4, 10)
        assert servers["s"].map == "next"
        await ws.send(event(4, "server.players_changed", {"previousPlayers": 4, "players": 0}, s=13))
        await until(lambda: len(seen) == 4)
        assert (players := servers["s"].players) and players.current == 0, "0 is not None"
        await ws.send(
            event(5, "server.first_player", {"players": 1, "emptySince": at(1)}, s=13),
            event(6, "server.offline", {"reason": "sleeping"}, s=14),
        )
        await until(lambda: len(seen) == 6)
        asleep = servers["s"]
        assert asleep.status == "sleeping" and asleep.players is None
        assert len(api.calls) == 1, "no reads for any of that"

        # Back online, and a server added since: the event does not say the rest.
        await ws.send(event(7, "server.online", {}, s=20), event(8, s=21, on="new"))
        await until(lambda: len(seen) == 8)
        assert (players := servers["s"].players) and players.current == 5
        assert set(servers) == {"s", "new"}
        assert api.calls[1:] == ["GET /v1/servers/s", "GET /v1/servers/new"]


async def test_track_fails_connect_when_the_key_may_not_read_servers() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m), event(1))

    async with running(talk) as api:
        api.reads = 403
        api.body = lambda _: {"error": "missing_scope", "message": "This key may not read servers."}
        stream = api.client.stream(track=True)
        stream.on("event")(lambda _: pytest.fail("handled an event without the servers"))
        with pytest.raises(EnumError) as err:
            await stream.connect()
        assert err.value.code == "missing_scope"


async def test_a_read_that_is_behind_does_not_undo_an_event() -> None:
    timing.heartbeat, timing.read_again = 0.03, 0.05
    sockets: list[Socket] = []

    async def talk(ws: Socket, m: Say, _: int) -> None:
        sockets.append(ws)
        await ws.send(subscribed(m))

    async with running(talk) as api:
        api.body = lambda _: page(server())  # as it was at 10, whatever happens
        reads: list[int] = []
        stream = api.client.stream(track=True)
        stream.on("servers")(lambda servers: reads.append(len(servers)))
        await stream.connect()
        await sockets[0].send(event(1, data={"previous": "now", "current": "next"}, s=11))
        await until(lambda: stream.cursor == id_of(1))
        done = len(reads)
        await until(lambda: len(reads) > done + 2)
        assert stream.servers["s"].map == "next"
        api.body = lambda _: page(server(map="later", lastCheckedAt=at(40)))
        await until(lambda: stream.servers["s"].map == "later")


async def test_track_does_not_keep_a_state_read_too_soon_after_coming_online() -> None:
    timing.early = 0.02

    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m), event(1, "server.online", {}, s=20))

    async with running(talk) as api:
        off = server(status="offline", players=None)
        on = server(players={"current": 0, "max": 10}, lastCheckedAt=at(20))
        api.body = lambda path: page(off) if "?" in path else on if len(api.calls) > 2 else off
        seen: list[OnlineEvent] = []
        stream = api.client.stream(track=True)
        stream.on("server.online")(seen.append)
        await stream.connect()
        await until(lambda: seen)
        assert stream.servers["s"].status == "online"
        assert (players := stream.servers["s"].players) and players.current == 0
        assert len(api.calls) == 3


async def test_track_notices_servers_that_were_added_or_removed_and_survives_a_failed_read() -> None:
    timing.heartbeat, timing.read_again = 0.03, 0.05
    ids = ["s"]
    sockets: list[Socket] = []

    async def talk(ws: Socket, m: Say, _: int) -> None:
        sockets.append(ws)
        await ws.send(subscribed(m))

    async with running(talk) as api:
        api.body = lambda path: (
            page(*(server(id=one, status="offline", players=None) for one in ids))
            if "?" in path
            else "not json"
        )
        sizes: list[int] = []
        errors: list[Exception] = []
        stream = api.client.stream(track=True)
        stream.on("servers")(lambda servers: sizes.append(len(servers)))
        stream.on("error")(errors.append)
        await stream.connect()
        await until(lambda: sizes and sizes[0] == 1)
        # Somebody loops over them and waits in the middle.
        loop = iter(stream.servers.items())
        next(loop)
        ids.append("new")
        await until(lambda: sizes[-1] == 2)
        assert list(loop) == []
        ids.remove("new")
        await until(lambda: sizes[-1] == 1)
        timing.read_again = 60
        await sockets[0].send(event(1, "server.online", {}, s=20))
        await until(lambda: errors)
        await until(lambda: stream.cursor == id_of(1))
        assert stream.servers["s"].status == "online"


# --- stopping ----------------------------------------------------------------


@pytest.mark.parametrize("name", ["server.map_changed", "disconnected", "error"])
async def test_close_works_from_inside_a_handler(name: str) -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m), event(1), event(2))
        if name == "disconnected":
            await ws.close(1001)

    async with running(talk) as api:
        stream = api.client.stream()
        got: list[str] = []

        @stream.on("event")
        def handle(e: Event) -> None:
            got.append(e.id)
            if name == "error":
                raise ValueError("boom")

        async def stop(*_: object) -> None:
            await stream.close()

        stream.on(name)(stop)
        async with asyncio.timeout(2):
            await stream.run()  # returns, and does not raise
            await stream.close()
        assert len(api.keys) == 1
        if name != "disconnected":
            assert got == [id_of(1)], "nothing after the event that stopped it"
            assert stream.cursor == id_of(1), "which is finished"


async def test_close_waits_for_the_handler_and_cancelling_does_not(tmp_path: Path) -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m), event(1), event(2))

    for how in ("close", "cancel"):
        async with running(talk) as api:
            started, finished = asyncio.Event(), False
            stream = api.client.stream(cursor=FileCursor(tmp_path / how))

            @stream.on("event")
            async def slow(e: Event, started: asyncio.Event = started) -> None:
                nonlocal finished
                started.set()
                await asyncio.sleep(0.1)
                finished = True

            run = asyncio.create_task(stream.run())
            await started.wait()
            if how == "close":
                await stream.close()
                await run
                assert finished and (tmp_path / how).read_text() == id_of(1)
            else:
                run.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await run
                # It comes again next time.
                assert not finished and (tmp_path / how).read_text() == id_of(0)


async def test_stopping_does_not_wait_for_an_api_that_never_answers() -> None:
    async with running() as api:
        api.mute = True
        timing.connect = 0.05  # so the check for why it failed is what is waiting
        for pause in (0, 0.01, 0.15):
            stream = api.client.stream()
            connecting = asyncio.create_task(stream.connect())
            await asyncio.sleep(pause)
            async with asyncio.timeout(1):
                await stream.close()
                with pytest.raises(RuntimeError, match="closed before"):
                    await connecting
            stream = api.client.stream()
            with pytest.raises(TimeoutError):
                async with asyncio.timeout(pause):
                    await stream.connect()
            running_still = stream._task
            assert running_still is None or running_still.done()


async def test_a_stream_is_used_once() -> None:
    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m))

    async with running(talk) as api:
        stream = api.client.stream()
        await stream.connect()
        with pytest.raises(RuntimeError, match="already started"):
            await stream.connect()
        closed = api.client.stream()
        await closed.close()
        with pytest.raises(RuntimeError, match="closed before"):
            await closed.connect()
        await closed.run()  # nothing to do


async def test_shares_the_event_loop() -> None:
    """Thousands of events at once, and a handler that never waits: the rest of a bot must go on."""
    events = 5000

    async def talk(ws: Socket, m: Say, _: int) -> None:
        await ws.send(subscribed(m))
        for n in range(1, events + 1):
            await ws.send(event(n))

    gaps: list[float] = []

    async def other_task() -> None:
        while True:
            before = time.monotonic()
            await asyncio.sleep(0)
            gaps.append(time.monotonic() - before)

    async with running(talk) as api:
        stream = api.client.stream()
        turns: list[int] = []
        stream.on("event")(lambda _: turns.append(len(gaps)))
        other = asyncio.create_task(other_task())
        await stream.connect()
        await until(lambda: stream.cursor == id_of(events), within=30)
        other.cancel()
        assert len(set(turns)) > events * 0.9, "it had a turn between nearly all events"


def test_json_of_the_subscribe_message_is_what_the_contract_shows(examples: Path) -> None:
    want = json.loads((examples / "Subscribe.json").read_text())
    api_asked: list[Say] = []

    async def talk(ws: Socket, m: Say, _: int) -> None:
        api_asked.append(m)
        await ws.send(subscribed(m))

    async def main() -> None:
        api: Api
        async with running(talk) as api:
            await api.client.stream(servers=want["servers"], events=want["events"]).connect()

    asyncio.run(main())
    assert api_asked == [{**want, "after": None}]
