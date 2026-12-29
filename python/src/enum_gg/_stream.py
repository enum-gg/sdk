from __future__ import annotations

import asyncio
import inspect
import json
import logging
import math
import random
import time
from collections.abc import (
    Callable,
    Coroutine,
    ItemsView,
    Iterator,
    KeysView,
    Mapping,
    Sequence,
    ValuesView,
)
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import dataclass, replace
from typing import TYPE_CHECKING, Any, Literal, Protocol, TypeVar, overload

import aiohttp

from ._cursor import CursorStore
from ._error import EnumError, without_key
from ._models import (
    JSON,
    ChangeEvent,
    Event,
    FirstPlayerEvent,
    OfflineEvent,
    OnlineEvent,
    PlayerList,
    PlayersEvent,
    RosterEvent,
    ScoreboardEvent,
    Server,
    UnknownEvent,
    to_event,
)
from ._rosters import Rosters
from ._timing import timing

if TYPE_CHECKING:
    from ._client import EnumClient

log = logging.getLogger("enum_gg")

KEY_REVOKED = 4001
TRY_LATER = 1013

# Sent only to a stream that names them.
BY_NAME = ("server.players_joined", "server.players_left", "server.scoreboard_changed")
UNNAMED = (
    "server.online",
    "server.offline",
    "server.map_changed",
    "server.mode_changed",
    "server.version_changed",
    "server.renamed",
    "server.first_player",
    "server.players_changed",
)
NAMES = {"event", "connected", "servers", "disconnected", "resync", "error", *UNNAMED, *BY_NAME}

# How many handled events to know again, should one be sent twice.
REMEMBERED = 1000

T = TypeVar("T")
V = TypeVar("V")
A = TypeVar("A")

# The stream whose handler is running, so that close() in one does not wait for itself.
_inside: ContextVar[EventStream | None] = ContextVar("enum_gg_inside", default=None)


class _On(Protocol[A]):
    """What ``on()`` returns: it takes a handler, with or without ``async``, and gives it back."""

    def __call__(self, handler: Callable[[A], T], /) -> Callable[[A], T]: ...


class _OnNothing(Protocol):
    def __call__(self, handler: Callable[[], T], /) -> Callable[[], T]: ...


class _OnNew(Protocol):
    def __call__(self, handler: Callable[..., T], /) -> Callable[..., T]: ...


class _Closed(Exception):
    """close() was called while a handler ran, and it has finished."""


class _GiveUp(Exception):
    """This connection is of no use. The cursor stays, so the next one gets it all again."""

    def __init__(self, reason: EnumError) -> None:
        self.reason = reason


@dataclass
class _End:
    """How a connection ended."""

    code: int = 0
    cause: BaseException | None = None
    live: bool = False
    # Why it was of no use: we were not subscribed, or could not read the servers.
    refused: EnumError | None = None


class _Current(Mapping[str, V]):
    """What we hold now, for reading. The dict behind it is replaced and never changed, so a loop
    over it may await while events arrive."""

    def __init__(self, now: Callable[[], dict[str, V]]) -> None:
        self._now = now

    def __getitem__(self, key: str) -> V:
        return self._now()[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._now())

    def __len__(self) -> int:
        return len(self._now())

    def keys(self) -> KeysView[str]:
        return self._now().keys()

    def values(self) -> ValuesView[V]:
        return self._now().values()

    def items(self) -> ItemsView[str, V]:
        return self._now().items()

    def __repr__(self) -> str:
        return repr(self._now())


class EventStream:
    """One live connection that looks after itself. Make it with ``client.stream()``.

    Handlers run one at a time and in order, and the cursor moves only when they
    have finished: a crash repeats the last event rather than losing it.
    """

    def __init__(
        self,
        client: EnumClient,
        *,
        servers: Sequence[str] | None,
        events: Sequence[str] | None,
        cursor: CursorStore | None,
        track: bool,
        players: bool,
        scores: bool,
    ) -> None:
        if isinstance(servers, str) or isinstance(events, str):
            raise TypeError("servers and events are lists, not one string.")
        if track and events is not None:
            raise ValueError("track needs every kind of event, so leave out events.")
        if players and not track:
            raise ValueError("players needs track=True.")
        if scores and not players:
            raise ValueError("scores needs players=True.")
        self._client = client
        self._only = None if servers is None else list(servers)
        self._events = None if events is None else list(events)
        self._store = cursor
        self._track = track
        self._scores = scores
        self._rosters = Rosters(client.get_players, self._failed, scores) if players else None
        self._held: dict[str, Server] = {}
        self._servers = _Current(lambda: self._held)
        self._players = _Current(lambda: self._rosters.lists if self._rosters else {})
        self._read_at = -math.inf
        self._cursor: str | None = None
        self._handled: dict[str, None] = {}
        self._handlers: dict[str, list[Callable[..., object]]] = {}
        self._task: asyncio.Task[None] | None = None
        self._live: asyncio.Future[None] | None = None
        self._closing = False
        self._busy = 0
        self._warned: set[str] = set()
        self._asides: set[asyncio.Task[None]] = set()

    @property
    def servers(self) -> Mapping[str, Server]:
        """Your servers as they are now, by id. Needs ``track=True``.

        It is filled before ``connect()`` returns, and changed before your handlers
        run.
        """
        if not self._track:
            raise RuntimeError("Pass track=True to stream() to use stream.servers.")
        return self._servers

    @property
    def players(self) -> Mapping[str, PlayerList]:
        """Who is on each server now, by server id. Needs ``track=True`` and ``players=True``.

        Like ``servers``, it is changed before your handlers run.
        """
        if self._rosters is None:
            raise RuntimeError("Pass track=True and players=True to stream() to use stream.players.")
        return self._players

    @property
    def cursor(self) -> str | None:
        """The last event this stream finished."""
        return self._cursor

    @overload
    def on(self, name: Literal["server.online"]) -> _On[OnlineEvent]: ...
    @overload
    def on(self, name: Literal["server.offline"]) -> _On[OfflineEvent]: ...
    @overload
    def on(
        self,
        name: Literal[
            "server.map_changed", "server.mode_changed", "server.version_changed", "server.renamed"
        ],
    ) -> _On[ChangeEvent]: ...
    @overload
    def on(self, name: Literal["server.first_player"]) -> _On[FirstPlayerEvent]: ...
    @overload
    def on(self, name: Literal["server.players_changed"]) -> _On[PlayersEvent]: ...
    @overload
    def on(self, name: Literal["server.players_joined", "server.players_left"]) -> _On[RosterEvent]: ...
    @overload
    def on(self, name: Literal["server.scoreboard_changed"]) -> _On[ScoreboardEvent]: ...
    @overload
    def on(self, name: Literal["event"]) -> _On[Event]: ...
    @overload
    def on(self, name: Literal["connected", "disconnected"]) -> _OnNothing: ...
    @overload
    def on(self, name: Literal["servers"]) -> _On[Mapping[str, Server]]: ...
    @overload
    def on(self, name: Literal["resync"]) -> _On[list[Server]]: ...
    @overload
    def on(self, name: Literal["error"]) -> _On[Exception]: ...
    @overload
    def on(self, name: str) -> _OnNew: ...
    def on(self, name: str) -> Any:
        """Adds a handler, as a decorator: ``@stream.on("server.offline")``.

        A handler may be ``async`` or not. Beside the kinds of event there are:

        - ``event``: every event, whatever its kind.
        - ``connected``: connected, or connected again. Missed events follow.
        - ``disconnected``: the connection dropped. It comes back on its own.
        - ``servers``: ``stream.servers`` was read again: on connecting, and every 10
          minutes to notice servers you added or removed. Needs ``track=True``.
        - ``resync``: your bot was away longer than the 7 days of events we keep.
          Gets a list of every server as it is now, so you can correct what you show.
        - ``error``: a handler raised or is too slow, or a connection failed and is
          being tried again. Logged to "enum_gg" if you do not handle it.
        """
        if name not in NAMES:
            # Not an error: a newer API can send kinds this version has not heard of.
            log.warning('There is no event called "%s" in this version. Check the spelling.', name)

        def add(handler: Callable[..., object]) -> Callable[..., object]:
            self._handlers.setdefault(name, []).append(handler)
            return handler

        return add

    async def run(self) -> None:
        """Connects and stays until ``close()``. What most programs want.

        Raises if the key or the options are refused, also when that happens later.
        Cancelling it stops the stream at once: an event whose handler was cut off
        comes again next time.
        """
        if self._task is None and not await self._start():
            return
        assert self._task is not None
        try:
            await asyncio.wait({self._task})
        except asyncio.CancelledError:
            await self._abort()
            raise
        self._task.result()

    async def connect(self) -> None:
        """Returns once events are flowing, and they go on in the background.

        For a program that has something else to run, such as a Discord bot. Raises
        if the key or the options are refused, or if you close it first. A connection
        that fails is reported to ``error`` and tried again, until ``close()``.
        """
        if not await self._start():
            raise RuntimeError("The stream was closed before it connected.")

    async def close(self) -> None:
        """Stops, after the event being handled is finished.

        Called from a handler, it returns at once: that handler is what it would
        wait for.
        """
        self._closing = True
        if self._task is None:
            return
        if not self._busy:
            self._task.cancel()
        if _inside.get() is not self:
            await asyncio.wait({self._task})

    async def _abort(self) -> None:
        """Stops now, in the middle of a handler if need be."""
        self._closing = True
        if self._task is not None:
            self._task.cancel()
            await asyncio.wait({self._task})

    async def _start(self) -> bool:
        """Whether it got as far as events, or was closed before."""
        if self._task is not None:
            raise RuntimeError("This stream was already started.")
        if self._closing:
            return False
        self._live = asyncio.get_running_loop().create_future()
        self._task = asyncio.create_task(self._main(self._live), name="enum_gg stream")
        self._client._streams.add(self)  # so that it lives as long as it runs
        self._task.add_done_callback(self._ended)
        try:
            await asyncio.wait({self._task, self._live}, return_when=asyncio.FIRST_COMPLETED)
        except asyncio.CancelledError:
            await self._abort()
            raise
        if self._live.done():
            return True
        if not self._closing:
            self._task.result()  # raises why
        return False

    def _ended(self, task: asyncio.Task[None]) -> None:
        self._client._streams.discard(self)
        if not task.cancelled():
            task.exception()  # it was told to `error`, so asyncio need not complain

    async def _main(self, live: asyncio.Future[None]) -> None:
        _inside.set(self)
        try:
            await self._stay_connected(live)
        except _Closed:
            pass
        except asyncio.CancelledError:
            if not self._closing:
                raise
        except Exception as err:
            if live.done():
                with suppress(_Closed):
                    await self._emit("error", err)
            raise
        finally:
            for aside in self._asides:
                aside.cancel()
            await asyncio.gather(*self._asides, return_exceptions=True)
            await self._client._left(self)

    async def _stay_connected(self, live: asyncio.Future[None]) -> None:
        if self._store:
            self._cursor = await self._store.load()
        wait = timing.first_wait
        while True:
            end = await self._session(live)
            if end.code == KEY_REVOKED:
                raise EnumError(401, "invalid_key", "The Enum API key was revoked or has expired.")
            busy = end.code == TRY_LATER
            least = timing.try_later if busy else 0.0
            if end.live:
                if not busy and not end.refused:
                    wait = timing.first_wait
                await self._emit("disconnected")
            else:
                err = end.refused or await self._why(end.cause)
                least = max(least, err.retry_after or 0)
                refused = err.status == 400 and end.refused and not live.done()
                if err.status in (401, 403) or refused:
                    raise err
                await self._emit("error", err)
            # Spread out, so a restart on our side does not bring everybody back at once.
            spread = max(timing.try_later_spread if busy else 0.0, wait / 2)
            await asyncio.sleep(max(least, wait / 2) + random.random() * spread)
            wait = min(wait * 2, timing.max_wait)

    async def _why(self, cause: BaseException | None) -> EnumError:
        """Why a connection did not open. A WebSocket does not say."""
        try:
            await self._client._check_stream()
        except EnumError as err:
            return err
        lost = EnumError(0, "unreachable", "Could not open the event stream. Trying again.")
        lost.__cause__ = without_key(cause)
        return lost

    async def _session(self, live: asyncio.Future[None]) -> _End:
        """One connection, from open to closed and everything it sent handled."""
        inbox: asyncio.Queue[JSON | _End] = asyncio.Queue()
        reader = asyncio.create_task(self._receive(inbox), name="enum_gg reader")
        end = _End()
        try:
            while True:
                message = await inbox.get()
                if isinstance(message, _End):
                    message.live = end.live
                    return message
                if not end.live:
                    if message["type"] == "error":
                        end.refused = _refusal(message)
                        return end
                    if self._track:
                        await self._read()
                    end.live = True
                    if not live.done():
                        live.set_result(None)
                    if self._track:
                        await self._emit("servers", self._servers)
                    await self._emit("connected")
                await self._handle(message)
                # Thousands can come at once after a pause, and nothing above has to
                # wait for anything. Your other tasks need their turn.
                await asyncio.sleep(0)
        except _GiveUp as err:
            end.refused = err.reason
            return end
        finally:
            reader.cancel()
            await asyncio.wait({reader})

    async def _receive(self, inbox: asyncio.Queue[JSON | _End]) -> None:
        """Puts what one connection sends in the inbox, and how it ended last."""
        end = _End()
        ws = None
        try:
            async with asyncio.timeout(timing.connect):
                ws = await self._client._connect()
                await self._subscribe(ws, self._cursor)
            end.code = await self._listen(ws, inbox)
        except Exception as err:
            end.cause = err  # whatever it was, this connection is over
        finally:
            if ws is not None:
                with suppress(Exception):
                    async with asyncio.timeout(timing.goodbye):
                        await ws.close()
        inbox.put_nowait(end)

    async def _listen(self, ws: aiohttp.ClientWebSocketResponse, inbox: asyncio.Queue[JSON | _End]) -> int:
        """Returns the close code, or 0 when there was none."""
        clock = asyncio.get_running_loop().time
        subscribed = False
        beat_at = clock() + timing.heartbeat
        gone_at = clock() + timing.connect
        while True:
            try:
                async with asyncio.timeout_at(min(beat_at, gone_at)):
                    frame = await ws.receive()
            except TimeoutError:
                if clock() >= gone_at:
                    return 0
                # A connection can die without either side being told. Subscribing
                # again changes nothing and is always answered, so silence means it
                # is gone. The answer has a new cursor, which keeps a quiet project's
                # from growing too old.
                await self._subscribe(ws, None)
                beat_at = clock() + timing.heartbeat
                gone_at = clock() + timing.silence
                continue
            if frame.type in (aiohttp.WSMsgType.CLOSE, aiohttp.WSMsgType.CLOSING, aiohttp.WSMsgType.CLOSED):
                return ws.close_code or 0
            if frame.type is aiohttp.WSMsgType.ERROR:
                return 0
            if subscribed:
                gone_at = math.inf
            if frame.type is not aiohttp.WSMsgType.TEXT:
                continue
            message = json.loads(frame.data)
            kind = message["type"]
            if kind not in ("subscribed", "event", "resync_required", "error"):
                continue  # newer than this version
            if not subscribed and kind != "error":
                subscribed = True
                gone_at = math.inf
            inbox.put_nowait(message)
            if inbox.qsize() > timing.max_waiting:
                # Finish what waits here, then connect again for the rest.
                self._warn_once(
                    "full",
                    "Your handlers are slower than the events. Reconnecting after the ones that wait. "
                    "Changes in players sent meanwhile are lost.",
                )
                return 0

    async def _subscribe(self, ws: aiohttp.ClientWebSocketResponse, after: str | None) -> None:
        await ws.send_json(
            {"type": "subscribe", "servers": self._only, "events": self._wanted(), "after": after}
        )

    def _wanted(self) -> list[str] | None:
        """None is every kind but the ones that must be named, so to get one of those we name the
        rest too."""
        if self._events is not None:
            return self._events
        kept = {
            "server.players_joined": self._rosters is not None,
            "server.players_left": self._rosters is not None,
            "server.scoreboard_changed": self._scores,
        }
        named = [kind for kind in BY_NAME if kept[kind] or kind in self._handlers]
        return [*UNNAMED, *named] if named else None

    async def _handle(self, message: JSON) -> None:
        match message["type"]:
            case "subscribed":
                if self._track and time.monotonic() - self._read_at > timing.read_again:
                    await self._read_again()
                await self._finish(message["cursor"])
            case "event":
                await self._handle_event(message["event"])
            case "resync_required":
                await self._resync()
                await self._finish(message["cursor"])
            case "error":
                await self._emit("error", _refusal(message))

    async def _handle_event(self, sent: JSON) -> None:
        event_id = sent["id"]
        if event_id in self._handled or event_id == self._cursor:
            return
        try:
            event = to_event(sent)
        except (KeyError, TypeError, ValueError, AttributeError) as cause:
            err = EnumError(200, "internal", f"Skipped an event we could not read: {event_id}.")
            err.__cause__ = cause
            await self._failed(err)
            return await self._finish(event_id)
        if self._track and event.server.id:
            await self._apply(event)
        with self._undisturbed():
            await self._emit(event.type, event)
            await self._emit("event", event)
            self._handled[event_id] = None
            if len(self._handled) > REMEMBERED:
                del self._handled[next(iter(self._handled))]
            await self._finish(event_id)

    async def _resync(self) -> None:
        if not self._handlers.get("resync"):
            return
        try:
            servers = await self._list()
        except EnumError as err:
            await self._failed(err)
            # Moving on would leave the gap for good, so ask again. A key that may
            # not read servers never can.
            if err.status == 403:
                return
            raise _GiveUp(err) from err
        await self._emit("resync", servers)

    async def _list(self) -> list[Server]:
        servers = await self._client.list_servers()
        return [server for server in servers if self._only is None or server.id in self._only]

    async def _read(self) -> None:
        try:
            servers = await self._list()
        except EnumError as err:
            raise _GiveUp(err) from err
        self._read_at = time.monotonic()
        # The REST API can be a moment behind an event we have already handled.
        self._held = {server.id: _newer(self._held.get(server.id), server) for server in servers}
        if self._rosters:
            await self._rosters.read(self._held.values())

    async def _read_again(self) -> None:
        try:
            await self._read()
        except _GiveUp as err:
            await self._failed(err.reason)
        else:
            await self._emit("servers", self._servers)

    async def _apply(self, event: Event) -> None:
        """Changes what we hold the way an event says."""
        await self._apply_to_server(event)
        if self._rosters:
            await self._rosters.apply(event, self._held.get(event.server.id))

    async def _apply_to_server(self, event: Event) -> None:
        server = self._held.get(event.server.id)
        if server:
            if isinstance(event, FirstPlayerEvent | RosterEvent | ScoreboardEvent | UnknownEvent):
                return  # a changed count has its own event
            # Caught up on after a read that already had something newer.
            if server.last_checked_at and event.recorded_at < server.last_checked_at:
                return
            if changed := _changed(server, event):
                return self._hold(changed)
        # Back online, or new to us: the event does not say the rest.
        try:
            self._hold(await self._read_after(event))
        except EnumError as err:
            if err.status == 404:
                self._held = {key: held for key, held in self._held.items() if key != event.server.id}
                return
            if server and isinstance(event, OnlineEvent):
                self._hold(replace(server, status="online", last_checked_at=event.recorded_at))
            await self._failed(err)

    async def _read_after(self, event: Event) -> Server:
        """The server of an event, no older than the event.

        An event is sent a moment before the state it describes is saved, so the
        first read can be too early.
        """
        wait = timing.early
        while True:
            server = await self._client.get_server(event.server.id)
            if server.last_checked_at is None or server.last_checked_at >= event.occurred_at:
                return server
            if wait > timing.early * 4:
                return replace(server, status="online") if isinstance(event, OnlineEvent) else server
            await asyncio.sleep(wait)
            wait *= 2

    def _hold(self, server: Server) -> None:
        self._held = {**self._held, server.id: server}

    async def _finish(self, cursor: str) -> None:
        if cursor == self._cursor:
            return
        with self._undisturbed():
            self._cursor = cursor
            if self._store:
                try:
                    await self._store.save(cursor)
                except Exception as err:
                    await self._emit("error", err)

    @contextmanager
    def _undisturbed(self) -> Iterator[None]:
        """close() lets what is in here finish, and the stream stops after it."""
        self._busy += 1
        try:
            yield
        finally:
            self._busy -= 1
        if self._closing and not self._busy:
            raise _Closed

    async def _failed(self, err: Exception) -> None:
        await self._emit("error", err)

    async def _emit(self, name: str, *args: object) -> None:
        with self._undisturbed():
            await self._tell(name, *args)

    async def _tell(self, name: str, *args: object) -> None:
        handlers = self._handlers.get(name, [])
        if name == "error" and not handlers:
            _log(args[0])
        for handler in tuple(handlers):
            slow = asyncio.get_running_loop().call_later(
                timing.slow_handler,
                self._warn_once,
                "slow",
                f'A handler for "{name}" has been running for {timing.slow_handler:g} seconds. '
                "Later events wait for it.",
            )
            try:
                result = handler(*args)
                if inspect.isawaitable(result):
                    await result
            except (Exception, asyncio.CancelledError) as err:
                task = asyncio.current_task()
                if isinstance(err, asyncio.CancelledError) and task and task.cancelling():
                    raise  # us, and not something the handler waited for
                # One bad event must not stop the ones after it.
                if name == "error":
                    _log(err)
                else:
                    await self._tell("error", err)
            finally:
                slow.cancel()

    def _warn_once(self, what: str, message: str) -> None:
        if what in self._warned:
            return
        self._warned.add(what)
        aside = asyncio.create_task(self._aside(self._tell("error", RuntimeError(message))))
        self._asides.add(aside)
        aside.add_done_callback(self._asides.discard)

    async def _aside(self, what: Coroutine[Any, Any, None]) -> None:
        _inside.set(self)
        await what


def _newer(held: Server | None, read: Server) -> Server:
    if held and held.last_checked_at and read.last_checked_at and read.last_checked_at < held.last_checked_at:
        return replace(held, label=read.label)  # your own name for it comes with no event
    return read


def _changed(server: Server, event: Event) -> Server | None:
    """The server after an event, or None when the event does not say enough."""
    at = event.recorded_at
    match event:
        case OfflineEvent():
            status = "sleeping" if event.data.reason == "sleeping" else "offline"
            seen = event.occurred_at  # the first check it missed
            return replace(server, status=status, players=None, last_online_at=seen, last_checked_at=at)
        case PlayersEvent() if server.players:
            now = replace(server.players, current=event.data.players)
            return replace(server, players=now, last_checked_at=at)
        case ChangeEvent(type="server.map_changed"):
            return replace(server, map=event.data.current, last_checked_at=at)
        case ChangeEvent(type="server.mode_changed"):
            return replace(server, mode=event.data.current, last_checked_at=at)
        case ChangeEvent(type="server.version_changed"):
            return replace(server, version=event.data.current, last_checked_at=at)
        case ChangeEvent(type="server.renamed"):
            return replace(server, name=event.data.current, last_checked_at=at)
    return None


def _refusal(message: JSON) -> EnumError:
    return EnumError(400, message.get("error") or "internal", message.get("message") or "Refused.")


def _log(err: object) -> None:
    if isinstance(err, EnumError):
        log.error("%s (%s)", err, err.code)  # where it was raised helps nobody
    else:
        log.error("%s", err, exc_info=err if isinstance(err, BaseException) else None)
