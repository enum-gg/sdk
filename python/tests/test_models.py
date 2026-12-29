import json
import re
from collections.abc import Callable
from dataclasses import fields, is_dataclass
from datetime import datetime
from pathlib import Path
from typing import Any

import pytest

from enum_gg import EnumError, OfflineEvent, Player, UnknownEvent, WebhookTest
from enum_gg._client import _problem, _read, _to_servers
from enum_gg._models import (
    to_event,
    to_event_page,
    to_player_list,
    to_server,
    to_uptime,
    to_webhook,
)

# How we read each. What we send is checked where it is sent, and what is only a
# few words of the stream in test_stream.py.
READ: dict[str, Callable[[Any], Any]] = {
    "ChangeEvent": to_event,
    "EventList": to_event_page,
    "EventMessage": lambda d: to_event(d["event"]),
    "FirstPlayerEvent": to_event,
    "OfflineEvent": to_event,
    "OnlineEvent": to_event,
    "PlayerList": to_player_list,
    "PlayersEvent": to_event,
    "RosterEvent": to_event,
    "ScoreboardEvent": to_event,
    "Server": to_server,
    "ServerList": _to_servers,
    "Uptime": to_uptime,
    "WebhookTest": to_webhook,
}
ELSEWHERE = {"AddServer", "Error", "ResyncRequired", "StreamError", "Subscribe", "Subscribed"}


def same(want: Any, got: Any, where: str) -> None:
    """Every field of the JSON is in the object, with the same value."""
    if isinstance(want, dict):
        assert is_dataclass(got), where
        names = {field.name for field in fields(got)}
        assert names == {snake(key) for key in want}, where
        for key, value in want.items():
            same(value, getattr(got, snake(key)), f"{where}.{key}")
    elif isinstance(want, list):
        assert isinstance(got, tuple) and len(got) == len(want), where
        for i, (one, other) in enumerate(zip(want, got, strict=True)):
            same(one, other, f"{where}[{i}]")
    elif isinstance(got, datetime):
        assert got == datetime.fromisoformat(want) and got.tzinfo, where
    else:
        assert got == want and type(got) is type(want), where


def snake(name: str) -> str:
    return re.sub(r"(?<=[a-z])([A-Z]|\d+(?=[hd]$))", r"_\1", name).lower()


def test_every_example_is_read_in_full(examples: Path) -> None:
    files = {file.stem: json.loads(file.read_text()) for file in examples.glob("*.json")}
    assert set(files) == set(READ) | ELSEWHERE, "a new example needs a line above"
    for name, make in READ.items():
        want, got = files[name], make(files[name])
        if name == "EventMessage":
            want = want["event"]
        if name == "ServerList":
            assert got[1] == want["nextCursor"]
            want, got = want["servers"], tuple(got[0])
        same(want, got, name)
        assert not isinstance(got, UnknownEvent), name
    assert _problem(json.dumps(files["Error"]).encode()) == (
        files["Error"]["error"],
        files["Error"]["message"],
    )
    assert isinstance(to_webhook(files["WebhookTest"]), WebhookTest)


def test_none_and_0_stay_different() -> None:
    row = {"name": "ann", "joinedAt": None, "score": 0, "pingMs": 0, "team": "", "bot": False}
    who = to_player_list(
        {"state": "known", "count": 0, "max": 0, "players": [row, {"name": "bob"}], "asOf": None}
    )
    assert who.players == (
        Player(name="ann", joined_at=None, score=0, ping_ms=0, team="", bot=False),
        Player(name="bob", joined_at=None, score=None, ping_ms=None, team=None, bot=None),
    )
    assert (who.count, who.max) == (0, 0)
    assert to_uptime({"percent24h": 0}).percent_24h == 0
    assert to_uptime({"percent24h": 0}).percent_7d is None


def test_what_is_new_to_us_is_let_through(examples: Path) -> None:
    server = json.loads((examples / "Server.json").read_text())
    server |= {"status": "hibernating", "capabilities": ["player_count", "weather"], "mood": {"good": True}}
    got = to_server(server)
    assert (got.status, got.capabilities) == ("hibernating", ("player_count", "weather"))
    assert to_player_list({"state": "asleep", "extra": 1}).state == "asleep"
    offline = json.loads((examples / "OfflineEvent.json").read_text())
    offline["data"] = {"reason": "eaten", "by": "a dog"}
    event = to_event(offline)
    assert isinstance(event, OfflineEvent) and event.data.reason == "eaten"


def test_an_answer_of_another_shape_is_an_enum_error() -> None:
    for text in (b"<html>", b"[]", b"{}", b"null", b'{"servers":[{}]}', b"\xff"):
        with pytest.raises(EnumError) as err:
            _read(200, text, _to_servers)
        assert (err.value.status, err.value.code) == (200, "internal")
