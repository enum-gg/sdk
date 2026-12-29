"""What the API sends, as Python objects. Fields that are None are ones Enum has no value for."""

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Literal, TypeAlias, TypeVar


@dataclass(frozen=True, slots=True, kw_only=True)
class Join:
    """How players get on. Look at the server's ``status`` too: one that is off keeps these."""

    url: str | None
    """A web link for a Join button. It opens the server's page on Enum, which starts the game or
    shows the steps. Use it in Discord, whose buttons take only web links."""
    launch_url: str | None
    """Starts the game, such as ``steam://``. For your own website. Discord refuses it."""
    address: str | None
    """What a player types in the game."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Game:
    name: str | None
    slug: str | None


@dataclass(frozen=True, slots=True, kw_only=True)
class Players:
    current: int
    """The server's own figure. It can be more than ``max``."""
    max: int


@dataclass(frozen=True, slots=True, kw_only=True)
class Server:
    id: str
    label: str | None
    """The name you gave it, if any."""
    address: str
    """What Enum checks, written its way. Show players ``join.address``."""
    added_at: datetime
    name: str | None
    """The name the server reports. Strangers write it, so escape it."""
    url: str
    """The server's page on Enum."""
    join: Join
    game: Game | None
    protocol: str
    status: str
    """"online", "offline", "sleeping" or "unknown". Sleeping means its host stopped it, as free
    Minecraft hosts do when nobody is on."""
    players: Players | None
    """None unless the server is online and its game reports players."""
    password: bool | None
    """Whether players need one. None when the game does not say."""
    map: str | None
    mode: str | None
    version: str | None
    country: str | None
    last_checked_at: datetime | None
    last_online_at: datetime | None
    capabilities: tuple[str, ...]
    """What this server can tell you, so you need no table of games: "player_count", "player_list",
    "player_score", "player_ping", "player_team", "player_bot", "current_map", "game_mode",
    "version" and "password". It stays while the server is off. New ones can appear."""
    chart_url: str
    """A picture of the last day's players. Needs no key. Add options with ``chart_url()``."""
    image_url: str | None
    """A picture for a card: the server's own icon where Enum has one, else the cover of its game."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Player:
    """None means the game or the server does not say. It never means 0."""

    name: str
    """Players choose it, so escape it."""
    joined_at: datetime | None
    """When Enum first saw them on. None when they were on before Enum looked."""
    score: int | None
    """What the game puts on its scoreboard: kills in one game, points in another. Can be negative."""
    ping_ms: int | None
    team: str | None
    bot: bool | None
    """True for a bot, which ``count`` leaves out."""


@dataclass(frozen=True, slots=True, kw_only=True)
class PlayerList:
    """Who is on a server."""

    state: str
    """Whether that is known:

    - "known": ``players`` is everybody.
    - "empty": nobody is on.
    - "count_only": the game or the server does not send names. ``count`` is all there is.
    - "hidden": Enum does not show this server's names.
    - "offline": the server is off or asleep.
    - "unknown": not known right now. New states can appear: treat them like this one.
    """
    count: int | None
    max: int | None
    players: tuple[Player, ...]
    """Longest on first, then bots. Players with the same name are one row, which has no score,
    ping or team."""
    as_of: datetime | None
    """When Enum last looked."""


@dataclass(frozen=True, slots=True, kw_only=True)
class Uptime:
    """Percentages. None until Enum has watched the server for the whole period."""

    percent_24h: float | None
    percent_7d: float | None
    percent_30d: float | None


@dataclass(frozen=True, slots=True, kw_only=True)
class EventServer:
    id: str
    label: str | None
    """The name you gave it, if any."""
    name: str | None
    """The name the server reports. Strangers write it, so escape it."""


@dataclass(frozen=True, slots=True, kw_only=True)
class _Event:
    id: str
    """Unique, and the same if the event is ever sent twice."""
    occurred_at: datetime
    recorded_at: datetime
    project_id: str
    server: EventServer


@dataclass(frozen=True, slots=True, kw_only=True)
class OnlineData:
    pass


@dataclass(frozen=True, slots=True, kw_only=True)
class OnlineEvent(_Event):
    type: Literal["server.online"]
    data: OnlineData


@dataclass(frozen=True, slots=True, kw_only=True)
class OfflineData:
    reason: str
    """"unreachable" or "sleeping". Sleeping is a host stopping an idle server, which most bots
    should not call an outage."""


@dataclass(frozen=True, slots=True, kw_only=True)
class OfflineEvent(_Event):
    type: Literal["server.offline"]
    data: OfflineData


@dataclass(frozen=True, slots=True, kw_only=True)
class ChangeData:
    previous: str | None
    current: str | None


@dataclass(frozen=True, slots=True, kw_only=True)
class ChangeEvent(_Event):
    type: Literal["server.map_changed", "server.mode_changed", "server.version_changed", "server.renamed"]
    data: ChangeData


@dataclass(frozen=True, slots=True, kw_only=True)
class FirstPlayerData:
    players: int
    """How many are on now."""
    empty_since: datetime
    """When Enum first saw nobody on."""


@dataclass(frozen=True, slots=True, kw_only=True)
class FirstPlayerEvent(_Event):
    """Somebody joined after nobody had been on for at least 10 minutes. Sent once each time, and
    also after your bot was away. It never says who joined: use ``server.players_joined`` for that."""

    type: Literal["server.first_player"]
    data: FirstPlayerData


@dataclass(frozen=True, slots=True, kw_only=True)
class PlayersData:
    previous_players: int
    players: int


@dataclass(frozen=True, slots=True, kw_only=True)
class PlayersEvent(_Event):
    """The number of players changed. Live only: not sent again after your bot was away. The number
    is what the game reports, and some games count bots."""

    type: Literal["server.players_changed"]
    data: PlayersData


@dataclass(frozen=True, slots=True, kw_only=True)
class RosterData:
    names: tuple[str, ...] | None
    """Who. None when that is not known, when the names are hidden, or when more than 20 moved at
    once. Players choose their names, so escape them."""
    count: int
    players: int
    """How many are on after it."""


@dataclass(frozen=True, slots=True, kw_only=True)
class RosterEvent(_Event):
    """Players joined or left. Live only, and sent only to a stream that asks for it, by adding a
    handler or naming it in ``events``."""

    type: Literal["server.players_joined", "server.players_left"]
    data: RosterData


@dataclass(frozen=True, slots=True, kw_only=True)
class ScoreboardData:
    rows: tuple[Player, ...] | None
    """Everybody who is on. None when the list is too long to send. Then read it with
    ``get_players()``, at most once a minute."""
    players: int


@dataclass(frozen=True, slots=True, kw_only=True)
class ScoreboardEvent(_Event):
    """A score, ping or team changed, or somebody came or went: the whole list as it is now. Live
    only, sent only to a stream that asks for it, at most once per check and never to a webhook."""

    type: Literal["server.scoreboard_changed"]
    data: ScoreboardData


@dataclass(frozen=True, slots=True, kw_only=True)
class UnknownEvent(_Event):
    """A kind of event that is newer than this package."""

    type: str
    data: Any
    """The JSON as it came."""


Event: TypeAlias = (
    OnlineEvent
    | OfflineEvent
    | ChangeEvent
    | FirstPlayerEvent
    | PlayersEvent
    | RosterEvent
    | ScoreboardEvent
    | UnknownEvent
)


@dataclass(frozen=True, slots=True, kw_only=True)
class WebhookTest:
    """What the "Send a test" button in the console sends."""

    id: str
    type: Literal["webhook.test"]
    occurred_at: datetime
    project_id: str


@dataclass(frozen=True, slots=True, kw_only=True)
class EventPage:
    events: tuple[Event, ...]
    cursor: str
    """Pass this as ``after`` next time. Set even when there are no events."""
    has_more: bool


T = TypeVar("T")

# From here on: JSON to the classes above. A field that may be null may also be
# missing, and one we do not know is ignored.
JSON: TypeAlias = Mapping[str, Any]


def _maybe(make: Callable[[Any], T], value: Any) -> T | None:
    return None if value is None else make(value)


# Python 3.11 reads the Z and any number of digits.
_time = datetime.fromisoformat


def to_server(d: JSON) -> Server:
    return Server(
        id=d["id"],
        label=d.get("label"),
        address=d["address"],
        added_at=_time(d["addedAt"]),
        name=d.get("name"),
        url=d["url"],
        join=_to_join(d["join"]),
        game=_maybe(_to_game, d.get("game")),
        protocol=d["protocol"],
        status=d["status"],
        players=_maybe(_to_count, d.get("players")),
        password=d.get("password"),
        map=d.get("map"),
        mode=d.get("mode"),
        version=d.get("version"),
        country=d.get("country"),
        last_checked_at=_maybe(_time, d.get("lastCheckedAt")),
        last_online_at=_maybe(_time, d.get("lastOnlineAt")),
        capabilities=tuple(d.get("capabilities") or ()),
        chart_url=d["chartUrl"],
        image_url=d.get("imageUrl"),
    )


def _to_join(d: JSON) -> Join:
    return Join(url=d.get("url"), launch_url=d.get("launchUrl"), address=d.get("address"))


def _to_game(d: JSON) -> Game:
    return Game(name=d.get("name"), slug=d.get("slug"))


def _to_count(d: JSON) -> Players:
    return Players(current=d["current"], max=d["max"])


def _to_player(d: JSON) -> Player:
    return Player(
        name=d["name"],
        joined_at=_maybe(_time, d.get("joinedAt")),
        score=d.get("score"),
        ping_ms=d.get("pingMs"),
        team=d.get("team"),
        bot=d.get("bot"),
    )


def _to_rows(rows: list[JSON]) -> tuple[Player, ...]:
    return tuple(_to_player(row) for row in rows)


def to_player_list(d: JSON) -> PlayerList:
    return PlayerList(
        state=d["state"],
        count=d.get("count"),
        max=d.get("max"),
        players=_to_rows(d.get("players") or []),
        as_of=_maybe(_time, d.get("asOf")),
    )


def to_uptime(d: JSON) -> Uptime:
    return Uptime(
        percent_24h=d.get("percent24h"), percent_7d=d.get("percent7d"), percent_30d=d.get("percent30d")
    )


def to_event_page(d: JSON) -> EventPage:
    return EventPage(events=tuple(map(to_event, d["events"])), cursor=d["cursor"], has_more=d["hasMore"])


def to_webhook(d: JSON) -> Event | WebhookTest:
    if d["type"] != "webhook.test":
        return to_event(d)
    return WebhookTest(
        id=d["id"], type=d["type"], occurred_at=_time(d["occurredAt"]), project_id=d["projectId"]
    )


def to_event(d: JSON) -> Event:
    kind, data = d["type"], d.get("data") or {}
    # An event about no server would be new to us, and must not fail for it.
    server = d.get("server") or {"id": ""}
    about: dict[str, Any] = {
        "id": d["id"],
        "type": kind,
        "occurred_at": _time(d["occurredAt"]),
        "recorded_at": _time(d.get("recordedAt") or d["occurredAt"]),
        "project_id": d["projectId"],
        "server": EventServer(id=server["id"], label=server.get("label"), name=server.get("name")),
    }
    match kind:
        case "server.online":
            return OnlineEvent(**about, data=OnlineData())
        case "server.offline":
            return OfflineEvent(**about, data=OfflineData(reason=data["reason"]))
        case "server.map_changed" | "server.mode_changed" | "server.version_changed" | "server.renamed":
            change = ChangeData(previous=data.get("previous"), current=data.get("current"))
            return ChangeEvent(**about, data=change)
        case "server.first_player":
            first = FirstPlayerData(players=data["players"], empty_since=_time(data["emptySince"]))
            return FirstPlayerEvent(**about, data=first)
        case "server.players_changed":
            counts = PlayersData(previous_players=data["previousPlayers"], players=data["players"])
            return PlayersEvent(**about, data=counts)
        case "server.players_joined" | "server.players_left":
            moved = RosterData(
                names=_maybe(tuple, data.get("names")), count=data["count"], players=data["players"]
            )
            return RosterEvent(**about, data=moved)
        case "server.scoreboard_changed":
            board = ScoreboardData(rows=_maybe(_to_rows, data.get("rows")), players=data["players"])
            return ScoreboardEvent(**about, data=board)
    return UnknownEvent(**about, data=d.get("data"))
