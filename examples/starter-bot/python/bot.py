"""A status board for your game servers: one message that keeps itself up to
date, and a line in the channel when a server goes down or comes back.

It does not keep asking Enum how the servers are doing. It reads them when it
connects, and after that Enum says what changed.

One bot covers all your servers. To split them over channels, see "More than one
channel" in README.md.
"""

import asyncio
import json
import os
import re
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import discord
from enum_gg import EnumClient, EnumError, Event, EventServer, FileCursor, OfflineEvent, Server, chart_url

# Settings from .env. A host can also set them another way.
if Path(".env").exists():
    for line in Path(".env").read_text("utf-8-sig").splitlines():
        name, is_setting, value = line.partition("=")
        if is_setting and not line.startswith("#"):
            os.environ.setdefault(name.strip(), value.strip().strip("\"'"))
if missing := [name for name in ("ENUM_KEY", "DISCORD_TOKEN", "CHANNEL_ID") if not os.environ.get(name)]:
    sys.exit(", ".join(missing) + " not set. Copy .env.example to .env in this folder and fill it in.")
CHANNEL_ID = os.environ["CHANNEL_ID"]

# channels.json: a channel id, and the names or ids of its servers.
groups: dict[str, list[str]] = {}
try:
    if Path("channels.json").exists():
        groups = json.loads(Path("channels.json").read_text("utf-8"))
    if not all(isinstance(names, list) for names in groups.values()):
        raise ValueError('put the names in brackets, as in ["EU 1"]')
except (ValueError, AttributeError) as err:
    sys.exit(f"channels.json is not right: {err}")

DATA = Path("data")
DATA.mkdir(exist_ok=True)
api = EnumClient()
# track keeps stream.servers up to date from the events.
stream = api.stream(cursor=FileCursor(DATA / "cursor.txt"), track=True)
# Server names are written by strangers, so nothing in them may ping anybody.
bot = discord.Client(intents=discord.Intents.none(), allowed_mentions=discord.AllowedMentions.none())


def is_server(name: str, server: Server | EventServer) -> bool:
    given = [server.label, server.name]
    return name == server.id or name.strip().lower() in [n.strip().lower() for n in given if n]


def channel_ids_of(server: Server | EventServer) -> list[str]:
    """Where a server shows. One that channels.json leaves out goes to CHANNEL_ID."""
    ids = [id for id, names in groups.items() if any(is_server(name, server) for name in names)]
    return ids or [CHANNEL_ID]


def name_of(server: Server | EventServer) -> str:
    return server.label or server.name or server.id


def plain(text: str) -> str:
    """Strangers write server names, so nothing in them may format text or make links."""
    return re.sub(r"([\\*_~`|<>\[\]()#:])", r"\\\1", text)


# --- what Discord shows ------------------------------------------------------

LOOK = {
    "online": ("🟢", "Online", 0x57F287),
    "offline": ("🔴", "Offline", 0xFF4D4D),
    "sleeping": ("🌙", "Sleeping", 0x99AAB5),
    "unknown": ("⚪", "Not checked yet", 0x99AAB5),
}


def look(server: Server) -> tuple[str, str, int]:
    return LOOK.get(server.status, LOOK["unknown"])


def can_join(server: Server) -> bool:
    return server.status == "online" and bool(server.join.url)


def flag(country: str | None) -> str:
    return "".join(chr(0x1F1A5 + ord(letter)) for letter in country) + " " if country else ""


def box(text: str) -> str:
    return "```" + text.replace("`", "'")[:60] + "```"


def card(server: Server) -> discord.Embed:
    """One server as a card. Change this to change how the bot looks."""
    mark, word, color = look(server)
    game = server.game.name if server.game else None
    embed = discord.Embed(title=flag(server.country) + name_of(server)[:120], url=server.url, color=color)
    embed.set_author(name=f"{game or ''} {mark} {word}".strip())
    embed.set_thumbnail(url=server.image_url)
    # The last 24 hours. A new version makes Discord load a new picture.
    ten_minutes = str(int(time.time() / 600))
    embed.set_image(url=chart_url(server, color="57f287", title=False, version=ten_minutes))
    if server.status != "online" and server.last_online_at:
        embed.description = f"Last online {discord.utils.format_dt(server.last_online_at, 'R')}"
    if server.map:
        embed.add_field(name="Map", value=box(server.map))
    if players := server.players:
        embed.add_field(name="Players", value=box(f"{players.current} / {players.max}"))
    if server.mode:
        embed.add_field(name="Mode", value=box(server.mode))
    if server.password:  # None when the game does not say
        embed.add_field(name="Locked", value=box("yes"))
    if server.join.address:
        embed.add_field(name="Address", value=f"`{server.join.address}`")
    return embed


def line_of(server: Server) -> str:
    """A server as one line, for a channel with too many of them for cards."""
    players = server.players
    count = f"{players.current}/{players.max}" if players else server.status
    where = f" on {plain(server.map)}" if server.map else ""
    lock = " 🔒" if server.password else ""
    # join.url is a web link that starts the game. Discord takes no steam:// links.
    link = f"[Join]({server.join.url})" if can_join(server) else f"[Details]({server.url})"
    return f"{look(server)[0]} **{plain(name_of(server))}** {count}{where}{lock} {link}"


def list_of(servers: list[Server]) -> discord.Embed:
    lines: list[str] = []
    for line in map(line_of, servers):
        if sum(map(len, lines)) + len(lines) + len(line) > 4000:  # Discord allows 4096
            break
        lines.append(line)
    if len(servers) > len(lines):
        lines.append(f"and {len(servers) - len(lines)} more")
    nothing = "No servers yet. Add one at https://enum.gg/console/developers"
    if stream.servers:
        nothing = "No servers in this channel."
    return discord.Embed(title="Servers", description="\n".join(lines) or nothing)


def content_of(servers: list[Server]) -> dict[str, Any]:
    """What the status message shows: cards with a button to join, or a list."""
    cards = 0 < len(servers) <= 10  # Discord allows 10 in a message
    embeds = [card(server) for server in servers] if cards else [list_of(servers)]
    # The API is free and asks for this credit.
    embeds[-1].set_footer(text="Powered by enum.gg").timestamp = discord.utils.utcnow()
    buttons = discord.ui.View(timeout=None)
    for server in filter(can_join, servers if cards else []):
        label = f"Join {name_of(server)[:30]}" if len(servers) > 1 else "Join"
        buttons.add_item(discord.ui.Button(label=label, emoji="🚀", url=server.join.url))
    return {"embeds": embeds, "view": buttons}


# The kinds of channel that take messages.
Channel = discord.TextChannel | discord.VoiceChannel | discord.StageChannel | discord.Thread


class Board:
    """The status message in one channel."""

    def __init__(self, channel: Channel) -> None:
        self.channel = channel
        self.changed = asyncio.Event()
        self.file = DATA / f"message-{channel.id}.txt"
        self.message: discord.PartialMessage | None = None
        if self.file.exists():
            self.message = channel.get_partial_message(int(self.file.read_text()))

    async def keep_up(self) -> None:
        """Updates the message when something changed, at most every 10 seconds."""
        while True:
            await self.changed.wait()
            self.changed.clear()
            try:
                await self.update()
            except Exception as err:  # Discord has a bad moment: the message is still there
                print(f"Board in #{self.channel.name} not updated, trying again:", err, flush=True)
                self.changed.set()
            # Discord limits how often a message may change. What happens
            # meanwhile becomes one edit.
            await asyncio.sleep(10)

    async def update(self) -> None:
        servers = [s for s in stream.servers.values() if str(self.channel.id) in channel_ids_of(s)]
        # Every server has a channel of its own, so this one needs no board.
        if not self.message and not servers and stream.servers:
            return
        content = content_of(servers)
        if self.message:
            try:
                await self.message.edit(**content)
                return
            except discord.NotFound:
                self.message = None  # somebody deleted it
        sent = await self.channel.send(**content)
        self.message = self.channel.get_partial_message(sent.id)
        self.file.write_text(str(sent.id))


boards: dict[str, Board] = {}  # by channel id

# --- what Enum says ----------------------------------------------------------


async def post(event: Event, text: str) -> None:
    # Discord shows this as "3 minutes ago". After a restart it can be days.
    text += " " + discord.utils.format_dt(event.occurred_at, "R")
    await asyncio.gather(*(boards[id].channel.send(text) for id in channel_ids_of(event.server)))


@stream.on("server.offline")
async def offline(event: OfflineEvent) -> None:
    # A free host putting an empty server to sleep is not an outage.
    if event.data.reason != "sleeping":
        await post(event, f"🔴 **{plain(name_of(event.server))}** went offline")


@stream.on("server.online")
async def online(event: Event) -> None:
    await post(event, f"🟢 **{plain(name_of(event.server))}** is online")


@stream.on("event")
def happened(event: Event) -> None:
    for id in channel_ids_of(event.server):
        boards[id].changed.set()


# The whole list was read: on connecting, and every 10 minutes.
@stream.on("servers")
def listed(servers: Mapping[str, Server]) -> None:
    for board in boards.values():
        board.changed.set()
    for name in {name for names in groups.values() for name in names}:
        if not any(is_server(name, server) for server in servers.values()):
            print(f'channels.json has "{name}", but no server has that name or id.', flush=True)


@stream.on("connected")
def connected() -> None:
    where = ", ".join(f"#{board.channel.name}" for board in boards.values())
    print(f"Watching {len(stream.servers)} servers in {where}.", flush=True)


# --- running -----------------------------------------------------------------


async def main() -> None:
    async with bot, api:
        await bot.login(os.environ["DISCORD_TOKEN"])
        for id in dict.fromkeys([CHANNEL_ID, *groups]):
            try:
                channel = await bot.fetch_channel(int(id))
                if not isinstance(channel, Channel):
                    raise ValueError("it takes no messages")
            except (discord.HTTPException, ValueError) as err:
                print(f"Can't open channel {id}: {err}.", file=sys.stderr)
                sys.exit("Is your bot in that Discord, and can it see the channel?")
            boards[id] = Board(channel)
        # None of these ends unless something is wrong. Stop then, and say why,
        # rather than leave a message that no longer changes. bot.connect() shows
        # the bot as online.
        await asyncio.gather(bot.connect(), stream.run(), *(board.keep_up() for board in boards.values()))


# A dropped connection comes back on its own. A revoked key does not.
try:
    asyncio.run(main())
except EnumError as err:
    sys.exit(str(err))
except discord.LoginFailure:
    sys.exit(
        "Discord refused DISCORD_TOKEN. In the developer portal choose Bot, then Reset Token, "
        "and put the new one in .env."
    )
except discord.ConnectionClosed as err:
    sys.exit(f"Discord ended the connection (code {err.code}). 4004 means DISCORD_TOKEN is no longer valid")
except KeyboardInterrupt:
    pass
