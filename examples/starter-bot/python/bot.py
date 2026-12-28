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
import random
import re
import sys
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import quote

import aiohttp  # comes with discord.py
import discord

# Settings from .env. A host can also set them another way.
if Path(".env").exists():
    for line in Path(".env").read_text("utf-8-sig").splitlines():
        name, is_setting, value = line.partition("=")
        if is_setting and not line.startswith("#"):
            os.environ.setdefault(name.strip(), value.strip().strip("\"'"))

API = os.environ.get("ENUM_URL", "https://api.enum.gg")
DATA = Path("data")
CURSOR_FILE = DATA / "cursor.txt"  # the last event we handled
LOOK = {
    "online": ("🟢", "Online", 0x57F287),
    "offline": ("🔴", "Offline", 0xFF4D4D),
    "sleeping": ("🌙", "Sleeping", 0x99AAB5),
    "unknown": ("⚪", "Not checked yet", 0x99AAB5),
}
CHANGES = {
    "server.map_changed": "map",
    "server.mode_changed": "mode",
    "server.version_changed": "version",
    "server.renamed": "name",
}

servers = {}  # every server as it is now, by id
groups = {}  # channels.json: a channel id, and the names or ids of its servers
boards = {}  # by channel id


class Refused(Exception):
    """Trying again will not help."""


# --- what Enum knows ---------------------------------------------------------


async def get(http, path):
    async with http.get(API + path) as answer:
        if answer.status == 404:
            return None
        answer.raise_for_status()
        return await answer.json()


async def read_all(http):
    found, path = {}, "/v1/servers"
    while path:
        page = await get(http, path)
        found |= {server["id"]: server for server in page["servers"]}
        path = page["nextCursor"] and "/v1/servers?cursor=" + quote(page["nextCursor"])
    for id, server in found.items():
        # An event can overtake the answer. Keep whichever is newer.
        if id in servers and older(server["lastCheckedAt"], servers[id]["lastCheckedAt"]):
            found[id] = servers[id]
    servers.clear()
    servers.update(found)
    for board in boards.values():
        board.changed.set()
    for name in {name for names in groups.values() for name in names}:
        if not any(is_server(name, server) for server in servers.values()):
            print(
                f'channels.json has "{name}", but no server in your project has that name or id.', flush=True
            )


async def read_again(http):
    """No event says that you added or removed a server, so look now and then."""
    while True:
        await asyncio.sleep(10 * 60)
        try:
            await read_all(http)
        except (OSError, aiohttp.ClientError) as err:
            print("Could not read the servers:", err, flush=True)


def older(a, b):
    return bool(a and b) and datetime.fromisoformat(a) < datetime.fromisoformat(b)


async def apply(http, event):
    """Changes what we hold the way an event says."""
    id, kind, data = event["server"]["id"], event["type"], event["data"]
    server = servers.get(id)
    if server and older(event["recordedAt"], server["lastCheckedAt"]):
        return  # we already read something newer
    if server is None or kind == "server.online":
        # The event does not say the rest. It can come a moment before the new
        # state is saved, so look again if the answer is too old.
        for _ in range(3):
            server = await get(http, "/v1/servers/" + id)
            if not server or not older(server["lastCheckedAt"], event["occurredAt"]):
                break
            await asyncio.sleep(1)
        if server is None:
            servers.pop(id, None)  # you removed it
        else:
            servers[id] = server
    else:
        if kind == "server.offline":
            server["status"] = "sleeping" if data["reason"] == "sleeping" else "offline"
            server["players"] = None
            server["lastOnlineAt"] = event["occurredAt"]
        elif kind == "server.players_changed" and server["players"]:
            server["players"]["current"] = data["players"]
        elif kind in CHANGES:
            server[CHANGES[kind]] = data["current"]
        server["lastCheckedAt"] = event["recordedAt"]
    for channel_id in channel_ids_of(event["server"]):
        boards[channel_id].changed.set()


async def listen(http):
    # The heartbeat notices a connection that died without a word.
    async with http.ws_connect(API.replace("http", "ws", 1) + "/v1/stream", heartbeat=30) as ws:
        after = CURSOR_FILE.read_text() if CURSOR_FILE.exists() else None
        await ws.send_json({"type": "subscribe", "after": after})
        async for raw in ws:
            message = json.loads(raw.data)
            match message["type"]:
                case "error":
                    raise Refused(message["message"])
                case "subscribed" | "resync_required":
                    await read_all(http)
                    where = ", ".join(f"#{board.channel.name}" for board in boards.values())
                    print(f"Watching {len(servers)} servers in {where}.", flush=True)
                    save(CURSOR_FILE, message["cursor"])
                case "event":
                    await apply(http, message["event"])
                    await alert(message["event"])
                    save(CURSOR_FILE, message["event"]["id"])
        return ws.close_code


def save(file, text):
    """Replaces the file in one step, so a crash never leaves half of it."""
    new = file.with_suffix(".new")
    new.write_text(text)
    new.replace(file)


# --- what Discord shows ------------------------------------------------------


def is_server(name, server):
    given = [server["label"], server["name"]]
    return name == server["id"] or name.strip().lower() in [n.strip().lower() for n in given if n]


def channel_ids_of(server):
    """Where a server shows. One that channels.json leaves out goes to CHANNEL_ID."""
    ids = [id for id, names in groups.items() if any(is_server(name, server) for name in names)]
    return ids or [os.environ["CHANNEL_ID"]]


def name_of(server):
    return server["label"] or server["name"] or server["id"]


def plain(text):
    """Strangers write server names, so nothing in them may format text or make links."""
    return re.sub(r"([\\*_~`|<>\[\]()#:])", r"\\\1", text)


async def alert(event):
    match event["type"]:
        # A free host putting an empty server to sleep is not an outage.
        case "server.offline" if event["data"]["reason"] != "sleeping":
            text = f"🔴 **{plain(name_of(event['server']))}** went offline"
        case "server.online":
            text = f"🟢 **{plain(name_of(event['server']))}** is online"
        case _:
            return
    # Discord shows this as "3 minutes ago". After a restart it can be days.
    when = int(datetime.fromisoformat(event["occurredAt"]).timestamp())
    for channel_id in channel_ids_of(event["server"]):
        try:
            await boards[channel_id].channel.send(f"{text} <t:{when}:R>")
        except (discord.HTTPException, OSError) as err:
            print("Alert not posted:", err, flush=True)


def can_join(server):
    return server["status"] == "online" and server["join"]["url"]


def flag(country):
    return "".join(chr(0x1F1A5 + ord(letter)) for letter in country) + " " if country else ""


def box(text):
    return "```" + text.replace("`", "'")[:60] + "```"


def card(server):
    """One server as a card. Change this to change how the bot looks."""
    mark, word, color = LOOK.get(server["status"], LOOK["unknown"])
    game = (server["game"] or {}).get("name") or ""
    embed = discord.Embed(
        title=flag(server["country"]) + name_of(server)[:120], url=server["url"], color=color
    )
    embed.set_author(name=f"{game} {mark} {word}".strip())
    embed.set_thumbnail(url=server.get("imageUrl"))
    # The last 24 hours. A new v makes Discord load a new picture.
    embed.set_image(url=f"{server['chartUrl']}?color=57f287&title=off&v={int(time.time() / 600)}")
    if server["status"] != "online" and server["lastOnlineAt"]:
        last = datetime.fromisoformat(server["lastOnlineAt"])
        embed.description = f"Last online <t:{int(last.timestamp())}:R>"
    if server["map"]:
        embed.add_field(name="Map", value=box(server["map"]))
    if players := server["players"]:
        embed.add_field(name="Players", value=box(f"{players['current']} / {players['max']}"))
    if server["mode"]:
        embed.add_field(name="Mode", value=box(server["mode"]))
    if server["password"]:  # None when the game does not say
        embed.add_field(name="Locked", value=box("yes"))
    if address := server["join"]["address"]:
        embed.add_field(name="Address", value=f"`{address}`")
    return embed


def line_of(server):
    """A server as one line, for a channel with too many of them for cards."""
    players = server["players"]
    count = f"{players['current']}/{players['max']}" if players else server["status"]
    where = f" on {plain(server['map'])}" if server["map"] else ""
    lock = " 🔒" if server["password"] else ""
    # join.url is a web link that starts the game. Discord takes no steam:// links.
    link = f"[Join]({server['join']['url']})" if can_join(server) else f"[Details]({server['url']})"
    mark = LOOK.get(server["status"], LOOK["unknown"])[0]
    return f"{mark} **{plain(name_of(server))}** {count}{where}{lock} {link}"


def list_of(mine):
    lines = []
    for line in map(line_of, mine):
        if sum(map(len, lines)) + len(lines) + len(line) > 4000:  # Discord allows 4096
            break
        lines.append(line)
    if len(mine) > len(lines):
        lines.append(f"and {len(mine) - len(lines)} more")
    nothing = "No servers yet. Add one at https://enum.gg/console/developers"
    if servers:
        nothing = "No servers in this channel."
    return discord.Embed(title="Servers", description="\n".join(lines) or nothing)


def content_of(mine):
    """What the status message shows: cards with a button to join, or a list."""
    cards = 0 < len(mine) <= 10  # Discord allows 10 in a message
    embeds = [card(server) for server in mine] if cards else [list_of(mine)]
    # The API is free and asks for this credit.
    embeds[-1].set_footer(text="Powered by enum.gg").timestamp = discord.utils.utcnow()
    buttons = discord.ui.View(timeout=None)
    for server in filter(can_join, mine if cards else []):
        label = f"Join {name_of(server)[:30]}" if len(mine) > 1 else "Join"
        buttons.add_item(discord.ui.Button(label=label, emoji="🚀", url=server["join"]["url"]))
    return {"embeds": embeds, "view": buttons}


class Board:
    """The status message in one channel."""

    def __init__(self, channel):
        self.channel = channel
        self.changed = asyncio.Event()
        self.file = DATA / f"message-{channel.id}.txt"

    def content(self):
        return content_of([s for s in servers.values() if str(self.channel.id) in channel_ids_of(s)])

    async def show(self):
        """Edits the message when something changed, at most every 10 seconds."""
        message = None
        if self.file.exists():
            message = self.channel.get_partial_message(int(self.file.read_text()))
        while True:
            await self.changed.wait()
            self.changed.clear()
            # Every server has a channel of its own, so this one needs no board.
            idle = servers and not any(str(self.channel.id) in channel_ids_of(s) for s in servers.values())
            if idle and not message:
                continue
            try:
                if message:
                    try:
                        await message.edit(**self.content())
                    except discord.NotFound:
                        message = None  # somebody deleted it
                if not message:
                    message = await self.channel.send(**self.content())
                    save(self.file, str(message.id))
            except (discord.HTTPException, OSError) as err:
                print(f"Board in #{self.channel.name} not updated, trying again:", err, flush=True)
                self.changed.set()
            # Discord limits how often a message may change. What happens
            # meanwhile becomes one edit.
            await asyncio.sleep(10)


# --- running -----------------------------------------------------------------


async def stay_connected(http):
    wait = 1
    while True:
        started, least = time.monotonic(), 0
        reason = "the connection closed"
        try:
            code = await listen(http)
            if code == 4001:
                raise Refused("The key was revoked or has expired")
            if code == 1013:
                least, reason = 10, "Enum is busy"
        except aiohttp.WSServerHandshakeError as err:
            if err.status in (401, 403):
                raise Refused("Check ENUM_KEY, and that the key can receive events") from None
            if err.status == 429:
                least = 60
            reason = f"Enum answered {err.status}"
        except aiohttp.ClientResponseError as err:
            if err.status in (401, 403):
                raise Refused("The key must be allowed to read servers") from None
            reason = f"Enum answered {err.status}"
        except (OSError, aiohttp.ClientError) as err:
            reason = err
        if time.monotonic() - started > 60:
            wait = 1
        print("Disconnected, trying again:", reason, flush=True)
        # Spread out, so everybody does not come back at once.
        await asyncio.sleep(max(least, wait / 2) + random.uniform(0, wait / 2))
        wait = min(wait * 2, 30)


async def main():
    bot = discord.Client(intents=discord.Intents.none(), allowed_mentions=discord.AllowedMentions.none())
    key = {"Authorization": f"Bearer {os.environ['ENUM_KEY']}"}
    async with bot, aiohttp.ClientSession(headers=key) as http:
        await bot.login(os.environ["DISCORD_TOKEN"])
        for id in [os.environ["CHANNEL_ID"], *groups]:
            try:
                boards[id] = Board(await bot.fetch_channel(int(id)))
            except (discord.NotFound, discord.Forbidden, ValueError):
                raise Refused(
                    f"Can't open channel {id}. Is your bot in that Discord, and can it see the channel?"
                ) from None
        tasks = [
            asyncio.create_task(bot.connect()),  # shows the bot as online
            *(asyncio.create_task(board.show()) for board in boards.values()),
            asyncio.create_task(read_again(http)),
            asyncio.create_task(stay_connected(http)),
        ]
        try:
            # None of them ends unless something is wrong. Stop then, and say
            # why, rather than leave a message that no longer changes.
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            for task in tasks:
                task.cancel()


if __name__ == "__main__":
    if missing := [name for name in ("ENUM_KEY", "DISCORD_TOKEN", "CHANNEL_ID") if not os.environ.get(name)]:
        sys.exit(", ".join(missing) + " not set. Copy .env.example to .env in this folder and fill it in.")
    DATA.mkdir(exist_ok=True)
    try:
        groups = json.loads(Path("channels.json").read_text()) if Path("channels.json").exists() else {}
        if not all(isinstance(names, list) for names in groups.values()):
            raise ValueError('put the names in brackets, as in ["EU 1"]')
    except (ValueError, AttributeError) as err:
        sys.exit(f"channels.json is not right: {err}")
    try:
        asyncio.run(main())
    except Refused as err:
        sys.exit(str(err))
    except discord.LoginFailure:
        sys.exit(
            "Discord refused DISCORD_TOKEN. In the developer portal choose Bot, then Reset Token, "
            "and put the new one in .env."
        )
    except discord.ConnectionClosed as err:
        sys.exit(
            f"Discord ended the connection (code {err.code}). 4004 means DISCORD_TOKEN is no longer valid"
        )
    except KeyboardInterrupt:
        pass
