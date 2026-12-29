"""Puts a chart of the last day's players in a Discord channel, and keeps it up to
date. Enum draws the picture and hosts it."""

import asyncio
import os
import time
from collections.abc import Mapping

import aiohttp  # comes with enum-gg
from enum_gg import EnumClient, PlayersEvent, Server, chart_url

api = EnumClient()
stream = api.stream(track=True)
webhook = os.environ.get("DISCORD_WEBHOOK")
posted: dict[str, str] = {}  # server id -> its Discord message
edited: dict[str, float] = {}  # server id -> when we last changed that message


def name_of(server: Server) -> str:
    return server.label or server.name or server.id


# The address works without your key, so Discord can load it. Discord keeps a picture
# for as long as its address stays the same, so each new chart needs a new version.
# The id of an event is one.
def chart(server: Server, version: str | None = None) -> str:
    return chart_url(server, size="medium", background="dark", color="57f287", hours=24, version=version)


async def send(method: str, url: str, server: Server, version: str | None = None) -> str:
    embed = {"title": name_of(server), "image": {"url": chart(server, version)}}
    body = {"embeds": [embed], "allowed_mentions": {"parse": []}}
    while True:
        async with aiohttp.request(method, url, json=body) as answer:
            if answer.ok:
                message: dict[str, str] = await answer.json()
                return message["id"]
            if answer.status != 429:
                raise RuntimeError(f"Discord refused the message: {answer.status}")
            # Too many messages at once. Discord says how long to wait.
            await asyncio.sleep(float(answer.headers.get("Retry-After", 1)))


# One message for each server, also for one you add later. Without a webhook you get
# the addresses, to open in a browser.
@stream.on("servers")
async def post(servers: Mapping[str, Server]) -> None:
    for id, server in servers.items():
        if not webhook:
            print(f"{name_of(server)}: {chart(server)}")
        elif id not in posted:
            posted[id] = await send("POST", f"{webhook}?wait=true", server)
            print(f"Posted the chart of {name_of(server)}", flush=True)
    if not webhook:
        await stream.close()


# Editing the message is enough for Discord to load the new picture. Once a minute is
# plenty for a chart, and keeps you far from Discord's limits.
@stream.on("server.players_changed")
async def update(event: PlayersEvent) -> None:
    id = event.server.id
    server = stream.servers.get(id)
    if not server or id not in posted or time.time() - edited.get(id, 0) < 60:
        return
    edited[id] = time.time()
    await send("PATCH", f"{webhook}/messages/{posted[id]}", server, event.id)
    print(f"{event.data.players} players now, new chart for {name_of(server)}", flush=True)


asyncio.run(stream.run())
