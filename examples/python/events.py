"""Says in a Discord channel when one of your game servers goes down, comes back
or gets its first player. After a restart it carries on where it stopped."""

import asyncio
import os
import re
import sys

import aiohttp  # comes with enum-gg
from enum_gg import EnumClient, EnumError, Event, EventServer, FileCursor, OfflineEvent

api = EnumClient()
stream = api.stream(cursor=FileCursor("cursor.txt"))


# Strangers write server names, so they must not format text or make links.
def name_of(server: EventServer) -> str:
    return re.sub(r"([\\*_~`|<>\[\]()#:])", r"\\\1", server.label or server.name or server.id)


async def announce(text: str) -> None:
    """Posts to the channel webhook in DISCORD_WEBHOOK, or prints."""
    print(text, flush=True)
    webhook = os.environ.get("DISCORD_WEBHOOK")
    if not webhook:
        return
    # Nothing in a name may ping anybody either.
    body = {"content": text, "allowed_mentions": {"parse": []}}
    for _ in range(3):
        async with aiohttp.request("POST", webhook, json=body) as answer:
            if answer.ok:
                return
            print("Discord refused the message:", answer.status, file=sys.stderr, flush=True)
            if answer.status != 429:
                return
            # Too many messages at once. Discord says how long to wait.
            await asyncio.sleep(min(float(answer.headers.get("Retry-After", 1)), 30))


@stream.on("connected")
def connected() -> None:
    print("Connected. Waiting for something to change.", flush=True)


@stream.on("server.offline")
async def offline(event: OfflineEvent) -> None:
    # A free host putting an empty server to sleep is not an outage.
    if event.data.reason != "sleeping":
        await announce(f"{name_of(event.server)} went offline")


@stream.on("server.online")
async def online(event: Event) -> None:
    await announce(f"{name_of(event.server)} is online")


# Comes when somebody joins a server that was empty for 10 minutes.
@stream.on("server.first_player")
async def first_player(event: Event) -> None:
    await announce(f"Someone is playing on {name_of(event.server)}")


# A dropped connection comes back on its own. A revoked key does not. What goes
# wrong on the way is logged, because there is no handler for "error" here.
try:
    asyncio.run(stream.run())
except EnumError as err:
    sys.exit(str(err))
except KeyboardInterrupt:
    pass
