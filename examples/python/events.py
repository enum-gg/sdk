"""Says in a Discord channel when one of your game servers goes down, comes back
or gets its first player. After a restart it carries on where it stopped."""

import asyncio
import json
import os
import random
import re
import sys
import time
import urllib.error
import urllib.request

import websockets

API = os.environ.get("ENUM_URL", "https://api.enum.gg")
CURSOR_FILE = "cursor.txt"  # the last event we handled


class Refused(Exception):
    """Trying again will not help."""


async def handle(event):
    server, data = event["server"], event["data"]
    # Strangers write server names, so they must not format text or make links.
    name = re.sub(r"([\\*_~`|<>\[\]()#:])", r"\\\1", server["label"] or server["name"] or server["id"])
    match event["type"]:
        # A free host putting an empty server to sleep is not an outage.
        case "server.offline" if data["reason"] != "sleeping":
            await announce(f"{name} went offline")
        case "server.online":
            await announce(f"{name} is online")
        # Comes when somebody joins a server that was empty for 10 minutes.
        case "server.first_player":
            await announce(f"Someone is playing on {name}")


async def announce(text):
    """Posts to the channel webhook in DISCORD_WEBHOOK, or prints."""
    print(text, flush=True)
    url = os.environ.get("DISCORD_WEBHOOK")
    if not url:
        return
    # Nothing in a name may ping anybody either.
    body = json.dumps({"content": text, "allowed_mentions": {"parse": []}}).encode()
    # Discord refuses Python's own User-Agent.
    headers = {"Content-Type": "application/json", "User-Agent": "DiscordBot (https://enum.gg, 1.0)"}
    request = urllib.request.Request(url, body, headers)
    for _ in range(3):
        try:
            # In a thread, so a slow answer does not hold up the connection.
            await asyncio.to_thread(lambda: urllib.request.urlopen(request, timeout=10).close())
            return
        except urllib.error.HTTPError as err:
            print("Discord refused the message:", err.code, flush=True)
            if err.code != 429:
                return
            # Too many messages at once. Discord says how long to wait.
            await asyncio.sleep(min(float(err.headers.get("Retry-After", 1)), 30))
        except OSError:
            print("Discord did not answer", flush=True)
            return


async def listen():
    # The library sends pings, so a connection that died without a word ends too.
    async with websockets.connect(
        API.replace("http", "ws", 1) + "/v1/stream",
        additional_headers={"Authorization": f"Bearer {os.environ['ENUM_KEY']}"},
    ) as ws:
        await ws.send(json.dumps({"type": "subscribe", "after": load()}))
        async for raw in ws:
            message = json.loads(raw)
            match message["type"]:
                case "error":
                    raise Refused(message["message"])
                case "subscribed":
                    print("Connected. Waiting for something to change.", flush=True)
                    save(message["cursor"])
                case "resync_required":
                    print("Away for over 7 days. Read /v1/servers to see how things are now.", flush=True)
                    save(message["cursor"])
                case "event":
                    await handle(message["event"])
                    save(message["event"]["id"])


def load():
    try:
        with open(CURSOR_FILE) as file:
            return file.read() or None
    except FileNotFoundError:
        return None


def save(cursor):
    """Replaces the file in one step, so a crash never leaves half an id."""
    with open(CURSOR_FILE + ".new", "w") as file:
        file.write(cursor)
    os.replace(CURSOR_FILE + ".new", CURSOR_FILE)


async def main():
    wait = 1
    while True:
        started, least = time.monotonic(), 0
        try:
            await listen()
            reason = "the connection closed"
        except websockets.InvalidStatus as err:
            if err.response.status_code in (401, 403):
                raise Refused("Check ENUM_KEY, and that the key can receive events") from None
            reason = err
        except websockets.ConnectionClosed as err:
            if err.rcvd and err.rcvd.code == 4001:
                raise Refused("The key was revoked or has expired") from None
            if err.rcvd and err.rcvd.code == 1013:
                least = 10  # Enum is busy
            reason = err
        except (OSError, websockets.WebSocketException) as err:
            reason = err
        if time.monotonic() - started > 60:
            wait = 1
        print("Disconnected, trying again:", reason, flush=True)
        # Spread out, so everybody does not come back at once.
        await asyncio.sleep(max(least, wait / 2) + random.uniform(0, wait / 2))
        wait = min(wait * 2, 30)


if __name__ == "__main__":
    if not os.environ.get("ENUM_KEY"):
        sys.exit("Set ENUM_KEY first")
    try:
        asyncio.run(main())
    except Refused as err:
        sys.exit(str(err))
    except KeyboardInterrupt:
        pass
