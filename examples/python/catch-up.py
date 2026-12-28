"""Gets the events it missed while it was off, up to 7 days back. Stop it, let
something happen, and start it again."""

import asyncio
import json
import os
import random
from pathlib import Path

import websockets

API = os.environ.get("ENUM_URL", "https://api.enum.gg")

# The cursor is the id of the last event you handled. Here it lives in a file, so
# a restart carries on from it.
CURSOR = Path("cursor.txt")


def save(cursor):
    # Replace the file in one step, so a crash never leaves half an id in it.
    new = CURSOR.with_suffix(".new")
    new.write_text(cursor)
    new.replace(CURSOR)


async def handle(event):
    server = event["server"]
    print(f"{event['type']}: {server['label'] or server['name'] or server['id']}", flush=True)


async def listen():
    async with websockets.connect(
        API.replace("http", "ws", 1) + "/v1/stream",
        additional_headers={"Authorization": f"Bearer {os.environ['ENUM_KEY']}"},
    ) as ws:
        # Missed events come first, in order, and then live ones. Player counts
        # are the exception: an old count is of no use, so they are never late.
        after = CURSOR.read_text() if CURSOR.exists() else None
        await ws.send(json.dumps({"type": "subscribe", "after": after}))
        async for raw in ws:
            message = json.loads(raw)
            match message["type"]:
                case "subscribed":
                    print("Connected.", flush=True)
                    save(message["cursor"])
                case "event":
                    # Save after the work, not before. If your program crashes
                    # halfway, you get the same event again instead of losing it.
                    await handle(message["event"])
                    save(message["event"]["id"])
                case "resync_required":
                    # Away for more than 7 days, so the events are gone. Read
                    # /v1/servers to see how things are now.
                    print("Away too long. Starting again from now.", flush=True)
                    save(message["cursor"])
                case "error":
                    raise SystemExit(message["message"])


async def main():
    wait = 1
    while True:
        try:
            await listen()
        except websockets.InvalidStatus as err:
            # A wrong key stays wrong, so stop. Anything else may pass.
            if err.response.status_code in (401, 403):
                raise SystemExit("Check ENUM_KEY, and that the key can receive events") from None
        except websockets.ConnectionClosed as err:
            if err.rcvd and err.rcvd.code == 4001:
                raise SystemExit("The key was revoked or has expired") from None
            wait = 1
        except (OSError, websockets.WebSocketException):
            pass
        print("Disconnected, trying again.", flush=True)
        # Wait longer each time, and not exactly as long as everybody else.
        await asyncio.sleep(wait * random.uniform(0.5, 1))
        wait = min(wait * 2, 30)


asyncio.run(main())
