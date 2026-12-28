"""Prints a line every time something happens on one of your game servers."""

import asyncio
import json
import os

import websockets

API = os.environ.get("ENUM_URL", "https://api.enum.gg")


async def main():
    # A key belongs to one project, so there is no project id to fill in.
    async with websockets.connect(
        API.replace("http", "ws", 1) + "/v1/stream",
        additional_headers={"Authorization": f"Bearer {os.environ['ENUM_KEY']}"},
    ) as ws:
        # Nothing arrives before you subscribe. This asks for every event of
        # every server in the project.
        await ws.send(json.dumps({"type": "subscribe"}))

        # From here on Enum sends a message whenever something changes. This loop
        # ends when the connection drops: "Catch up after a restart" stays on.
        async for raw in ws:
            message = json.loads(raw)
            match message["type"]:
                case "subscribed":
                    print("Connected. Waiting for something to change.", flush=True)
                case "event":
                    event = message["event"]
                    server = event["server"]
                    name = server["label"] or server["name"] or server["id"]
                    print(f"{event['type']}: {name}", flush=True)
                case "error":
                    raise SystemExit(message["message"])


asyncio.run(main())
