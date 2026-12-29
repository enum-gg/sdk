"""Always knows how your servers are, without asking again and again. Use it
under a status message, a website or a bot command."""

import asyncio
import json
import os
from datetime import datetime

import aiohttp

API = os.environ.get("ENUM_URL", "https://api.enum.gg")

# Every server as it is now, by id. This is what the rest of your program reads.
servers = {}


def show(server):
    players = server["players"]
    count = f"{players['current']} of {players['max']} players" if players else server["status"]
    name = server["label"] or server["name"] or server["id"]
    print(f"{name}: {count}, {server['map'] or 'no map'}", flush=True)


async def get(http, path):
    async with http.get(API + path) as answer:
        answer.raise_for_status()
        return await answer.json()


async def read_all(http):
    # Read them once, after connecting. Reading first would miss a change that
    # happens in between.
    cursor = ""
    while cursor is not None:
        page = await get(http, "/v1/servers?cursor=" + cursor if cursor else "/v1/servers")
        servers.update((server["id"], server) for server in page["servers"])
        cursor = page["nextCursor"]
    for server in servers.values():
        show(server)


async def apply(http, event):
    id, data = event["server"]["id"], event["data"]
    server = servers.get(id)
    # An event can be older than what you just read. Then you already have it.
    if server and server["lastCheckedAt"]:
        read = datetime.fromisoformat(server["lastCheckedAt"])
        if datetime.fromisoformat(event["recordedAt"]) < read:
            return
    match event["type"]:
        case "server.players_changed" if server and server["players"]:
            server["players"]["current"] = data["players"]
        case "server.map_changed" if server:
            server["map"] = data["current"]
        case "server.offline" if server:
            server["status"] = "sleeping" if data["reason"] == "sleeping" else "offline"
            server["players"] = None
        case "server.first_player" if server:
            pass  # nothing to change: the count comes with server.players_changed
        case _:
            # Back online, renamed, or new to you: read that one server again.
            await asyncio.sleep(2)  # it is there a moment after the event
            server = servers[id] = await get(http, "/v1/servers/" + id)
    show(server)


async def main():
    headers = {"Authorization": f"Bearer {os.environ['ENUM_KEY']}"}
    async with aiohttp.ClientSession(headers=headers) as http:
        # aiohttp does both the calls and the WebSocket. The heartbeat notices a
        # connection that died without a word.
        async with http.ws_connect(API + "/v1/stream", heartbeat=30) as ws:
            await ws.send_json({"type": "subscribe"})
            async for raw in ws:
                message = json.loads(raw.data)
                match message["type"]:
                    case "subscribed":
                        await read_all(http)
                    case "event":
                        await apply(http, message["event"])
                    case "error":
                        raise SystemExit(message["message"])


asyncio.run(main())
