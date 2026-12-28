"""Always knows who is on your servers. It reads the names once, and events say
who joined and who left."""

import asyncio
import json
import os
from datetime import datetime

import aiohttp

API = os.environ.get("ENUM_URL", "https://api.enum.gg")

# Joins and leaves come only when you ask for them by name.
EVENTS = ["server.players_joined", "server.players_left", "server.online", "server.offline"]

# Who is on each server now, by server id. The rest of your program reads this.
lists = {}


# Not every game sends names, and an owner can have them hidden. Then state says so
# and there is only a count. Players choose their names: before you put one in a
# Discord message, escape it and turn mentions off.
def show(server):
    who = lists[server["id"]]
    name = server["label"] or server["name"] or server["id"]
    if who["state"] == "known":
        return f"{name}: {', '.join(player['name'] for player in who['players'])}"
    return f"{name}: {who['count'] or 0} players"


async def get(http, path):
    async with http.get(API + path) as answer:
        answer.raise_for_status()
        return await answer.json()


async def read(http, id):
    who = await get(http, f"/v1/servers/{id}/players")
    # Bots are in the list too, and no event says when one comes or goes.
    who["players"] = [player for player in who["players"] if not player["bot"]]
    lists[id] = who


async def read_all(http):
    # Once, after connecting. Reading first would miss who joins in between. A
    # project has at most 50 servers, so one page has them all.
    page = await get(http, "/v1/servers")
    for server in page["servers"]:
        await read(http, server["id"])
        print(show(server), flush=True)


async def apply(http, event):
    server, data = event["server"], event["data"]
    if event["type"] == "server.offline":
        lists[server["id"]] = {"state": "offline", "count": None, "players": [], "asOf": None}
        return
    if event["type"] == "server.online":
        await asyncio.sleep(2)  # the list is there a moment after the event
        await read(http, server["id"])
        return
    who = lists.get(server["id"])
    # An event can be older than the list you just read. Then it is in there already.
    if who and who["asOf"]:
        if datetime.fromisoformat(event["occurredAt"]) <= datetime.fromisoformat(who["asOf"]):
            return
    joined = event["type"] == "server.players_joined"
    if who and who["state"] in ("known", "empty") and data["names"] is not None:
        for name in data["names"]:
            if joined:
                who["players"].append({"name": name})
            elif gone := next((p for p in who["players"] if p["name"] == name), None):
                who["players"].remove(gone)
        who["count"], who["state"] = data["players"], "known" if data["players"] else "empty"
    else:
        # No names: we do not know them, or more than 20 moved at once. This is the
        # one time to read the list again.
        await read(http, server["id"])
    moved = ", ".join(data["names"] or []) or f"{data['count']} players"
    print(f"{moved} {'joined' if joined else 'left'}. {show(server)}", flush=True)


async def main():
    headers = {"Authorization": f"Bearer {os.environ['ENUM_KEY']}"}
    async with aiohttp.ClientSession(headers=headers) as http:
        # The heartbeat notices a connection that died without a word. "Catch up after a
        # restart" shows how to connect again: read every list again when you do.
        async with http.ws_connect(API + "/v1/stream", heartbeat=30) as ws:
            await ws.send_json({"type": "subscribe", "events": EVENTS})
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
