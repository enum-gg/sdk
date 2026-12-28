"""A live scoreboard, for every server that sends scores. The server says whether it
does, so there is no list of games here."""

import asyncio
import json
import os
import time

import aiohttp

API = os.environ.get("ENUM_URL", "https://api.enum.gg")

servers = {}  # your servers, by id
read_at = {}  # when a list that was too long to send was last read


def name_of(server):
    return server["label"] or server["name"] or server["id"]


# A score is what the game calls it: kills in one, points in another. None means it
# did not say, which is not 0.
def row(player):
    return player["name"] if player["score"] is None else f"{player['name']} {player['score']}"


# The five best, without bots. Players choose their names: before you put one in a
# Discord message, escape it and turn mentions off.
def show(server, players):
    people = [player for player in players if not player["bot"]]
    best = sorted(people, key=lambda player: player["score"] or 0, reverse=True)[:5]
    return f"{name_of(server)}: {', '.join(map(row, best))}"


async def get(http, path):
    async with http.get(API + path) as answer:
        answer.raise_for_status()
        return await answer.json()


async def read_all(http):
    # Once, after connecting. A project has at most 50 servers, so one page has them all.
    for server in (await get(http, "/v1/servers"))["servers"]:
        servers[server["id"]] = server
        # What this server can give, also while it is off or empty.
        if "player_score" not in server["capabilities"]:
            print(f"{name_of(server)}: sends no scores", flush=True)
            continue
        now = await get(http, f"/v1/servers/{server['id']}/players")
        print(show(server, now["players"]), flush=True)


async def scored(http, event):
    id, rows = event["server"]["id"], event["data"]["rows"]
    if id not in servers:
        servers[id] = await get(http, f"/v1/servers/{id}")  # added since
    if "player_score" not in servers[id]["capabilities"]:
        return  # a ping or a team changed
    if rows is None:
        # Too many players for one message. Read the list, at most once a minute.
        if time.monotonic() - read_at.get(id, -60) < 60:
            return
        read_at[id] = time.monotonic()
        rows = (await get(http, f"/v1/servers/{id}/players"))["players"]
    print(show(servers[id], rows), flush=True)  # here a bot edits its message


async def main():
    headers = {"Authorization": f"Bearer {os.environ['ENUM_KEY']}"}
    async with aiohttp.ClientSession(headers=headers) as http:
        # The heartbeat notices a connection that died without a word. "Catch up after a
        # restart" shows how to connect again: read every list again when you do.
        async with http.ws_connect(API + "/v1/stream", heartbeat=30) as ws:
            # Scores come only when you ask for them by name.
            await ws.send_json({"type": "subscribe", "events": ["server.scoreboard_changed"]})
            async for raw in ws:
                message = json.loads(raw.data)
                match message["type"]:
                    case "subscribed":
                        await read_all(http)
                    case "event":
                        await scored(http, message["event"])
                    case "error":
                        raise SystemExit(message["message"])


asyncio.run(main())
