"""Puts a chart of the last day's players in a Discord channel, and keeps it up to
date. Enum draws the picture and hosts it."""

import asyncio
import json
import os
import time

import aiohttp

API = os.environ.get("ENUM_URL", "https://api.enum.gg")
KEY = {"Authorization": f"Bearer {os.environ['ENUM_KEY']}"}
WEBHOOK = os.environ.get("DISCORD_WEBHOOK")

servers = {}
posted = {}  # server id -> its Discord message, and when we last changed it


def name_of(server):
    return server["label"] or server["name"] or server["id"]


# The address works without your key, so Discord can load it. Discord keeps a picture
# for as long as its address stays the same, so each new chart needs a new v. The id
# of an event is one.
def chart(server, version):
    return f"{server['chartUrl']}?size=medium&background=dark&color=57f287&hours=24&v={version}"


async def send(http, method, url, server, version):
    embed = {"title": name_of(server), "image": {"url": chart(server, version)}}
    body = {"embeds": [embed], "allowed_mentions": {"parse": []}}
    while True:
        async with http.request(method, url, json=body) as answer:
            if answer.status != 429:
                answer.raise_for_status()
                return await answer.json()
            # Too many messages at once. Discord says how long to wait.
            await asyncio.sleep(float(answer.headers.get("Retry-After", 1)))


async def post_all(http):
    # One message for each server. Without a webhook you get the addresses, to open in
    # a browser. A project has at most 50 servers, so one page has them all.
    async with http.get(API + "/v1/servers", headers=KEY) as answer:
        answer.raise_for_status()
        page = await answer.json()
    now = int(time.time())
    for server in page["servers"]:
        if not WEBHOOK:
            print(f"{name_of(server)}: {chart(server, now)}")
            continue
        message = await send(http, "POST", WEBHOOK + "?wait=true", server, now)
        servers[server["id"]] = server
        posted[server["id"]] = {"message": message["id"], "at": 0}
        print(f"Posted the chart of {name_of(server)}", flush=True)


async def update(http, event):
    # Editing the message is enough for Discord to load the new picture. Once a minute
    # is plenty for a chart, and keeps you far from Discord's limits.
    id = event["server"]["id"]
    last = posted.get(id)
    if not last or time.time() - last["at"] < 60:
        return
    last["at"] = time.time()
    await send(http, "PATCH", f"{WEBHOOK}/messages/{last['message']}", servers[id], event["id"])
    print(f"{event['data']['players']} players now, new chart for {name_of(servers[id])}", flush=True)


async def main():
    async with aiohttp.ClientSession() as http:
        # The heartbeat notices a connection that died without a word. "Catch up after a
        # restart" shows how to connect again.
        async with http.ws_connect(API + "/v1/stream", headers=KEY, heartbeat=30) as ws:
            await ws.send_json({"type": "subscribe", "events": ["server.players_changed"]})
            async for raw in ws:
                message = json.loads(raw.data)
                match message["type"]:
                    case "subscribed":
                        await post_all(http)
                        if not WEBHOOK:
                            return
                    case "event":
                        await update(http, message["event"])
                    case "error":
                        raise SystemExit(message["message"])


asyncio.run(main())
