"""Run by a test that has the real API, which reads what this prints."""

import asyncio
import json
import signal

import aiohttp
from aiohttp import web

from enum_gg import (
    ChangeEvent,
    EnumClient,
    EnumError,
    PlayersEvent,
    RosterEvent,
    ScoreboardEvent,
    WebhookError,
    chart_url,
    verify_webhook,
)

SECRET = "whsec_c2VjcmV0c2VjcmV0c2VjcmV0c2VjcmV0"


def say(kind: str, value: object = None) -> None:
    print(json.dumps({"kind": kind, "value": value}), flush=True)


async def hook(request: web.Request) -> web.Response:
    try:
        event = verify_webhook(secret=SECRET, headers=request.headers, body=await request.read())
    except WebhookError:
        return web.Response(status=400)
    say("webhook", [event.id, event.type])
    return web.Response(status=204)


async def main() -> None:
    app = web.Application()
    app.router.add_post("/enum", hook)
    runner = web.AppRunner(app)
    await runner.setup()
    await web.TCPSite(runner, "127.0.0.1", 0).start()

    async with EnumClient() as client:
        [server] = await client.list_servers()
        say("server", (await client.get_server(server.id)).address)
        async with aiohttp.ClientSession() as http, http.get(chart_url(server, size="small")) as chart:
            say("chart", chart.content_type)
        say("uptime", (await client.get_uptime(server.id)).percent_30d)
        try:
            await client.get_server("nope")
        except EnumError as err:
            say("refused", err.code)

        stream = client.stream(track=True, players=True, scores=True)
        stream.on("disconnected")(lambda: say("disconnected"))

        @stream.on("server.map_changed")
        async def map_changed(event: ChangeEvent) -> None:
            say("map", stream.servers[event.server.id].map)

        @stream.on("server.players_changed")
        async def players(event: PlayersEvent) -> None:
            say("players", event.data.players)

        @stream.on("server.players_joined")
        async def joined(event: RosterEvent) -> None:
            say("on", [player.name for player in stream.players[event.server.id].players])

        @stream.on("server.scoreboard_changed")
        async def scores(event: ScoreboardEvent) -> None:
            say("scores", [player.score for player in stream.players[event.server.id].players])

        await stream.connect()
        say("connected", [player.name for player in stream.players[server.id].players])
        say("listening", runner.addresses[0][1])

        asked = asyncio.Event()
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, asked.set)
        await asked.wait()
        say("left", len((await client.list_events(after=stream.cursor)).events))
        try:
            await stream.run()
        except EnumError as err:
            say("ended", err.code)
    await runner.cleanup()


asyncio.run(main())
