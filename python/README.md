# enum-gg

Live game server events and status for your own Discord bot, dashboard or script.
Enum checks your servers about every 30 seconds and tells your code when one goes
offline, comes back, changes map or gets a player.

Works with Steam games such as Rust, Counter-Strike 2, Garry's Mod, ARK and Valheim,
and with FiveM, RedM, Minecraft Java and Bedrock, Palworld, SCUM, Assetto Corsa and
more. The API is free.

Fully typed, for asyncio. Needs Python 3.11 or newer. Its one dependency is aiohttp,
which discord.py already installs.

It is not on PyPI yet, so do not install it by name. This gets it from here:

```sh
pip install "enum-gg @ https://github.com/enum-gg/sdk/archive/refs/tags/go/v0.7.0.zip#subdirectory=python"
```

Create a project and a key at [enum.gg/console/developers](https://enum.gg/console/developers).

Save this as `bot.py`, set `ENUM_KEY` to your key, and run `python bot.py`:

```python
import asyncio

from enum_gg import EnumClient, FileCursor


async def main():
    async with EnumClient() as api:
        stream = api.stream(cursor=FileCursor("cursor.txt"))

        @stream.on("connected")
        def connected():
            print("Connected. Waiting for something to change.")

        @stream.on("server.offline")
        async def offline(event):
            if event.data.reason != "sleeping":  # its host stopped it, not an outage
                print(event.server.label or event.server.name, "went offline")

        @stream.on("server.map_changed")
        async def map_changed(event):
            print(event.server.label or event.server.name, "is now on", event.data.current)

        await stream.run()


asyncio.run(main())
```

The import is `enum_gg`, because `enum` is a part of Python.

| Event | When | In `data` |
|---|---|---|
| `server.online` | It answers again | |
| `server.offline` | No answer for at least 3 minutes, or its host stopped it | `reason`: `unreachable` or `sleeping` |
| `server.map_changed` | The map changed | `previous`, `current` |
| `server.mode_changed` | The game mode changed | `previous`, `current` |
| `server.version_changed` | The server was updated | `previous`, `current` |
| `server.renamed` | The server changed its name | `previous`, `current` |
| `server.first_player` | Somebody joined after nobody had been on for 10 minutes | `players`, `empty_since` |
| `server.players_changed` | The number of players changed | `previous_players`, `players` |
| `server.players_joined` | Somebody joined | `names`, `count`, `players` |
| `server.players_left` | Somebody left | `names`, `count`, `players` |
| `server.scoreboard_changed` | A score, ping or team changed | `rows`, `players` |

The last four are live only: they are not sent again after your bot was away. The number
of players is what the game reports, and some games count bots.

Names are the ones in the [API reference](https://enum.gg/docs/developers), written the
Python way: `lastCheckedAt` is `last_checked_at`, and times are `datetime` in UTC.

## In a Discord bot

`run()` stays until the stream is closed. A bot has something else to run, so use
`connect()`: it returns once events are flowing, and they go on in the background, in the
event loop of discord.py. Start it in `setup_hook`.

```python
import os

import discord
from enum_gg import EnumClient


class Bot(discord.Client):
    async def setup_hook(self):
        self.api = EnumClient()
        self.stream = self.api.stream()
        self.stream.on("server.offline")(self.server_offline)
        await self.stream.connect()

    async def server_offline(self, event):
        channel = await self.fetch_channel(int(os.environ["CHANNEL_ID"]))
        name = discord.utils.escape_markdown(event.server.label or event.server.name or event.server.id)
        await channel.send(f"{name} went offline", allowed_mentions=discord.AllowedMentions.none())

    async def close(self):
        await self.api.close()
        await super().close()


Bot(intents=discord.Intents.none()).run(os.environ["DISCORD_TOKEN"])
```

## Show the current state without asking for it

With `track=True` the stream keeps `stream.servers` up to date for you. It reads
your servers once when it connects, then changes them as events arrive. There is
nothing to poll, and your bot knows about a change as soon as we do. Every 10
minutes it reads them again, only to notice servers you added or removed, and the
`servers` handler tells you.

```python
stream = api.stream(track=True)


@stream.on("event")
async def changed(event):
    if server := stream.servers.get(event.server.id):
        print(server.label or server.name, server.status, server.map, server.players)


await stream.connect()
print("Watching", len(stream.servers), "servers.")
```

The key must be allowed to receive events and read servers.

## Who is on

Add `players=True` and the stream also keeps `stream.players`: the names of who is on
each server. They are read once and then changed by events, so there is nothing to poll.

```python
stream = api.stream(track=True, players=True)


@stream.on("server.players_joined")
async def joined(event):
    print(event.data.names, "joined.", stream.players[event.server.id].count, "on now")


await stream.connect()
for server_id, who in stream.players.items():
    print(server_id, who.state, [player.name for player in who.players])
```

`state` says why a list has no names: `empty`, `count_only` (the game does not send them),
`hidden`, `offline` or `unknown`. `data.names` is `None` when more than 20 players moved at
once, and `stream.players` is right even then. Players choose their names, so escape them
and turn mentions off before they go in a Discord message. For a single look, use
`await api.get_players(server_id)`.

For scores, pings and teams, add `scores=True`. Ask the server whether it has them, so
you need no list of games:

```python
stream = api.stream(track=True, players=True, scores=True)


@stream.on("server.scoreboard_changed")
async def scores(event):
    who = stream.players[event.server.id]
    if "player_score" in stream.servers[event.server.id].capabilities:
        draw_scoreboard(who.players)
    else:
        draw_names(who.players)
```

`None` means the game does not say, and never 0. So write `if player.score is not None`.

## A player chart for Discord

`chart_url` gives the address of a picture of the last 24 hours. Enum draws and hosts it,
and it needs no key.

```python
from enum_gg import chart_url

embed = discord.Embed(title="Players today")
embed.set_image(url=chart_url(server, size="large", color="57f287", version=event.id))
```

Discord keeps a picture for as long as its address is the same. `version` changes the
address. Left out, it is the current minute.

## What the stream does for you

- **Reconnects** by itself, and notices a connection that died without a word.
- **Catches up.** With a `cursor`, events except the ones about players from the last 7 days
  that your bot missed while it was off arrive first, in order.
- **Loses nothing.** Handlers run one at a time and the cursor moves only after
  yours has finished. If your bot crashes in the middle, that one event comes again,
  with the same `id`.
- **Tells you when it could not.** If you were away longer than 7 days, `resync` hands
  you every server as it is now.

A handler that raises is reported to `error` and the next event still runs. So is one
that takes over a minute, because later events wait for it. Without an `error` handler,
these go to the `enum_gg` logger.

`await stream.close()` stops after the event being handled. Cancelling `run()`, which
Ctrl+C does, stops at once, and that event comes again next time.

## Read and change servers

Adding and removing needs a key that can add and remove servers.

```python
servers = await api.list_servers()
server = await api.add_server("your.server.address:27015", label="EU 1")
uptime = await api.get_uptime(server.id)
print(uptime.percent_7d)
await api.remove_server(server.id)
```

Failures are an `EnumError` with a `code`, a `status` and a message for you to read:

| `code` | What to do |
|---|---|
| `invalid_key`, `missing_scope` | Check the key and what it may do |
| `invalid_request`, `not_found`, `address_not_public` | Fix the call. The message says what is wrong |
| `no_answer` | The server you are adding did not answer. Check its address and that it is running |
| `server_limit` | Your project has all 50 servers it can have. Remove one first |
| `cursor_expired` | The events you asked for are gone. Read the servers, then start from now |
| `rate_limited` | Wait `retry_after` seconds |
| `unavailable`, `internal`, `unreachable` | Our side or the network. Try again later |
| `invalid_message`, `unknown_server`, `unknown_event_type` | The stream refused its options |

The package already waits and tries a few times where that helps.

## Webhooks

Check the signature on the raw body before you trust it. This is FastAPI. Any framework
works, as long as you pass the body before it is parsed.

```python
import os

from enum_gg import WebhookError, verify_webhook
from fastapi import BackgroundTasks, FastAPI, Request, Response

app = FastAPI()


@app.post("/enum")
async def enum_webhook(request: Request, background: BackgroundTasks):
    try:
        event = verify_webhook(
            secret=os.environ["ENUM_WEBHOOK_SECRET"],
            headers=request.headers,
            body=await request.body(),
        )
    except WebhookError as err:
        print(err)
        return Response(status_code=400)
    if event.type == "server.offline":
        background.add_task(tell_everybody, event.server.label or event.server.name)
    return Response(status_code=204)  # answer first, then do the slow part
```

## AI assistants

Ask one about your servers over MCP. In Claude Code:

```sh
claude mcp add --transport http enum https://api.enum.gg/mcp --header "Authorization: Bearer $ENUM_KEY"
```

Full guide: [enum.gg/docs/developers](https://enum.gg/docs/developers), also as
[Markdown](https://enum.gg/docs/developers.md) for coding assistants.

## Free, with credit

This package is MIT licensed. The Enum API is free. In return, if other people
see the data, show "Powered by enum.gg" in one place they can find: the status
message, the bot's profile or the channel's topic. On a website, make it a link.
The [terms](https://enum.gg/terms) have the details.
