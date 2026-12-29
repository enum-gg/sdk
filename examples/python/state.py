"""Always knows how your servers are, without asking again and again. Use it
under a status message, a website or a bot command."""

import asyncio
from collections.abc import Mapping

from enum_gg import EnumClient, Event, Server

api = EnumClient()

# With track, the SDK reads your servers once when it connects. After that the
# events change them, and stream.servers is always how things are now.
stream = api.stream(track=True)


def show(server: Server) -> None:
    players = server.players
    now = f"{players.current} of {players.max} players" if players else server.status
    print(f"{server.label or server.name or server.id}: {now}, {server.map or 'no map'}", flush=True)


known: set[str] = set()


# "servers" is the first read, and one more every 10 minutes to notice servers you
# added or removed.
@stream.on("servers")
def read(servers: Mapping[str, Server]) -> None:
    for id, server in servers.items():
        if id not in known:
            show(server)
    known.update(servers)


# By the time your code gets an event, stream.servers has the change in it.
@stream.on("event")
def changed(event: Event) -> None:
    if server := stream.servers.get(event.server.id):
        show(server)


asyncio.run(stream.run())
