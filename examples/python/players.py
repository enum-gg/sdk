"""Always knows who is on your servers. It reads the names once, and events say
who joined and who left."""

import asyncio

from enum_gg import EnumClient, EventServer, RosterEvent, Server

api = EnumClient()

# With players, the SDK reads who is on when it connects. After that the events
# change it, and stream.players is always who is on now.
stream = api.stream(track=True, players=True)


# Not every game sends names, and an owner can have them hidden. Then state says so
# and there is only a count. Players choose their names: before you put one in a
# Discord message, escape it and turn mentions off.
def show(server: Server | EventServer) -> str:
    name = server.label or server.name or server.id
    who = stream.players.get(server.id)
    if who and who.state == "known":
        return f"{name}: {', '.join(player.name for player in who.players)}"
    count = who.count if who else None
    return f"{name}: {count or 0} players"


@stream.on("connected")
def connected() -> None:
    for server in stream.servers.values():
        print(show(server), flush=True)


# names is None when we do not know them, or when more than 20 moved at once.
@stream.on("server.players_joined")
@stream.on("server.players_left")
def moved(event: RosterEvent) -> None:
    who = ", ".join(event.data.names or []) or f"{event.data.count} players"
    what = "joined" if event.type == "server.players_joined" else "left"
    print(f"{who} {what}. {show(event.server)}", flush=True)


asyncio.run(stream.run())
