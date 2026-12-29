"""A live scoreboard, for every server that sends scores. The server says whether it
does, so there is no list of games here."""

import asyncio

from enum_gg import EnumClient, Player, ScoreboardEvent, Server

api = EnumClient()

# With scores, stream.players always holds the names and scores of now. It is a
# message per server about every 30 seconds, so only ask for it to draw scores.
stream = api.stream(track=True, players=True, scores=True)


# A score is what the game calls it: kills in one, points in another. None means it
# did not say, which is not 0.
def row(player: Player) -> str:
    return player.name if player.score is None else f"{player.name} {player.score}"


# capabilities is what this server can give, also while it is off or empty.
def has_scores(server: Server) -> bool:
    return "player_score" in server.capabilities


# The five best, without bots. Players choose their names: before you put one in a
# Discord message, escape it and turn mentions off.
def show(server: Server) -> str:
    name = server.label or server.name or server.id
    if not has_scores(server):
        return f"{name}: sends no scores"
    who = stream.players.get(server.id)
    people = [player for player in who.players if not player.bot] if who else []
    best = sorted(people, key=lambda player: player.score or 0, reverse=True)[:5]
    return f"{name}: {', '.join(map(row, best))}"


@stream.on("connected")
def connected() -> None:
    for server in stream.servers.values():
        print(show(server), flush=True)


# Sent after a check that found a score changed. Here a bot edits its message.
@stream.on("server.scoreboard_changed")
def scored(event: ScoreboardEvent) -> None:
    server = stream.servers.get(event.server.id)
    if server and has_scores(server):
        print(show(server), flush=True)


asyncio.run(stream.run())
