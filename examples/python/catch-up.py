"""Gets the events it missed while it was off, up to 7 days back. Stop it, let
something happen, and start it again."""

import asyncio
import sys

from enum_gg import EnumClient, EnumError, Event, FileCursor, Server

api = EnumClient()

# The cursor is the id of the last event you handled. Here it lives in a file, so
# a restart carries on from it.
stream = api.stream(cursor=FileCursor("cursor.txt"))


# It is saved after this function finishes. If your program crashes halfway, you
# get the same event again instead of losing it.
@stream.on("event")
async def happened(event: Event) -> None:
    server = event.server
    print(f"{event.type}: {server.label or server.name or server.id}", flush=True)


# Missed events come first, in order, and then live ones. Player counts are the
# exception: an old count is of no use, so they are never sent late.
@stream.on("connected")
def connected() -> None:
    print("Connected.", flush=True)


@stream.on("disconnected")
def disconnected() -> None:
    print("Disconnected, trying again.", flush=True)


# Away for more than 7 days: the events are gone, so you get every server as it is
# now.
@stream.on("resync")
def resync(servers: list[Server]) -> None:
    print(f"Away too long. You have {len(servers)} servers.", flush=True)


# Mistakes in the code above come here too. Two things need no line: a try that did
# not reach us, and a refused key, which ends the program below.
@stream.on("error")
def failed(err: Exception) -> None:
    if not isinstance(err, EnumError) or err.code not in ("unreachable", "invalid_key"):
        print(repr(err), file=sys.stderr, flush=True)


# A dropped connection comes back. A revoked key does not.
try:
    asyncio.run(stream.run())
except EnumError as err:
    sys.exit(str(err))
