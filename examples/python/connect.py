"""Prints a line every time something happens on one of your game servers."""

import asyncio

from enum_gg import EnumClient, Event

# Reads your API key from ENUM_KEY. A key belongs to one project, so there is no
# project id to fill in.
api = EnumClient()
stream = api.stream()


@stream.on("connected")
def connected() -> None:
    print("Connected. Waiting for something to change.", flush=True)


# "event" is every event. To get one kind only, write its type here, such as
# "server.offline".
@stream.on("event")
def happened(event: Event) -> None:
    server = event.server
    print(f"{event.type}: {server.label or server.name or server.id}", flush=True)


# From here on Enum calls the code above. If the connection drops, the SDK
# connects again by itself.
asyncio.run(stream.run())
