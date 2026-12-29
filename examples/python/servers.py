"""Lists your servers, with their status and players. With an address it adds that
server first:

python3 servers.py your.server.address:27015
"""

import asyncio
import sys

from enum_gg import EnumClient, EnumError


async def main() -> None:
    async with EnumClient() as api:
        if len(sys.argv) > 1:
            # Waits for the server to answer, which can take half a minute.
            added = await api.add_server(sys.argv[1])
            print("Added", added.id)

        for server in await api.list_servers():
            line = f"{server.label or server.name or server.id}: {server.status}"
            if server.players:  # None unless the server is online
                line += f", {server.players.current} of {server.players.max} players"
            print(line)


# code is for your program, the message is for you.
try:
    asyncio.run(main())
except EnumError as err:
    sys.exit(f"{err} ({err.code})")
