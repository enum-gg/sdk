"""Shows how much of the time each of your servers was online."""

import asyncio
import sys

from enum_gg import EnumClient, EnumError


# A figure is None until Enum has watched the server for that whole period. Say so,
# because 0% would be wrong.
def percent(number: float | None) -> str:
    return "not known yet" if number is None else f"{number}%"


async def main() -> None:
    async with EnumClient() as api:
        for server in await api.list_servers():
            up = await api.get_uptime(server.id)
            print(
                f"{server.label or server.name or server.id}: "
                f"24 hours {percent(up.percent_24h)}, "
                f"7 days {percent(up.percent_7d)}, "
                f"30 days {percent(up.percent_30d)}"
            )


# code is for your program, the message is for you.
try:
    asyncio.run(main())
except EnumError as err:
    sys.exit(f"{err} ({err.code})")
