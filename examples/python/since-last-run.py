"""Prints what happened since the last time you ran it, and stops. For a daily
report, or for code that a schedule starts, such as cron or GitHub Actions."""

import asyncio
from pathlib import Path

from enum_gg import EnumClient, EnumError

LAST_RUN = Path("last-run.txt")


async def main() -> None:
    # Where the last run stopped. The first run has none, so it only learns where now
    # is.
    after = LAST_RUN.read_text() if LAST_RUN.exists() else None
    if not after:
        print("First run. The next one shows what happened in between.")

    async with EnumClient() as api:
        try:
            # One page has up to 100 events. has_more says whether to ask again.
            more = True
            while more:
                page = await api.list_events(after=after)
                for event in page.events:
                    server = event.server
                    name = server.label or server.name or server.id
                    print(f"{event.occurred_at:%Y-%m-%d %H:%M} {event.type}: {name}")
                after, more = page.cursor, page.has_more
        except EnumError as err:
            # We keep 7 days. After a longer break, start again from now.
            if err.code != "cursor_expired":
                raise
            print("The last run was over 7 days ago. Starting again from now.")
            page = await api.list_events()
    LAST_RUN.write_text(page.cursor)


asyncio.run(main())
