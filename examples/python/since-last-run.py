"""Prints what happened since the last time you ran it, and stops. For a daily
report, or for code that a schedule starts, such as cron or GitHub Actions."""

import json
import os
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

API = os.environ.get("ENUM_URL", "https://api.enum.gg")
LAST_RUN = Path("last-run.txt")


def events(after):
    path = "/v1/events" + (f"?after={urllib.parse.quote(after)}" if after else "")
    request = urllib.request.Request(API + path)
    request.add_header("Authorization", f"Bearer {os.environ['ENUM_KEY']}")
    # Name your program. Python's own name is refused by many websites.
    request.add_header("User-Agent", "my-daily-report/1.0")
    with urllib.request.urlopen(request, timeout=30) as answer:
        return json.load(answer)


# Where the last run stopped. The first run has none, so it only learns where now
# is.
after = LAST_RUN.read_text() if LAST_RUN.exists() else None
if not after:
    print("First run. The next one shows what happened in between.")

try:
    # One page has up to 100 events. hasMore says whether to ask again.
    more = True
    while more:
        page = events(after)
        for event in page["events"]:
            server = event["server"]
            when = event["occurredAt"][:16].replace("T", " ")
            print(f"{when} {event['type']}: {server['label'] or server['name'] or server['id']}")
        after, more = page["cursor"], page["hasMore"]
except urllib.error.HTTPError as err:
    # We keep 7 days. After a longer break, start again from now.
    if err.code != 410:
        raise
    print("The last run was over 7 days ago. Starting again from now.")
    after = events(None)["cursor"]

LAST_RUN.write_text(after)
