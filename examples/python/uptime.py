"""Shows how much of the time each of your servers was online."""

import json
import os
import urllib.error
import urllib.parse
import urllib.request

API = os.environ.get("ENUM_URL", "https://api.enum.gg")


def get(path):
    request = urllib.request.Request(API + path)
    request.add_header("Authorization", f"Bearer {os.environ['ENUM_KEY']}")
    # Name your program. Python's own name is refused by many websites.
    request.add_header("User-Agent", "my-uptime-report/1.0")
    with urllib.request.urlopen(request, timeout=30) as answer:
        return json.load(answer)


def percent(number):
    # A figure is None until Enum has watched the server for that whole period.
    # Say so, because 0% would be wrong.
    return "not known yet" if number is None else f"{number}%"


def main():
    # One page has up to 100 servers. nextCursor is None on the last one.
    path = "/v1/servers"
    while path:
        page = get(path)
        for server in page["servers"]:
            up = get(f"/v1/servers/{server['id']}/uptime")
            print(
                f"{server['label'] or server['name'] or server['id']}: "
                f"24 hours {percent(up['percent24h'])}, "
                f"7 days {percent(up['percent7d'])}, "
                f"30 days {percent(up['percent30d'])}"
            )
        after = page["nextCursor"]
        path = after and "/v1/servers?cursor=" + urllib.parse.quote(after)


try:
    main()
except urllib.error.HTTPError as err:
    # error is for your program, message is for you.
    problem = json.load(err)
    raise SystemExit(f"{problem['message']} ({problem['error']})") from None
