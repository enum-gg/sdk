"""Lists your servers. With an address it adds that server first:

python3 servers.py your.server.address:27015
"""

import json
import os
import sys
import urllib.error
import urllib.parse
import urllib.request

API = os.environ.get("ENUM_URL", "https://api.enum.gg")


def call(method, path, body=None):
    request = urllib.request.Request(API + path, method=method)
    request.add_header("Authorization", f"Bearer {os.environ['ENUM_KEY']}")
    request.add_header("User-Agent", "my-status-bot/1.0")
    if body is not None:
        request.add_header("Content-Type", "application/json")
        request.data = json.dumps(body).encode()
    # Adding a server waits for it to answer, which can take half a minute.
    with urllib.request.urlopen(request, timeout=60) as answer:
        return json.load(answer)


# One page has up to 100 servers. nextCursor is None on the last page.
def servers():
    path = "/v1/servers"
    while path:
        page = call("GET", path)
        yield from page["servers"]
        after = page["nextCursor"]
        path = after and "/v1/servers?cursor=" + urllib.parse.quote(after)


def main():
    if len(sys.argv) > 1:
        print("Added", call("POST", "/v1/servers", {"address": sys.argv[1]})["id"])
    for server in servers():
        line = f"{server['label'] or server['name'] or server['id']}: {server['status']}"
        if players := server["players"]:  # None unless the server is online
            line += f", {players['current']} of {players['max']} players"
        print(line)


if __name__ == "__main__":
    if not os.environ.get("ENUM_KEY"):
        sys.exit("Set ENUM_KEY first")
    try:
        main()
    except urllib.error.HTTPError as err:
        try:
            problem = json.load(err)  # error is for your program, message is for you
            sys.exit(f"{problem['message']} ({problem['error']})")
        except (ValueError, KeyError, TypeError):
            sys.exit(str(err))
    except OSError as err:
        sys.exit(f"No answer from Enum: {err}")
