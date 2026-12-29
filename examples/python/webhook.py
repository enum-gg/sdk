"""Receives events from an Enum webhook and checks that they are ours."""

import os
import sys

from aiohttp import web  # comes with enum-gg
from enum_gg import WebhookError, verify_webhook

SECRET = os.environ.get("ENUM_WEBHOOK_SECRET") or sys.exit("Set ENUM_WEBHOOK_SECRET first")
PORT = int(os.environ.get("PORT", "3000"))
seen: set[str] = set()  # ids we have handled: the same event can come twice


async def receive(request: web.Request) -> web.Response:
    # The signature covers the exact bytes, so read them before any JSON parsing.
    # Anybody can send to this address: aiohttp refuses more than 1 MB.
    body = await request.read()
    try:
        event = verify_webhook(secret=SECRET, headers=request.headers, body=body)
    except WebhookError as err:
        print(err, file=sys.stderr, flush=True)
        return web.Response(status=400)
    # Answer first, then do the slow part. Once answered it is not sent again: if
    # you must not lose one, save it first.
    answer = web.Response(status=204)
    await answer.prepare(request)
    await answer.write_eof()
    if event.id in seen:
        return answer
    seen.add(event.id)
    if event.type == "webhook.test":
        print("The test event arrived. It works.", flush=True)
    if event.type == "server.offline" and event.data.reason != "sleeping":
        print(event.server.label or event.server.name or event.server.id, "went offline", flush=True)
    return answer


app = web.Application()
app.router.add_post("/enum", receive)
print(f"Waiting for events on port {PORT}, at /enum", flush=True)
web.run_app(app, port=PORT, print=None)
