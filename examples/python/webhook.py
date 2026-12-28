"""Receives events from an Enum webhook and checks that they are ours."""

import base64
import hashlib
import hmac
import json
import os
import sys
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SECRET = os.environ.get("ENUM_WEBHOOK_SECRET", "")
MAX_BODY = 1 << 20
seen = set()  # ids we have handled: the same event can come twice


def signed(secret, headers, body):
    """Checks a request against the signing secret, which starts with whsec_."""
    sent_id, sent_at = headers.get("webhook-id", ""), headers.get("webhook-timestamp", "")
    try:
        if abs(time.time() - int(sent_at)) > 5 * 60:
            return False  # an old request may be a copy of a real one
    except ValueError:
        return False
    key = base64.b64decode(secret.removeprefix("whsec_"))
    mac = hmac.new(key, f"{sent_id}.{sent_at}.".encode() + body, hashlib.sha256)
    want = b"v1," + base64.b64encode(mac.digest())
    # Two signatures for a day after you replace the secret.
    given = headers.get("webhook-signature", "").split()
    return any(hmac.compare_digest(one.encode(), want) for one in given)


class Handler(BaseHTTPRequestHandler):
    timeout = 10

    def do_POST(self):
        try:
            size = int(self.headers.get("content-length", ""))
        except ValueError:
            size = -1
        if self.path != "/enum" or not 0 <= size <= MAX_BODY:
            return self.answer(400)
        # The signature covers the exact bytes, so check them before any JSON parsing.
        body = self.rfile.read(size)
        if not signed(SECRET, self.headers, body):
            return self.answer(400)
        event = json.loads(body)
        # Answer first, then do the slow part. Once answered it is not sent again:
        # if you must not lose one, save it first.
        self.answer(204)
        if event["id"] in seen:
            return
        seen.add(event["id"])
        if event["type"] == "webhook.test":
            print("The test event arrived. It works.", flush=True)
        if event["type"] == "server.offline" and event["data"]["reason"] != "sleeping":
            server = event["server"]
            print(server["label"] or server["name"] or server["id"], "went offline", flush=True)

    def answer(self, status):
        self.send_response(status)
        self.end_headers()


if __name__ == "__main__":
    if not SECRET:
        sys.exit("Set ENUM_WEBHOOK_SECRET first")
    port = int(os.environ.get("PORT", "3000"))
    print(f"Waiting for events on port {port}, at /enum", flush=True)
    ThreadingHTTPServer(("", port), Handler).serve_forever()
