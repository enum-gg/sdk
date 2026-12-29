import base64
import hashlib
import hmac
import json
import time
from collections.abc import Iterable
from typing import Protocol

from ._models import Event, WebhookTest, to_webhook

TOLERANCE = 5 * 60


class WebhookError(Exception):
    """A request that did not come from Enum. Answer 400 and do nothing else."""


class Headers(Protocol):
    """The headers of any web framework, or a dict."""

    def items(self) -> Iterable[tuple[str, str]]: ...


def verify_webhook(*, secret: str, headers: Headers, body: bytes | str) -> Event | WebhookTest:
    """Checks that a webhook came from Enum and returns its event. Raises WebhookError if it did not.

    ``secret`` is the signing secret, which starts with ``whsec_``. ``body`` is the
    body exactly as it arrived, before any JSON parsing. The same event can arrive
    twice, so skip an ``id`` you have already handled.
    """
    if not secret:
        raise ValueError("Pass the signing secret of this webhook. It starts with whsec_.")
    if not isinstance(body, bytes | str):
        raise TypeError(
            "Pass the raw body, before any JSON parsing. That is await request.body() in FastAPI, "
            "await request.read() in aiohttp and request.get_data() in Flask."
        )
    try:
        key = base64.b64decode(secret.removeprefix("whsec_"), validate=True)
    except ValueError:
        key = b""
    if not key:  # anyone can sign with an empty one
        raise ValueError("That is not a signing secret. It starts with whsec_.")

    given = {name.lower(): value for name, value in headers.items()}
    sent_id, sent_at = given.get("webhook-id"), given.get("webhook-timestamp")
    signatures = given.get("webhook-signature")
    if not sent_id or not sent_at or not signatures:
        raise WebhookError("Not an Enum webhook: signature headers are missing.")
    try:
        age = abs(time.time() - int(sent_at))
    except ValueError:
        raise WebhookError("Not an Enum webhook: its time is not a number.") from None
    if age > TOLERANCE:
        raise WebhookError(
            "Webhook refused: its time is more than 5 minutes off. Check the clock of this machine."
        )

    raw = body.encode() if isinstance(body, str) else body
    signed = f"{sent_id}.{sent_at}.".encode(errors="replace") + raw
    want = b"v1," + base64.b64encode(hmac.digest(key, signed, hashlib.sha256))
    # Two signatures for a day after you replace the secret.
    if not any(hmac.compare_digest(one.encode(errors="replace"), want) for one in signatures.split()):
        raise WebhookError(
            "Webhook refused: the signature does not match. Check the secret, and that the body is raw."
        )
    return to_webhook(json.loads(raw))
