import base64
import hashlib
import hmac
import json
import time
from typing import Any, cast

import pytest
from multidict import CIMultiDict

from enum_gg import OfflineEvent, WebhookError, WebhookTest, verify_webhook

SECRET = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
BODY = json.dumps(
    {
        "id": "evt_00000000a1b2d",
        "type": "server.offline",
        "occurredAt": "2026-12-28T11:00:00Z",
        "recordedAt": "2026-12-28T11:03:01.4Z",
        "projectId": "prj_7Hq2",
        "server": {"id": "Xk9qL2mA", "label": None, "name": "Zürich"},
        "data": {"reason": "unreachable"},
    },
    ensure_ascii=False,
)


def sign(sent_id: str, sent_at: str, body: str, secret: str = SECRET) -> str:
    key = base64.b64decode(secret.removeprefix("whsec_"))
    mac = hmac.new(key, f"{sent_id}.{sent_at}.{body}".encode(), hashlib.sha256)
    return "v1," + base64.b64encode(mac.digest()).decode()


def headers(sent_id: str = "evt_1", sent_at: str | None = None, body: str = BODY) -> dict[str, str]:
    sent_at = sent_at or str(int(time.time()))
    return {
        "Webhook-Id": sent_id,
        "webhook-timestamp": sent_at,
        "webhook-signature": sign(sent_id, sent_at, body),
    }


def test_accepts_a_real_delivery_as_text_or_bytes_with_any_headers() -> None:
    event = verify_webhook(secret=SECRET, headers=headers(), body=BODY)
    assert isinstance(event, OfflineEvent)
    assert (event.data.reason, event.server.name) == ("unreachable", "Zürich")
    assert verify_webhook(secret=SECRET, headers=CIMultiDict(headers()), body=BODY.encode()) == event


def test_the_vector_the_contract_gives(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(time, "time", lambda: 1798455600 + 299)
    given = {
        "webhook-id": "evt_00000000a1b2d",
        "webhook-timestamp": "1798455600",
        "webhook-signature": "v1,nqVQsMALUIWripuS71ckw7eKDmG3jfeU2OsaimzQfOQ=",
    }
    # Its body is not a whole event, so passing the check is as far as it gets.
    with pytest.raises(KeyError):
        verify_webhook(
            secret="whsec_ZW51bS1leGFtcGxlLXNlY3JldC0xMjM0NTY3OA==",
            headers=given,
            body='{"type":"server.online"}',
        )


def test_accepts_either_signature_after_a_secret_was_replaced() -> None:
    given = headers()
    other = "whsec_" + base64.b64encode(b"another secret, long enough").decode()
    first = sign("evt_1", given["webhook-timestamp"], BODY, other)
    given["webhook-signature"] = f"{first} {given['webhook-signature']}"
    verify_webhook(secret=SECRET, headers=given, body=BODY)


def test_the_test_button() -> None:
    body = '{"id":"test_k3v9","type":"webhook.test","occurredAt":"2026-12-28T10:00:00Z","projectId":"prj_8"}'
    assert isinstance(verify_webhook(secret=SECRET, headers=headers(body=body), body=body), WebhookTest)


def test_refuses_anything_else() -> None:
    good, now = headers(), int(time.time())
    signature = good["webhook-signature"]
    cases: dict[str, tuple[dict[str, str], str]] = {
        "changed body": (good, BODY.replace("unreachable", "sleeping")),
        "changed id": ({**good, "Webhook-Id": "evt_2"}, BODY),
        "replayed later": (headers(sent_at=str(now - 301)), BODY),
        "from the future": (headers(sent_at=str(now + 310)), BODY),
        "time is not a number": (headers(sent_at="x"), BODY),
        "time is nan": (headers(sent_at="nan"), BODY),
        "no signature": ({k: v for k, v in good.items() if k != "webhook-signature"}, BODY),
        "empty signature": ({**good, "webhook-signature": "v1,"}, BODY),
        "broken signature": ({**good, "webhook-signature": "v1,%%%"}, BODY),
        "strange signature": ({**good, "webhook-signature": "v1,\udcff\u00e9"}, BODY),
        "other version": ({**good, "webhook-signature": signature.replace("v1", "v0")}, BODY),
        "no headers": ({}, BODY),
    }
    for name, (given, body) in cases.items():
        with pytest.raises(WebhookError):
            verify_webhook(secret=SECRET, headers=given, body=body)
            pytest.fail(name)


def test_mistakes_of_ours_are_not_a_bad_request() -> None:
    for parsed in (json.loads(BODY), None):
        with pytest.raises(TypeError, match="raw body"):
            verify_webhook(secret=SECRET, headers=headers(), body=cast(Any, parsed))
    for secret in ("", "whsec_", "whsec_%%%"):
        with pytest.raises(ValueError, match="signing secret"):
            verify_webhook(secret=secret, headers=headers(), body=BODY)
