use aws_lc_rs::hmac;
use base64::{Engine, prelude::BASE64_STANDARD};

use crate::{EventData, OfflineReason, Webhook, WebhookError, verify_webhook, webhook::verify_at};

const SECRET: &str = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";
const BODY: &str =
    r#"{"id":"evt_00000000a1b2d","type":"server.offline","data":{"reason":"unreachable"}}"#;
const FULL: &str = r#"{"id":"evt_00000000a1b2d","type":"server.offline","occurredAt":"2026-12-28T11:00:00Z",
    "recordedAt":"2026-12-28T11:03:01.4Z","projectId":"prj_1","server":{"id":"s","label":null,"name":"Ü"},
    "data":{"reason":"unreachable"}}"#;
const NOW: i64 = 1_798_455_600;

fn sign(secret: &str, id: &str, at: &str, body: &str) -> String {
    let key = BASE64_STANDARD.decode(&secret[6..]).unwrap();
    let key = hmac::Key::new(hmac::HMAC_SHA256, &key);
    let signed = hmac::sign(&key, format!("{id}.{at}.{body}").as_bytes());
    format!("v1,{}", BASE64_STANDARD.encode(signed))
}

fn check(id: &str, at: &str, signature: &str, body: &str) -> Result<Webhook, WebhookError> {
    let header = |name: &str| match name {
        "webhook-id" => Some(id),
        "webhook-timestamp" => Some(at),
        "webhook-signature" => Some(signature),
        _ => None,
    };
    verify_at(NOW, SECRET, header, body.as_bytes())
}

/// The one in openapi.yaml.
#[test]
fn the_published_test_vector() {
    let header = |name: &str| match name {
        "webhook-id" => Some("evt_00000000a1b2d"),
        "webhook-timestamp" => Some("1798455600"),
        "webhook-signature" => Some("v1,nqVQsMALUIWripuS71ckw7eKDmG3jfeU2OsaimzQfOQ="),
        _ => None,
    };
    let secret = "whsec_ZW51bS1leGFtcGxlLXNlY3JldC0xMjM0NTY3OA==";
    let body = br#"{"type":"server.online"}"#;
    let got = verify_at(NOW + 300, secret, header, body);
    assert!(matches!(got, Ok(Webhook::Other(_))), "{got:?}");
    let late = verify_at(NOW + 301, secret, header, body);
    assert_eq!(late, Err(WebhookError::WrongTime));
}

#[test]
fn accepts_a_real_delivery() {
    let at = NOW.to_string();
    let Ok(Webhook::Event(event)) = check("evt_1", &at, &sign(SECRET, "evt_1", &at, FULL), FULL)
    else {
        panic!("refused");
    };
    let EventData::Offline(offline) = event.data else {
        panic!("{event:?}");
    };
    assert_eq!(offline.reason, OfflineReason::Unreachable);

    let test = r#"{"id":"test_1","type":"webhook.test","occurredAt":"2026-12-28T10:00:00Z","projectId":"prj_1"}"#;
    let got = check("test_1", &at, &sign(SECRET, "test_1", &at, test), test);
    assert!(matches!(got, Ok(Webhook::Test(_))), "{got:?}");

    let got = check("evt_1", &at, &sign(SECRET, "evt_1", &at, BODY), BODY);
    assert!(
        matches!(got, Ok(Webhook::Other(_))),
        "genuine, though not what we know"
    );
}

#[test]
fn accepts_either_signature_after_a_secret_was_replaced() {
    let at = NOW.to_string();
    let other = format!(
        "whsec_{}",
        BASE64_STANDARD.encode("another secret, long enough")
    );
    let both = format!(
        "{} {}",
        sign(&other, "evt_1", &at, BODY),
        sign(SECRET, "evt_1", &at, BODY)
    );
    assert!(check("evt_1", &at, &both, BODY).is_ok());
}

#[test]
fn refuses_anything_else() {
    let at = NOW.to_string();
    let old = (NOW - 301).to_string();
    let good = sign(SECRET, "evt_1", &at, BODY);
    let changed = BODY.replace("unreachable", "sleeping");
    let refused = |got: Result<Webhook, WebhookError>, why| assert_eq!(got, Err(why));
    refused(
        check("evt_1", &at, &good, &changed),
        WebhookError::WrongSignature,
    );
    refused(
        check("evt_2", &at, &good, BODY),
        WebhookError::WrongSignature,
    );
    let replayed = sign(SECRET, "evt_1", &old, BODY);
    refused(
        check("evt_1", &old, &replayed, BODY),
        WebhookError::WrongTime,
    );
    refused(
        check("evt_1", "x", &sign(SECRET, "evt_1", "x", BODY), BODY),
        WebhookError::WrongTime,
    );
    refused(check("evt_1", &at, "", BODY), WebhookError::MissingHeaders);
    for signature in ["v1,", "v1,%%%", "v1", &good.replace("v1", "v0")] {
        refused(
            check("evt_1", &at, signature, BODY),
            WebhookError::WrongSignature,
        );
    }
    refused(
        check("evt_1", &at, &sign(SECRET, "evt_1", &at, "x"), "x"),
        WebhookError::NotJson,
    );
    for secret in ["", "whsec_", "whsec_%%%"] {
        let got = verify_webhook(secret, |_| Some("1"), BODY.as_bytes());
        refused(got, WebhookError::BadSecret);
    }
}
