use std::{
    fmt,
    time::{SystemTime, UNIX_EPOCH},
};

use aws_lc_rs::hmac;
use base64::{
    Engine,
    alphabet::STANDARD,
    engine::{DecodePaddingMode, GeneralPurpose, GeneralPurposeConfig},
};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use serde_json::Value;

use crate::Event;

const TOLERANCE_SECONDS: i64 = 5 * 60;

const BASE64: GeneralPurpose = GeneralPurpose::new(
    &STANDARD,
    GeneralPurposeConfig::new().with_decode_padding_mode(DecodePaddingMode::Indifferent),
);

/// What a webhook brought.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
#[allow(clippy::large_enum_variant)] // nearly always the large one
pub enum Webhook {
    /// Something changed on a server.
    Event(Event),
    /// From the test button in the console. Answer it like an event.
    Test(WebhookTest),
    /// Something this version of the crate does not know. Answer 204 and ignore it.
    Other(Value),
}

/// What the test button in the console sends.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct WebhookTest {
    /// Unique.
    pub id: String,
    /// When you pressed the button.
    pub occurred_at: DateTime<Utc>,
    /// Your project.
    pub project_id: String,
}

/// Why a webhook was refused.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum WebhookError {
    /// The secret is empty or not one of ours. It starts with `whsec_`.
    BadSecret,
    /// The signature headers are missing, so it is not from Enum.
    MissingHeaders,
    /// Its time is more than 5 minutes off: an old copy, or the clock of this
    /// machine is wrong.
    WrongTime,
    /// The signature does not match: the wrong secret, or the body is not
    /// exactly what arrived.
    WrongSignature,
    /// The signature is right and the body is not JSON.
    NotJson,
}

impl fmt::Display for WebhookError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::BadSecret => "pass the signing secret of this webhook, which starts with whsec_",
            Self::MissingHeaders => "not an Enum webhook: signature headers are missing",
            Self::WrongTime => {
                "webhook refused: its time is more than 5 minutes off, check the clock of this machine"
            }
            Self::WrongSignature => {
                "webhook refused: the signature does not match, check the secret and pass the raw body"
            }
            Self::NotJson => "webhook refused: the body is not JSON",
        })
    }
}

impl std::error::Error for WebhookError {}

/// Checks that a webhook came from Enum and returns what it brought. On an error,
/// answer 400 and do nothing else. The same event can arrive twice, so skip an
/// id you have already handled.
///
/// `header` looks up a header by its lower-case name, so that this works with
/// every web framework. `body` is the body exactly as it arrived.
///
/// ```
/// # let headers = axum::http::HeaderMap::new();
/// # let (secret, body) = ("whsec_c2VjcmV0", b"{}");
/// let header = |name: &str| headers.get(name)?.to_str().ok();
/// let webhook = enum_gg::verify_webhook(secret, header, body);
/// # assert_eq!(webhook, Err(enum_gg::WebhookError::MissingHeaders));
/// ```
pub fn verify_webhook<'a>(
    secret: &str,
    header: impl Fn(&str) -> Option<&'a str>,
    body: &[u8],
) -> Result<Webhook, WebhookError> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.map_or(0, |now| now.as_secs().cast_signed());
    verify_at(now, secret, header, body)
}

pub(crate) fn verify_at<'a>(
    now: i64,
    secret: &str,
    header: impl Fn(&str) -> Option<&'a str>,
    body: &[u8],
) -> Result<Webhook, WebhookError> {
    let secret = secret.trim();
    let key = BASE64.decode(secret.strip_prefix("whsec_").unwrap_or(secret));
    let key = key.map_err(|_| WebhookError::BadSecret)?;
    if key.is_empty() {
        return Err(WebhookError::BadSecret); // anybody could sign with that
    }

    let header = |name| header(name).filter(|value| !value.is_empty());
    let (Some(id), Some(timestamp), Some(signatures)) = (
        header("webhook-id"),
        header("webhook-timestamp"),
        header("webhook-signature"),
    ) else {
        return Err(WebhookError::MissingHeaders);
    };
    let sent: i64 = timestamp.parse().map_err(|_| WebhookError::WrongTime)?;
    if now.abs_diff(sent) > TOLERANCE_SECONDS.unsigned_abs() {
        return Err(WebhookError::WrongTime);
    }

    let mut signed = format!("{id}.{timestamp}.").into_bytes();
    signed.extend_from_slice(body);
    let key = hmac::Key::new(hmac::HMAC_SHA256, &key);
    // There are two signatures for a day after you replace the secret.
    let genuine = signatures
        .split(' ')
        .filter_map(|signature| signature.strip_prefix("v1,"))
        .filter_map(|signature| BASE64.decode(signature).ok())
        .any(|signature| hmac::verify(&key, &signed, &signature).is_ok());
    if !genuine {
        return Err(WebhookError::WrongSignature);
    }

    let value: Value = serde_json::from_slice(body).map_err(|_| WebhookError::NotJson)?;
    let read = if value.get("type").and_then(Value::as_str) == Some("webhook.test") {
        WebhookTest::deserialize(&value).map(Webhook::Test)
    } else {
        Event::deserialize(&value).map(Webhook::Event)
    };
    Ok(read.unwrap_or(Webhook::Other(value)))
}
