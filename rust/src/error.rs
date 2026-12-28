use std::{error::Error as StdError, fmt, sync::Arc, time::Duration};

use serde::Deserialize;

words! {
    /// What went wrong, to branch on.
    ErrorCode {
        /// The key is missing, wrong, expired or revoked.
        InvalidKey = "invalid_key",
        /// The key is right, and may not do this.
        MissingScope = "missing_scope",
        /// The call is wrong. The message says what to fix.
        InvalidRequest = "invalid_request",
        /// There is no such server in the project.
        NotFound = "not_found",
        /// Nothing answered at the address you are adding.
        NoAnswer = "no_answer",
        /// The address you are adding is private, or one from an example.
        AddressNotPublic = "address_not_public",
        /// The project has all the servers it can have. Remove one first.
        ServerLimit = "server_limit",
        /// The events after that cursor are gone. Read the servers and start from now.
        CursorExpired = "cursor_expired",
        /// Too many calls. Wait [`Error::retry_after`].
        RateLimited = "rate_limited",
        /// The API is restarting. Try again in a few seconds.
        Unavailable = "unavailable",
        /// The API failed, or sent something we could not read.
        Internal = "internal",
        /// The stream did not understand what it was asked.
        InvalidMessage = "invalid_message",
        /// The stream was asked for a server that is not in the project.
        UnknownServer = "unknown_server",
        /// The stream was asked for an event type it does not have.
        UnknownEventType = "unknown_event_type",
        /// From this crate: there was no answer.
        Unreachable = "unreachable",
        /// From this crate: a setting is missing or wrong, such as the key.
        InvalidOptions = "invalid_options",
        /// From this crate: the cursor file could not be read or written.
        CursorFile = "cursor_file",
    }
}

/// Every failure of a call or of the stream. Branch on [`code`](Self::code):
/// the message is for people, and its wording can change.
#[derive(Debug, Clone)]
pub struct Error {
    status: Option<u16>,
    code: ErrorCode,
    message: String,
    retry_after: Option<Duration>,
    source: Option<Arc<dyn StdError + Send + Sync>>,
}

impl Error {
    /// The HTTP status, when the API answered.
    pub fn status(&self) -> Option<u16> {
        self.status
    }

    /// What went wrong.
    pub fn code(&self) -> &ErrorCode {
        &self.code
    }

    /// What went wrong, in words.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// How long to wait, when the API said so.
    pub fn retry_after(&self) -> Option<Duration> {
        self.retry_after
    }

    pub(crate) fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            status: None,
            code,
            message: message.into(),
            retry_after: None,
            source: None,
        }
    }

    pub(crate) fn because(mut self, source: impl StdError + Send + Sync + 'static) -> Self {
        self.source = Some(Arc::new(source));
        self
    }

    pub(crate) fn with_status(mut self, status: u16) -> Self {
        self.status = Some(status);
        self
    }

    /// An answer that is not a success.
    pub(crate) fn answered(status: u16, retry_after: Option<Duration>, body: &[u8]) -> Self {
        #[derive(Deserialize)]
        struct Problem {
            error: String,
            message: String,
        }
        let mut err = match serde_json::from_slice::<Problem>(body) {
            Ok(problem) => Self::new(problem.error.as_str().into(), problem.message),
            Err(_) => {
                let code = match status {
                    401 => ErrorCode::InvalidKey,
                    403 => ErrorCode::MissingScope,
                    429 => ErrorCode::RateLimited,
                    503 => ErrorCode::Unavailable,
                    _ => ErrorCode::Internal,
                };
                Self::new(code, format!("The Enum API answered {status}."))
            }
        };
        err.status = Some(status);
        err.retry_after = retry_after;
        err
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} ({})", self.message, self.code)
    }
}

impl StdError for Error {
    fn source(&self) -> Option<&(dyn StdError + 'static)> {
        self.source.as_deref().map(|err| err as _)
    }
}
