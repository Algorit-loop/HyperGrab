use std::time::Duration;

/// Normalised error classes shared by all adapters (spec §6.2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ErrorClass {
    /// DNS failure, connection refused/reset, unreachable network.
    Network,
    /// Connect or no-progress (stall) timeout.
    Timeout,
    /// 408 / 500 / 502 / 504 and similar transient server errors.
    ServerTransient { status: Option<u16> },
    /// 429 / 503 (optionally with Retry-After).
    RateLimited { retry_after: Option<Duration> },
    /// 401 / 403: needs new auth or a new URL.
    AuthRequired { status: u16 },
    /// 404 / 410.
    NotFound { status: u16 },
    /// 416 with the total size if the server reported it.
    RangeNotSatisfiable { total: Option<u64> },
    /// Server closed before delivering the announced bytes.
    ShortBody,
    /// Response cannot be trusted (bad Content-Range, unexpected encoding, ...).
    ProtocolViolation,
    /// TLS / certificate failure. Never bypassed.
    Tls,
    RedirectLoop,
    TooManyRedirects,
    /// Redirect refused by policy (HTTPS->HTTP with credentials, public->private, ...).
    RedirectBlocked,
    UnsupportedProtocol,
    InvalidUrl,
    Cancelled,
    Other,
}

impl ErrorClass {
    /// Errors that may succeed when retried from a safe offset.
    pub fn is_retryable(&self) -> bool {
        matches!(
            self,
            ErrorClass::Network
                | ErrorClass::Timeout
                | ErrorClass::ServerTransient { .. }
                | ErrorClass::RateLimited { .. }
                | ErrorClass::ShortBody
        )
    }

    /// Errors that could be explained by the local network being down.
    pub fn may_be_offline(&self) -> bool {
        matches!(self, ErrorClass::Network | ErrorClass::Timeout)
    }
}

/// Transport error. `message` must already be sanitized (no secrets, no signed URLs).
#[derive(Debug, Clone, thiserror::Error)]
#[error("{class:?}: {message}")]
pub struct TransportError {
    pub class: ErrorClass,
    pub message: String,
}

impl TransportError {
    pub fn new(class: ErrorClass, message: impl Into<String>) -> Self {
        Self { class, message: message.into() }
    }
    pub fn cancelled() -> Self {
        Self::new(ErrorClass::Cancelled, "cancelled")
    }
}
