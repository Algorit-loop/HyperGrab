use std::fmt;
use std::pin::Pin;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures_util::Stream;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::identity::{self, IdentityMatch, ResourceIdentity};
use crate::{Capabilities, ErrorClass, Protocol, ResourceDescriptor, TransportError};

/// A secret value whose `Debug`/`Display` never reveals the content.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(s: impl Into<String>) -> Self {
        Self(s.into())
    }
    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("SecretString(<redacted>)")
    }
}

/// Credentials for one origin. Never sent to a different origin.
#[derive(Debug, Clone, Default)]
pub struct AuthMaterial {
    pub authorization: Option<SecretString>,
    pub cookie: Option<SecretString>,
}

impl AuthMaterial {
    pub fn is_empty(&self) -> bool {
        self.authorization.is_none() && self.cookie.is_none()
    }
}

pub type ByteStream = Pin<Box<dyn Stream<Item = Result<Bytes, TransportError>> + Send>>;

/// Request to open a byte stream starting at `offset`.
#[derive(Debug, Clone)]
pub struct OpenRequest {
    pub url: Url,
    pub auth: Option<AuthMaterial>,
    /// First byte wanted (0 for a fresh download).
    pub offset: u64,
    /// Exclusive end if only a sub-range is wanted (Phase 2 parallel units).
    pub end: Option<u64>,
    /// Strong validator to bind the request to (HTTP `If-Range`).
    pub if_range: Option<String>,
    /// Credentials are only sent to this URL's origin (defaults to `url`). Lets the
    /// engine open the post-redirect URL directly without leaking auth to it.
    pub auth_scope: Option<Url>,
    /// Preferred protocol for this request (session may ignore it if unavailable).
    pub protocol: Option<Protocol>,
}

impl OpenRequest {
    pub fn new(url: Url, offset: u64) -> Self {
        Self { url, auth: None, offset, end: None, if_range: None, auth_scope: None, protocol: None }
    }
}

/// Result of [`TransportAdapter::open`]: metadata plus a body positioned at `body_offset`.
pub struct OpenedTransfer {
    pub descriptor: ResourceDescriptor,
    /// Absolute offset of the first byte the stream yields. May be 0 even if a
    /// non-zero offset was requested (server ignored Range).
    pub body_offset: u64,
    /// Number of bytes the stream announces, if known.
    pub body_len: Option<u64>,
    pub stream: ByteStream,
}

impl fmt::Debug for OpenedTransfer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OpenedTransfer")
            .field("descriptor", &self.descriptor)
            .field("body_offset", &self.body_offset)
            .field("body_len", &self.body_len)
            .finish_non_exhaustive()
    }
}

/// Contract every transport adapter implements (spec §3).
///
/// For HTTP, `open` combines resolve + probe + transfer in one round trip
/// (`GET` with `Range: bytes=<offset>-`), so no request is wasted.
#[async_trait]
pub trait TransportAdapter: Send + Sync + 'static {
    /// Stable adapter name, persisted with the job.
    fn name(&self) -> &'static str;

    /// URL schemes this adapter handles (lower case).
    fn schemes(&self) -> &'static [&'static str];

    /// Open a byte stream (resolving redirects / auth as needed).
    async fn open(&self, req: OpenRequest, cancel: CancellationToken) -> Result<OpenedTransfer, TransportError>;

    /// Resolve a resource without keeping the body.
    async fn resolve(
        &self,
        input: &Url,
        auth: Option<&AuthMaterial>,
        cancel: CancellationToken,
    ) -> Result<ResourceDescriptor, TransportError> {
        let mut req = OpenRequest::new(input.clone(), 0);
        req.auth = auth.cloned();
        Ok(self.open(req, cancel).await?.descriptor)
    }

    /// Capabilities confirmed for a resolved resource.
    fn probe(&self, resource: &ResourceDescriptor) -> Capabilities {
        resource.capabilities
    }

    fn validate_identity(&self, previous: &ResourceIdentity, current: &ResourceIdentity) -> IdentityMatch {
        identity::compare(previous, current)
    }

    /// Adapter-specific verification of a completed unit (piece hash, ...).
    async fn verify(&self, _resource: &ResourceDescriptor) -> Result<(), TransportError> {
        Ok(())
    }

    /// Adapter-specific finalisation (e.g. closing a session).
    async fn finalize(&self) -> Result<(), TransportError> {
        Ok(())
    }

    fn classify_error(&self, error: &TransportError) -> ErrorClass {
        error.class.clone()
    }

    /// A per-job session with its own connection pool (spec §4.3: no connection
    /// sharing between jobs). `None` = stateless adapter.
    fn create_session(&self) -> Option<Arc<dyn TransportSession>> {
        None
    }
}

/// Per-job transport session (own connections; protocol preferences per origin).
#[async_trait]
pub trait TransportSession: Send + Sync {
    async fn open(&self, req: OpenRequest, cancel: CancellationToken) -> Result<OpenedTransfer, TransportError>;
    /// Protocols worth comparing for `url` (first = default).
    fn candidate_protocols(&self, _url: &Url) -> Vec<Protocol> {
        Vec::new()
    }
    /// Pin a protocol for this origin for the rest of the session (`None` = automatic).
    fn set_protocol(&self, _url: &Url, _p: Option<Protocol>) {}
    /// Drop pooled connections.
    fn close(&self) {}
}

struct DirectSession(Arc<dyn TransportAdapter>);

#[async_trait]
impl TransportSession for DirectSession {
    async fn open(&self, req: OpenRequest, cancel: CancellationToken) -> Result<OpenedTransfer, TransportError> {
        self.0.open(req, cancel).await
    }
}

/// Session for `adapter` (its own if it has one, otherwise a pass-through).
pub fn open_session(adapter: &Arc<dyn TransportAdapter>) -> Arc<dyn TransportSession> {
    adapter.create_session().unwrap_or_else(|| Arc::new(DirectSession(adapter.clone())))
}
