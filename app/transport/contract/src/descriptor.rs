use serde::{Deserialize, Serialize};
use url::Url;

use crate::{Capabilities, ResourceIdentity};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HashAlgorithm {
    Sha256,
}

impl HashAlgorithm {
    pub fn as_str(self) -> &'static str {
        match self {
            HashAlgorithm::Sha256 => "sha256",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "sha256" | "sha-256" => Some(HashAlgorithm::Sha256),
            _ => None,
        }
    }
}

/// Application protocol actually used for a transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Protocol {
    Http1,
    Http2,
    Http3,
    Other,
}

impl Protocol {
    pub fn as_str(self) -> &'static str {
        match self {
            Protocol::Http1 => "HTTP/1.1",
            Protocol::Http2 => "HTTP/2",
            Protocol::Http3 => "HTTP/3",
            Protocol::Other => "other",
        }
    }
}

/// A trusted checksum (user supplied or provided by the adapter).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpectedHash {
    pub algorithm: HashAlgorithm,
    /// Lower-case hex.
    pub value: String,
}

/// What an adapter learned about a resource (spec §4.1 / §8.1 `Resource`).
#[derive(Debug, Clone)]
pub struct ResourceDescriptor {
    pub requested_url: Url,
    /// URL after redirects.
    pub final_url: Url,
    /// Full representation length when known.
    pub size: Option<u64>,
    pub identity: ResourceIdentity,
    pub etag_is_strong: bool,
    /// `Last-Modified` qualifies as a strong validator (RFC 9110 §8.8.2.2: Date - LM >= 60s).
    pub last_modified_is_strong: bool,
    pub content_type: Option<String>,
    /// Raw, unsanitized `Content-Disposition` value (or equivalent) from the server.
    pub content_disposition: Option<String>,
    pub content_encoding: Option<String>,
    pub expected_hash: Option<ExpectedHash>,
    pub capabilities: Capabilities,
    /// Protocol actually negotiated.
    pub protocol: Protocol,
    /// Alternative protocols the origin advertised (e.g. HTTP/3 via Alt-Svc).
    pub alt_protocols: Vec<Protocol>,
}

impl ResourceDescriptor {
    /// A validator strong enough to bind partial data to this representation.
    pub fn strong_validator(&self) -> Option<&str> {
        if self.etag_is_strong {
            if let Some(e) = self.identity.etag.as_deref() {
                return Some(e);
            }
        }
        if self.last_modified_is_strong {
            return self.identity.last_modified.as_deref();
        }
        None
    }
}
