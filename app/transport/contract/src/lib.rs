//! Transport adapter contract (spec §3).
//!
//! `resolve(input, auth) -> ResourceDescriptor`, `probe(resource) -> Capabilities`,
//! `open(unit, checkpoint, cancellation) -> ByteStream`,
//! `validate_identity(previous, current) -> Same/Changed/Unknown`, `verify`, `finalize`,
//! `classify_error`.
//!
//! The scheduler only uses features an adapter has confirmed through [`Capabilities`].

pub mod adapter;
pub mod capabilities;
pub mod descriptor;
pub mod error;
pub mod identity;
pub mod redact;
pub mod registry;

#[cfg(feature = "fake")]
pub mod fake;

pub use adapter::{
    open_session, AuthMaterial, ByteStream, OpenRequest, OpenedTransfer, SecretString, TransportAdapter, TransportSession,
};
pub use capabilities::Capabilities;
pub use descriptor::{ExpectedHash, HashAlgorithm, Protocol, ResourceDescriptor};
pub use error::{ErrorClass, TransportError};
pub use identity::{IdentityMatch, ResourceIdentity};
pub use registry::{AdapterRegistry, UnsupportedProtocol};

pub use tokio_util::sync::CancellationToken;
