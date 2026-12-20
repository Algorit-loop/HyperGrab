//! Storage layer (spec §4.4, §6.3): partial files, positional writes, sparse files,
//! disk space checks, filename sanitizing, collision-free no-replace publish.
//!
//! Every function here performs blocking I/O; callers on an async runtime must use
//! a dedicated thread or `spawn_blocking`.

pub mod error;
pub mod hash;
pub mod naming;
pub mod part;
pub mod sanitize;
pub mod win;

pub use error::{StorageError, StorageErrorKind};
pub use naming::{candidate_name, choose_available_name, is_candidate_of, part_file_name, publish_no_replace};
pub use part::{FileIdentity, PartFile};
pub use sanitize::{filename_from_content_disposition, filename_from_url_path, sanitize_filename, MAX_PATH_CHARS};
