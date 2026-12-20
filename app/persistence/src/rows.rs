#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobRow {
    pub id: String,
    pub generation: u64,
    pub adapter: String,
    pub state: String,
    pub reason: String,
    pub created_at: i64,
    pub updated_at: i64,
    pub queue_order: i64,
    pub user_intent: String,
    pub target_dir: String,
    pub target_name: String,
    pub name_locked: bool,
    pub staging_path: Option<String>,
    pub final_path: Option<String>,
    pub bytes_total: Option<u64>,
    pub durable_bytes: u64,
    pub dispatch_hold: bool,
    pub retry_count: u32,
    pub verify_label: Option<String>,
    pub fingerprint_sha256: Option<String>,
    pub last_error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ResourceRow {
    pub job_id: String,
    /// DPAPI-protected URL bytes (never plaintext).
    pub original_url_protected: Vec<u8>,
    pub final_url_protected: Option<Vec<u8>>,
    /// Redacted URL for display/logs.
    pub display_url: String,
    pub size: Option<u64>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_encoding: Option<String>,
    pub content_type: Option<String>,
    pub checksum_algorithm: Option<String>,
    pub checksum_value: Option<String>,
    pub auth_ref: Option<String>,
    pub capabilities: u32,
    pub strong_validator: bool,
}

/// Half-open byte interval `[start, end)` with its durable prefix and digest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtentRow {
    pub start: u64,
    pub end: u64,
    pub durable_offset: u64,
    pub digest: Option<String>,
    pub status: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckpointRow {
    pub generation: u64,
    pub sequence: u64,
    pub durable_bytes: u64,
    pub created_at: i64,
    pub storage_identity: Option<String>,
}

/// One atomic checkpoint: newly durable extents + new durable byte count.
#[derive(Debug, Clone)]
pub struct CheckpointCommit {
    pub job_id: String,
    pub generation: u64,
    pub new_extents: Vec<ExtentRow>,
    pub durable_bytes: u64,
    pub storage_identity: Option<String>,
    pub at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoryRow {
    pub id: i64,
    pub job_id: Option<String>,
    pub at: i64,
    pub event: String,
    pub reason: Option<String>,
    pub details: Option<String>,
}
