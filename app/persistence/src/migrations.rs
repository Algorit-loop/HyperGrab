/// Ordered migrations; index + 1 == resulting `user_version`.
pub const MIGRATIONS: &[&str] = &[
    // v1 — initial schema (spec §8.1)
    r#"
    CREATE TABLE jobs (
        id                 TEXT PRIMARY KEY,
        generation         INTEGER NOT NULL,
        adapter            TEXT NOT NULL,
        state              TEXT NOT NULL,
        reason             TEXT NOT NULL,
        created_at         INTEGER NOT NULL,
        updated_at         INTEGER NOT NULL,
        queue_order        INTEGER NOT NULL,
        user_intent        TEXT NOT NULL DEFAULT 'download',
        target_dir         TEXT NOT NULL,
        target_name        TEXT NOT NULL,
        name_locked        INTEGER NOT NULL DEFAULT 0,
        staging_path       TEXT,
        final_path         TEXT,
        bytes_total        INTEGER CHECK (bytes_total IS NULL OR bytes_total >= 0),
        durable_bytes      INTEGER NOT NULL DEFAULT 0 CHECK (durable_bytes >= 0),
        dispatch_hold      INTEGER NOT NULL DEFAULT 0,
        retry_count        INTEGER NOT NULL DEFAULT 0,
        verify_label       TEXT,
        fingerprint_sha256 TEXT,
        last_error         TEXT
    );
    CREATE INDEX jobs_queue ON jobs(state, queue_order);

    CREATE TABLE resources (
        job_id                  TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
        original_url_protected  BLOB NOT NULL,
        final_url_protected     BLOB,
        display_url             TEXT NOT NULL,
        size                    INTEGER,
        etag                    TEXT,
        last_modified           TEXT,
        content_encoding        TEXT,
        content_type            TEXT,
        checksum_algorithm      TEXT,
        checksum_value          TEXT,
        auth_ref                TEXT,
        capabilities            INTEGER NOT NULL DEFAULT 0,
        strong_validator        INTEGER NOT NULL DEFAULT 0
    );

    CREATE TABLE extents (
        id              INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id          TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
        generation      INTEGER NOT NULL,
        start           INTEGER NOT NULL,
        "end"           INTEGER NOT NULL,
        durable_offset  INTEGER NOT NULL,
        digest          TEXT,
        status          TEXT NOT NULL,
        CHECK (start >= 0 AND "end" >= start AND durable_offset >= start AND durable_offset <= "end")
    );
    CREATE INDEX extents_job ON extents(job_id, generation, start);

    CREATE TABLE checkpoints (
        job_id            TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
        generation        INTEGER NOT NULL,
        sequence          INTEGER NOT NULL,
        durable_bytes     INTEGER NOT NULL,
        created_at        INTEGER NOT NULL,
        storage_identity  TEXT,
        PRIMARY KEY (job_id, generation, sequence)
    );

    CREATE TABLE preferences (
        key    TEXT PRIMARY KEY,
        value  TEXT NOT NULL
    );

    CREATE TABLE history_events (
        id       INTEGER PRIMARY KEY AUTOINCREMENT,
        job_id   TEXT REFERENCES jobs(id) ON DELETE CASCADE,
        at       INTEGER NOT NULL,
        event    TEXT NOT NULL,
        reason   TEXT,
        details  TEXT
    );
    CREATE INDEX history_job ON history_events(job_id, id);
    "#,
];

pub const LATEST_VERSION: i64 = MIGRATIONS.len() as i64;
