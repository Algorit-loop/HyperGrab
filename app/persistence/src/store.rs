use std::path::{Path, PathBuf};

use rusqlite::{params, Connection, OptionalExtension, Row};

use crate::migrations::MIGRATIONS;
use crate::rows::*;

/// Bounds for append-only tables (spec §8.1: bounded event history).
const HISTORY_MAX_ROWS: i64 = 20_000;
const CHECKPOINTS_KEEP_PER_JOB: i64 = 8;

#[derive(Debug, thiserror::Error)]
pub enum DbError {
    #[error("sqlite: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("database schema v{found} is newer than supported v{supported}")]
    TooNew { found: i64, supported: i64 },
    #[error("backup before migration failed: {0}")]
    Backup(String),
    #[error("not found")]
    NotFound,
}

pub struct Store {
    conn: Connection,
    path: Option<PathBuf>,
}

fn u(v: i64) -> u64 {
    v.max(0) as u64
}

impl Store {
    /// Open (or create) the database, enable WAL, migrate with backup.
    pub fn open(path: &Path) -> Result<Self, DbError> {
        let conn = Connection::open(path)?;
        let mut s = Self { conn, path: Some(path.to_path_buf()) };
        s.configure()?;
        s.migrate(MIGRATIONS)?;
        Ok(s)
    }

    #[cfg(test)]
    fn open_with(path: &Path, migrations: &[&str]) -> Result<Self, DbError> {
        let conn = Connection::open(path)?;
        let mut s = Self { conn, path: Some(path.to_path_buf()) };
        s.configure()?;
        s.migrate(migrations)?;
        Ok(s)
    }

    pub fn open_in_memory() -> Result<Self, DbError> {
        let conn = Connection::open_in_memory()?;
        let mut s = Self { conn, path: None };
        s.configure()?;
        s.migrate(MIGRATIONS)?;
        Ok(s)
    }

    fn configure(&self) -> Result<(), DbError> {
        self.conn.busy_timeout(std::time::Duration::from_secs(5))?;
        let mode: String = self.conn.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        if self.path.is_some() && !mode.eq_ignore_ascii_case("wal") {
            return Err(DbError::Sqlite(rusqlite::Error::InvalidQuery));
        }
        self.conn.execute_batch("PRAGMA foreign_keys=ON; PRAGMA synchronous=NORMAL;")?;
        Ok(())
    }

    pub fn journal_mode(&self) -> Result<String, DbError> {
        Ok(self.conn.query_row("PRAGMA journal_mode", [], |r| r.get(0))?)
    }

    pub fn schema_version(&self) -> Result<i64, DbError> {
        Ok(self.conn.query_row("PRAGMA user_version", [], |r| r.get(0))?)
    }

    fn migrate(&mut self, migrations: &[&str]) -> Result<(), DbError> {
        let latest = migrations.len() as i64;
        let current = self.schema_version()?;
        if current > latest {
            return Err(DbError::TooNew { found: current, supported: latest });
        }
        if current == latest {
            return Ok(());
        }
        if current > 0 {
            self.backup(current)?;
        }
        for (i, sql) in migrations.iter().enumerate().skip(current as usize) {
            let tx = self.conn.transaction()?;
            tx.execute_batch(sql)?;
            tx.pragma_update(None, "user_version", (i + 1) as i64)?;
            tx.commit()?;
        }
        Ok(())
    }

    /// Copy of the database before migrating (`<db>.bak-v<N>-<unix ms>`).
    fn backup(&self, version: i64) -> Result<PathBuf, DbError> {
        let Some(path) = &self.path else { return Ok(PathBuf::new()) };
        let ts = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_millis())
            .unwrap_or(0);
        let bak = PathBuf::from(format!("{}.bak-v{}-{}", path.display(), version, ts));
        self.conn
            .execute("VACUUM INTO ?1", params![bak.to_string_lossy()])
            .map_err(|e| DbError::Backup(e.to_string()))?;
        Ok(bak)
    }

    // ---------------------------------------------------------------- jobs

    pub fn insert_job(&mut self, job: &JobRow, res: &ResourceRow) -> Result<(), DbError> {
        let tx = self.conn.transaction()?;
        insert_job_tx(&tx, job)?;
        upsert_resource_tx(&tx, res)?;
        tx.commit()?;
        Ok(())
    }

    pub fn update_job(&mut self, job: &JobRow) -> Result<(), DbError> {
        let n = update_job_tx(&self.conn, job)?;
        if n == 0 {
            return Err(DbError::NotFound);
        }
        Ok(())
    }

    /// Update job + resource atomically.
    pub fn update_job_and_resource(&mut self, job: &JobRow, res: &ResourceRow) -> Result<(), DbError> {
        let tx = self.conn.transaction()?;
        if update_job_tx(&tx, job)? == 0 {
            return Err(DbError::NotFound);
        }
        upsert_resource_tx(&tx, res)?;
        tx.commit()?;
        Ok(())
    }

    pub fn delete_job(&mut self, id: &str) -> Result<(), DbError> {
        self.conn.execute("DELETE FROM jobs WHERE id = ?1", params![id])?;
        Ok(())
    }

    pub fn get_job(&self, id: &str) -> Result<Option<JobRow>, DbError> {
        Ok(self
            .conn
            .query_row(&format!("SELECT {JOB_COLS} FROM jobs WHERE id = ?1"), params![id], job_from_row)
            .optional()?)
    }

    pub fn load_jobs(&self) -> Result<Vec<(JobRow, ResourceRow)>, DbError> {
        let mut stmt = self.conn.prepare(&format!("SELECT {JOB_COLS} FROM jobs ORDER BY queue_order, created_at"))?;
        let jobs: Vec<JobRow> = stmt.query_map([], job_from_row)?.collect::<Result<_, _>>()?;
        let mut out = Vec::with_capacity(jobs.len());
        for j in jobs {
            let r = self.get_resource(&j.id)?.unwrap_or_else(|| ResourceRow { job_id: j.id.clone(), ..Default::default() });
            out.push((j, r));
        }
        Ok(out)
    }

    pub fn max_queue_order(&self) -> Result<i64, DbError> {
        Ok(self.conn.query_row("SELECT COALESCE(MAX(queue_order), 0) FROM jobs", [], |r| r.get(0))?)
    }

    // ------------------------------------------------------------ resources

    pub fn get_resource(&self, job_id: &str) -> Result<Option<ResourceRow>, DbError> {
        Ok(self
            .conn
            .query_row(&format!("SELECT {RES_COLS} FROM resources WHERE job_id = ?1"), params![job_id], res_from_row)
            .optional()?)
    }

    pub fn upsert_resource(&mut self, res: &ResourceRow) -> Result<(), DbError> {
        upsert_resource_tx(&self.conn, res)?;
        Ok(())
    }

    // ---------------------------------------------------- extents/checkpoints

    /// Atomically record newly durable extents. Callers MUST have flushed the file
    /// data before calling this (durable == synced to disk).
    pub fn commit_checkpoint(&mut self, c: &CheckpointCommit) -> Result<u64, DbError> {
        let tx = self.conn.transaction()?;
        {
            let gen: Option<i64> =
                tx.query_row("SELECT generation FROM jobs WHERE id = ?1", params![c.job_id], |r| r.get(0)).optional()?;
            match gen {
                None => return Err(DbError::NotFound),
                Some(g) if u(g) != c.generation => {
                    // Stale writer (old generation): reject.
                    return Err(DbError::Sqlite(rusqlite::Error::StatementChangedRows(0)));
                }
                _ => {}
            }
            let mut ins = tx.prepare_cached(
                r#"INSERT INTO extents (job_id, generation, start, "end", durable_offset, digest, status)
                   VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)"#,
            )?;
            for e in &c.new_extents {
                ins.execute(params![
                    c.job_id,
                    c.generation as i64,
                    e.start as i64,
                    e.end as i64,
                    e.durable_offset as i64,
                    e.digest,
                    e.status
                ])?;
            }
        }
        tx.execute(
            "UPDATE jobs SET durable_bytes = ?2, updated_at = ?3 WHERE id = ?1",
            params![c.job_id, c.durable_bytes as i64, c.at],
        )?;
        let seq: i64 = tx.query_row(
            "SELECT COALESCE(MAX(sequence), 0) + 1 FROM checkpoints WHERE job_id = ?1 AND generation = ?2",
            params![c.job_id, c.generation as i64],
            |r| r.get(0),
        )?;
        tx.execute(
            "INSERT INTO checkpoints (job_id, generation, sequence, durable_bytes, created_at, storage_identity)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
            params![c.job_id, c.generation as i64, seq, c.durable_bytes as i64, c.at, c.storage_identity],
        )?;
        tx.execute(
            "DELETE FROM checkpoints WHERE job_id = ?1 AND generation = ?2 AND sequence <= ?3",
            params![c.job_id, c.generation as i64, seq - CHECKPOINTS_KEEP_PER_JOB],
        )?;
        tx.commit()?;
        Ok(seq as u64)
    }

    pub fn load_extents(&self, job_id: &str, generation: u64) -> Result<Vec<ExtentRow>, DbError> {
        let mut stmt = self.conn.prepare(
            r#"SELECT start, "end", durable_offset, digest, status FROM extents
               WHERE job_id = ?1 AND generation = ?2 ORDER BY start"#,
        )?;
        let rows = stmt
            .query_map(params![job_id, generation as i64], |r| {
                Ok(ExtentRow {
                    start: u(r.get(0)?),
                    end: u(r.get(1)?),
                    durable_offset: u(r.get(2)?),
                    digest: r.get(3)?,
                    status: r.get(4)?,
                })
            })?
            .collect::<Result<_, _>>()?;
        Ok(rows)
    }

    pub fn latest_checkpoint(&self, job_id: &str, generation: u64) -> Result<Option<CheckpointRow>, DbError> {
        Ok(self
            .conn
            .query_row(
                "SELECT generation, sequence, durable_bytes, created_at, storage_identity FROM checkpoints
                 WHERE job_id = ?1 AND generation = ?2 ORDER BY sequence DESC LIMIT 1",
                params![job_id, generation as i64],
                |r| {
                    Ok(CheckpointRow {
                        generation: u(r.get(0)?),
                        sequence: u(r.get(1)?),
                        durable_bytes: u(r.get(2)?),
                        created_at: r.get(3)?,
                        storage_identity: r.get(4)?,
                    })
                },
            )
            .optional()?)
    }

    /// Drop all extents/checkpoints of a job (restart / new generation).
    pub fn clear_progress(&mut self, job_id: &str) -> Result<(), DbError> {
        let tx = self.conn.transaction()?;
        tx.execute("DELETE FROM extents WHERE job_id = ?1", params![job_id])?;
        tx.execute("DELETE FROM checkpoints WHERE job_id = ?1", params![job_id])?;
        tx.commit()?;
        Ok(())
    }

    // ---------------------------------------------------------- preferences

    pub fn get_pref(&self, key: &str) -> Result<Option<String>, DbError> {
        Ok(self
            .conn
            .query_row("SELECT value FROM preferences WHERE key = ?1", params![key], |r| r.get(0))
            .optional()?)
    }

    pub fn set_pref(&mut self, key: &str, value: &str) -> Result<(), DbError> {
        self.conn.execute(
            "INSERT INTO preferences (key, value) VALUES (?1, ?2) ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            params![key, value],
        )?;
        Ok(())
    }

    // -------------------------------------------------------------- history

    /// Append a sanitized event. Callers must not pass secrets.
    pub fn append_history(
        &mut self,
        job_id: Option<&str>,
        at: i64,
        event: &str,
        reason: Option<&str>,
        details: Option<&str>,
    ) -> Result<(), DbError> {
        self.conn.execute(
            "INSERT INTO history_events (job_id, at, event, reason, details) VALUES (?1, ?2, ?3, ?4, ?5)",
            params![job_id, at, event, reason, details],
        )?;
        let id = self.conn.last_insert_rowid();
        if id % 256 == 0 {
            self.conn.execute("DELETE FROM history_events WHERE id <= ?1", params![id - HISTORY_MAX_ROWS])?;
        }
        Ok(())
    }

    pub fn history(&self, job_id: &str, limit: u32) -> Result<Vec<HistoryRow>, DbError> {
        let mut stmt = self.conn.prepare(
            "SELECT id, job_id, at, event, reason, details FROM history_events WHERE job_id = ?1
             ORDER BY id DESC LIMIT ?2",
        )?;
        let rows = stmt
            .query_map(params![job_id, limit], |r| {
                Ok(HistoryRow {
                    id: r.get(0)?,
                    job_id: r.get(1)?,
                    at: r.get(2)?,
                    event: r.get(3)?,
                    reason: r.get(4)?,
                    details: r.get(5)?,
                })
            })?
            .collect::<Result<_, _>>()?;
        Ok(rows)
    }

    /// Checkpoint the WAL into the main DB file (clean shutdown).
    pub fn close(self) -> Result<(), DbError> {
        let _ = self.conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        self.conn.close().map_err(|(_, e)| DbError::Sqlite(e))
    }
}

const JOB_COLS: &str = "id, generation, adapter, state, reason, created_at, updated_at, queue_order, user_intent, \
    target_dir, target_name, name_locked, staging_path, final_path, bytes_total, durable_bytes, dispatch_hold, \
    retry_count, verify_label, fingerprint_sha256, last_error";

const RES_COLS: &str = "job_id, original_url_protected, final_url_protected, display_url, size, etag, last_modified, \
    content_encoding, content_type, checksum_algorithm, checksum_value, auth_ref, capabilities, strong_validator";

fn job_from_row(r: &Row<'_>) -> rusqlite::Result<JobRow> {
    Ok(JobRow {
        id: r.get(0)?,
        generation: u(r.get(1)?),
        adapter: r.get(2)?,
        state: r.get(3)?,
        reason: r.get(4)?,
        created_at: r.get(5)?,
        updated_at: r.get(6)?,
        queue_order: r.get(7)?,
        user_intent: r.get(8)?,
        target_dir: r.get(9)?,
        target_name: r.get(10)?,
        name_locked: r.get::<_, i64>(11)? != 0,
        staging_path: r.get(12)?,
        final_path: r.get(13)?,
        bytes_total: r.get::<_, Option<i64>>(14)?.map(u),
        durable_bytes: u(r.get(15)?),
        dispatch_hold: r.get::<_, i64>(16)? != 0,
        retry_count: r.get::<_, i64>(17)? as u32,
        verify_label: r.get(18)?,
        fingerprint_sha256: r.get(19)?,
        last_error: r.get(20)?,
    })
}

fn res_from_row(r: &Row<'_>) -> rusqlite::Result<ResourceRow> {
    Ok(ResourceRow {
        job_id: r.get(0)?,
        original_url_protected: r.get(1)?,
        final_url_protected: r.get(2)?,
        display_url: r.get(3)?,
        size: r.get::<_, Option<i64>>(4)?.map(u),
        etag: r.get(5)?,
        last_modified: r.get(6)?,
        content_encoding: r.get(7)?,
        content_type: r.get(8)?,
        checksum_algorithm: r.get(9)?,
        checksum_value: r.get(10)?,
        auth_ref: r.get(11)?,
        capabilities: r.get::<_, i64>(12)? as u32,
        strong_validator: r.get::<_, i64>(13)? != 0,
    })
}

fn insert_job_tx(c: &Connection, j: &JobRow) -> rusqlite::Result<usize> {
    c.execute(
        &format!("INSERT INTO jobs ({JOB_COLS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21)"),
        params![
            j.id,
            j.generation as i64,
            j.adapter,
            j.state,
            j.reason,
            j.created_at,
            j.updated_at,
            j.queue_order,
            j.user_intent,
            j.target_dir,
            j.target_name,
            j.name_locked as i64,
            j.staging_path,
            j.final_path,
            j.bytes_total.map(|v| v as i64),
            j.durable_bytes as i64,
            j.dispatch_hold as i64,
            j.retry_count as i64,
            j.verify_label,
            j.fingerprint_sha256,
            j.last_error
        ],
    )
}

fn update_job_tx(c: &Connection, j: &JobRow) -> rusqlite::Result<usize> {
    c.execute(
        "UPDATE jobs SET generation=?2, adapter=?3, state=?4, reason=?5, updated_at=?6, queue_order=?7, user_intent=?8,
            target_dir=?9, target_name=?10, name_locked=?11, staging_path=?12, final_path=?13, bytes_total=?14,
            durable_bytes=?15, dispatch_hold=?16, retry_count=?17, verify_label=?18, fingerprint_sha256=?19,
            last_error=?20
         WHERE id=?1",
        params![
            j.id,
            j.generation as i64,
            j.adapter,
            j.state,
            j.reason,
            j.updated_at,
            j.queue_order,
            j.user_intent,
            j.target_dir,
            j.target_name,
            j.name_locked as i64,
            j.staging_path,
            j.final_path,
            j.bytes_total.map(|v| v as i64),
            j.durable_bytes as i64,
            j.dispatch_hold as i64,
            j.retry_count as i64,
            j.verify_label,
            j.fingerprint_sha256,
            j.last_error
        ],
    )
}

fn upsert_resource_tx(c: &Connection, r: &ResourceRow) -> rusqlite::Result<usize> {
    c.execute(
        &format!(
            "INSERT INTO resources ({RES_COLS}) VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14)
             ON CONFLICT(job_id) DO UPDATE SET original_url_protected=excluded.original_url_protected,
               final_url_protected=excluded.final_url_protected, display_url=excluded.display_url,
               size=excluded.size, etag=excluded.etag, last_modified=excluded.last_modified,
               content_encoding=excluded.content_encoding, content_type=excluded.content_type,
               checksum_algorithm=excluded.checksum_algorithm, checksum_value=excluded.checksum_value,
               auth_ref=excluded.auth_ref, capabilities=excluded.capabilities,
               strong_validator=excluded.strong_validator"
        ),
        params![
            r.job_id,
            r.original_url_protected,
            r.final_url_protected,
            r.display_url,
            r.size.map(|v| v as i64),
            r.etag,
            r.last_modified,
            r.content_encoding,
            r.content_type,
            r.checksum_algorithm,
            r.checksum_value,
            r.auth_ref,
            r.capabilities as i64,
            r.strong_validator as i64
        ],
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::migrations::LATEST_VERSION;

    fn job(id: &str) -> JobRow {
        JobRow {
            id: id.into(),
            generation: 1,
            adapter: "http".into(),
            state: "QUEUED".into(),
            reason: "NONE".into(),
            created_at: 1,
            updated_at: 1,
            queue_order: 1,
            user_intent: "download".into(),
            target_dir: "C:\\d".into(),
            target_name: "a.bin".into(),
            name_locked: false,
            staging_path: Some("C:\\d\\a.bin.x.part".into()),
            final_path: None,
            bytes_total: Some(12 * 1024 * 1024 * 1024), // > 4 GiB
            durable_bytes: 0,
            dispatch_hold: false,
            retry_count: 0,
            verify_label: None,
            fingerprint_sha256: None,
            last_error: None,
        }
    }

    fn res(id: &str) -> ResourceRow {
        ResourceRow { job_id: id.into(), original_url_protected: vec![1, 2, 3], display_url: "https://x/a".into(), ..Default::default() }
    }

    #[test]
    fn fresh_db_is_wal_and_latest_version() {
        let d = tempfile::tempdir().unwrap();
        let s = Store::open(&d.path().join("t.db")).unwrap();
        assert_eq!(s.journal_mode().unwrap().to_lowercase(), "wal");
        assert_eq!(s.schema_version().unwrap(), LATEST_VERSION);
        let fk: i64 = s.conn.query_row("PRAGMA foreign_keys", [], |r| r.get(0)).unwrap();
        assert_eq!(fk, 1);
    }

    #[test]
    fn reopen_is_idempotent_and_keeps_data() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("t.db");
        {
            let mut s = Store::open(&p).unwrap();
            s.insert_job(&job("j1"), &res("j1")).unwrap();
        }
        let s = Store::open(&p).unwrap();
        let jobs = s.load_jobs().unwrap();
        assert_eq!(jobs.len(), 1);
        assert_eq!(jobs[0].0.bytes_total, Some(12 * 1024 * 1024 * 1024));
        // No backup created when no migration was needed.
        let baks = std::fs::read_dir(d.path()).unwrap().filter(|e| {
            e.as_ref().unwrap().file_name().to_string_lossy().contains(".bak-")
        });
        assert_eq!(baks.count(), 0);
    }

    #[test]
    fn migration_from_older_version_takes_backup() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("t.db");
        {
            let mut s = Store::open(&p).unwrap();
            s.insert_job(&job("j1"), &res("j1")).unwrap();
        }
        let mut next: Vec<&str> = MIGRATIONS.to_vec();
        next.push("ALTER TABLE jobs ADD COLUMN extra TEXT;");
        let s = Store::open_with(&p, &next).unwrap();
        assert_eq!(s.schema_version().unwrap(), LATEST_VERSION + 1);
        let bak = std::fs::read_dir(d.path())
            .unwrap()
            .map(|e| e.unwrap().path())
            .find(|p| p.file_name().unwrap().to_string_lossy().contains(".bak-v1-"))
            .expect("backup file");
        let b = Connection::open(&bak).unwrap();
        let v: i64 = b.query_row("PRAGMA user_version", [], |r| r.get(0)).unwrap();
        assert_eq!(v, 1);
        let n: i64 = b.query_row("SELECT count(*) FROM jobs", [], |r| r.get(0)).unwrap();
        assert_eq!(n, 1, "backup holds the pre-migration data");
        assert_eq!(s.load_jobs().unwrap().len(), 1);
    }

    #[test]
    fn newer_schema_is_refused() {
        let d = tempfile::tempdir().unwrap();
        let p = d.path().join("t.db");
        {
            let s = Store::open(&p).unwrap();
            s.conn.pragma_update(None, "user_version", LATEST_VERSION + 5).unwrap();
        }
        assert!(matches!(Store::open(&p), Err(DbError::TooNew { .. })));
    }

    #[test]
    fn checkpoint_commit_and_generation_guard() {
        let mut s = Store::open_in_memory().unwrap();
        s.insert_job(&job("j"), &res("j")).unwrap();
        let five_gib = 5u64 << 30;
        let c = CheckpointCommit {
            job_id: "j".into(),
            generation: 1,
            new_extents: vec![ExtentRow { start: 0, end: five_gib, durable_offset: five_gib, digest: Some("d".into()), status: "durable".into() }],
            durable_bytes: five_gib,
            storage_identity: Some("id".into()),
            at: 2,
        };
        s.commit_checkpoint(&c).unwrap();
        assert_eq!(s.get_job("j").unwrap().unwrap().durable_bytes, five_gib);
        assert_eq!(s.load_extents("j", 1).unwrap()[0].end, five_gib);
        assert_eq!(s.latest_checkpoint("j", 1).unwrap().unwrap().sequence, 1);
        // Stale generation is rejected.
        let mut stale = c.clone();
        stale.generation = 0;
        assert!(s.commit_checkpoint(&stale).is_err());
        // Bounded checkpoints.
        for _ in 0..20 {
            let mut c2 = c.clone();
            c2.new_extents.clear();
            s.commit_checkpoint(&c2).unwrap();
        }
        let n: i64 = s.conn.query_row("SELECT count(*) FROM checkpoints", [], |r| r.get(0)).unwrap();
        assert!(n <= CHECKPOINTS_KEEP_PER_JOB);
    }

    #[test]
    fn invalid_extent_rejected_by_schema() {
        let mut s = Store::open_in_memory().unwrap();
        s.insert_job(&job("j"), &res("j")).unwrap();
        let c = CheckpointCommit {
            job_id: "j".into(),
            generation: 1,
            new_extents: vec![ExtentRow { start: 10, end: 5, durable_offset: 5, digest: None, status: "durable".into() }],
            durable_bytes: 0,
            storage_identity: None,
            at: 2,
        };
        assert!(s.commit_checkpoint(&c).is_err());
        assert!(s.load_extents("j", 1).unwrap().is_empty(), "transaction rolled back");
    }

    #[test]
    fn delete_cascades_and_prefs() {
        let mut s = Store::open_in_memory().unwrap();
        s.insert_job(&job("j"), &res("j")).unwrap();
        s.append_history(Some("j"), 1, "created", None, None).unwrap();
        s.delete_job("j").unwrap();
        assert!(s.get_resource("j").unwrap().is_none());
        assert!(s.history("j", 10).unwrap().is_empty());
        s.set_pref("k", "v1").unwrap();
        s.set_pref("k", "v2").unwrap();
        assert_eq!(s.get_pref("k").unwrap().as_deref(), Some("v2"));
    }
}
