//! Persistent resume state for the chunk engine (SQLite-backed).
//!
//! The in-memory receive state (`ChunkReceiveV2`) dies with the process.
//! This store keeps the minimum needed to resume a crashed or killed
//! receiver on the next run:
//!
//! * the verified-chunk bitmap of one file,
//! * the temp file path that holds the bytes written so far,
//! * a *fingerprint* of the accepted manifest that proves the state still
//!   describes the same logical transfer.
//!
//! Design rules (see `docs/RESUME_AND_RECOVERY.md`):
//!
//! * **Content-based identity.** The sender generates a fresh `transfer_id`
//!   for every send, so the row is keyed by `(file_name, file_checksum)` —
//!   stable across sender restarts, sessions and transfer IDs — while the
//!   full manifest *fingerprint* (all transfer/session IDs blanked out)
//!   must still match exactly, so a changed chunk layout can never reuse
//!   an incompatible bitmap.
//! * **Lazy revalidation.** Every lookup re-checks fingerprint, temp-file
//!   existence, temp location (it must be a sibling of the current
//!   destination) and bitmap shape, and deletes a row that fails any of
//!   them: a stale record is never allowed to poison a fresh transfer.
//! * **Best-effort writes.** A failed write degrades resume, never the
//!   transfer itself: call sites log and continue.
//! * **Bounded size.** One row per in-flight file; the bitmap is
//!   `ceil(chunk_count/8)` bytes (2 KiB for a 1 GiB file at 64 KiB
//!   chunks). Nothing ever loads file contents here.

use crate::chunk::ChunkManifest;
use rusqlite::{OptionalExtension, params, Connection};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tracing::warn;

/// Columns that identify a logical receive: stable across sender restarts.
struct ResumeKey {
    file_name: String,
    file_checksum: String,
    /// Normalized manifest JSON (see [`fingerprint_of`]).
    fingerprint: String,
    chunk_count: u32,
    total_size: u64,
}

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS chunk_resume (
    file_name     TEXT NOT NULL,
    file_checksum TEXT NOT NULL,
    fingerprint   TEXT NOT NULL,
    bitmap        BLOB NOT NULL,
    temp_path     TEXT NOT NULL,
    file_size     INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    PRIMARY KEY (file_name, file_checksum)
);
";

/// Verified-chunk state restored from disk for one file.
pub(crate) struct RestoredReceive {
    pub(crate) temp_path: PathBuf,
    pub(crate) verified: Vec<bool>,
}

/// SQLite-backed store of per-file resume records.
///
/// Cheap to clone; the connection is shared behind a mutex and every
/// operation runs on the blocking pool so the async runtime is never
/// stalled by disk.
#[derive(Clone)]
pub(crate) struct ResumeStore {
    conn: Arc<Mutex<Connection>>,
}

impl ResumeStore {
    /// Opens (creating if needed) the resume database at `path` and drops
    /// rows whose temp file no longer exists.
    pub(crate) fn open(path: &Path) -> Result<Arc<Self>, String> {
        if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)
                .map_err(|err| format!("Could not create resume db directory: {err}"))?;
        }
        let conn = Connection::open(path)
            .map_err(|err| format!("Could not open resume db {}: {err}", path.display()))?;
        // WAL survives crashes by replaying the log; NORMAL keeps commits
        // cheap while remaining safe for this workload.
        conn.pragma_update(None, "journal_mode", "WAL")
            .map_err(|err| format!("Could not enable WAL: {err}"))?;
        conn.pragma_update(None, "synchronous", "NORMAL")
            .map_err(|err| format!("Could not set synchronous mode: {err}"))?;
        conn.execute_batch(SCHEMA)
            .map_err(|err| format!("Could not create resume schema: {err}"))?;

        let store = Arc::new(Self {
            conn: Arc::new(Mutex::new(conn)),
        });
        store.sweep_missing();
        Ok(store)
    }

    /// Deletes every row whose temp file is gone (boot-time revalidation).
    fn sweep_missing(&self) {
        let Ok(conn) = self.conn.lock() else {
            return;
        };
        let stale: Vec<(String, String, String)> = match conn
            .prepare("SELECT file_name, file_checksum, temp_path FROM chunk_resume")
            .and_then(|mut stmt| {
                stmt.query_map([], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })?
                .collect::<Result<_, _>>()
            }) {
            Ok(rows) => rows,
            Err(err) => {
                warn!("Resume db sweep failed: {err}");
                return;
            }
        };
        for (file_name, file_checksum, temp_path) in stale {
            if !Path::new(&temp_path).exists() {
                let _ = conn.execute(
                    "DELETE FROM chunk_resume WHERE file_name = ?1 AND file_checksum = ?2",
                    params![file_name, file_checksum],
                );
            }
        }
    }

    /// Revalidates and returns the persisted receive state for `manifest`
    /// destined for `final_path`, or `None` (fresh start). A row that fails
    /// revalidation is deleted so it cannot match a later transfer.
    pub(crate) async fn restore(
        &self,
        manifest: &ChunkManifest,
        final_path: &Path,
    ) -> Option<RestoredReceive> {
        let key = key_of(manifest);
        let final_path = final_path.to_path_buf();
        let conn = self.conn.clone();
        tokio::task::spawn_blocking(move || restore_sync(&conn, &key, &final_path))
            .await
            .ok()?
    }

    /// Records (or overwrites) the resume state of a freshly accepted
    /// manifest.
    pub(crate) async fn upsert(
        &self,
        manifest: &ChunkManifest,
        verified: &[bool],
        temp_path: &Path,
    ) {
        let key = key_of(manifest);
        let bitmap = bitmap_to_bytes(verified);
        let temp_path = temp_path.to_path_buf();
        let conn = self.conn.clone();
        let result = tokio::task::spawn_blocking(move || {
            upsert_sync(&conn, &key, &bitmap, &temp_path)
        })
        .await;
        report("upsert", result);
    }

    /// Marks one chunk verified in the persisted bitmap. No-op when the row
    /// no longer matches `manifest` (it was superseded or revalidated away).
    pub(crate) async fn mark_verified(&self, manifest: &ChunkManifest, index: u32) {
        let key = key_of(manifest);
        let conn = self.conn.clone();
        let result =
            tokio::task::spawn_blocking(move || mark_verified_sync(&conn, &key, index)).await;
        report("mark_verified", result);
    }

    /// Deletes the resume row (the file was published, reset, or the
    /// receive state was dropped).
    pub(crate) async fn remove(&self, manifest: &ChunkManifest) {
        let key = key_of(manifest);
        let conn = self.conn.clone();
        let result = tokio::task::spawn_blocking(move || remove_sync(&conn, &key)).await;
        report("remove", result);
    }
}

/// Logs a best-effort persistence outcome; resume must never fail a
/// transfer, so every error path ends here instead of at the caller.
fn report(op: &str, result: Result<Result<(), String>, tokio::task::JoinError>) {
    match result {
        Ok(Ok(())) => {}
        Ok(Err(err)) => warn!("Resume db {op} failed: {err}"),
        Err(err) => warn!("Resume db {op} task failed: {err}"),
    }
}

/// Row identity of `manifest`: stable across sender restarts (key) plus a
/// normalized manifest fingerprint that must match exactly on restore.
fn key_of(manifest: &ChunkManifest) -> ResumeKey {
    ResumeKey {
        file_name: manifest.identity.file_name.clone(),
        file_checksum: manifest.file_checksum.clone(),
        fingerprint: fingerprint_of(manifest),
        chunk_count: manifest.chunk_count,
        total_size: manifest.total_size,
    }
}

/// Canonical JSON of the manifest with every sender-generated ID blanked.
///
/// `transfer_id` is fresh per send and `session_id` per session, so they
/// cannot be part of the identity; everything else (layout, per-chunk
/// checksums, whole-file checksum, name, size, version) must be byte-equal
/// or the persisted bitmap does not apply.
fn fingerprint_of(manifest: &ChunkManifest) -> String {
    let mut normalized = manifest.clone();
    normalized.identity.transfer_id.clear();
    normalized.identity.session_id.clear();
    for chunk in &mut normalized.chunks {
        chunk.transfer_id.clear();
    }
    serde_json::to_string(&normalized).unwrap_or_else(|_| "unserializable".to_string())
}

fn bitmap_to_bytes(verified: &[bool]) -> Vec<u8> {
    let mut bytes = vec![0u8; verified.len().div_ceil(8)];
    for (index, flag) in verified.iter().enumerate() {
        if *flag {
            bytes[index / 8] |= 1 << (index % 8);
        }
    }
    bytes
}

/// Decodes a bitmap, rejecting a shape that does not match `chunk_count`
/// (a corrupt or foreign row must never be trusted).
fn bitmap_from_bytes(bytes: &[u8], chunk_count: u32) -> Option<Vec<bool>> {
    let expected = (chunk_count as usize).div_ceil(8);
    if bytes.len() != expected {
        return None;
    }
    Some(
        (0..chunk_count as usize)
            .map(|index| bytes[index / 8] & (1 << (index % 8)) != 0)
            .collect(),
    )
}

fn delete_row(conn: &Connection, key: &ResumeKey) {
    let _ = conn.execute(
        "DELETE FROM chunk_resume WHERE file_name = ?1 AND file_checksum = ?2",
        params![key.file_name, key.file_checksum],
    );
}

fn restore_sync(
    conn: &Arc<Mutex<Connection>>,
    key: &ResumeKey,
    final_path: &Path,
) -> Option<RestoredReceive> {
    let conn = conn.lock().ok()?;
    let row: Option<(String, Vec<u8>, String)> = conn
        .query_row(
            "SELECT fingerprint, bitmap, temp_path FROM chunk_resume \
             WHERE file_name = ?1 AND file_checksum = ?2",
            params![key.file_name, key.file_checksum],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )
        .optional()
        .ok()?;
    let (fingerprint, bitmap, temp_path) = row?;

    // Revalidation: identity, location, existence, size, bitmap shape.
    let temp = PathBuf::from(temp_path);
    let valid = fingerprint == key.fingerprint
        && temp.parent() == final_path.parent()
        && match std::fs::metadata(&temp) {
            Ok(meta) => meta.is_file() && meta.len() <= key.total_size,
            Err(_) => false,
        }
        && bitmap_from_bytes(&bitmap, key.chunk_count).is_some();
    if !valid {
        delete_row(&conn, key);
        return None;
    }
    Some(RestoredReceive {
        temp_path: temp,
        verified: bitmap_from_bytes(&bitmap, key.chunk_count)?,
    })
}

fn upsert_sync(
    conn: &Arc<Mutex<Connection>>,
    key: &ResumeKey,
    bitmap: &[u8],
    temp_path: &Path,
) -> Result<(), String> {
    let conn = conn.lock().map_err(|err| err.to_string())?;
    let updated_at = crate::util::time::unix_timestamp_u64().unwrap_or(0);
    conn.execute(
        "INSERT INTO chunk_resume \
         (file_name, file_checksum, fingerprint, bitmap, temp_path, file_size, updated_at) \
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7) \
         ON CONFLICT(file_name, file_checksum) DO UPDATE SET \
         fingerprint = excluded.fingerprint, bitmap = excluded.bitmap, \
         temp_path = excluded.temp_path, file_size = excluded.file_size, \
         updated_at = excluded.updated_at",
        params![
            key.file_name,
            key.file_checksum,
            key.fingerprint,
            bitmap,
            temp_path.to_string_lossy().into_owned(),
            key.total_size as i64,
            updated_at as i64,
        ],
    )
    .map_err(|err| err.to_string())?;
    Ok(())
}

fn mark_verified_sync(
    conn: &Arc<Mutex<Connection>>,
    key: &ResumeKey,
    index: u32,
) -> Result<(), String> {
    let conn = conn.lock().map_err(|err| err.to_string())?;
    let row: Option<(String, Vec<u8>)> = conn
        .query_row(
            "SELECT fingerprint, bitmap FROM chunk_resume \
             WHERE file_name = ?1 AND file_checksum = ?2",
            params![key.file_name, key.file_checksum],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(|err| err.to_string())?;
    let Some((fingerprint, mut bitmap)) = row else {
        return Ok(()); // superseded or revalidated away: nothing to update
    };
    if fingerprint != key.fingerprint {
        return Ok(());
    }
    let Some(flag) = bitmap.get_mut((index / 8) as usize) else {
        return Ok(());
    };
    *flag |= 1 << (index % 8);
    let updated_at = crate::util::time::unix_timestamp_u64().unwrap_or(0);
    conn.execute(
        "UPDATE chunk_resume SET bitmap = ?3, updated_at = ?4 \
         WHERE file_name = ?1 AND file_checksum = ?2",
        params![key.file_name, key.file_checksum, bitmap, updated_at as i64],
    )
    .map_err(|err| err.to_string())?;
    Ok(())
}

fn remove_sync(conn: &Arc<Mutex<Connection>>, key: &ResumeKey) -> Result<(), String> {
    let conn = conn.lock().map_err(|err| err.to_string())?;
    delete_row(&conn, key);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk::{ChunkDescriptor, FileIdentity};

    fn manifest(name: &str, transfer: &str, chunk_size: u64) -> ChunkManifest {
        ChunkManifest {
            version: 1,
            identity: FileIdentity {
                transfer_id: transfer.to_string(),
                session_id: "session-old".to_string(),
                file_id: "file-a".to_string(),
                file_name: name.to_string(),
            },
            total_size: 1000,
            chunk_size,
            chunk_count: 2,
            file_checksum: "a".repeat(64),
            chunks: vec![
                ChunkDescriptor {
                    transfer_id: transfer.to_string(),
                    index: 0,
                    offset: 0,
                    length: 500,
                    checksum: "b".repeat(64),
                },
                ChunkDescriptor {
                    transfer_id: transfer.to_string(),
                    index: 1,
                    offset: 500,
                    length: 500,
                    checksum: "c".repeat(64),
                },
            ],
        }
    }

    fn temp_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("flash-share-store-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    /// Current-thread runtime for driving the async store API from sync
    /// unit tests (`spawn_blocking` runs on the blocking pool either way).
    fn rt() -> tokio::runtime::Runtime {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    }

    #[test]
    fn roundtrip_restores_bitmap_and_temp() {
        let dir = temp_dir();
        let db = dir.join("resume.db");
        let final_path = dir.join("file-a");
        let temp = dir.join("file-a.t.i.flashshare-part");
        std::fs::write(&temp, vec![7u8; 1000]).unwrap();

        let store = ResumeStore::open(&db).unwrap();
        let manifest = manifest("file-a", "transfer-1", 500);
        rt().block_on(store.upsert(&manifest, &[true, false], &temp));

        let restored = rt().block_on(store.restore(&manifest, &final_path));
        let restored = restored.expect("state must restore");
        assert_eq!(restored.temp_path, temp);
        assert_eq!(restored.verified, vec![true, false]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn restore_accepts_a_new_transfer_and_session_id() {
        let dir = temp_dir();
        let db = dir.join("resume.db");
        let final_path = dir.join("file-a");
        let temp = dir.join("file-a.t.i.flashshare-part");
        std::fs::write(&temp, vec![7u8; 1000]).unwrap();

        let store = ResumeStore::open(&db).unwrap();
        let old = manifest("file-a", "transfer-1", 500);
        rt().block_on(store.upsert(&old, &[true, true], &temp));

        // A fresh send: new transfer id, new session id — same content.
        let mut new = manifest("file-a", "transfer-2", 500);
        new.identity.session_id = "session-new".to_string();
        let restored = rt().block_on(store.restore(&new, &final_path));
        let restored = restored.expect("content identity must survive new ids");
        assert_eq!(restored.verified, vec![true, true]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn changed_layout_invalidates_the_row() {
        let dir = temp_dir();
        let db = dir.join("resume.db");
        let final_path = dir.join("file-a");
        let temp = dir.join("file-a.t.i.flashshare-part");
        std::fs::write(&temp, vec![7u8; 1000]).unwrap();

        let store = ResumeStore::open(&db).unwrap();
        let old = manifest("file-a", "transfer-1", 500);
        rt().block_on(store.upsert(&old, &[true, false], &temp));

        // Same content but a different chunk size: the bitmap does not apply.
        let changed = manifest("file-a", "transfer-1", 250);
        assert!(rt().block_on(store.restore(&changed, &final_path)).is_none());
        // The stale row was deleted: even the original manifest no longer matches.
        assert!(
            rt().block_on(store.restore(&old, &final_path)).is_none(),
            "the mismatched row must be gone"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn missing_or_misplaced_temp_invalidates_the_row() {
        let dir = temp_dir();
        let db = dir.join("resume.db");
        let final_path = dir.join("file-a");
        let temp = dir.join("file-a.t.i.flashshare-part");
        std::fs::write(&temp, vec![7u8; 1000]).unwrap();
        let manifest = manifest("file-a", "transfer-1", 500);

        // Wrong directory: temp is not a sibling of the destination.
        let store = ResumeStore::open(&db).unwrap();
        rt().block_on(store.upsert(&manifest, &[true], &temp));
        let elsewhere = dir.join("sub").join("file-a");
        std::fs::create_dir_all(elsewhere.parent().unwrap()).unwrap();
        assert!(rt().block_on(store.restore(&manifest, &elsewhere)).is_none());
        assert!(
            rt().block_on(store.restore(&manifest, &final_path)).is_none(),
            "misplaced row must be gone"
        );

        // Missing temp: row must be dropped too.
        rt().block_on(store.upsert(&manifest, &[true], &temp));
        std::fs::remove_file(&temp).unwrap();
        assert!(rt().block_on(store.restore(&manifest, &final_path)).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn oversized_temp_invalidates_the_row() {
        let dir = temp_dir();
        let db = dir.join("resume.db");
        let final_path = dir.join("file-a");
        let temp = dir.join("file-a.t.i.flashshare-part");
        std::fs::write(&temp, vec![7u8; 2000]).unwrap(); // manifest says 1000

        let store = ResumeStore::open(&db).unwrap();
        let manifest = manifest("file-a", "transfer-1", 500);
        rt().block_on(store.upsert(&manifest, &[true], &temp));
        assert!(rt().block_on(store.restore(&manifest, &final_path)).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mark_verified_persists_and_remove_clears() {
        let dir = temp_dir();
        let db = dir.join("resume.db");
        let final_path = dir.join("file-a");
        let temp = dir.join("file-a.t.i.flashshare-part");
        std::fs::write(&temp, vec![7u8; 1000]).unwrap();

        let store = ResumeStore::open(&db).unwrap();
        let manifest = manifest("file-a", "transfer-1", 500);
        rt().block_on(store.upsert(&manifest, &[false, false], &temp));
        rt().block_on(store.mark_verified(&manifest, 1));
        let restored = rt().block_on(store.restore(&manifest, &final_path)).unwrap();
        assert_eq!(restored.verified, vec![false, true]);

        rt().block_on(store.remove(&manifest));
        assert!(rt().block_on(store.restore(&manifest, &final_path)).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn boot_sweep_drops_rows_without_a_temp_file() {
        let dir = temp_dir();
        let db = dir.join("resume.db");
        let final_path = dir.join("file-a");
        let temp = dir.join("file-a.t.i.flashshare-part");
        std::fs::write(&temp, vec![7u8; 1000]).unwrap();
        let manifest = manifest("file-a", "transfer-1", 500);

        {
            let store = ResumeStore::open(&db).unwrap();
            rt().block_on(store.upsert(&manifest, &[true], &temp));
        } // simulate process exit: store dropped, temp removed afterwards
        std::fs::remove_file(&temp).unwrap();

        let reopened = ResumeStore::open(&db).unwrap();
        assert!(
            rt().block_on(reopened.restore(&manifest, &final_path)).is_none(),
            "the boot sweep must have dropped the orphaned row"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn corrupt_bitmap_shape_is_rejected() {
        let dir = temp_dir();
        let db = dir.join("resume.db");
        let final_path = dir.join("file-a");
        let temp = dir.join("file-a.t.i.flashshare-part");
        std::fs::write(&temp, vec![7u8; 1000]).unwrap();
        let manifest = manifest("file-a", "transfer-1", 500);

        {
            let conn = Connection::open(&db).unwrap();
            conn.execute_batch(SCHEMA).unwrap();
            conn.execute(
                "INSERT INTO chunk_resume \
                 (file_name, file_checksum, fingerprint, bitmap, temp_path, file_size, updated_at) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
                params![
                    "file-a",
                    "a".repeat(64),
                    fingerprint_of(&manifest),
                    vec![0u8; 5], // wrong shape for 2 chunks (needs 1 byte)
                    temp.to_string_lossy().into_owned(),
                    1000i64,
                    0i64,
                ],
            )
            .unwrap();
        }
        let store = ResumeStore::open(&db).unwrap();
        assert!(rt().block_on(store.restore(&manifest, &final_path)).is_none());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
