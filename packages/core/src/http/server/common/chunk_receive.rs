//! Receiver-side machinery of the chunk engine (server side).
//!
//! This module implements the receive half described in
//! `docs/CHUNK_ENGINE.md` and `docs/RESUME_AND_RECOVERY.md`:
//!
//! * [`ChunkReceiveV2`] is the per-file receive state that lives inside the
//!   upload session: the accepted manifest, which chunks are verified, and
//!   the channel to the writer task.
//! * A single spawned writer task owns the destination file for the whole
//!   transfer. Every chunk request streams its body into that task as
//!   offset-addressed writes, so concurrent chunk uploads can never
//!   interleave inside a byte range: there is exactly one writer, and it
//!   always seeks before writing. Memory stays bounded — a request forwards
//!   each body frame as it arrives, never buffering the whole chunk.
//! * Chunks are verified with BLAKE3 while they are written; a chunk is only
//!   marked verified after its hash matches. [`stream_chunk_body`] therefore
//!   decides the HTTP outcome (verified / corrupt / invalid / failed).
//! * Finalization re-reads the complete reconstructed file and compares it
//!   against the manifest's `file_checksum` before the file is published
//!   (atomic rename for path targets, in-place for Android descriptors).
//!   Nothing is reported as complete before that gate passes.
//!
//! The destination is decided by the application through
//! [`FileUploadTarget`]: a path target is written into a sibling temp file
//! `<name>.<transfer>.<instance>.flashshare-part` and renamed on finalize;
//! an Android SAF descriptor is written at its offsets directly (no temp
//! file exists for a descriptor).

use crate::chunk::{ChunkDescriptor, ChunkManifest};
use crate::http::server::common::resume_store::ResumeStore;
use crate::http::server::common::save::{FileTimestamps, FileUploadTarget};
use crate::model::transfer::FileDto;
use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::body::Incoming;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::sync::{mpsc, oneshot};

/// Channel capacity between chunk request handlers and the writer task.
/// Small on purpose: it bounds how many body frames can be queued ahead of
/// the disk, so backpressure reaches the sender instead of the heap.
const WRITER_CHANNEL_CAPACITY: usize = 4;

/// Buffer size for the whole-file re-read during finalize.
const REHASH_BUFFER_SIZE: usize = 512 * 1024;

/// Commands sent to the single writer task of one file.
pub(crate) enum WriterCommand {
    /// Writes `data` at `offset` and reports the outcome on `done`.
    Write {
        offset: u64,
        data: Bytes,
        done: oneshot::Sender<Result<(), String>>,
    },

    /// Flushes, re-hashes the complete file, applies timestamps and publishes
    /// it (rename for path targets). Idempotent: a second `Finalize` after a
    /// successful one reports success again without touching the file.
    Finalize {
        done: oneshot::Sender<Result<(), FinalizeFailure>>,
    },
}

/// Why a finalize attempt did not publish the file.
///
/// The distinction matters for retry policy: a [`FinalizeFailure::Checksum`]
/// failure leaves the transfer retryable (the sender re-sends chunks), an
/// [`FinalizeFailure::Io`] failure usually means the destination itself is
/// broken.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum FinalizeFailure {
    /// The reconstructed file does not hash to the manifest's file checksum.
    Checksum(String),

    /// Reading, writing, publishing or sizing the file failed.
    Io(String),
}

/// Where the writer task writes, derived from the application's target.
enum WriterDestination {
    /// Write into `temp`, rename to `final_path` on finalize. `fresh`
    /// distinguishes a new temp file (truncate on open, today's behavior)
    /// from one restored by the resume store, whose already-received bytes
    /// must survive.
    Path {
        temp: PathBuf,
        final_path: PathBuf,
        fresh: bool,
    },

    /// Write directly into the provided descriptor (Android SAF documents,
    /// which have no path to address the file by).
    #[cfg(target_os = "android")]
    Fd(tokio::fs::File),
}

/// Per-file receive state of a chunked transfer, stored in the upload
/// session under the file ID.
pub(crate) struct ChunkReceiveV2 {
    /// The manifest accepted for this file (already validated).
    pub(crate) manifest: ChunkManifest,

    /// Verified flags indexed like `manifest.chunks`.
    pub(crate) verified: Vec<bool>,

    /// In-flight flags: one request may claim a chunk index at a time, so
    /// duplicate concurrent uploads of the same index are rejected instead of
    /// racing on the file.
    pub(crate) in_flight: Vec<bool>,

    /// Number of verified chunks (kept incrementally, not recounted).
    pub(crate) verified_count: u32,

    /// Cumulative bytes of all verified chunks, reported as progress.
    pub(crate) verified_bytes: u64,

    /// Temp file this receive writes into (path targets only — Android
    /// descriptor targets have none). Persisted with the resume state when
    /// the manifest is accepted.
    pub(crate) temp_path: Option<PathBuf>,

    /// Channel to the file's writer task.
    pub(crate) writer_tx: mpsc::Sender<WriterCommand>,

    /// The application side of the `FileUploadTarget`: answered exactly once
    /// when the file is finalized (or dropped, which the application sees as
    /// a failure, e.g. when the session is abandoned).
    result_tx: Option<oneshot::Sender<Result<(), String>>>,

    /// Cumulative-byte progress sink of the target, if the application gave one.
    progress_tx: Option<mpsc::Sender<u64>>,
}

impl ChunkReceiveV2 {
    /// Starts receiving `manifest` into the application-provided `target`.
    ///
    /// When `store` holds a persisted record for this exact manifest whose
    /// temp file is still a valid sibling of the destination, the receive
    /// *resumes*: the existing temp file is reused and the persisted
    /// verified bitmap seeds the state, so already-received chunks are
    /// reported back to the sender instead of being transferred again.
    ///
    /// Errors (and the protocol-level rejection the caller returns for them)
    /// mean the sender must fall back to the classic whole-file upload:
    /// the application chose a stream target, or the destination could not be
    /// opened.
    pub(crate) async fn start(
        target: FileUploadTarget,
        manifest: ChunkManifest,
        timestamps: FileTimestamps,
        store: Option<&Arc<ResumeStore>>,
    ) -> Result<Self, String> {
        let chunk_count = manifest.chunk_count as usize;

        let (destination, result_tx, progress_tx, temp_path, restored) = match target {
            FileUploadTarget::Stream { .. } => {
                return Err(
                    "The application consumes uploads as a stream; chunked transfer \
                     is not available for this file"
                        .to_string(),
                );
            }
            FileUploadTarget::Path {
                path,
                result_tx,
                progress_tx,
            } => {
                // Stage 6: a persisted receive for this exact content in
                // this exact directory wins over a fresh temp file.
                let restored = match store {
                    Some(store) => store.restore(&manifest, &path).await,
                    None => None,
                };
                match restored {
                    Some(restored) => {
                        let temp = restored.temp_path.clone();
                        (
                            WriterDestination::Path {
                                temp,
                                final_path: path,
                                fresh: false,
                            },
                            result_tx,
                            progress_tx,
                            Some(restored.temp_path),
                            Some(restored.verified),
                        )
                    }
                    None => {
                        let instance = uuid::Uuid::new_v4().simple().to_string();
                        let temp = temp_path_for(&path, &manifest.identity.transfer_id, &instance);
                        (
                            WriterDestination::Path {
                                temp: temp.clone(),
                                final_path: path,
                                fresh: true,
                            },
                            result_tx,
                            progress_tx,
                            Some(temp),
                            None,
                        )
                    }
                }
            }
            #[cfg(target_os = "android")]
            FileUploadTarget::Fd {
                fd,
                result_tx,
                progress_tx,
            } => {
                use std::os::fd::FromRawFd;

                // SAFETY: ownership of this descriptor is transferred to the
                // writer task, which closes it when it stops.
                let std_file = unsafe { std::fs::File::from_raw_fd(fd) };
                (
                    WriterDestination::Fd(tokio::fs::File::from_std(std_file)),
                    result_tx,
                    progress_tx,
                    None,
                    None,
                )
            }
        };

        let (writer_tx, ready_rx) = spawn_writer(destination, &manifest, timestamps);
        match ready_rx.await {
            Ok(Ok(())) => {}
            Ok(Err(reason)) => {
                // Tell the application explicitly instead of letting the
                // channel drop, then let the caller reject the manifest.
                let _ = result_tx.send(Err(reason.clone()));
                return Err(reason);
            }
            Err(_) => return Err("The file writer task failed to start".to_string()),
        }

        // Seed the state from the restored bitmap (if any) so the manifest
        // response can tell the sender exactly which chunks to skip.
        let (verified, verified_count, verified_bytes) = match restored {
            Some(flags) => {
                let count = flags.iter().filter(|flag| **flag).count() as u32;
                let bytes = manifest
                    .chunks
                    .iter()
                    .enumerate()
                    .filter(|(index, _)| flags[*index])
                    .map(|(_, descriptor)| descriptor.length)
                    .sum();
                (flags, count, bytes)
            }
            None => (vec![false; chunk_count], 0, 0),
        };

        Ok(Self {
            manifest,
            verified,
            in_flight: vec![false; chunk_count],
            verified_count,
            verified_bytes,
            temp_path,
            writer_tx,
            result_tx: Some(result_tx),
            progress_tx,
        })
    }

    /// Indexes of all verified chunks, for the resume state of a re-manifest.
    pub(crate) fn verified_indexes(&self) -> Vec<u32> {
        self.verified
            .iter()
            .enumerate()
            .filter(|(_, verified)| **verified)
            .map(|(index, _)| index as u32)
            .collect()
    }

    /// `true` when every chunk of the manifest is verified.
    pub(crate) fn all_verified(&self) -> bool {
        self.verified_count == self.manifest.chunk_count
    }

    /// Reports the current cumulative verified bytes to the application.
    /// Best-effort: a lagging consumer drops the event, like the classic
    /// upload path does.
    pub(crate) fn send_progress(&self) {
        if let Some(progress_tx) = &self.progress_tx {
            let _ = progress_tx.try_send(self.verified_bytes);
        }
    }

    /// Takes the application result channel (answered exactly once).
    pub(crate) fn take_result_tx(&mut self) -> Option<oneshot::Sender<Result<(), String>>> {
        self.result_tx.take()
    }
}

/// Sibling temp path for a path target: `<name>.<transfer>.<instance>.flashshare-part`.
///
/// The transfer ID is sanitized (it is remote input) and the instance ID
/// makes the name unique per receive attempt, so a replaced transfer can
/// never share a file with its predecessor — an abandoned writer would
/// otherwise be able to write into a file that was already published.
pub(crate) fn temp_path_for(final_path: &Path, transfer_id: &str, instance: &str) -> PathBuf {
    let base = final_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "file".to_string());
    // Keep the temp name comfortably below filesystem name limits.
    let base: String = base.chars().take(120).collect();
    let transfer = sanitize_transfer_id(transfer_id);
    let mut temp = final_path.to_path_buf();
    temp.set_file_name(format!("{base}.{transfer}.{instance}.flashshare-part"));
    temp
}

/// Reduces a remote transfer ID to `[A-Za-z0-9_-]`, capped at 64 characters.
fn sanitize_transfer_id(transfer_id: &str) -> String {
    let cleaned: String = transfer_id
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || *c == '-' || *c == '_')
        .take(64)
        .collect();
    if cleaned.is_empty() {
        "transfer".to_string()
    } else {
        cleaned
    }
}

/// Checks a chunk upload request against the accepted manifest.
///
/// Pure and total: the caller validates before a single body byte is read,
/// so a wrong index, offset or length is rejected with 400 without touching
/// the file.
pub(crate) fn validate_chunk_request(
    manifest: &ChunkManifest,
    index: u32,
    offset: u64,
    length: u64,
) -> Result<(), String> {
    let descriptor = manifest.chunk(index).ok_or_else(|| {
        format!(
            "Chunk index {index} is out of range (the manifest declares {} chunks)",
            manifest.chunk_count
        )
    })?;
    if descriptor.offset != offset {
        return Err(format!(
            "Chunk {index}: offset {offset} does not match the manifest offset {}",
            descriptor.offset
        ));
    }
    if descriptor.length != length {
        return Err(format!(
            "Chunk {index}: length {length} does not match the manifest length {}",
            descriptor.length
        ));
    }
    Ok(())
}

/// Binds a received manifest to the session, the negotiated parameters and
/// the prepared file.
///
/// Runs before any application event is emitted: a manifest that fails here
/// is answered with `accepted = false` and the sender falls back to the
/// classic whole-file upload it already understands.
pub(crate) fn validate_manifest_for_file(
    manifest: &ChunkManifest,
    file: &FileDto,
    session_id: &str,
    negotiated_chunk_size: u64,
) -> Result<(), String> {
    manifest.validate().map_err(|err| err.to_string())?;
    if manifest.chunk_size != negotiated_chunk_size {
        return Err(format!(
            "Manifest chunk size {} does not match the negotiated {}",
            manifest.chunk_size, negotiated_chunk_size
        ));
    }
    if manifest.identity.session_id != session_id {
        return Err(format!(
            "Manifest session {} does not match this session",
            manifest.identity.session_id
        ));
    }
    if manifest.identity.file_id != file.id {
        return Err(format!(
            "Manifest file {} does not match the prepared file {}",
            manifest.identity.file_id, file.id
        ));
    }
    if manifest.total_size != file.size {
        return Err(format!(
            "Manifest declares {} bytes, the prepared file has {}",
            manifest.total_size, file.size
        ));
    }
    Ok(())
}

/// Outcome of streaming one chunk body into the writer.
pub(crate) enum ChunkBodyOutcome {
    /// Written and checksum-verified.
    Verified,

    /// Bytes arrived but do not match the chunk's BLAKE3 checksum; the range
    /// holds corrupt data until the sender re-sends the chunk.
    Corrupt(String),

    /// The body violated the declared chunk length (protocol error); the
    /// chunk stays unverified.
    Invalid(String),

    /// Transport or writer failure; the chunk stays unverified for a retry.
    Failed(String),
}

/// Streams one chunk request body into the file via the writer task.
///
/// Each body frame is hashed and forwarded as an offset-addressed write
/// immediately: memory use is bounded by a single frame (typically one TLS
/// record), never by the chunk or file size. The outcome is decided only
/// after the complete body arrived and its BLAKE3 hash matches the manifest
/// descriptor.
pub(crate) async fn stream_chunk_body(
    mut body: Incoming,
    descriptor: &ChunkDescriptor,
    writer_tx: &mpsc::Sender<WriterCommand>,
) -> ChunkBodyOutcome {
    let mut hasher = blake3::Hasher::new();
    let mut received: u64 = 0;

    while let Some(frame) = body.frame().await {
        let frame = match frame {
            Ok(frame) => frame,
            Err(err) => {
                return ChunkBodyOutcome::Failed(format!("Failed to read chunk body: {err}"));
            }
        };
        let Ok(data) = frame.into_data() else {
            continue; // ignore non-data frames (e.g. trailers)
        };
        if data.is_empty() {
            continue;
        }
        if received + data.len() as u64 > descriptor.length {
            return ChunkBodyOutcome::Invalid(format!(
                "Chunk {} body exceeds its declared length of {} bytes",
                descriptor.index, descriptor.length
            ));
        }

        hasher.update(&data);
        let offset = descriptor.offset + received;
        received += data.len() as u64;

        let (done_tx, done_rx) = oneshot::channel();
        let command = WriterCommand::Write {
            offset,
            data,
            done: done_tx,
        };
        if writer_tx.send(command).await.is_err() {
            return ChunkBodyOutcome::Failed("The file writer is no longer available".to_string());
        }
        match done_rx.await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => return ChunkBodyOutcome::Failed(err),
            Err(_) => {
                return ChunkBodyOutcome::Failed("The file writer task stopped".to_string());
            }
        }
    }

    if received != descriptor.length {
        return ChunkBodyOutcome::Invalid(format!(
            "Chunk {} body has {received} bytes, expected {}",
            descriptor.index, descriptor.length
        ));
    }

    let actual = hasher.finalize().to_hex().to_string();
    if actual != descriptor.checksum {
        return ChunkBodyOutcome::Corrupt(format!(
            "Chunk {} checksum mismatch: expected {}, got {}",
            descriptor.index, descriptor.checksum, actual
        ));
    }
    ChunkBodyOutcome::Verified
}

/// Spawns the writer task and returns its command sender plus a receiver for
/// the open result (the destination must be usable before the manifest is
/// accepted).
fn spawn_writer(
    destination: WriterDestination,
    manifest: &ChunkManifest,
    timestamps: FileTimestamps,
) -> (
    mpsc::Sender<WriterCommand>,
    oneshot::Receiver<Result<(), String>>,
) {
    let (writer_tx, mut writer_rx) = mpsc::channel(WRITER_CHANNEL_CAPACITY);
    let (ready_tx, ready_rx) = oneshot::channel();
    let total_size = manifest.total_size;
    let expected_checksum = manifest.file_checksum.clone();

    tokio::spawn(async move {
        let (mut file, mut temp) = match destination {
            WriterDestination::Path {
                temp,
                final_path,
                fresh,
            } => {
                // Opened for reading as well: finalize re-reads the complete
                // file for the whole-file checksum (a write-only handle
                // cannot, e.g. `File::create` on either platform). A restored
                // temp (resume, Stage 6) must keep its already-received
                // bytes, so only a fresh one is truncated.
                let mut options = tokio::fs::OpenOptions::new();
                options.read(true).write(true).create(true).truncate(fresh);
                match options.open(&temp).await {
                    Ok(file) => (file, Some((temp, final_path))),
                    Err(err) => {
                        let _ = ready_tx.send(Err(format!(
                            "Failed to create {}: {err}",
                            temp.display()
                        )));
                        return;
                    }
                }
            }
            #[cfg(target_os = "android")]
            WriterDestination::Fd(file) => (file, None),
        };
        let _ = ready_tx.send(Ok(()));

        let mut finalized = false;
        while let Some(command) = writer_rx.recv().await {
            match command {
                WriterCommand::Write { offset, data, done } => {
                    let result = write_at(&mut file, offset, &data).await;
                    let _ = done.send(result);
                }
                WriterCommand::Finalize { done } => {
                    if finalized {
                        let _ = done.send(Ok(()));
                        continue;
                    }
                    let (returned, result) = finalize(
                        file,
                        total_size,
                        &expected_checksum,
                        timestamps,
                        &mut temp,
                    )
                    .await;
                    file = returned;
                    if result.is_ok() {
                        finalized = true;
                    }
                    let _ = done.send(result);
                }
            }
        }

        // Every sender is gone: either the file was published (temp is None
        // after a successful rename) or the transfer was abandoned — remove
        // the partial file in the latter case.
        if !finalized {
            if let Some((temp, _)) = temp {
                if let Err(err) = tokio::fs::remove_file(&temp).await {
                    if err.kind() != std::io::ErrorKind::NotFound {
                        tracing::warn!("Could not remove partial file {}: {err}", temp.display());
                    }
                }
            }
        }
    });

    (writer_tx, ready_rx)
}

/// Writes `data` at `offset`. Only ever called from the writer task, so the
/// seek+write pair is never interleaved with another write.
async fn write_at(file: &mut tokio::fs::File, offset: u64, data: &[u8]) -> Result<(), String> {
    file.seek(std::io::SeekFrom::Start(offset))
        .await
        .map_err(|err| format!("Failed to seek to {offset}: {err}"))?;
    file.write_all(data)
        .await
        .map_err(|err| format!("Failed to write at {offset}: {err}"))?;
    Ok(())
}

/// The final integrity gate: flush, size check, whole-file BLAKE3 re-read,
/// timestamps, then publish (rename for path targets).
///
/// Takes the handle by value (the timestamp step converts it to a standard
/// file and back) and always returns it, so the writer task can keep serving
/// commands after a failed attempt. On success `temp` is cleared (the file
/// no longer exists under its temp name); on failure the temp file stays,
/// and the caller's drop of the receive state removes it.
async fn finalize(
    mut file: tokio::fs::File,
    total_size: u64,
    expected_checksum: &str,
    timestamps: FileTimestamps,
    temp: &mut Option<(PathBuf, PathBuf)>,
) -> (tokio::fs::File, Result<(), FinalizeFailure>) {
    if let Err(err) = file.flush().await {
        return (
            file,
            Err(FinalizeFailure::Io(format!("Failed to flush the file: {err}"))),
        );
    }
    // Durability before publishing. Best-effort: not every provider (e.g.
    // some SAF documents) supports fsync, and a failed sync is not a
    // correctness problem for the transfer itself.
    if let Err(err) = file.sync_all().await {
        tracing::warn!("sync_all before publishing failed: {err}");
    }

    let on_disk = match file.metadata().await {
        Ok(metadata) => metadata.len(),
        Err(err) => {
            return (
                file,
                Err(FinalizeFailure::Io(format!("Failed to stat the file: {err}"))),
            );
        }
    };
    if on_disk != total_size {
        return (
            file,
            Err(FinalizeFailure::Io(format!(
                "The file holds {on_disk} bytes, expected {total_size}"
            ))),
        );
    }

    // Whole-file re-read: the manifest's file checksum must match the
    // reconstructed bytes before anything is published.
    if let Err(err) = file.seek(std::io::SeekFrom::Start(0)).await {
        return (
            file,
            Err(FinalizeFailure::Io(format!(
                "Failed to rewind the file: {err}"
            ))),
        );
    }
    let mut hasher = blake3::Hasher::new();
    let mut buffer = vec![0u8; REHASH_BUFFER_SIZE];
    loop {
        match file.read(&mut buffer).await {
            Ok(0) => break,
            Ok(read) => {
                hasher.update(&buffer[..read]);
            }
            Err(err) => {
                return (
                    file,
                    Err(FinalizeFailure::Io(format!(
                        "Failed to re-read the file: {err}"
                    ))),
                );
            }
        }
    }
    let actual = hasher.finalize().to_hex().to_string();
    if actual != expected_checksum {
        return (
            file,
            Err(FinalizeFailure::Checksum(format!(
                "Whole-file checksum mismatch: expected {expected_checksum}, got {actual}"
            ))),
        );
    }

    // Timestamps are applied on the still-open handle, before publishing: a
    // descriptor has no path to address the file by afterwards, and the
    // rename carries the handle's timestamps to the final name anyway.
    // Best-effort, like the classic upload path.
    if timestamps.modified.is_some() || timestamps.accessed.is_some() {
        let mut times = std::fs::FileTimes::new();
        if let Some(modified) = timestamps.modified {
            times = times.set_modified(modified);
        }
        if let Some(accessed) = timestamps.accessed {
            times = times.set_accessed(accessed);
        }
        let std_file = file.into_std().await;
        match std_file.try_clone() {
            Ok(clone) => {
                // Also moves the syscall off the async runtime, like the
                // classic writer does.
                let result = tokio::task::spawn_blocking(move || clone.set_times(times)).await;
                if let Ok(Err(err)) = result {
                    tracing::warn!("Could not set file timestamps: {err}");
                }
            }
            Err(err) => tracing::warn!("Could not clone the file handle for timestamps: {err}"),
        }
        file = tokio::fs::File::from_std(std_file);
    }

    if let Some((temp_path, final_path)) = temp.take() {
        if let Err(err) = tokio::fs::rename(&temp_path, &final_path).await {
            return (
                file,
                Err(FinalizeFailure::Io(format!(
                    "Failed to publish {}: {err}",
                    final_path.display()
                ))),
            );
        }
    }

    (file, Ok(()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::chunk::{FileIdentity, MIN_CHUNK_SIZE};
    use std::io::Cursor;

    fn manifest_for(bytes: &[u8], transfer_id: &str) -> ChunkManifest {
        ChunkManifest::build_from_reader(
            &mut Cursor::new(bytes),
            FileIdentity {
                transfer_id: transfer_id.to_string(),
                session_id: "session-1".to_string(),
                file_id: "file-1".to_string(),
                file_name: "out.bin".to_string(),
            },
            bytes.len() as u64,
            MIN_CHUNK_SIZE,
        )
        .unwrap()
    }

    fn file_dto(id: &str, size: u64) -> FileDto {
        FileDto {
            id: id.to_string(),
            file_name: "out.bin".to_string(),
            size,
            file_type: "application/octet-stream".to_string(),
            sha256: None,
            preview: None,
            metadata: None,
        }
    }

    fn temp_dir() -> PathBuf {
        let dir = std::env::temp_dir().join(format!("flash-share-chunk-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn temp_path_is_a_sanitized_sibling_of_the_final_file() {
        let final_path = Path::new("/base/dir/out.bin");

        let temp = temp_path_for(final_path, "abc-123", "inst");
        assert_eq!(temp.parent(), final_path.parent());
        assert_eq!(
            temp.file_name().unwrap().to_string_lossy(),
            "out.bin.abc-123.inst.flashshare-part"
        );

        // Remote input cannot escape the directory or add separators.
        let temp = temp_path_for(final_path, "../../etc/passwd", "i");
        assert_eq!(
            temp.file_name().unwrap().to_string_lossy(),
            "out.bin.etcpasswd.i.flashshare-part"
        );
        assert_eq!(temp.parent(), final_path.parent());

        // Empty and non-ASCII ids collapse to a fixed token.
        let temp = temp_path_for(final_path, "…", "i");
        assert_eq!(
            temp.file_name().unwrap().to_string_lossy(),
            "out.bin.transfer.i.flashshare-part"
        );

        // Long ids are capped so the file name stays within limits.
        let long = "x".repeat(500);
        let temp = temp_path_for(final_path, &long, "i");
        let name = temp.file_name().unwrap().to_string_lossy().into_owned();
        assert!(name.len() < 100 + 64 + 32, "name too long: {name}");

        // Distinct instances never collide, even for the same transfer.
        let a = temp_path_for(final_path, "t", "one");
        let b = temp_path_for(final_path, "t", "two");
        assert_ne!(a, b);
    }

    #[test]
    fn chunk_request_validation_matches_the_manifest() {
        let bytes: Vec<u8> = (0..150_000u32).map(|i| i as u8).collect();
        let manifest = manifest_for(&bytes, "t1");
        assert_eq!(manifest.chunk_count, 3);

        let descriptor = manifest.chunk(1).unwrap().clone();
        assert!(validate_chunk_request(&manifest, 1, descriptor.offset, descriptor.length).is_ok());

        // Out-of-range index.
        assert!(validate_chunk_request(&manifest, 3, 0, 0).is_err());
        // Wrong offset: would write outside the chunk's byte range.
        assert!(
            validate_chunk_request(&manifest, 1, descriptor.offset + 1, descriptor.length).is_err()
        );
        // Wrong length: would extend past the chunk's byte range.
        assert!(
            validate_chunk_request(&manifest, 1, descriptor.offset, descriptor.length + 1).is_err()
        );
    }

    #[test]
    fn manifest_binding_rejects_mismatched_parties() {
        let bytes: Vec<u8> = vec![7; 1000];
        let manifest = manifest_for(&bytes, "t1");
        let file = file_dto("file-1", 1000);

        assert!(validate_manifest_for_file(&manifest, &file, "session-1", MIN_CHUNK_SIZE).is_ok());

        // Wrong session.
        assert!(
            validate_manifest_for_file(&manifest, &file, "session-2", MIN_CHUNK_SIZE).is_err()
        );
        // Wrong file ID.
        let other_file = file_dto("file-2", 1000);
        assert!(
            validate_manifest_for_file(&manifest, &other_file, "session-1", MIN_CHUNK_SIZE).is_err()
        );
        // Size differs from the prepared file.
        let sized_differently = file_dto("file-1", 999);
        assert!(
            validate_manifest_for_file(&manifest, &sized_differently, "session-1", MIN_CHUNK_SIZE)
                .is_err()
        );
        // Chunk size differs from what was negotiated.
        assert!(validate_manifest_for_file(&manifest, &file, "session-1", 4 * 1024 * 1024).is_err());

        // Structurally broken manifests (hostile deserialization) fail first.
        let mut tampered = manifest_for(&bytes, "t1");
        tampered.version = 99;
        assert!(validate_manifest_for_file(&tampered, &file, "session-1", MIN_CHUNK_SIZE).is_err());

        let mut tampered = manifest_for(&bytes, "t1");
        tampered.chunks[0].checksum = "z".repeat(64);
        assert!(validate_manifest_for_file(&tampered, &file, "session-1", MIN_CHUNK_SIZE).is_err());

        let mut tampered = manifest_for(&bytes, "t1");
        tampered.total_size += 1;
        assert!(validate_manifest_for_file(&tampered, &file, "session-1", MIN_CHUNK_SIZE).is_err());
    }

    async fn write_chunk(
        writer_tx: &mpsc::Sender<WriterCommand>,
        descriptor: &ChunkDescriptor,
        data: &[u8],
    ) -> Result<(), String> {
        let (done_tx, done_rx) = oneshot::channel();
        writer_tx
            .send(WriterCommand::Write {
                offset: descriptor.offset,
                data: Bytes::copy_from_slice(data),
                done: done_tx,
            })
            .await
            .map_err(|_| "writer gone".to_string())?;
        done_rx.await.map_err(|_| "writer died".to_string())?
    }

    async fn finalize_writer(
        writer_tx: &mpsc::Sender<WriterCommand>,
    ) -> Result<(), FinalizeFailure> {
        let (done_tx, done_rx) = oneshot::channel();
        writer_tx
            .send(WriterCommand::Finalize { done: done_tx })
            .await
            .map_err(|_| FinalizeFailure::Io("writer gone".to_string()))?;
        done_rx
            .await
            .unwrap_or(Err(FinalizeFailure::Io("writer died".to_string())))
    }

    #[tokio::test]
    async fn writer_reassembles_out_of_order_chunks_and_publishes() {
        let dir = temp_dir();
        let final_path = dir.join("out.bin");
        let bytes: Vec<u8> = (0..150_000u32).map(|i| (i % 251) as u8).collect();
        let manifest = manifest_for(&bytes, "t1");
        let temp = temp_path_for(&final_path, "t1", "inst");

        let (writer_tx, ready_rx) = spawn_writer(
            WriterDestination::Path {
                temp: temp.clone(),
                final_path: final_path.clone(),
                fresh: true,
            },
            &manifest,
            FileTimestamps::default(),
        );
        ready_rx.await.unwrap().unwrap();
        assert!(temp.exists(), "temp file must exist before any write");

        // Reverse order: reconstruction must not depend on arrival order.
        for descriptor in manifest.chunks.iter().rev() {
            let slice = &bytes[descriptor.offset as usize..(descriptor.offset + descriptor.length) as usize];
            write_chunk(&writer_tx, descriptor, slice).await.unwrap();
        }

        finalize_writer(&writer_tx).await.unwrap();

        let published = tokio::fs::read(&final_path).await.unwrap();
        assert_eq!(published, bytes);
        assert!(!temp.exists(), "temp file must be gone after publishing");

        drop(writer_tx);
        tokio::fs::remove_dir_all(&dir).await.ok();
    }

    #[tokio::test]
    async fn writer_removes_the_temp_file_when_abandoned() {
        let dir = temp_dir();
        let final_path = dir.join("out.bin");
        let bytes: Vec<u8> = vec![3; 70_000];
        let manifest = manifest_for(&bytes, "t1");
        let temp = temp_path_for(&final_path, "t1", "inst");

        let (writer_tx, ready_rx) = spawn_writer(
            WriterDestination::Path {
                temp: temp.clone(),
                final_path: final_path.clone(),
                fresh: true,
            },
            &manifest,
            FileTimestamps::default(),
        );
        ready_rx.await.unwrap().unwrap();

        let descriptor = manifest.chunk(0).unwrap().clone();
        write_chunk(&writer_tx, &descriptor, &bytes[..descriptor.length as usize])
            .await
            .unwrap();

        // Dropping the last sender (session cancelled / state replaced) must
        // remove the partial file and never publish anything.
        drop(writer_tx);
        for _ in 0..100 {
            if !temp.exists() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(!temp.exists(), "abandoned transfer must not leave a temp file");
        assert!(!final_path.exists());

        tokio::fs::remove_dir_all(&dir).await.ok();
    }

    #[tokio::test]
    async fn writer_finalize_refuses_a_wrong_whole_file_checksum() {
        let dir = temp_dir();
        let final_path = dir.join("out.bin");
        let bytes: Vec<u8> = vec![9; 70_000];
        let mut manifest = manifest_for(&bytes, "t1");
        // A lying whole-file checksum: every chunk still verifies, so only
        // the final gate can catch it.
        manifest.file_checksum = "0".repeat(64);
        let temp = temp_path_for(&final_path, "t1", "inst");

        let (writer_tx, ready_rx) = spawn_writer(
            WriterDestination::Path {
                temp: temp.clone(),
                final_path: final_path.clone(),
                fresh: true,
            },
            &manifest,
            FileTimestamps::default(),
        );
        ready_rx.await.unwrap().unwrap();

        for descriptor in manifest.chunks.iter() {
            let slice = &bytes[descriptor.offset as usize..(descriptor.offset + descriptor.length) as usize];
            write_chunk(&writer_tx, descriptor, slice).await.unwrap();
        }

        let result = finalize_writer(&writer_tx).await;
        assert!(matches!(result, Err(FinalizeFailure::Checksum(_))), "got {result:?}");
        assert!(
            !final_path.exists(),
            "a failed verification must never publish the file"
        );

        // The receive state is dropped after a failed finalize; the writer
        // then removes its temp file.
        drop(writer_tx);
        for _ in 0..100 {
            if !temp.exists() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert!(!temp.exists());

        tokio::fs::remove_dir_all(&dir).await.ok();
    }

    #[tokio::test]
    async fn writer_finalize_detects_a_size_mismatch() {
        let dir = temp_dir();
        let final_path = dir.join("out.bin");
        let bytes: Vec<u8> = vec![1; 1000];
        let mut manifest = manifest_for(&bytes, "t1");
        manifest.total_size += 100; // lies about the size; chunks stay valid
        let temp = temp_path_for(&final_path, "t1", "inst");

        let (writer_tx, ready_rx) = spawn_writer(
            WriterDestination::Path {
                temp: temp.clone(),
                final_path: final_path.clone(),
                fresh: true,
            },
            &manifest,
            FileTimestamps::default(),
        );
        ready_rx.await.unwrap().unwrap();

        for descriptor in manifest.chunks.iter() {
            let slice = &bytes[descriptor.offset as usize..(descriptor.offset + descriptor.length) as usize];
            write_chunk(&writer_tx, descriptor, slice).await.unwrap();
        }

        let result = finalize_writer(&writer_tx).await;
        assert!(matches!(result, Err(FinalizeFailure::Io(_))), "got {result:?}");
        assert!(!final_path.exists());

        drop(writer_tx);
        tokio::fs::remove_dir_all(&dir).await.ok();
    }

    #[tokio::test]
    async fn finalize_is_idempotent_after_success() {
        let dir = temp_dir();
        let final_path = dir.join("out.bin");
        let bytes: Vec<u8> = vec![5; 1000];
        let manifest = manifest_for(&bytes, "t1");
        let temp = temp_path_for(&final_path, "t1", "inst");

        let (writer_tx, ready_rx) = spawn_writer(
            WriterDestination::Path {
                temp: temp.clone(),
                final_path: final_path.clone(),
                fresh: true,
            },
            &manifest,
            FileTimestamps::default(),
        );
        ready_rx.await.unwrap().unwrap();

        let descriptor = manifest.chunk(0).unwrap().clone();
        write_chunk(&writer_tx, &descriptor, &bytes).await.unwrap();
        finalize_writer(&writer_tx).await.unwrap();

        // A duplicate `complete` request reports success again instead of
        // re-hashing a file whose temp name no longer exists.
        assert!(finalize_writer(&writer_tx).await.is_ok());
        assert_eq!(tokio::fs::read(&final_path).await.unwrap(), bytes);

        drop(writer_tx);
        tokio::fs::remove_dir_all(&dir).await.ok();
    }
}
