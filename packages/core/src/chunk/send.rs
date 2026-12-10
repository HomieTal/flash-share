//! Sender-side driver of the chunk engine: worker pool, adaptive
//! concurrency and the manifest/chunk/complete request flow.
//!
//! This module is the transport-bound counterpart of the pure
//! [`crate::chunk::manifest`] / [`crate::chunk::scheduler`] primitives (the
//! receiver lives in `http::server::common::chunk_receive`). One call,
//! [`send_file_chunked`], takes a prepared file from disk to a published
//! file on the receiver:
//!
//! 1. build the manifest by streaming the file once (bounded memory),
//! 2. POST it — `accepted = false` means the receiver cannot do chunked
//!    transfer for this file and the caller falls back to the classic
//!    whole-file upload ([`ChunkSendOutcome::Rejected`]),
//! 3. run a pool of chunk workers over the [`ChunkScheduler`]: each worker
//!    claims an independent chunk, reads exactly its byte range, and streams
//!    it as one offset-addressed request; failures retry per chunk with the
//!    scheduler's backoff, a checksum mismatch (422) is just another failure,
//! 4. POST `complete`, which only succeeds after the receiver re-hashed the
//!    whole file; a failed verification resets the receiver, so the whole
//!    cycle repeats up to [`MAX_FILE_ATTEMPTS`] times.
//!
//! The pool starts with **one** worker and only grows when parallelism has
//! proven beneficial (see [`AdaptiveConcurrency`]): a chunk that still
//! completes about as fast as it did alone means the extra worker adds
//! throughput; chunks that slow down (contention) or fail shrink the pool
//! again. Memory stays bounded by `max_workers × chunk_size` for the body
//! buffers plus one file read at a time per worker.

use crate::chunk::manifest::{ChunkManifest, FileIdentity};
use crate::chunk::scheduler::{ChunkScheduler, FailureOutcome, RetryPolicy};
use crate::http::client::ClientError;
use crate::http::client::v2::LsHttpClientV2;
use crate::model::discovery::ProtocolType;
use crate::model::transfer::FileDto;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncSeekExt, SeekFrom};
use tokio_util::sync::CancellationToken;

/// Upper bound for the worker pool. Four streams saturate a typical LAN
/// link without wasting memory; the adaptive rule may never grow past it.
pub const DEFAULT_MAX_WORKERS: usize = 4;

/// Whole-file attempts (manifest → chunks → complete) after a failed final
/// verification. Matches the receiver's bound: it accepts a fresh manifest
/// until its own attempt counter reaches three.
pub const MAX_FILE_ATTEMPTS: u32 = 3;

/// Pause when nothing is claimable (all remaining chunks are in backoff).
const CLAIM_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Pause of a worker whose slot is above the current concurrency limit.
/// It wakes often enough to start promptly when the pool grows.
const RETIRED_WORKER_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Tunables of one chunked send.
#[derive(Debug, Clone)]
pub struct ChunkSendOptions {
    /// Chunk size offered to the receiver; must equal what was negotiated
    /// in prepare-upload.
    pub chunk_size: u64,
    /// Highest worker count the adaptive rule may reach.
    pub max_workers: usize,
    /// Per-chunk retry budget and backoff shape.
    pub policy: RetryPolicy,
}

impl Default for ChunkSendOptions {
    fn default() -> Self {
        Self {
            chunk_size: crate::chunk::manifest::DEFAULT_CHUNK_SIZE,
            max_workers: DEFAULT_MAX_WORKERS,
            policy: RetryPolicy::default(),
        }
    }
}

/// Everything one file's chunked send needs, bundled to keep the signature
/// readable.
#[derive(Debug, Clone)]
pub struct ChunkSendRequest {
    pub protocol: ProtocolType,
    pub host: String,
    pub port: u16,
    pub public_key: Option<String>,
    pub session_id: String,
    pub file_id: String,
    pub token: String,
    /// On-disk source; read concurrently by the workers.
    pub path: PathBuf,
    /// Prepared file metadata (its `size` must match the source on disk).
    pub file: FileDto,
    /// Cumulative progress cell (all files of the session) plus the byte
    /// offset this file starts at. Updated as chunks verify.
    pub progress: Option<(Arc<AtomicU64>, u64)>,
    /// Retry counter for this file: incremented once per scheduled
    /// per-chunk retry, so a UI can show "retrying" without parsing logs.
    /// Exhausted budgets are *not* counted here — they end the transfer.
    pub retries: Option<Arc<AtomicU64>>,
    /// Cooperative pause switch (Stage 7). Workers check it before claiming
    /// the next chunk: while paused the pool stops claiming new work,
    /// in-flight chunks finish, and resuming continues exactly where the
    /// transfer stopped. A fresh gate is unpaused, so callers that do not
    /// need pause are unaffected.
    pub pause: PauseGate,
}

/// Cooperative pause switch for one chunked send.
///
/// Cloneable so the layer that drives the transfer (CLI, Flutter UI) keeps a
/// handle while the request carries another into the worker pool. Built on a
/// `watch` channel: a resume that happens before a worker even looks is
/// never lost, and every waiting worker wakes at once.
#[derive(Clone)]
pub struct PauseGate {
    state: Arc<tokio::sync::watch::Sender<bool>>,
    /// Keeps the channel open: `send` fails while no receiver exists, and
    /// `pause()` must land even before the first worker subscribes.
    _alive: tokio::sync::watch::Receiver<bool>,
}

impl PauseGate {
    /// A gate in the running state (nothing is paused).
    pub fn new() -> Self {
        let (tx, rx) = tokio::sync::watch::channel(false);
        Self {
            state: Arc::new(tx),
            _alive: rx,
        }
    }

    /// Stops workers from claiming new chunks (already-claimed chunks
    /// finish first — the pause is graceful, never mid-request).
    pub fn pause(&self) {
        let _ = self.state.send(true);
    }

    /// Lets the pool continue from where it stopped.
    pub fn resume(&self) {
        let _ = self.state.send(false);
    }

    /// Current state, for UIs and tests.
    pub fn is_paused(&self) -> bool {
        *self.state.borrow()
    }

    fn waiter(&self) -> tokio::sync::watch::Receiver<bool> {
        self.state.subscribe()
    }
}

impl Default for PauseGate {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Debug for PauseGate {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("PauseGate")
            .field("paused", &self.is_paused())
            .finish()
    }
}

/// Blocks while `gate` is paused; returns `false` if the send was cancelled
/// first (the caller must exit), `true` when claiming may proceed.
///
/// The poll tick exists for one race: a worker that fails an in-flight chunk
/// while others wait can abort the pool, and a paused worker must notice
/// that within a tick instead of waiting for a resume that may never come.
async fn wait_while_paused(
    gate: &PauseGate,
    cancel: &CancellationToken,
    aborted: &AtomicBool,
) -> bool {
    let mut rx = gate.waiter();
    loop {
        if aborted.load(Ordering::Relaxed) {
            return true; // the caller's loop re-checks `aborted` and exits
        }
        if !*rx.borrow_and_update() {
            return true;
        }
        tokio::select! {
            changed = rx.changed() => {
                if changed.is_err() {
                    return true; // gate dropped: keep running
                }
            }
            _ = cancel.cancelled() => return false,
            _ = tokio::time::sleep(Duration::from_millis(100)) => {}
        }
    }
}

/// Result of [`send_file_chunked`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChunkSendOutcome {
    /// Every chunk was acked and the receiver's whole-file verification
    /// passed; the file is published on the receiver.
    Completed,
    /// The receiver refused the manifest (no chunk engine negotiated, a
    /// stream target, or a manifest that does not match). The caller should
    /// fall back to the classic whole-file upload — nothing was sent.
    Rejected(String),
    /// Unrecoverable: retry budget spent, the source file changed, or the
    /// session died. The caller should cancel the session.
    Failed(String),
    /// Cancelled locally or by the receiver.
    Cancelled,
}

/// How many chunk workers may run at once, decided from measured timings.
///
/// Rules (pure and unit-tested):
///
/// * start at **1** worker — nothing is assumed about the link;
/// * the first successful chunk fixes the *baseline* (single-stream
///   duration) and probes **2** workers: benefit cannot be known without
///   trying, and one chunk of measurement is the cheapest possible trial;
/// * afterwards an EWMA of recent chunk durations is compared to the
///   baseline: still ≤ 1.25× as fast per chunk → the parallel streams are
///   not fighting each other → grow by one (up to `max`);
/// * ≥ 2× slower per chunk → contention → shrink by one;
/// * any failed attempt → multiplicative decrease (halve, floor 1).
#[derive(Debug, Clone)]
pub struct AdaptiveConcurrency {
    limit: usize,
    max: usize,
    baseline: Option<Duration>,
    ewma: Option<Duration>,
}

impl AdaptiveConcurrency {
    pub fn new(max: usize) -> Self {
        Self {
            limit: 1,
            max: max.max(1),
            baseline: None,
            ewma: None,
        }
    }

    pub fn limit(&self) -> usize {
        self.limit
    }

    /// Records a successfully acked chunk of `duration`.
    pub fn on_success(&mut self, duration: Duration) {
        if self.baseline.is_none() {
            // First chunk ever: this was a single-stream measurement.
            self.baseline = Some(duration);
            if self.limit < self.max {
                self.limit = 2;
            }
            return;
        }

        self.ewma = Some(match self.ewma {
            None => duration,
            Some(previous) => previous.mul_f64(0.75) + duration.mul_f64(0.25),
        });

        let (Some(baseline), Some(ewma)) = (self.baseline, self.ewma) else {
            return;
        };
        if ewma <= baseline.mul_f64(1.25) {
            if self.limit < self.max {
                self.limit += 1;
            }
        } else if ewma >= baseline.mul_f64(2.0) && self.limit > 1 {
            self.limit -= 1;
        }
    }

    /// Records a failed attempt (any reason): back off immediately.
    pub fn on_failure(&mut self) {
        self.limit = (self.limit / 2).max(1);
    }
}

/// Shared state of one attempt's worker pool.
struct PoolShared {
    scheduler: tokio::sync::Mutex<ChunkScheduler>,
    adaptive: Mutex<AdaptiveConcurrency>,
    /// Set when a worker hit an unrecoverable problem (retry budget spent,
    /// fatal protocol error, source unreadable); all workers stop.
    aborted: AtomicBool,
    /// Why the pool stopped abnormally, for the final error message.
    abort_reason: Mutex<String>,
    /// Verified bytes of this file so far (includes resume head start).
    verified_bytes: AtomicU64,
    /// Mirrors `ChunkSendRequest::retries`: bumped on every retry the
    /// scheduler schedules, so workers can surface it without the request.
    retries: Option<Arc<AtomicU64>>,
}

enum WorkerExit {
    Complete,
    Cancelled,
}

/// Sends one prepared file with the chunk engine: manifest → parallel
/// chunks → final verification.
///
/// See the module docs for the flow. `options.chunk_size` must be the
/// value the receiver accepted in prepare-upload.
pub async fn send_file_chunked(
    client: &LsHttpClientV2,
    request: ChunkSendRequest,
    options: ChunkSendOptions,
    cancel: CancellationToken,
) -> ChunkSendOutcome {
    for _attempt in 0..MAX_FILE_ATTEMPTS {
        if cancel.is_cancelled() {
            return ChunkSendOutcome::Cancelled;
        }

        // 1. Manifest: stream the source once, off the async runtime.
        let manifest = match build_manifest(&request, &options).await {
            Ok(manifest) => Arc::new(manifest),
            Err(reason) => {
                if cancel.is_cancelled() {
                    return ChunkSendOutcome::Cancelled;
                }
                return ChunkSendOutcome::Failed(format!(
                    "Could not read {}: {reason}",
                    request.file.file_name
                ));
            }
        };

        // 2. Offer it. `accepted = false` is the documented fallback path.
        let resume = match client
            .upload_manifest(
                request.protocol.clone(),
                &request.host,
                request.port,
                request.public_key.clone(),
                &request.session_id,
                &request.file_id,
                &request.token,
                &manifest,
                cancel.clone(),
            )
            .await
        {
            Ok(response) if response.accepted => response.resume,
            Ok(response) => {
                return ChunkSendOutcome::Rejected(response.reason.unwrap_or_else(|| {
                    "The receiver refused the chunk manifest".to_string()
                }));
            }
            Err(ClientError::Cancelled) => return ChunkSendOutcome::Cancelled,
            Err(ClientError::StatusCode(err)) if err.status == 409 => {
                return ChunkSendOutcome::Rejected(err.message.unwrap_or_else(|| {
                    "The session did not negotiate the chunk engine".to_string()
                }));
            }
            Err(err) => return ChunkSendOutcome::Failed(format!("Manifest request failed: {err}")),
        };

        // 3. Scheduler: fresh state plus whatever the receiver already has.
        let mut scheduler = ChunkScheduler::new(manifest.chunk_count, options.policy);
        let mut resume_bytes = 0u64;
        if let Some(resume) = resume {
            for index in resume.verified {
                if scheduler.mark_verified(index).is_ok() {
                    if let Some(descriptor) = manifest.chunk(index) {
                        resume_bytes += descriptor.length;
                    }
                }
            }
        }

        let shared = Arc::new(PoolShared {
            scheduler: tokio::sync::Mutex::new(scheduler),
            adaptive: Mutex::new(AdaptiveConcurrency::new(options.max_workers)),
            aborted: AtomicBool::new(false),
            abort_reason: Mutex::new(String::new()),
            verified_bytes: AtomicU64::new(resume_bytes),
            retries: request.retries.clone(),
        });
        report_progress(&request.progress, resume_bytes);

        // 4. Worker pool.
        let pool = run_pool(
            client,
            &request,
            &options,
            &manifest,
            shared.clone(),
            cancel.clone(),
        );
        let exit = pool.await;

        match exit {
            WorkerExit::Cancelled => return ChunkSendOutcome::Cancelled,
            WorkerExit::Complete => {}
        }
        if shared.aborted.load(Ordering::Relaxed) {
            let reason = shared.abort_reason.lock().unwrap().clone();
            if cancel.is_cancelled() {
                return ChunkSendOutcome::Cancelled;
            }
            return ChunkSendOutcome::Failed(reason);
        }

        // 5. Final gate on the receiver: publish or reset-and-retry.
        match client
            .upload_complete(
                request.protocol.clone(),
                &request.host,
                request.port,
                request.public_key.clone(),
                &request.session_id,
                &request.file_id,
                &request.token,
                cancel.clone(),
            )
            .await
        {
            Ok(response) if response.verified => {
                report_progress(&request.progress, request.file.size);
                return ChunkSendOutcome::Completed;
            }
            Ok(response) => {
                // The receiver reset the file: try again with a fresh
                // manifest while its attempt budget allows it.
                tracing::info!(
                    "Final verification of {} failed (attempt {_attempt}/{}): {}",
                    request.file.file_name,
                    MAX_FILE_ATTEMPTS,
                    response.reason.as_deref().unwrap_or("unknown reason")
                );
            }
            Err(ClientError::Cancelled) => return ChunkSendOutcome::Cancelled,
            Err(err) => {
                return ChunkSendOutcome::Failed(format!(
                    "Final verification request failed: {err}"
                ));
            }
        }
    }

    ChunkSendOutcome::Failed(format!(
        "The receiver's final verification failed {MAX_FILE_ATTEMPTS} times"
    ))
}

/// Streams the source once into a manifest, off the async runtime.
async fn build_manifest(
    request: &ChunkSendRequest,
    options: &ChunkSendOptions,
) -> Result<ChunkManifest, String> {
    let path = request.path.clone();
    let total_size = request.file.size;
    let chunk_size = options.chunk_size;
    let identity = FileIdentity {
        transfer_id: uuid::Uuid::new_v4().simple().to_string(),
        session_id: request.session_id.clone(),
        file_id: request.file_id.clone(),
        file_name: request.file.file_name.clone(),
    };

    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::open(&path)
            .map_err(|err| format!("opening the source failed: {err}"))?;
        ChunkManifest::build_from_reader(&mut file, identity, total_size, chunk_size)
            .map_err(|err| format!("hashing the source failed: {err}"))
    })
    .await
    .map_err(|err| format!("manifest task failed: {err}"))?
}

/// Runs the worker pool for one attempt and returns when every chunk is
/// verified or the attempt stopped.
async fn run_pool(
    client: &LsHttpClientV2,
    request: &ChunkSendRequest,
    options: &ChunkSendOptions,
    manifest: &Arc<ChunkManifest>,
    shared: Arc<PoolShared>,
    cancel: CancellationToken,
) -> WorkerExit {
    let mut workers = Vec::with_capacity(options.max_workers);
    for slot in 0..options.max_workers {
        workers.push(tokio::spawn(worker(
            slot,
            client.clone_ref(),
            request.clone(),
            manifest.clone(),
            shared.clone(),
            cancel.clone(),
        )));
    }

    let mut outcome = WorkerExit::Complete;
    for worker in workers {
        match worker.await {
            Ok(WorkerExit::Cancelled) => outcome = WorkerExit::Cancelled,
            Ok(WorkerExit::Complete) => {}
            Err(err) => {
                shared.aborted.store(true, Ordering::Relaxed);
                *shared.abort_reason.lock().unwrap() =
                    format!("A chunk worker stopped unexpectedly: {err}");
            }
        }
    }
    outcome
}

/// One worker: claim → read range → POST → record, until the file is done.
async fn worker(
    slot: usize,
    client: LsHttpClientV2,
    request: ChunkSendRequest,
    manifest: Arc<ChunkManifest>,
    shared: Arc<PoolShared>,
    cancel: CancellationToken,
) -> WorkerExit {
    let mut file = match tokio::fs::File::open(&request.path).await {
        Ok(file) => file,
        Err(err) => {
            abort(&shared, format!("Could not open {}: {err}", request.file.file_name));
            return WorkerExit::Complete;
        }
    };

    loop {
        if cancel.is_cancelled() {
            return WorkerExit::Cancelled;
        }
        if shared.aborted.load(Ordering::Relaxed) {
            return WorkerExit::Complete;
        }

        // Cooperative pause (Stage 7): no new chunk is claimed while the
        // gate is closed; a chunk already in flight finishes first and
        // resuming continues from the next claim.
        if !wait_while_paused(&request.pause, &cancel, &shared.aborted).await {
            return WorkerExit::Cancelled;
        }
        if shared.aborted.load(Ordering::Relaxed) {
            return WorkerExit::Complete;
        }

        // Respect the current concurrency limit: slots above it idle until
        // the adaptive rule grows the pool — but they must still retire as
        // soon as the file is done, because growth is opportunistic and
        // `run_pool` joins every worker.
        let limit = shared.adaptive.lock().unwrap().limit();
        if slot >= limit {
            if let Some(exit) = pool_exit(&shared).await {
                return exit;
            }
            tokio::time::sleep(RETIRED_WORKER_POLL_INTERVAL).await;
            continue;
        }

        let claim = {
            let mut scheduler = shared.scheduler.lock().await;
            scheduler.claim()
        };
        let Some(index) = claim else {
            // Nothing claimable: finished, in backoff, or all failed.
            if let Some(exit) = pool_exit(&shared).await {
                return exit;
            }
            tokio::time::sleep(CLAIM_POLL_INTERVAL).await;
            continue;
        };

        let Some(descriptor) = manifest.chunk(index).cloned() else {
            abort(&shared, format!("Chunk {index} vanished from the manifest"));
            return WorkerExit::Complete;
        };

        // Read exactly this chunk's byte range (bounded: one chunk buffer).
        let bytes = match read_chunk(&mut file, descriptor.offset, descriptor.length).await {
            Ok(bytes) => bytes,
            Err(err) => {
                fail_chunk(&shared, index, format!("reading the source failed: {err}")).await;
                continue;
            }
        };

        let started = Instant::now();
        match client
            .upload_chunk(
                request.protocol.clone(),
                &request.host,
                request.port,
                request.public_key.clone(),
                &request.session_id,
                &request.file_id,
                &request.token,
                descriptor.index,
                descriptor.offset,
                descriptor.length,
                bytes::Bytes::from(bytes).into(),
                cancel.clone(),
            )
            .await
        {
            Ok(_) => {
                let newly_verified = {
                    let mut scheduler = shared.scheduler.lock().await;
                    // Duplicate acks (a raced retry) must not double-count.
                    scheduler.mark_verified(index).is_ok()
                };
                if newly_verified {
                    let bytes_now = shared
                        .verified_bytes
                        .fetch_add(descriptor.length, Ordering::Relaxed)
                        + descriptor.length;
                    report_progress(&request.progress, bytes_now);
                }
                shared
                    .adaptive
                    .lock()
                    .unwrap()
                    .on_success(started.elapsed());
            }
            Err(ClientError::Cancelled) => return WorkerExit::Cancelled,
            Err(err) => {
                // 422 (checksum mismatch), 409 (in-flight) and transport
                // errors all mean the same to the scheduler: this attempt
                // failed, retry the chunk with backoff.
                fail_chunk(&shared, index, err.to_string()).await;
                if shared.aborted.load(Ordering::Relaxed) {
                    return WorkerExit::Complete;
                }
            }
        }
    }
}

/// Terminal check for a worker with nothing to claim right now — either the
/// no-claim path (finished, backing off, or all failed) or a slot idling
/// above the concurrency limit. `None` means "keep waiting".
///
/// Both paths must answer the same questions: completion lets the worker
/// retire (the pool may finish while the adaptive limit is still below
/// `max_workers`), and an exhausted retry budget aborts everyone else.
async fn pool_exit(shared: &Arc<PoolShared>) -> Option<WorkerExit> {
    let scheduler = shared.scheduler.lock().await;
    if scheduler.is_complete() {
        return Some(WorkerExit::Complete);
    }
    if scheduler.counts().failed > 0 {
        let failed = scheduler.failed_indexes();
        drop(scheduler);
        abort(
            shared,
            format!(
                "Chunk {} exhausted its retry budget",
                failed.first().copied().unwrap_or_default()
            ),
        );
        return Some(WorkerExit::Complete);
    }
    None
}

/// Records a failed chunk attempt; aborts the pool when its budget is spent.
async fn fail_chunk(shared: &Arc<PoolShared>, index: u32, reason: String) {
    let (outcome, attempt) = {
        let mut scheduler = shared.scheduler.lock().await;
        let outcome = scheduler.mark_failed(index, reason.clone());
        let attempt = scheduler
            .state(index)
            .map(|state| state.retries)
            .unwrap_or_default();
        (outcome, attempt)
    };

    match outcome {
        Ok(FailureOutcome::RetryScheduled { delay }) => {
            shared.adaptive.lock().unwrap().on_failure();
            if let Some(cell) = &shared.retries {
                cell.fetch_add(1, Ordering::Relaxed);
            }
            tracing::warn!(
                chunk = index,
                attempt,
                delay_ms = delay.as_millis() as u64,
                "Chunk {index} failed (attempt {attempt}); retrying in {delay:?}: {reason}"
            );
        }
        Ok(FailureOutcome::Exhausted) => {
            shared.adaptive.lock().unwrap().on_failure();
            tracing::warn!(chunk = index, attempt, "Chunk {index} exhausted its retry budget: {reason}");
            abort(
                shared,
                format!("Chunk {index} exhausted its retry budget: {reason}"),
            );
        }
        // The chunk completed between claim and failure (cannot normally
        // happen: a completed chunk is never downgraded) — ignore.
        Err(_) => {}
    }
}

fn abort(shared: &Arc<PoolShared>, reason: String) {
    shared.aborted.store(true, Ordering::Relaxed);
    let mut slot = shared.abort_reason.lock().unwrap();
    if slot.is_empty() {
        *slot = reason;
    }
}

/// Publishes this file's verified bytes into the session's cumulative
/// progress cell.
///
/// Uses a max-merge instead of a plain store: workers report concurrently,
/// and a late report of an older value must never move the total backwards.
/// It also keeps the visible progress monotonic when a failed final
/// verification restarts the file from zero.
fn report_progress(progress: &Option<(Arc<AtomicU64>, u64)>, file_bytes: u64) {
    if let Some((cell, base)) = progress {
        cell.fetch_max(base + file_bytes, Ordering::Relaxed);
    }
}

/// Seeks to `offset` and reads exactly `length` bytes.
async fn read_chunk(
    file: &mut tokio::fs::File,
    offset: u64,
    length: u64,
) -> std::io::Result<Vec<u8>> {
    file.seek(SeekFrom::Start(offset)).await?;
    let mut buffer = vec![0u8; length as usize];
    file.read_exact(&mut buffer).await?;
    Ok(buffer)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fast() -> Duration {
        Duration::from_millis(10)
    }

    #[test]
    fn starts_single_streamed_then_probes_two_workers() {
        let mut adaptive = AdaptiveConcurrency::new(4);
        assert_eq!(adaptive.limit(), 1, "always start with one worker");

        adaptive.on_success(fast());
        assert_eq!(
            adaptive.limit(),
            2,
            "the first chunk sets the baseline and probes a second worker"
        );

        // The probe measurement must not overwrite the baseline.
        adaptive.on_success(fast());
        assert_eq!(adaptive.limit(), 3, "chunks stayed fast: grow");
    }

    #[test]
    fn grows_while_chunks_keep_their_single_stream_speed() {
        let mut adaptive = AdaptiveConcurrency::new(4);
        adaptive.on_success(fast()); // baseline + probe → 2
        for _ in 0..10 {
            adaptive.on_success(fast());
        }
        assert_eq!(adaptive.limit(), 4, "grown to the maximum");
    }

    #[test]
    fn holds_when_parallelism_makes_chunks_somewhat_slower() {
        let mut adaptive = AdaptiveConcurrency::new(8);
        adaptive.on_success(fast()); // baseline 10 ms, probe → 2
        // 1.5× slower per chunk: aggregate throughput still rises, but the
        // per-chunk slowdown is past the growth threshold and below the
        // contention threshold — hold, do not keep growing blindly.
        adaptive.on_success(Duration::from_millis(15));
        let held = adaptive.limit();
        adaptive.on_success(Duration::from_millis(15));
        assert_eq!(adaptive.limit(), held, "neither grow nor shrink at 1.5x");
        assert!(held >= 2);
    }

    #[test]
    fn shrinks_when_parallel_chunks_become_contented() {
        let mut adaptive = AdaptiveConcurrency::new(8);
        adaptive.on_success(fast()); // baseline 10 ms, probe → 2
        for _ in 0..10 {
            adaptive.on_success(fast()); // fast chunks grow it to the max
        }
        assert_eq!(adaptive.limit(), 8);
        // 30 ms chunks: the EWMA climbs past 2× the baseline and the pool
        // must give the link back instead of holding contended streams.
        for _ in 0..6 {
            adaptive.on_success(Duration::from_millis(30));
        }
        assert!(
            adaptive.limit() < 8,
            "contention must shrink the pool, got {}",
            adaptive.limit()
        );
    }

    #[test]
    fn any_failure_halves_the_pool_but_never_below_one() {
        let mut adaptive = AdaptiveConcurrency::new(8);
        adaptive.on_success(fast()); // baseline + probe → 2
        adaptive.on_success(fast()); // → 3
        adaptive.on_success(fast()); // → 4
        assert_eq!(adaptive.limit(), 4);

        adaptive.on_failure();
        assert_eq!(adaptive.limit(), 2, "halved");
        adaptive.on_failure();
        assert_eq!(adaptive.limit(), 1);
        adaptive.on_failure();
        assert_eq!(adaptive.limit(), 1, "floor is one worker");
    }

    #[test]
    fn a_single_worker_pool_never_grows_past_one() {
        let mut adaptive = AdaptiveConcurrency::new(1);
        adaptive.on_success(fast());
        adaptive.on_success(fast());
        assert_eq!(adaptive.limit(), 1);
    }

    // --- pause gate (Stage 7) --------------------------------------------

    #[test]
    fn gate_starts_open_and_pause_resume_roundtrips() {
        let gate = PauseGate::new();
        assert!(!gate.is_paused(), "a fresh gate must be running");
        gate.pause();
        assert!(gate.is_paused());
        // Clones observe and control the same state.
        let clone = gate.clone();
        assert!(clone.is_paused());
        clone.resume();
        assert!(!gate.is_paused());
    }

    #[tokio::test]
    async fn a_paused_wait_blocks_until_resume() {
        let gate = PauseGate::new();
        gate.pause();
        let cancel = CancellationToken::new();
        let waiter = tokio::spawn(async move {
            let aborted = AtomicBool::new(false);
            wait_while_paused(&gate, &cancel, &aborted).await
        });

        // Still paused: the worker must not proceed.
        assert!(
            tokio::time::timeout(Duration::from_millis(75), waiter)
                .await
                .is_err(),
            "a paused gate must hold the worker"
        );
    }

    #[tokio::test]
    async fn resume_releases_a_waiting_worker() {
        let gate = PauseGate::new();
        gate.pause();
        let cancel = CancellationToken::new();
        let waiter = tokio::spawn({
            let gate = gate.clone();
            async move {
                let aborted = AtomicBool::new(false);
                wait_while_paused(&gate, &cancel, &aborted).await
            }
        });

        tokio::time::sleep(Duration::from_millis(25)).await;
        gate.resume();
        let proceeded = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("resume must release the worker")
            .expect("wait task");
        assert!(proceeded, "after resume the worker may claim chunks");
    }

    #[tokio::test]
    async fn cancel_interrupts_a_paused_wait() {
        let gate = PauseGate::new();
        gate.pause();
        let cancel = CancellationToken::new();
        let cancel_for_wait = cancel.clone();
        let waiter = tokio::spawn({
            let gate = gate.clone();
            async move {
                let aborted = AtomicBool::new(false);
                wait_while_paused(&gate, &cancel_for_wait, &aborted).await
            }
        });

        tokio::time::sleep(Duration::from_millis(25)).await;
        cancel.cancel(); // no resume: cancellation alone must free the worker
        let proceeded = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("cancel must release the worker")
            .expect("wait task");
        assert!(!proceeded, "cancellation must exit as cancelled");
    }

    #[tokio::test]
    async fn an_abort_while_paused_frees_the_worker() {
        // A failed in-flight chunk can abort the pool while other workers
        // sit paused; they must notice instead of waiting for a resume that
        // may never come.
        let gate = PauseGate::new();
        gate.pause();
        let cancel = CancellationToken::new();
        let aborted = Arc::new(AtomicBool::new(false));
        let flag = aborted.clone();
        let waiter = tokio::spawn({
            let gate = gate.clone();
            async move {
                let proceeded = wait_while_paused(&gate, &cancel, &flag).await;
                (proceeded, flag)
            }
        });

        tokio::time::sleep(Duration::from_millis(20)).await;
        aborted.store(true, Ordering::Relaxed);
        let (proceeded, _) = tokio::time::timeout(Duration::from_secs(2), waiter)
            .await
            .expect("an abort must release the worker")
            .expect("wait task");
        assert!(proceeded, "aborting proceeds so the loop can retire");
    }

    #[tokio::test]
    async fn pause_before_any_subscriber_still_lands() {
        // No worker has subscribed yet when the user hits pause — the send
        // must still be held (this is why the gate keeps a receiver alive).
        let gate = PauseGate::new();
        gate.pause();
        let cancel = CancellationToken::new();
        let waiter = tokio::spawn({
            let gate = gate.clone();
            async move {
                let aborted = AtomicBool::new(false);
                wait_while_paused(&gate, &cancel, &aborted).await
            }
        });
        assert!(
            tokio::time::timeout(Duration::from_millis(75), waiter)
                .await
                .is_err(),
            "a pause set before any worker subscribed must still hold"
        );
    }
}
