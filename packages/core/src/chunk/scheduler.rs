//! Independent per-chunk scheduling: claim, verify, fail, retry, resume.
//!
//! The scheduler is a pure state machine over a chunk index range. It knows
//! nothing about transports — a worker pool (sender), an HTTP handler
//! (receiver) and the persistence layer all drive the same machine.
//!
//! Design decisions:
//!
//! * **Status/retry/verification live here, not in the manifest.** The
//!   manifest is the peer-shared contract; progress is local.
//! * **Backoff deadlines are in-memory only.** After a restart a pending
//!   chunk is immediately claimable again — safe, because resume revalidates
//!   chunk data by hash before anything is marked verified (spec §6: never
//!   blindly trust persisted completion).
//! * **Retry budget is per recovery cycle.** `retries` is a monotonic,
//!   persisted attempt counter; `retry_baseline` marks where the current
//!   automatic cycle started, so a manual "retry" gives a fresh budget
//!   without losing history.

use rand::RngExt;
use serde::{Deserialize, Serialize};
use std::time::{Duration, Instant};

/// A chunk's transfer status as tracked by the scheduler.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum ChunkStatus {
    /// Not yet handed to a worker (or waiting for backoff to expire).
    Pending,
    /// Owned by a worker; will become completed or failed.
    Active,
    /// Received/acked **and** checksum-verified.
    Completed,
    /// Retry budget exhausted; kept for manual recovery, never forgotten.
    Failed,
}

/// Mutable runtime state of one chunk (persisted on resume).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChunkState {
    pub status: ChunkStatus,
    /// Total number of failed attempts. Monotonic — never reset, so retry
    /// history survives resume.
    pub retries: u32,
    /// `true` only after the chunk's BLAKE3 checksum matched.
    pub verified: bool,
    /// Most recent failure reason (diagnostics for the UI).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_error: Option<String>,
    /// Retries already spent in the current automatic cycle; see module docs.
    #[serde(default)]
    pub retry_baseline: u32,
}

impl Default for ChunkState {
    fn default() -> Self {
        Self {
            status: ChunkStatus::Pending,
            retries: 0,
            verified: false,
            last_error: None,
            retry_baseline: 0,
        }
    }
}

/// Errors from scheduler operations (programming or protocol misuse).
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SchedulerError {
    #[error("chunk {0} does not exist")]
    UnknownChunk(u32),
    #[error("chunk {0} is not active")]
    NotActive(u32),
    #[error("chunk {0} is already completed")]
    AlreadyCompleted(u32),
    #[error("chunk {0} was already verified (duplicate)")]
    Duplicate(u32),
    #[error("state vector has {actual} entries but the manifest declares {expected} chunks")]
    StateCountMismatch { expected: u32, actual: usize },
}

/// Per-chunk retry budget and backoff shape.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryPolicy {
    /// Automatic retries allowed after the first failure of a cycle.
    /// Total attempts per cycle = `1 + max_retries`.
    pub max_retries: u32,
    /// First retry delay; doubles per attempt.
    pub base_delay: Duration,
    /// Upper bound for the delay (and for jitter).
    pub max_delay: Duration,
}

impl Default for RetryPolicy {
    fn default() -> Self {
        Self {
            max_retries: 5,
            base_delay: Duration::from_millis(250),
            max_delay: Duration::from_secs(10),
        }
    }
}

impl RetryPolicy {
    /// Pure exponential backoff: `base * 2^(attempt-1)`, capped.
    ///
    /// `retries` is the attempt count *after* the failure (1 → `base_delay`).
    /// Jitter is applied separately so tests can assert the shape.
    pub fn backoff_delay(&self, retries: u32) -> Duration {
        if retries == 0 {
            return Duration::ZERO;
        }
        // Saturate instead of shifting into overflow on huge counters.
        let exponent = retries.saturating_sub(1).min(31);
        let factor = 1u64 << exponent;
        let millis = u128::from(factor) * self.base_delay.as_millis();
        let capped = millis.min(self.max_delay.as_millis());
        Duration::from_millis(capped as u64)
    }

    /// Backoff with ±20 % jitter, clamped to `max_delay`.
    ///
    /// Jitter keeps parallel chunks from retrying in lockstep after a shared
    /// hiccup (e.g. a Wi-Fi blip), which would otherwise produce a retry
    /// thundering herd.
    pub fn backoff_delay_jittered(&self, retries: u32) -> Duration {
        let base = self.backoff_delay(retries);
        if base.is_zero() {
            return base;
        }
        let factor = rand::rng().random_range(0.8f64..=1.2f64);
        let jittered = Duration::from_secs_f64(base.as_secs_f64() * factor);
        jittered.min(self.max_delay)
    }
}

/// What a failure did to the chunk: retry now or give up for this cycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureOutcome {
    /// Chunk is pending again and claimable after `delay`.
    RetryScheduled { delay: Duration },
    /// Retry budget spent; the chunk waits for [`ChunkScheduler::requeue_failed`].
    Exhausted,
}

/// Aggregated progress counters (UI and logging).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SchedulerCounts {
    pub pending: u32,
    pub active: u32,
    pub completed: u32,
    pub failed: u32,
}

/// Tracks every chunk's state for one logical file transfer.
#[derive(Debug, Clone)]
pub struct ChunkScheduler {
    states: Vec<ChunkState>,
    policy: RetryPolicy,
    /// Round-robin start so claims rotate instead of starving low indexes.
    cursor: usize,
    /// Earliest re-claim time per chunk (in-memory only; see module docs).
    retry_at: Vec<Option<Instant>>,
}

impl ChunkScheduler {
    /// Scheduler for a fresh transfer of `chunk_count` chunks.
    pub fn new(chunk_count: u32, policy: RetryPolicy) -> Self {
        Self {
            states: vec![ChunkState::default(); chunk_count as usize],
            policy,
            cursor: 0,
            retry_at: vec![None; chunk_count as usize],
        }
    }

    /// Restores a scheduler from persisted states (resume).
    ///
    /// Backoff timers are intentionally not restored: pending chunks become
    /// immediately claimable, and correctness after resume comes from
    /// re-hashing, not from trusting the clock.
    pub fn from_states(
        states: Vec<ChunkState>,
        expected_chunks: u32,
        policy: RetryPolicy,
    ) -> Result<Self, SchedulerError> {
        if states.len() != expected_chunks as usize {
            return Err(SchedulerError::StateCountMismatch {
                expected: expected_chunks,
                actual: states.len(),
            });
        }
        let retry_at = vec![None; states.len()];
        Ok(Self {
            states,
            policy,
            cursor: 0,
            retry_at,
        })
    }

    pub fn policy(&self) -> RetryPolicy {
        self.policy
    }

    /// Number of chunks this scheduler tracks.
    pub fn len(&self) -> u32 {
        self.states.len() as u32
    }

    pub fn is_empty(&self) -> bool {
        self.states.is_empty()
    }

    /// Claims the next claimable chunk for a worker: `Pending` (and past its
    /// backoff deadline) → `Active`.
    ///
    /// Returns `None` when nothing is claimable right now — either all chunks
    /// are active/completed/failed or the remaining pending ones are still in
    /// backoff. The caller waits and tries again; it never busy-loops.
    pub fn claim(&mut self) -> Option<u32> {
        self.claim_at(Instant::now())
    }

    /// [`Self::claim`] with an injected clock (deterministic tests).
    pub fn claim_at(&mut self, now: Instant) -> Option<u32> {
        let count = self.states.len();
        for step in 0..count {
            let index = (self.cursor + step) % count;
            let due = self.retry_at[index].is_none_or(|deadline| deadline <= now);
            if self.states[index].status == ChunkStatus::Pending && due {
                self.states[index].status = ChunkStatus::Active;
                self.cursor = (index + 1) % count;
                return Some(index as u32);
            }
        }
        None
    }

    /// Claims a specific chunk (receiver-side or sender-directed assignment).
    pub fn claim_index(&mut self, index: u32) -> Result<(), SchedulerError> {
        let state = self.state_mut(index)?;
        match state.status {
            ChunkStatus::Pending => {
                state.status = ChunkStatus::Active;
                Ok(())
            }
            ChunkStatus::Active => Ok(()), // idempotent: already owned
            ChunkStatus::Completed => Err(SchedulerError::AlreadyCompleted(index)),
            ChunkStatus::Failed => Err(SchedulerError::NotActive(index)),
        }
    }

    /// Marks a chunk completed **and** verified.
    ///
    /// Accepts any non-completed state: the sender calls it after a chunk ACK
    /// (chunk is `Active`), the receiver calls it after hashing an arriving
    /// chunk (chunk is `Pending`). Marking an already-completed chunk is
    /// rejected — that is the duplicate-chunk guard.
    pub fn mark_verified(&mut self, index: u32) -> Result<(), SchedulerError> {
        let state = self.state_mut(index)?;
        if state.status == ChunkStatus::Completed || state.verified {
            return Err(SchedulerError::Duplicate(index));
        }
        state.status = ChunkStatus::Completed;
        state.verified = true;
        state.last_error = None;
        self.retry_at[index as usize] = None;
        Ok(())
    }

    /// Records a failed attempt on an `Active` chunk.
    ///
    /// Increments the monotonic retry counter, stores the reason, then either
    /// re-queues the chunk with exponential backoff + jitter or — once the
    /// cycle's budget is spent — parks it as `Failed`. Verified chunks are
    /// never downgraded: a late/duplicate failure report cannot corrupt
    /// progress.
    pub fn mark_failed(
        &mut self,
        index: u32,
        error: impl Into<String>,
    ) -> Result<FailureOutcome, SchedulerError> {
        self.mark_failed_at(index, error, Instant::now())
    }

    /// [`Self::mark_failed`] with an injected clock.
    pub fn mark_failed_at(
        &mut self,
        index: u32,
        error: impl Into<String>,
        now: Instant,
    ) -> Result<FailureOutcome, SchedulerError> {
        // Copy the (Copy) policy before taking the `&mut` state borrow.
        let policy = self.policy;
        let state = self.state_mut(index)?;
        if state.status == ChunkStatus::Completed {
            return Err(SchedulerError::AlreadyCompleted(index));
        }
        if state.status != ChunkStatus::Active {
            return Err(SchedulerError::NotActive(index));
        }

        state.retries = state.retries.saturating_add(1);
        state.last_error = Some(error.into());

        let cycle = state.retries.saturating_sub(state.retry_baseline);
        if cycle > policy.max_retries {
            state.status = ChunkStatus::Failed;
            self.retry_at[index as usize] = None;
            return Ok(FailureOutcome::Exhausted);
        }

        let delay = policy.backoff_delay_jittered(cycle);
        state.status = ChunkStatus::Pending;
        self.retry_at[index as usize] = Some(now + delay);
        Ok(FailureOutcome::RetryScheduled { delay })
    }

    /// Re-queues every `Failed` chunk for a fresh automatic retry cycle
    /// (user pressed "retry", or the session was resumed after exhaustion).
    ///
    /// Returns how many chunks became pending. The monotonic `retries`
    /// counters are preserved; only the per-cycle baseline moves.
    pub fn requeue_failed(&mut self) -> usize {
        let mut requeued = 0;
        for (state, deadline) in self.states.iter_mut().zip(self.retry_at.iter_mut()) {
            if state.status == ChunkStatus::Failed {
                state.status = ChunkStatus::Pending;
                state.retry_baseline = state.retries;
                *deadline = None;
                requeued += 1;
            }
        }
        requeued
    }

    /// Current state of one chunk.
    pub fn state(&self, index: u32) -> Result<&ChunkState, SchedulerError> {
        self.states
            .get(index as usize)
            .ok_or(SchedulerError::UnknownChunk(index))
    }

    fn state_mut(&mut self, index: u32) -> Result<&mut ChunkState, SchedulerError> {
        self.states
            .get_mut(index as usize)
            .ok_or(SchedulerError::UnknownChunk(index))
    }

    /// Current state of every chunk, for persistence and UI snapshots.
    pub fn states(&self) -> &[ChunkState] {
        &self.states
    }

    /// Owned copy of the states, for writing to storage.
    pub fn snapshot_states(&self) -> Vec<ChunkState> {
        self.states.clone()
    }

    pub fn counts(&self) -> SchedulerCounts {
        let mut counts = SchedulerCounts::default();
        for state in &self.states {
            match state.status {
                ChunkStatus::Pending => counts.pending += 1,
                ChunkStatus::Active => counts.active += 1,
                ChunkStatus::Completed => counts.completed += 1,
                ChunkStatus::Failed => counts.failed += 1,
            }
        }
        counts
    }

    /// True when every chunk is completed and verified.
    ///
    /// For an empty file (0 chunks) this is trivially true — the transfer
    /// still goes through whole-file verification upstream.
    pub fn is_complete(&self) -> bool {
        self.states
            .iter()
            .all(|s| s.status == ChunkStatus::Completed && s.verified)
    }

    /// Indexes of all `Failed` chunks (for retry UI and resume reports).
    pub fn failed_indexes(&self) -> Vec<u32> {
        self.indexes_where(ChunkStatus::Failed)
    }

    /// Indexes of all `Completed` chunks.
    pub fn completed_indexes(&self) -> Vec<u32> {
        self.indexes_where(ChunkStatus::Completed)
    }

    fn indexes_where(&self, status: ChunkStatus) -> Vec<u32> {
        self.states
            .iter()
            .enumerate()
            .filter(|(_, s)| s.status == status)
            .map(|(i, _)| i as u32)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy(max_retries: u32) -> RetryPolicy {
        RetryPolicy {
            max_retries,
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(5),
        }
    }

    #[test]
    fn claims_rotate_and_mark_active() {
        let mut scheduler = ChunkScheduler::new(4, policy(3));
        let claimed: Vec<u32> = (0..4).map(|_| scheduler.claim().unwrap()).collect();
        assert_eq!(claimed, vec![0, 1, 2, 3]);
        // Everything is active: no more claims, nothing lost or double-claimed.
        assert_eq!(scheduler.claim(), None);
        let counts = scheduler.counts();
        assert_eq!(counts.active, 4);
        assert_eq!(counts.pending, 0);
        assert_eq!(counts.completed, 0);
    }

    #[test]
    fn claim_specific_index_is_idempotent_while_active() {
        let mut scheduler = ChunkScheduler::new(3, policy(3));
        scheduler.claim_index(1).unwrap();
        scheduler.claim_index(1).unwrap(); // second worker, same chunk: no-op
        assert_eq!(scheduler.state(1).unwrap().status, ChunkStatus::Active);
        scheduler.mark_verified(1).unwrap();
        assert_eq!(
            scheduler.claim_index(1),
            Err(SchedulerError::AlreadyCompleted(1))
        );
        assert_eq!(
            scheduler.claim_index(9),
            Err(SchedulerError::UnknownChunk(9))
        );
    }

    #[test]
    fn duplicate_verification_is_rejected() {
        let mut scheduler = ChunkScheduler::new(2, policy(3));
        scheduler.claim().unwrap(); // chunk 0
        scheduler.mark_verified(0).unwrap();
        assert_eq!(scheduler.mark_verified(0), Err(SchedulerError::Duplicate(0)));
        // A duplicate cannot regress or double-count anything.
        let state = scheduler.state(0).unwrap();
        assert!(state.verified);
        assert_eq!(state.retries, 0);
        assert_eq!(scheduler.counts().completed, 1);
    }

    #[test]
    fn receiver_can_verify_without_claiming() {
        // The receiver never claims (the sender drives), yet must record
        // verified chunks from the wire.
        let mut scheduler = ChunkScheduler::new(3, policy(3));
        scheduler.mark_verified(2).unwrap();
        assert_eq!(scheduler.state(2).unwrap().status, ChunkStatus::Completed);
        assert!(!scheduler.is_complete());
        scheduler.mark_verified(0).unwrap();
        scheduler.mark_verified(1).unwrap();
        assert!(scheduler.is_complete());
    }

    #[test]
    fn failed_chunk_retries_then_completes() {
        let mut scheduler = ChunkScheduler::new(1, policy(3));
        let now = Instant::now();
        scheduler.claim_at(now).unwrap();

        let outcome = scheduler.mark_failed_at(0, "timeout", now).unwrap();
        let FailureOutcome::RetryScheduled { delay } = outcome else {
            panic!("expected retry, got {outcome:?}");
        };
        assert!(delay > Duration::ZERO);
        assert!(!delay.is_zero());

        // Still inside backoff → not claimable yet.
        assert_eq!(scheduler.claim_at(now), None);
        // Backoff expired → claimable, only this chunk.
        assert_eq!(scheduler.claim_at(now + delay + Duration::from_millis(1)), Some(0));

        scheduler.mark_verified(0).unwrap();
        let state = scheduler.state(0).unwrap();
        assert_eq!(state.retries, 1, "retry count must be recorded");
        assert!(state.verified);
        assert!(scheduler.is_complete());
    }

    #[test]
    fn only_the_failed_chunk_is_affected() {
        let mut scheduler = ChunkScheduler::new(3, policy(3));
        let now = Instant::now();
        for _ in 0..3 {
            scheduler.claim_at(now).unwrap();
        }
        scheduler.mark_failed_at(1, "checksum mismatch", now).unwrap();
        scheduler.mark_verified(0).unwrap();
        scheduler.mark_verified(2).unwrap();

        let counts = scheduler.counts();
        assert_eq!(counts.completed, 2, "verified chunks are preserved");
        assert_eq!(counts.pending, 1, "only the failed chunk is pending");
        assert_eq!(counts.failed, 0);
        assert!(!scheduler.is_complete());
        assert_eq!(
            scheduler.state(1).unwrap().last_error.as_deref(),
            Some("checksum mismatch")
        );
    }

    #[test]
    fn exhaustion_parks_chunk_and_requeue_gives_fresh_budget() {
        let mut scheduler = ChunkScheduler::new(1, policy(2));
        let now = Instant::now();

        // Attempt 1 and 2 → retries; attempt 3 exhausts the cycle (budget = 2).
        let mut clock = now;
        for expected in [
            FailureOutcome::RetryScheduled {
                delay: Duration::ZERO,
            },
            FailureOutcome::RetryScheduled {
                delay: Duration::ZERO,
            },
            FailureOutcome::Exhausted,
        ] {
            // Advance well past any backoff (max_delay is 5 s) so every
            // re-queued chunk is claimable on the next iteration.
            clock += Duration::from_secs(10);
            scheduler.claim_at(clock).unwrap();
            let outcome = scheduler.mark_failed_at(0, "boom", clock).unwrap();
            match (&outcome, &expected) {
                (FailureOutcome::Exhausted, FailureOutcome::Exhausted) => {}
                (FailureOutcome::RetryScheduled { delay }, FailureOutcome::RetryScheduled { .. }) => {
                    assert!(*delay > Duration::ZERO, "backoff must be positive");
                }
                other => panic!("unexpected outcome: {other:?}"),
            }
        }

        assert_eq!(scheduler.state(0).unwrap().status, ChunkStatus::Failed);
        assert_eq!(scheduler.state(0).unwrap().retries, 3);
        assert_eq!(scheduler.claim_at(clock), None, "failed is not claimable");
        assert_eq!(scheduler.counts().failed, 1);

        // Manual recovery: fresh budget, history preserved.
        assert_eq!(scheduler.requeue_failed(), 1);
        let state = scheduler.state(0).unwrap();
        assert_eq!(state.status, ChunkStatus::Pending);
        assert_eq!(state.retries, 3, "monotonic counter is preserved");
        assert_eq!(state.retry_baseline, 3);
        assert_eq!(scheduler.claim_at(clock), Some(0));

        // One more failure → cycle restarted, so it retries instead of dying.
        let outcome = scheduler.mark_failed_at(0, "boom again", clock).unwrap();
        assert!(matches!(outcome, FailureOutcome::RetryScheduled { .. }));
        assert_eq!(scheduler.state(0).unwrap().retries, 4);
    }

    #[test]
    fn backoff_is_exponential_and_capped() {
        let policy = RetryPolicy {
            max_retries: 20,
            base_delay: Duration::from_millis(100),
            max_delay: Duration::from_secs(5),
        };
        assert_eq!(policy.backoff_delay(0), Duration::ZERO);
        assert_eq!(policy.backoff_delay(1), Duration::from_millis(100));
        assert_eq!(policy.backoff_delay(2), Duration::from_millis(200));
        assert_eq!(policy.backoff_delay(3), Duration::from_millis(400));
        assert_eq!(policy.backoff_delay(4), Duration::from_millis(800));
        // Capped, even for absurd attempt counts.
        assert_eq!(policy.backoff_delay(20), Duration::from_secs(5));
        assert_eq!(policy.backoff_delay(u32::MAX), Duration::from_secs(5));
    }

    #[test]
    fn jitter_stays_within_20_percent_and_max() {
        let policy = RetryPolicy {
            max_retries: 5,
            base_delay: Duration::from_millis(1000),
            max_delay: Duration::from_secs(10),
        };
        for _ in 0..100 {
            let delay = policy.backoff_delay_jittered(1);
            assert!(delay >= Duration::from_millis(800), "{delay:?} too low");
            assert!(delay <= Duration::from_millis(1200), "{delay:?} too high");
        }
        // Never exceeds max_delay even when jitter would push it over.
        let policy = RetryPolicy {
            max_retries: 5,
            base_delay: Duration::from_secs(10),
            max_delay: Duration::from_secs(10),
        };
        for _ in 0..50 {
            assert!(policy.backoff_delay_jittered(3) <= Duration::from_secs(10));
        }
    }

    #[test]
    fn resume_restores_counts_and_skips_completed() {
        let mut states = vec![ChunkState::default(); 3];
        states[0].status = ChunkStatus::Completed;
        states[0].verified = true;
        states[2].status = ChunkStatus::Failed;
        states[2].retries = 7;

        let mut scheduler =
            ChunkScheduler::from_states(states, 3, policy(3)).unwrap();
        let counts = scheduler.counts();
        assert_eq!(counts.completed, 1);
        assert_eq!(counts.pending, 1);
        assert_eq!(counts.failed, 1);

        // Claims skip the verified chunk.
        let now = Instant::now();
        assert_eq!(scheduler.claim_at(now), Some(1));
        assert_eq!(scheduler.claim_at(now), None);

        let err = ChunkScheduler::from_states(vec![ChunkState::default()], 3, policy(3))
            .unwrap_err();
        assert_eq!(
            err,
            SchedulerError::StateCountMismatch {
                expected: 3,
                actual: 1
            }
        );
    }

    #[test]
    fn states_survive_serialization_roundtrip() {
        let mut scheduler = ChunkScheduler::new(3, policy(2));
        scheduler.claim().unwrap();
        scheduler.mark_failed(0, "net down").unwrap();
        scheduler.claim().unwrap();
        scheduler.mark_verified(1).unwrap();

        let json = serde_json::to_string(&scheduler.snapshot_states()).unwrap();
        let back: Vec<ChunkState> = serde_json::from_str(&json).unwrap();
        let mut restored =
            ChunkScheduler::from_states(back, 3, policy(2)).unwrap();

        assert_eq!(restored.states(), scheduler.states());
        assert_eq!(restored.counts(), scheduler.counts());
        // The restored scheduler can continue: verified stays verified.
        restored.mark_verified(1).unwrap_err();
    }

    #[test]
    fn unknown_chunk_reports_error() {
        let scheduler = ChunkScheduler::new(2, policy(1));
        assert_eq!(scheduler.state(2), Err(SchedulerError::UnknownChunk(2)));
    }

    #[test]
    fn empty_file_scheduler_is_immediately_complete() {
        let mut scheduler = ChunkScheduler::new(0, policy(1));
        assert_eq!(scheduler.claim(), None);
        assert!(scheduler.is_empty());
        assert!(scheduler.is_complete());
        assert_eq!(scheduler.requeue_failed(), 0);
    }

    #[test]
    fn failing_a_completed_chunk_is_rejected() {
        let mut scheduler = ChunkScheduler::new(1, policy(1));
        scheduler.claim().unwrap();
        scheduler.mark_verified(0).unwrap();
        assert_eq!(
            scheduler.mark_failed(0, "late error"),
            Err(SchedulerError::AlreadyCompleted(0))
        );
    }
}
