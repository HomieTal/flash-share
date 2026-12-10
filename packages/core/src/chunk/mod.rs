//! Independent chunk scheduling for large-file transfers.
//!
//! This module is the transport- and UI-independent heart of the chunk
//! engine (see `docs/CHUNK_ENGINE.md`). It provides the three primitives the
//! rest of the system builds on:
//!
//! * [`manifest`] — a versioned [`manifest::ChunkManifest`] that splits one
//!   logical file into independently addressable, individually checksummed
//!   byte ranges. One logical file in, one destination file out: chunks are
//!   ranges, never separate physical files.
//! * [`scheduler`] — per-chunk state (`pending`/`active`/`completed`/`failed`)
//!   with independent retries, exponential backoff + jitter and resume
//!   bookkeeping.
//! * Verification — BLAKE3 per chunk ([`manifest::ChunkDescriptor::checksum`])
//!   and whole file ([`manifest::ChunkManifest::file_checksum`]), so a
//!   transfer is never reported successful before the final hash matches.
//!
//! What deliberately lives *elsewhere*:
//!
//! * offset-based writing and atomic finalize → HTTP server receive path;
//! * worker pool and adaptive concurrency → [`send`] (this module's
//!   transport-bound sender driver; the pure primitives stay here);
//! * persistence → the resume store (SQLite), which serializes
//!   [`scheduler::ChunkState`] rows;
//! * progress events → the isolates bridge / Flutter UI.

pub mod manifest;
pub mod scheduler;
#[cfg(feature = "http")]
pub mod send;

pub use manifest::{
    is_blake3_hex, layout, ChunkDescriptor, ChunkManifest, FileIdentity, ManifestError,
    CHUNK_MANIFEST_VERSION, DEFAULT_CHUNK_SIZE, MAX_CHUNK_SIZE, MIN_CHUNK_SIZE,
};
pub use scheduler::{
    ChunkScheduler, ChunkState, ChunkStatus, FailureOutcome, RetryPolicy, SchedulerCounts,
    SchedulerError,
};
#[cfg(feature = "http")]
pub use send::{
    AdaptiveConcurrency, ChunkSendOptions, ChunkSendOutcome, ChunkSendRequest, DEFAULT_MAX_WORKERS,
    MAX_FILE_ATTEMPTS, PauseGate, send_file_chunked,
};
