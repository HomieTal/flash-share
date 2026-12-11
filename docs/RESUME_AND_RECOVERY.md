# Flash Share Resume and Recovery

Large transfers get interrupted: the receiver is killed, the sender
restarts, a Wi-Fi roam drops the connection, a chunk arrives corrupt. This
document describes how Flash Share recovers — what is persisted, what is
re-validated, what is cleaned up, and which guarantees hold at every layer.

There are three distinct mechanisms, each with a different scope:

| Mechanism | Scope | Survives |
| --- | --- | --- |
| In-session resume | one upload session | connection drops, sender restarts (same session) |
| Persistent resume (SQLite) | one receiver process lifetime | receiver crash/kill, sender crash, app restart |
| Cooperative pause/resume | one transfer run | nothing — purely in-memory, by design |

## In-session resume (protocol level)

Already part of the v2 protocol (see `TRANSFER_PROTOCOL.md`):

* Re-sending the **identical** manifest while a file is `InProgress` is an
  idempotent resume: the receiver keeps every verified chunk, does not count
  a new attempt, and answers `{ "accepted": true, "resume": { "verified": […],
  "totalChunks": n } }`.
* The sender skips the verified indexes and uploads only what is missing.
* `duplicate` chunk acks make sender retries always safe — a chunk that
  already verified is a no-op, never a double-write.

This covers a sender that crashes mid-file and comes back within the same
receiver session, and any network interruption while the session lives.

## Persistent resume across receiver restarts (Stage 6)

The in-memory receive state dies with the process. To resume across an
actual receiver restart, verified progress is persisted in SQLite.

### Storage

* File: `<application-support>/resume.db` (the app passes it via
  `ServerConfigV2.resume_db`; the CLI/test harnesses pass their own path;
  `None` disables persistence entirely).
* Engine: `rusqlite` (bundled SQLite), `journal_mode = WAL`,
  `synchronous = NORMAL` — WAL replays the log after a crash; NORMAL keeps
  commits cheap while remaining safe for this workload.
* Table (one row per in-flight file):

```sql
CREATE TABLE IF NOT EXISTS chunk_resume (
    file_name     TEXT NOT NULL,
    file_checksum TEXT NOT NULL,   -- whole-file BLAKE3 (content identity)
    fingerprint   TEXT NOT NULL,   -- normalized manifest JSON
    bitmap        BLOB NOT NULL,   -- verified-chunk bitmap, ceil(chunk_count/8) bytes
    temp_path     TEXT NOT NULL,   -- sibling temp holding the bytes so far
    file_size     INTEGER NOT NULL,
    updated_at    INTEGER NOT NULL,
    PRIMARY KEY (file_name, file_checksum)
);
```

All database work runs on the blocking pool behind a mutex — the async
runtime is never stalled by disk.

### Identity rules

* **Key = `(file_name, file_checksum)`** — content-based, not
  transfer-based. The sender generates a fresh `transfer_id` for every
  send, so a key based on it would never match after a restart. Name +
  whole-file hash identifies the *logical* receive across sender restarts,
  sessions and transfer IDs.
* **Fingerprint must still match exactly.** The full manifest JSON with all
  transfer/session IDs blanked out is stored and re-compared. A changed
  chunk layout (different chunk size, different total size, different chunk
  hashes) can therefore never reuse an incompatible bitmap — the row is
  deleted instead.
* **Lazy revalidation on every lookup**: fingerprint, temp-file existence,
  temp location (it must be a sibling of the current destination) and
  bitmap shape are re-checked; a row that fails any check is deleted. A
  stale record is never allowed to poison a fresh transfer.

### Restore flow

1. Receiver boots → `ResumeStore::open` creates/opens the DB and runs the
   **boot sweep**: every row whose temp file no longer exists is deleted.
2. Sender offers the manifest for a file it wants to (re)send.
3. Receiver looks up `(file_name, file_checksum)`; on a hit with a matching
   fingerprint it reopens the temp file **without truncating it** (only a
   brand-new temp is truncated — a restored one must keep its
   already-received bytes) and seeds the in-memory verified bitmap from the
   stored one.
4. The manifest answer carries `resume.verified`; the sender uploads only
   the missing chunks, writing at their offsets into the same temp file.
5. Finalize runs exactly as for a fresh transfer: flush → size check →
   rewind → whole-file BLAKE3 re-read → atomic rename. The persisted
   bitmap only ever *skips re-sends*; it never skips verification.

### What is deliberately not persisted

* **Android SAF descriptors (`FileUploadTarget::Fd`)** get no temp file and
  no resume row: a file descriptor is process-bound and cannot be reopened
  after a restart. The transfer restarts from scratch instead — correct
  behavior, never a corrupted half-file. (Path-backed targets, which is
  what desktop and the classic directory picker use, get full persistence.)
* **Classic whole-file uploads** — the chunk engine is the resumable path;
  a whole-file body is all-or-nothing.
* File *contents* — the bitmap is `ceil(chunk_count/8)` bytes (2 KiB for a
  1 GiB file at 64 KiB chunks). Nothing ever loads file bytes here.

### Cleanup and bounded size

* **Boot sweep** (above) at server start.
* **Lazy delete**: every lookup revalidates and deletes failing rows.
* **Writer lifecycle**: when a transfer is abandoned without finalize
  (cancel, session end, failed finalize), the writer task deletes its temp
  file; the matching DB row then fails revalidation on next use and is
  removed. Only process death preserves temp + row together — which is
  exactly the case resume exists for.
* **Best-effort writes**: a failed DB write logs and continues; it degrades
  resume, never the transfer itself.
* One row per in-flight file — the table does not grow with history.

## Failure matrix

| Failure | Behavior |
| --- | --- |
| Sender crashes mid-file, reconnects within the session | identical manifest → idempotent in-session resume, verified chunks skipped |
| Receiver crashes, both restart | SQLite row + temp restore the verified bitmap; sender skips verified chunks; final whole-file verify still runs |
| Connection severed mid-chunk | per-chunk retry (backoff + jitter) re-sends only that chunk; a partial write is overwritten at its offset |
| Chunk arrives corrupt (422) | range stays unverified, corrected re-send overwrites it |
| Whole-file verify fails at finalize (422) | receive state reset, file `Pending` again while the attempt budget (3) lasts; sender re-runs manifest → chunks → complete |
| Attempt budget exhausted | file marked `Failed`, session ends — no infinite loops |
| Stale DB row (temp gone / layout changed) | revalidation deletes it; transfer starts fresh |
| Resume DB cannot be opened | logged as a warning, persistence disabled, transfers unaffected |
| App paused (session-level) | in-flight file finishes, queued files wait; resume continues with the next file — no protocol involvement |
| CLI paused (`PauseGate`) | workers stop claiming new chunks, in-flight chunks finish, resume continues at exactly the stopped chunk |

## Pause/resume semantics (Stage 7 + Stage 9)

Two layers, deliberately different in scope:

* **Chunk-level pause (CLI / engine)** — `PauseGate` in `chunk/send.rs`,
  built on a `watch` channel. Workers check it before claiming the next
  chunk: while paused, nothing new is claimed, in-flight chunks finish
  gracefully, and a resume continues at exactly the stopped chunk. A resume
  that arrives before any worker looks is never lost. Purely local: no
  protocol message exists for pause.
* **Session-level pause (Flutter app)** — the app's send loop runs one
  isolate task over the file list. A pause message sets a `PauseGate` in
  that isolate: the file in flight finishes (whole-file HTTP uploads are
  not interrupted mid-body), no new file starts, and queued files stay in
  `queue` state. Resume releases the gate. Cancel always wins over pause:
  a waiting loop exits immediately when the task is canceled. This too is
  purely local — the receiver's session stays open and unaware.

Nothing in either layer persists a pause: a pause that outlives the process
is a cancel by definition.

## Configuration

| Surface | How resume persistence is enabled |
| --- | --- |
| Flutter app | always on: `<application-support>/resume.db` passed at server start |
| Rust API | `ServerConfigV2 { resume_db: Some(path), … }` |
| Tests / harness | `start_server_in(…, resume_db)` |
| Disabled | `resume_db: None` (no DB is opened) |

## Test coverage

* **Store unit tests** (`resume_store.rs`): schema, keying, fingerprint
  mismatch rejection, bitmap round-trip, boot sweep of missing temps.
* **Cross-restart integration test**: a subprocess receiver is killed
  mid-transfer; a second instance over the same directories restores the
  temp + bitmap and finishes the file — byte-for-byte identical to an
  uninterrupted transfer, with the final whole-file verification still
  passing.
* **In-session resume**: verified indexes reported, already-verified
  chunks skipped, duplicate acks idempotent.
* **Pause**: `PauseGate` unit tests (holds while paused, releases on
  resume, exits early on cancel) plus an end-to-end paused-send test that
  proves nothing publishes while paused and byte-for-byte delivery holds
  across resume.
* **App**: `send_provider` test that pause outside `sending` state is a
  no-op; upload-isolate gating is covered by the gate tests.
