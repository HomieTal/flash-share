# Flash Share Chunk Engine

The chunk engine transfers large files as independently verifiable byte
ranges instead of one monolithic HTTP body. It is an *addition* to the
existing whole-file upload: both sides negotiate it per session, and any
file the receiver cannot take chunked falls back to the classic path — no
transfer is ever lost because the newer path was unavailable.

Six capabilities are integrated into one system:

1. **Independent chunk scheduling** — every chunk has its own state machine
   (`pending → active → completed/failed`), so one slow or lost chunk never
   stalls the others.
2. **Parallel chunk workers** — the sender runs a pool of workers that
   claim chunks independently, with adaptive concurrency (starts at one
   worker, grows only when parallelism measurably helps).
3. **Individual chunk retries** — a failed or corrupt chunk retries on its
   own schedule (exponential backoff + jitter) without re-sending anything
   that already verified.
4. **Persistent resume state** — verified progress is recorded so a
   reconnected sender resumes instead of restarting (see
   `RESUME_AND_RECOVERY.md`).
5. **Offset-based reconstruction** — the receiver writes each chunk at its
   manifest offset into one destination file through a single writer task;
   arrival order is irrelevant and no per-chunk temp files exist.
6. **Final integrity verification** — before anything is published, the
   receiver re-reads the complete reconstructed file and compares it
   against the manifest's whole-file BLAKE3 checksum. Nothing is ever
   reported as complete before that gate passes.

## Design rules

* **Chunks are byte ranges, not files.** One logical file in, one
  destination file out. The temp file is a sibling of the final file
  (`<name>.<transfer>.<instance>.flashshare-part`) and is atomically
  renamed only after verification.
* **Bounded memory everywhere.** Manifest generation streams the source
  once with a fixed buffer. Chunk uploads stream each body frame straight
  into the writer while hashing it; no full-chunk or full-file buffering on
  the receiver. Sender memory is bounded by `max_workers × chunk_size`.
* **The engine core is transport- and UI-independent.** `chunk/manifest.rs`
  and `chunk/scheduler.rs` are pure state machines with no I/O; the HTTP
  sender driver (`chunk/send.rs`), the HTTP receiver
  (`http/server/common/chunk_receive.rs`) and the UIs (CLI, Flutter) all
  build on them. The Flutter app currently sends through the classic
  whole-file path with a session-level pause; the chunk engine itself is
  driven by the CLI (see `RESUME_AND_RECOVERY.md` for the pause layers).
* **Hashes, not trust.** Every chunk is BLAKE3-verified on arrival; a
  corrupt chunk is discarded (stays unverified) and simply re-sent. The
  whole file is BLAKE3-verified again at finalize.

## Chunk model

| Parameter | Value |
| --- | --- |
| Default chunk size | 4 MiB |
| Minimum chunk size | 64 KiB |
| Maximum chunk size | 64 MiB |
| Manifest version | `1` (`CHUNK_MANIFEST_VERSION`) |
| Engine version | `1` (`CHUNK_ENGINE_VERSION`) |
| Hash | BLAKE3 (per chunk + whole file), lowercase hex |

A `ChunkManifest` carries the transfer/session/file identity, the total
size, the chunk size, the whole-file checksum and one descriptor per chunk
(`index`, `offset`, `length`, `checksum`). Offsets and lengths always derive
from `layout(total_size, chunk_size)` — a single source of truth, so
generation and validation cannot disagree. The final chunk may be shorter
than the chunk size; a zero-byte file has zero chunks (and still passes the
whole-file gate).

Manifests are versioned separately from the HTTP protocol
(`PROTOCOL_VERSION_V2 = "2.2"`): the engine can evolve without renumbering
v2 endpoints, and every new wire field is optional so old and new peers
interoperate in both directions.

## Negotiation and fallback

```
sender                                receiver
  |  POST /prepare-upload { chunkEngine: { version, chunkSize } }
  | ---------------------------------------------------------------- >
  |  200 { ..., chunkEngine: { version, chunkSize } }   (or absent)
  | < ----------------------------------------------------------------
  |  (accepted → chunked flow for path-backed files;
  |   absent   → classic whole-file upload, exactly as before)
```

The offer is sent for real transfers only (a preview message is one small
request and gains nothing). Per file, the sender then runs:

```
POST /upload/manifest  →  accepted=false  →  fall back to whole-file upload
        │ accepted (+ optional resume state)
        ▼
POST /upload/chunk × N (parallel, retried per chunk)
        ▼
POST /upload/complete  →  verified=true   →  done
                       →  verified=false  →  receiver reset the file;
                                             sender re-runs the cycle
                                             (bounded to 3 attempts)
```

Manifest rejection reasons that trigger the classic fallback: no chunk
engine negotiated for the session (HTTP 409), the application chose a
stream target (Android SAF documents opened without a descriptor — the
chunk engine needs a seekable destination), a manifest that does not match
the session/file/size/chunk-size, or an unsupported manifest version.
Rejections are answered with HTTP 200 `{ "accepted": false, "reason": … }`
— they are protocol outcomes, not transport errors.

## Receiver architecture

Implemented in `http/server/common/chunk_receive.rs` and
`http/server/v2.rs`.

* **`ChunkReceiveV2`** — per-file receive state stored in the upload
  session under the file ID: the accepted manifest, `verified[]` and
  `in_flight[]` bitmaps, running counters, and the channel to the writer.
* **Single writer task per file** — owns the destination file for the
  whole transfer. Chunk requests forward each body frame as an
  offset-addressed `Write` command over a bounded channel (capacity 4),
  so backpressure reaches the sender instead of the heap, and concurrent
  chunk uploads can never interleave inside a byte range: there is exactly
  one writer, and it always seeks before writing.
* **Claim protocol** — an index must be claimed before any body byte is
  read: already verified → idempotent `duplicate` ack; already in flight →
  HTTP 409; otherwise the flag is set and a guard releases it if the
  request is cancelled mid-body, so a sender retry is never stuck behind a
  phantom in-flight chunk.
* **Verification** — each frame is hashed into a per-chunk BLAKE3 hasher
  while it is written. The chunk is marked verified only if the final hash
  matches the descriptor; otherwise the receiver answers 422 and the range
  simply stays unverified until a correct re-send overwrites it.
* **Finalize gate** (`POST /upload/complete`): flush → best-effort
  `sync_all` → size check → rewind → re-read the whole file → BLAKE3
  compare against `file_checksum` → apply sender-provided timestamps →
  atomic rename (path targets) / in-place publish (Android descriptors).
  A checksum mismatch answers 422 `{ verified: false, reason }` and resets
  the file for another attempt; an I/O failure answers 500 with the same
  body shape. Duplicate `complete` requests after success are idempotent.
* **Lifecycle** — abandoning a transfer (cancel, session end, manifest
  replacement, failed finalize) drops the receive state, and the writer
  task then deletes its temp file. A published file never carries a temp
  name, and a temp file never outlives its transfer.

File status flow: `Pending → InProgress` (fresh manifest accepted; attempt
counter +1) → `Finished` (verified) / `Failed` (attempt bound reached).
Re-sending the *identical* manifest while in progress is an idempotent
resume: it keeps the verified progress, does not count a new attempt, and
answers with the receiver's verified chunk indexes.

## Sender architecture

Implemented in `http/client/v2.rs` (wire methods) and `chunk/send.rs`
(driver), driven by `cli/src/send_task.rs` for CLI sends.

1. **Manifest** — the source file is streamed once (off the async runtime)
   into a manifest; a source that no longer matches the prepared size is
   detected and fails the send instead of corrupting the transfer.
2. **Worker pool** — `max_workers` (default 4) tasks loop over
   `claim → read exactly the chunk's byte range → POST → record`. The
   scheduler handles rotation, backoff and retry budgets; workers only
   drive it.
3. **Adaptive concurrency** — starts at **one** worker. The first
   successful chunk fixes the single-stream baseline and probes a second
   worker. Afterwards an EWMA of recent chunk durations is compared to the
   baseline: ≤ 1.25× as fast per chunk → grow by one (parallel streams are
   not fighting); ≥ 2× slower → shrink; any failed attempt → halve (floor
   1). Benefit is therefore measured, never assumed.
4. **Per-chunk retries** — 422 (checksum), 409 (in flight) and transport
   errors all feed `mark_failed`, which applies exponential backoff with
   ±20 % jitter (`250 ms` base, doubling, capped at `10 s`, 5 retries per
   cycle by default) and re-queues only that chunk. Exhausted chunks abort
   the attempt with a precise error. Every *scheduled* retry also
   increments a caller-supplied counter (`ChunkSendRequest.retries`), so
   the CLI/UI can show "retrying" without parsing logs — exhausted budgets
   are not counted there, they end the transfer.
5. **Cooperative pause** — `ChunkSendRequest.pause` carries a `PauseGate`
   (a `watch`-channel switch). Workers check it before claiming the next
   chunk: while paused, nothing new is claimed, in-flight chunks finish
   gracefully, and a resume continues at exactly the stopped chunk. A
   pause that lands before any worker subscribes is never lost. Pause is
   purely local — no wire message exists for it (see
   `RESUME_AND_RECOVERY.md`).
6. **Final gate** — `complete` succeeds only when the receiver's whole-file
   hash matched. A `verified=false` answer means the receiver reset the
   file; the driver re-runs manifest → chunks → complete, bounded to
   `MAX_FILE_ATTEMPTS = 3` to match the receiver's own attempt bound.
7. **Progress** — cumulative session bytes are reported as chunks verify
   (max-merged so concurrent workers never move the total backwards), and
   reach exactly the file size only after the final verification passes.

The product client pools connections; a request that lands on a connection
the peer just retired is absorbed by the per-chunk retry loop.

## Memory bounds

| Path | Bound |
| --- | --- |
| Manifest generation | fixed hash buffer (streamed, single pass) |
| Receiver chunk write | one body frame in flight + writer channel (4 frames) |
| Receiver finalize | 512 KiB re-read buffer |
| Sender workers | `max_workers × chunk_size` (default 4 × 4 MiB) |

No path loads a full file into RAM at any point.

## Code map

| File | Role |
| --- | --- |
| `packages/core/src/chunk/manifest.rs` | manifest layout, validation, streaming build |
| `packages/core/src/chunk/scheduler.rs` | per-chunk state machine, retries, backoff |
| `packages/core/src/chunk/send.rs` | sender driver, worker pool, adaptive concurrency |
| `packages/core/src/http/dto_chunk.rs` | wire DTOs (offer/accept/manifest/resume/ack/complete) |
| `packages/core/src/http/server/common/chunk_receive.rs` | receiver state, writer task, finalize gate |
| `packages/core/src/http/server/v2.rs` | `upload/manifest`, `upload/chunk`, `upload/complete` handlers |
| `packages/core/src/http/client/v2.rs` | `upload_manifest`, `upload_chunk`, `upload_complete` |
| `cli/src/send_task.rs` | offer + per-file engine/classic dispatch |

## Test coverage

* **Pure core**: manifest layout/validation/streaming-build tests,
  scheduler claim/verify/fail/retry/backoff/resume tests, adaptive
  concurrency growth/contention/failure tests, DTO wire-format tests.
* **Receiver unit tests** (`chunk_receive.rs`): temp-path sanitization,
  chunk-request validation, manifest binding, out-of-order writer
  reconstruction, abandoned-transfer cleanup, whole-file checksum refusal,
  size-mismatch refusal, idempotent finalize.
* **Integration suite** (`tests/v2_chunk_server.rs`, real HTTP over
  loopback): in-order roundtrip with timestamp propagation, out-of-order +
  duplicate chunks, corrupt chunk → 422 → corrected retry, index/offset/
  length validation → 400, early complete → 409, manifest rejection cases,
  no-negotiation → 409 with working classic fallback, stream-target
  fallback, in-session resume (`[0, 1]` reported), finalize failure retried
  to the attempt bound with no publication, wrong tokens → 403, cancel →
  temp removed, sender-engine end-to-end roundtrip (progress + session
  finish), sender fallback on rejection, sender chunk-size mismatch
  refusal, a 100 MB parallel transfer verified by whole-file re-hash, and
  an `#[ignore]`d 1 GB run for manual benchmarks.
* **Resilience** (Stage 5–7): a TCP proxy that severs one mid-flight chunk
  request (the transfer completes via per-chunk retry), a subprocess
  receiver killed mid-transfer whose second instance restores temp +
  bitmap from SQLite and finishes byte-for-byte (`persisted_resume_survives_
  a_receiver_restart`), and a paused send that must not publish until
  resumed, then delivers byte-for-byte across the pause.
* **Benchmark** (`#[ignore]`d `bench_chunk_engine_throughput`): 1 KiB /
  100 MiB / 1 GiB (10 GiB with `FLASH_SHARE_BENCH_10G=1`), single worker
  vs. the adaptive pool — see `PERFORMANCE.md`.
