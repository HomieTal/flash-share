# Flash Share Transfer Protocol (v2.2 + Chunk Engine v1)

Wire contract of the file-transfer HTTP surface. All bodies are JSON,
camelCase, UTF-8. Errors use `{ "message": "…" }` unless a richer body is
specified. Tokens are UUID v4 strings (URL-safe, no percent-encoding
needed).

## Versions

| Constant | Value | Meaning |
| --- | --- | --- |
| `PROTOCOL_VERSION_V2` | `"2.2"` | v2 HTTP surface (register/prepare/upload/cancel/info) |
| `CHUNK_ENGINE_VERSION` | `1` | chunk engine offer/accept + endpoints |
| `CHUNK_MANIFEST_VERSION` | `1` | manifest format (inside the JSON body) |

The chunk engine is negotiated per session; the manifest version is checked
per manifest. All new fields are optional: a peer that predates chunking
sends no `chunkEngine` and never calls the chunk endpoints, and a chunk-capable
peer detects that from the prepare-upload answer and uses the classic path.

## Authentication model

Every file transfer runs inside a session created by `prepare-upload`:

* `sessionId` — identifies the upload session (single active session slot
  on the receiver);
* `fileId` — identifies one accepted file;
* `token` — per-file secret returned by prepare-upload; all chunk
  endpoints require it;
* the sender's IP must still match the session's recorded sender IP.

All three query parameters are required on every chunk endpoint; a missing
one is 400, a wrong one is 403 (identical to the classic upload's
behavior).

## Endpoints

### `POST /api/flash_share/v2/prepare-upload`

Creates the session and accepts/declines files. Chunk engine negotiation
lives here:

```jsonc
// request (new optional field)
{
  "info": { "alias": "…", "version": "2.2", "fingerprint": "…", "port": 53317, "protocol": "http" },
  "files": { "<fileId>": { "id": "…", "fileName": "…", "size": 123, "fileType": "…" } },
  "chunkEngine": { "version": 1, "chunkSize": 4194304 }   // optional offer
}
```

```jsonc
// response (new optional field)
{
  "sessionId": "…",
  "files": { "<fileId>": "<per-file token>" },
  "chunkEngine": { "version": 1, "chunkSize": 4194304 }   // present ⇒ engine accepted
}
```

`chunkSize` in the answer is the accepted value; the sender must build its
manifests with exactly that value. Absent answer → classic whole-file
upload only.

### `POST /api/flash_share/v2/upload`

Classic whole-file upload (`?sessionId&fileId&token`, body = raw bytes).
Still the fallback path for every file the chunk engine does not take, and
the only path for stream-backed destinations.

### `POST /api/flash_share/v2/upload/manifest`

Starts (or resumes within the session) a chunked transfer of one prepared
file.

* Query: `sessionId`, `fileId`, `token`
* Body: `{ "manifest": { …ChunkManifest… } }`
* Answer (always HTTP 200 when the manifest itself was parseable):

```jsonc
{ "accepted": true,  "resume": { "verified": [0, 1], "totalChunks": 8 } }  // fresh: "resume" absent
{ "accepted": true }                                                       // in progress, nothing to skip
{ "accepted": false, "reason": "…" }                                       // fall back to whole-file upload
```

Statuses outside the accepted/rejected body:

| Status | Meaning |
| --- | --- |
| 400 | missing query parameters / unparsable body |
| 403 | wrong token, wrong session/IP, session over, or a *classic* upload is already in flight for this file |
| 409 | session did not negotiate the chunk engine |
| 429 | rate limited |

`accepted = false` reasons that are *not* errors: no negotiated engine is
reported as 409 instead; stream target, manifest/session/file/size/
chunk-size mismatch and unsupported version all arrive as
`accepted = false` with a reason, and the sender then uses the classic
upload for that file.

Semantics on the receiver:

* a **fresh** accepted manifest (file was `Pending`) moves the file to
  `InProgress` and counts attempt +1;
* the **identical** manifest while already `InProgress` is an idempotent
  resume: verified progress is kept, no attempt is counted, and `resume`
  lists the verified indexes;
* a **different** manifest while `InProgress` replaces the transfer (the
  old temp file is deleted) — this exists for sender restarts with the
  same prepared file;
* while `InProgress` **without** chunk state (a classic upload is running)
  a manifest is refused with 403 so it cannot hijack that upload;
* `Finished`/`Failed` files refuse manifests with 403.

### `POST /api/flash_share/v2/upload/chunk`

Streams exactly one chunk into the file at its manifest offset.

* Query: `sessionId`, `fileId`, `token`, `index`, `offset`, `length`
* Body: raw chunk bytes, exactly `length` long
* Answer (HTTP 200):

```jsonc
{ "index": 3, "status": "verified", "verifiedChunks": 4, "totalChunks": 8, "allVerified": false }
```

`status` is `"verified"` (first receipt, hash matched) or `"duplicate"`
(the receiver already had this chunk verified — an idempotent no-op, which
makes sender retries always safe).

| Status | Meaning | Sender reaction |
| --- | --- | --- |
| 200 | verified / duplicate | mark chunk complete |
| 400 | index out of range, offset/length disagree with the manifest, missing parameter, body length ≠ `length` | programming/protocol error; chunk stays unverified |
| 403 | wrong token/session/IP, file not `InProgress`, no chunk state | fail the transfer |
| 409 | the same index is currently being received (in flight) | retry that chunk later |
| 422 | bytes arrived but the chunk's BLAKE3 checksum mismatched | retry that chunk (the range stays unverified) |
| 500 | transport/writer failure while receiving | retry that chunk |

The receiver validates `index`/`offset`/`length` against the accepted
manifest *before reading any body byte*, and claims the index (one request
per index at a time) before streaming. The body is hashed while it is
written; only a matching hash marks the chunk verified. Nothing about the
chunk's arrival order matters.

### `POST /api/flash_share/v2/upload/complete`

Runs the receiver's final verification gate for one file.

* Query: `sessionId`, `fileId`, `token`; no body
* Answers:

```jsonc
{ "verified": true }                                    // HTTP 200 — file published
{ "verified": false, "reason": "Whole-file checksum mismatch: …" }  // HTTP 422 — receiver reset the file
{ "verified": false, "reason": "…" }                    // HTTP 500 — publishing (I/O) failed
```

| Status | Meaning |
| --- | --- |
| 200 | every chunk verified, whole-file BLAKE3 re-read matched, file atomically published, timestamps applied |
| 403 | wrong token/session/IP or file not `InProgress` |
| 409 | not every chunk is verified yet (`message` says how many are missing) |
| 422 | final verification failed; the receive state was removed and the file is `Pending` again while its attempt budget lasts |
| 500 | finalize I/O failure (also resets the file) |

The receiver's attempt counter is bumped per *fresh* manifest install and
bounded (3): after the last failed verification the file is marked `Failed`
and the session ends, so a sender cannot loop forever. A duplicate
`complete` after a success reports success again (idempotent finalize).

**Nothing is ever reported complete before the whole-file hash matches.**
Progress bars must not show 100 % before `verified: true` arrives.

### `POST /api/flash_share/v2/cancel`

Ends the session (`?sessionId`). Receiver-side cleanup removes every
receive state, and each writer task deletes its unpublished temp file.

## Fallback rules (interop guarantees)

1. No `chunkEngine` in the prepare answer → the sender uses the classic
   upload for every file; the receiver behaves exactly as before.
2. `accepted = false` for a manifest → the sender uses the classic upload
   for that file (the file is still `Pending` on the receiver).
3. A stream-backed destination (application consumes uploads as a stream)
   → manifest rejected; classic upload delivers it.
4. Chunk endpoints on a session without a negotiated engine → 409; classic
   upload still works in that session.
5. Old peers ignore the optional fields; new peers degrade exactly as
   (1)–(3) describe. No endpoint was removed or repurposed.

An endpoint that answers before reading the request body (missing query
parameters, an invalid token, a duplicate or in-flight chunk) drains the
body first — bounded by one chunk — so the status code reaches the sender
instead of racing a connection reset on the wire. Early rejections
therefore always arrive as the real HTTP status the rules above depend on.

## Wire examples

A complete chunked transfer of a 150 000-byte file with 64 KiB chunks
(3 chunks), abbreviated:

```http
POST /api/flash_share/v2/prepare-upload
{"info":{…},"files":{"file-a":{…}},"chunkEngine":{"version":1,"chunkSize":65536}}
→ 200 {"sessionId":"s","files":{"file-a":"t"},"chunkEngine":{"version":1,"chunkSize":65536}}

POST /api/flash_share/v2/upload/manifest?sessionId=s&fileId=file-a&token=t
{"manifest":{"version":1,"identity":{…},"totalSize":150000,"chunkSize":65536,
 "chunkCount":3,"fileChecksum":"…","chunks":[{"index":0,"offset":0,"length":65536,"checksum":"…"},…]}}
→ 200 {"accepted":true}

POST /api/flash_share/v2/upload/chunk?sessionId=s&fileId=file-a&token=t&index=0&offset=0&length=65536
<65536 raw bytes>
→ 200 {"index":0,"status":"verified","verifiedChunks":1,"totalChunks":3,"allVerified":false}
… chunks 1 and 2 in any order …

POST /api/flash_share/v2/upload/complete?sessionId=s&fileId=file-a&token=t
→ 200 {"verified":true}
```

## Related surface: WebRTC data-channel framing

The WebRTC path (LAN + relay fallback) multiplexes the same logical
messages — control JSON and raw file bytes — over one data channel. Its
frame codec (`packages/core/src/webrtc/frame.rs`) is documented here
because it is part of the transfer wire contract:

```
frame = [kind:u8][length:u32 big-endian][payload]
```

| Kind | Value | Payload |
| --- | --- | --- |
| `Control` | 1 | one piece of a JSON control message |
| `Data` | 2 | raw file bytes (a slice of the current file) |
| `EndOfControl` | 3 | empty — the preceding control message is complete |
| `EndOfFile` | 4 | empty — the current file is complete |
| `EndOfStream` | 5 | empty — all files of the session are complete |

Rules:

* A control message may span several `Control` pieces (≤ 16 KiB each) and
  is assembled until `EndOfControl`. File bytes are **never** buffered for
  reassembly: `Data` pieces pass straight through to the sink, so memory
  stays bounded regardless of file size.
* `EndOfFile` is emitted after each successfully delivered file and
  `EndOfStream` after the last one; the receiver acknowledges a file only
  after it has dropped that file's state, so the sender can never deadlock
  waiting for an ack that the receiver cannot send.
* Any structural violation (truncated header, length mismatch, unknown
  kind, data inside an open control message, `EndOfStream` while a file is
  open) is a *desync*: it is surfaced to the reader as a `FrameError`
  instead of being silently resynchronized, because after a desync no
  byte boundary can be trusted.
* Pin/nonce/verify handshake messages travel as `Control` frames —
  identical JSON to the HTTP surface, only the framing differs.
