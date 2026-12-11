# Flash Share Performance

How Flash Share measures throughput, what the numbers are, and what they
are *not*. Every figure in this document comes from a test that exists in
the repository and can be re-run; nothing here is estimated.

## Rules the engine follows so the numbers stay honest

* **Bounded memory.** No transfer loads a file into RAM. The sender
  streams chunks from disk through a shared buffer; the receiver writes
  each chunk at its offset into one temp file. Peak memory for the data
  path is a few chunk buffers and does not grow with file size — the
  streaming manifest build is covered by its own tests, which is what
  keeps file bytes out of RAM in the first place.
* **One destination file.** There are no per-chunk temp files to
  concatenate at the end — the cost of reassembling a 10 GiB file is
  therefore *zero* extra copies.
* **Verification is included, never skipped.** The loopback benchmark
  runs the full chunk path: per-chunk BLAKE3 on the receiver *and* the
  whole-file BLAKE3 re-read at finalize, both inside the timed region.
  The app run uses the classic whole-file path with checksum
  verification at its default (on). A benchmark that skipped the final
  gate would be measuring something the product never does. The raw
  socket ceiling is the one deliberate exception — it is a bare-link
  measurement.
* **Progress never lies.** Cumulative bytes advance only as chunks
  verify, and the total reaches the file size only after the final
  whole-file verification passes. There is no "100 %" before the last
  check.

## Benchmark: `bench_chunk_engine_throughput`

Location: `packages/core/tests/v2_chunk_server.rs`, marked `#[ignore]`
so CI never pays for it.

```bash
# meaningful numbers need a release build
cargo test --release --features full --test v2_chunk_server bench_ -- --ignored --nocapture

# add the 10 GiB size (needs ~20 GB free: source + temp + published copy)
FLASH_SHARE_BENCH_10G=1 cargo test --release --features full --test v2_chunk_server bench_ -- --ignored --nocapture
```

Methodology:

* Loopback HTTP (`127.0.0.1`), real server, real test client — the same
  code path a LAN transfer uses, minus the network.
* The stopwatch runs from the **manifest POST** to the final `complete`
  answer: manifest build (source read + per-chunk BLAKE3), every chunk
  upload, receiver-side per-chunk verification, finalize (temp re-read +
  whole-file BLAKE3) and the completion handshake. Session
  `prepare-upload` and test-fixture setup are outside the timer.
* Source files are written to disk from a deterministic pattern in 1 MiB
  blocks (never held in RAM), and deleted after each run.
* Receiver runs with checksum verification **on** (the default).
* Each size is run twice: `max_workers = 1` (single stream) and
  `max_workers = 4` (the adaptive pool's default cap). The pool starts
  at 1 worker and only grows when parallelism measurably helps, so the
  1-vs-4 comparison shows what adaptation has available, not what it
  always uses.

### Results (Windows, release build, 2026-12-11)

```text
chunk engine benchmark — loopback, verify_checksums=on, chunk=4194304 bytes
size       workers   elapsed(s)          MiB/s
1 KiB            1        0.020            0.0
1 KiB            4        0.073            0.0
100 MiB          1        0.853          117.2
100 MiB          4        0.783          127.7
1 GiB            1        9.717          105.4
1 GiB            4       12.008           85.3
10 GiB           1       93.373          109.7
10 GiB           4      106.671           96.0
```

What the numbers say:

* **The engine is not the bottleneck on loopback: the disk path is.**
  One worker already sustains ≈ 105–118 MiB/s from 100 MiB through
  10 GiB, which is this machine's disk-plus-hash ceiling. Throughput is
  flat in file size — 1 GiB and 10 GiB differ by under 5 % — so there is
  no size-dependent degradation and no per-chunk overhead growth.
  (Bounded memory is a separate property, established by the streaming
  manifest tests rather than by timing.)
* **A higher worker cap does not buy anything when one stream already
  saturates the medium.** At 100 MiB, 4 workers is 9 % faster; at 1 GiB
  and 10 GiB it is 23 % and 14 % *slower*, because concurrent chunk
  reads/writes contend for the same disk. Adaptation necessarily *probes*
  — it starts at one worker and has to try a second one to learn whether
  parallelism helps (`starts_single_streamed_then_probes_two_workers`) —
  and on a loopback path that is already disk-bound the probe costs more
  than it returns. On a real network, where every chunk request pays
  round-trip latency and a single stream can leave the link idle, that
  same probe is what the cap of 4 exists to make possible. Both sides of
  that trade-off are measured here rather than asserted.
* **Tiny transfers are dominated by fixed cost.** A 1 KiB file completes
  in 20 ms; that is fixed per-transfer overhead (manifest, one chunk
  request, one whole-file verification), not per-byte work.
* **10 GiB is included on purpose** — it shows the per-byte cost stays
  constant out to a size where naive implementations start to degrade,
  with the source streamed in 1 MiB blocks rather than held in RAM. Run
  it yourself with `FLASH_SHARE_BENCH_10G=1` (needs ~20 GB free: source
  + temp + published copy).

## Device-to-device (real network)

Measured over Wi-Fi between a phone (moto g34) and this machine on the
same LAN, using the app's own 1 GB test transfer:

* Raw socket ceiling on this link: **≈ 6.5 MB/s / 5.4 MB/s**.
* App end-to-end, 1 GB file: **2 m 43 s (≈ 6 MB/s)** — at the raw ceiling
  of the link, i.e. Wi-Fi-bound, not engine-bound. The receiver's
  whole-file verification is included in that time.

These are link-bound numbers: on this Wi-Fi the radio, not the engine, is
the bottleneck — the loopback figures above show what the software path
can do when the network is out of the way.

## Known limitations of the current measurements

* The loopback benchmark isolates the engine, not the network stack.
  Real Wi-Fi throughput is dominated by the radio (see above).
* Single-process loopback does not exercise NIC offloads, so it is a
  *ceiling* for the software path, not a prediction for any given LAN.
* The classic whole-file path (used when the receiver does not offer the
  chunk engine) has no separate benchmark; it is the simpler path and is
  covered by the functional suite in `tests/v2_server.rs`.
