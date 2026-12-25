# Local baseline and conformance results

## 2026-12-21 — five-agent audit and optimization pass

Five agents audited disjoint areas and applied semantics-preserving optimizations:
`src/connection/state.ts` (live stream view, zero-allocation SETTINGS deltas,
inlined RST/WINDOW_UPDATE decode), HPACK decode (scratch objects, utf8Length,
preallocated Huffman output), header validation (growable block buffer, hoisted
regexes, pseudo-header switch), `src/frame/control.ts` (shared empty buffers,
DataView-free codecs), and a new `benchmarks/microbench.mjs` that isolates
hotspots.

Microbenchmark findings: `socket.write()` is the I/O floor (~1.0 µs for 30 B,
~4.6 µs for 64 KiB); `Http2ConnectionState.sent()` is negligible (~0.016 µs);
HPACK roundtrip of 6 request headers is ~1.5 µs; 16 KiB `encodeFrame` is ~1.4–3 µs.

Final benchmark: 21-byte responses 87,364 req/s (1.35x faster than node:http2),
64 KiB responses 29,240 req/s (1.19x slower, p50 5.67 ms vs 4.99 ms). From the
original Nagle-bound 4.8k req/s this is ~18x on small responses.

Validation: `bun run test` passed 342 tests / 22 files; strict `tsc`,
`typecheck`, `lint`, `format:check`, and `build` passed; h2spec 145/145.

The following sections describe historical snapshots, not the current tree.

## 2026-12-21 — bulk response optimizations

Two more agents closed the 64 KiB gap. `trySendCoalescedResponse()` now sends
all DATA frames that fit in the current windows in one socket.write, queues only
the unsent remainder, and avoids copying the whole body. `encodeFrameInto()` in
`src/frame/codec.ts` writes frame headers and payloads directly into one
preallocated combined buffer, removing intermediate per-frame buffers and the
second payload copy. `encodeFrame()` behavior is unchanged.

64 KiB response throughput rose from ~18k to ~22.5k to ~24.9k req/s; p50 latency
fell from ~11.7ms to ~5.5ms. The gap to node:http2 narrowed from ~1.9x to ~1.37x.
Small responses remain ~1.15x faster than node:http2 (~76k vs ~66k req/s).

Validation: `bun run test` passed 342 tests / 22 files; strict `tsc`,
`typecheck`, `lint`, `format:check`, and `build` passed.

The following sections describe historical snapshots, not the current tree.

## 2026-12-21 — three-agent optimization pass

Three parallel agents optimized disjoint files: `src/runtime/node/connection.ts`
(cached static `:status` HPACK payloads with table-size-update flushing,
coalesced HEADERS+first DATA into one socket.write, fewer redundant flush/drain
calls), `src/frame/codec.ts` (DataView removed from encodeFrame, owned payload
copy via `new Uint8Array`+`set`, idle EMPTY_BYTES), and `src/hpack/encoder.ts`
(single static-indexed fast path for `:status`, scratch buffer with owned
results). All kept public signatures and HPACK/frame semantics.

Benchmark after the pass (h2load, 20 clients, 10 streams, 3 rounds): small
21-byte responses rose from ~48.8k to ~76k req/s and are now ~1.17x faster than
node:http2 (~65k); 64 KiB responses rose from ~15.2k to ~18k but remain ~1.9x
slower, dominated by payload copying. p50 for small responses fell to ~2.4ms
(vs node:http2 ~2.9ms). Sampled loopback results, not a universal claim.

Validation: `bun run test` passed 342 tests / 22 files; strict `tsc`,
`typecheck`, `lint`, `format:check`, and `build` passed.

The following sections describe historical snapshots, not the current tree.

## 2026-12-21 — throughput comparison and TCP_NODELAY fix

Added `benchmarks/` with two equivalent cleartext response servers and a
runner that drives both with the standalone `h2load` client (nghttp2 1.71.0):
2000-request warmup, 3 measured rounds, identical response bodies, no per-frame
logging. Workloads were a 21-byte and a 64 KiB response.

The first run exposed a ~40ms median latency even at 10 concurrent streams:
plain `node:net` sockets keep Nagle enabled, so the DATA write following HEADERS
waited for the peer's delayed ACK. `NodeHttp2Server.accept()` now calls
`socket.setNoDelay(true)`. At 200 concurrent streams, small-response throughput
rose from ~4.8k to ~48.8k req/s and median latency fell from ~41.7ms to ~3.9ms.

Final sampled results (Node v26.15.1, loopback): h2engine 48,770 req/s vs
node:http2 67,963 req/s for 21-byte responses; 15,181 vs 33,510 req/s for 64 KiB.
node:http2 is backed by nghttp2 in C; h2engine is pure TypeScript. These are
sampled results, not a universal performance claim. Throughput, latency, and
RSS are reported separately; no B/op or CPU figures were collected.

Validation: `bun run test` passed 337 tests / 21 files; strict `tsc`,
`typecheck`, `lint`, `format:check`, and `build` passed. One streaming test was
corrected to advertise a zero initial window from the client rather than the
server, which the lower latency made observable.

The following sections describe historical snapshots, not the current tree.

## 2026-12-21 — independent nghttp2 interoperability

Standalone `nghttp` and `h2load` from nghttp2 1.71.0 were also run against the
cleartext listener: verbose GET, a 256 KiB POST, 2000 GETs (50 clients, 100
streams), and 500 POSTs with 256 KiB bodies (20 clients, 20 streams) all
completed with zero failures, errors, or timeouts. Details:
[`docs/nghttp2-interop.txt`](./docs/nghttp2-interop.txt). Longer stress and
network fault injection remain unverified.

`tests/interop/node-http2.test.ts` connects to the cleartext listener with prior
knowledge and verifies:

- GET request/response through the nghttp2-backed client;
- a 256 KiB POST body, confirming connection-level WINDOW_UPDATE restores credit
  past the default 65,535-byte window;
- a streamed response with trailers, including chunk boundaries;
- 64 concurrent multiplexed streams on one connection, each with a distinct
  response;
- nghttp2-initiated stream cancellation (RST_STREAM CANCEL) while a sibling
  stream continues normally.

Validation: `bun run test` passed 337 tests / 21 files; strict `tsc` on focused
tests, `typecheck`, `lint`, `format:check`, and `build` all passed. Longer stress
and network fault injection remain unverified.

The following sections describe historical snapshots, not the current tree.

## 2026-12-21 — streaming request/response API

### Changes and scope

- Added `Http2BodyQueue`, a runtime-independent bounded FIFO with byte copying,
  consumption-based credit callbacks, and single-consumer async iteration.
  Exported from the root entry point.
- Added `onRequestStream(request, body, connection)` to the Node adapter. It
  fires after the opening field block (including split HEADERS/CONTINUATION),
  delivers unpadded DATA chunks incrementally, and emits stream- and
  connection-level WINDOW_UPDATE only as the application consumes bytes. Without
  a streaming listener, body bytes are acknowledged immediately and not retained.
- Added `sendResponseStream(streamId, status, body, options?)`. It sends HEADERS
  first, pulls chunks under both flow-control windows and TCP writability, ends
  with empty DATA or optional trailers HEADERS, and sends RST_STREAM(CANCEL) on
  `AbortSignal` abort. The existing buffered `sendResponse` is unchanged.
- Added `maxRequestBodyBufferBytes` (64 KiB default) and option validation.
  Connection teardown and RST_STREAM abort active streaming bodies.
- Added 6 queue tests and 7 TCP tests, including consumption-driven credit,
  zero-window waiting, abort cancellation, trailers, sibling-stream isolation,
  and immediate credit for non-streamed bodies. Two existing TCP tests were
  updated to tolerate the new WINDOW_UPDATE frames.

### Validation

| Command                                       | Result                       |
| --------------------------------------------- | ---------------------------- |
| `bun run test`                                | Passed, 332 tests / 20 files |
| `bunx tsc --ignoreConfig` focused tests       | Passed                       |
| `bun run typecheck` / `lint` / `format:check` | Passed / 0 warnings / passed |
| `bun run build`                               | Passed                       |

The h2spec run was repeated against the same example listener:
**145 tests, 145 passed, 0 skipped, 0 failed**, exit code **0**.
[Captured output](./h2spec-response-path.txt).

Graceful shutdown now tracks in-flight streaming producers: `close()` keeps
the socket writable until they settle, with `shutdownTimeoutMs` as the
force-close backstop. An independent read-only audit found and fixed five
issues: connection-level credit loss when request body queues are aborted,
a lost wakeup when an outbound header block completes, a phantom field-block
delivery after RST_STREAM, a GOAWAY when reading a chunk from an evicted stream,
and missing 204/304 body validation in `sendResponseStream`. Focused regressions
were added for each. h2spec targets RFC 7540/7541 and does not prove complete
RFC 9113 conformance.

The following sections describe historical snapshots, not the current tree.

## 2026-12-21 — bounded closed-stream history

### Changes and scope

- Added `maxClosedStreams` to `Http2ConnectionStateOptions` and both Node
  options interfaces (default 128, `0` disables retention). The state keeps a
  FIFO of closed stream IDs and evicts the oldest records once the bound is
  exceeded, bounding per-connection memory on long-lived connections.
- All closure paths are tracked: `RST_STREAM` in either direction, normal
  `END_STREAM` closure, and refused/skipped-stream tombstones. Active streams
  are never evicted. Stream-ID monotonicity and `lastAcceptedPeerStreamId` remain
  independent of the history, so reused IDs are still rejected; a very late
  frame on an evicted stream becomes an idle-stream `PROTOCOL_ERROR`, which
  RFC 9113 §5.1 permits.
- Added four connection-state regressions covering oldest-first eviction, no
  eviction of active streams at bound zero, non-monotonic reuse after eviction,
  and option validation. No dependency or version changes.

### Validation

| Command                                          | Result                       |
| ------------------------------------------------ | ---------------------------- |
| `bun run test`                                   | Passed, 313 tests / 17 files |
| `bun run test:connection-state`                  | Passed, 206 tests / 5 files  |
| Strict `tsc` on focused tests (`--ignoreConfig`) | Passed                       |
| `bun run typecheck` / `lint` / `format:check`    | Passed / 0 warnings / passed |
| `bun run build`                                  | Passed                       |

The h2spec run was repeated against the same example listener with the default
128-record bound: **145 tests, 145 passed, 0 skipped, 0 failed**, exit code **0**.
[Captured output](./h2spec-response-path.txt).

The following sections describe historical snapshots, not the current tree.

## 2026-12-21 — buffered response path and full h2spec suite

### Changes and scope

- Added a minimal application request/response API on top of the integrated
  request lifecycle: `onRequest` fires once per completed, validated request and
  `connection.sendResponse(streamId, status, body)` writes a buffered final
  response.
- `sendResponse` copies the body, emits final HEADERS with `:status`, and splits
  DATA within the peer's `SETTINGS_MAX_FRAME_SIZE`, connection send window, and
  stream send window. Bytes that exceed a window are queued and resume on peer
  SETTINGS/WINDOW_UPDATE or socket `drain`, round-robin across streams. The
  connection-wide queue is capped at 1 MiB (counted from accept to release);
  overflow throws `RangeError`. Bodies are rejected for 204/304, and callers
  must omit bodies for HEAD. Callback exceptions go to `onError`, never to
  protocol failures.
- Per-connection HPACK encoder is synchronized with the peer's
  `SETTINGS_HEADER_TABLE_SIZE` (conservatively capped at 4,096 bytes). RST_STREAM
  and transport teardown release queued response bytes.
- Closed-stream behavior: HEADERS on a stream closed by END_STREAM is now a
  connection error of STREAM_CLOSED (RFC 9113 §5.1 permits this; h2spec/RFC 7540
  requires it). HEADERS on a stream closed by RST_STREAM remains a stream error
  to honor the minimal-processing rule for in-flight frames after a reset.
- Added `NodeHttp2Request` and `onRequest` exports, `sendResponse`, 10 TCP tests,
  and two connection-state regressions. No dependency or version changes.

### Validation

| Command                                          | Result                        |
| ------------------------------------------------ | ----------------------------- |
| `bun run test`                                   | Passed, 309 tests / 17 files  |
| `bun run test:connection-state`                  | Passed, 202 tests / 5 files   |
| `bun run test:hpack`                             | Passed, 35 tests / 5 files    |
| `bun run test:node-server`                       | Passed, 55 tests / 2 files    |
| `bun run test:rfc9113`                           | Passed, 29 tests / 3 files    |
| Strict `tsc` on focused tests (`--ignoreConfig`) | Passed                        |
| `bun run typecheck`                              | Passed                        |
| `bun run lint`                                   | Passed, 0 warnings / 0 errors |
| `bun run format:check`                           | Passed; source only           |
| `bun run build`                                  | Passed                        |
| Built root/hpack/node ESM import and codec smoke | Passed under Node             |

The latest h2spec run used the example listener
(`PORT=18081 node --import tsx examples/node-server.ts`) and the command:
`/home/dirold2/go/bin/h2spec -h 127.0.0.1 -p 18081 http2 hpack generic`.
Result: **145 tests, 145 passed, 0 skipped, 0 failed**, exit code **0**,
0.9 seconds. [Captured output](./h2spec-response-path.txt).

This is the first run with no failures. The remaining previously failing
h2spec cases (response-dependent HTTP exchanges, HPACK request representations,
frame-size, closed-stream states, SETTINGS synchronization, flow-control window
changes, and CONTINUATION) now pass because the listener assembles and validates
requests, dispatches them, and schedules responses. h2spec targets the RFC
7540/7541 suite and does not prove complete RFC 9113 conformance; Host/authority
consistency, streaming bodies, response trailers, bounded closed-stream history,
and independent interoperability remain open. Test runs used Node, not Bun/Deno;
clean install and isolated packed-package consumption remain unverified.

The following sections describe historical snapshots, not the current tree.

## 2026-12-21 — listener request validation and body accounting

### Changes and scope

- Added internal runtime-independent `Http2RequestLifecycle`, integrated into the
  Node listener after frame-state validation and complete HPACK decoding.
- Initial request fields and terminal trailers are validated before callbacks.
  Invalid sections are not delivered. `onHeaders` retains its decoded-block
  shape; callback exceptions still go to `onError`, not RST_STREAM/GOAWAY.
- Content-Length is checked against DATA bytes excluding padding. Overruns fail
  immediately; underruns fail at terminal DATA or HEADERS. Counts use bigint.
  The conservative policy rejects repeated values, comma lists, and trailer
  Content-Length. Body bytes are not buffered; earlier deliveries cannot be
  retracted when a later frame fails validation.
- Malformed requests cause stream-scoped PROTOCOL_ERROR, while refused/discarded
  blocks still update HPACK state. Reset and transport teardown release tracker
  state. Existing control-frame scheduling remains in use.
- Added 25 lifecycle tests and 8 TCP cases. Existing protocol tests now send
  valid request pseudo-headers where HTTP validation is not their subject.
- Host/authority consistency, request dispatch, response scheduling, and body
  streaming/backpressure remain unimplemented. No dependency or version changes.

### Validation

| Command                                          | Result                        |
| ------------------------------------------------ | ----------------------------- |
| `bun run test`                                   | Passed, 297 tests / 16 files  |
| `bun run test:connection-state`                  | Passed, 200 tests / 5 files   |
| `bun run test:hpack`                             | Passed, 35 tests / 5 files    |
| `bun run test:node-server`                       | Passed, 55 tests / 2 files    |
| `bun run test:rfc9113`                           | Passed, 29 tests / 3 files    |
| `bun run typecheck`                              | Passed                        |
| `bun run lint`                                   | Passed, 0 warnings / 0 errors |
| `bun run format:check`                           | Passed; source only           |
| `bun run build`                                  | Passed                        |
| Built root/hpack/node ESM import and codec smoke | Passed under Node             |

Focused suites overlap with the full suite. Tests ran under Node, not Bun/Deno.
Clean install and isolated packed-package consumption remain unverified.
No h2spec rerun was performed for this revision: the historical 85/145 result
below predates listener HTTP validation and must not be reported as its current
conformance score. TCP regressions verify the specific behavior described above,
not complete RFC 9113 conformance.

The following sections describe historical snapshots, not the current tree.

## 2026-12-21 — standalone request field validation

### Changes and scope

- Added runtime-independent `validateRequestHeaders` and `validateRequestTrailers`,
  exported from the root entry point. They validate field names/values,
  request pseudo-header ordering and duplicates, connection-specific fields,
  TE semantics, basic request-target forms, and ordinary CONNECT requirements.
- Trailers require END_STREAM and cannot contain pseudo-headers. Failures are
  stream-scoped PROTOCOL_ERROR. Regular field order and duplicates are preserved;
  the validators do not mutate input or maintain stream state.
- The Node listener does **not** invoke these validators yet. Its `onHeaders`
  remains a low-level decoded-block callback; callback errors are reported through
  `onError`, not converted to protocol errors. Host/authority equivalence,
  Content-Length/body accounting, response semantics, and HTTP dispatch remain open.
- Added 79 focused validator tests, including CR/LF field-name regressions.
  Intentional control-character regex checks have targeted lint annotations.

### Recorded validation for that stage

Re-run against that stage after its final source/test edits:

| Command                         | Result                        |
| ------------------------------- | ----------------------------- |
| `bun run test`                  | Passed, 264 tests / 15 files  |
| `bun run test:connection-state` | Passed, 167 tests / 4 files   |
| `bun run typecheck`             | Passed                        |
| `bun run lint`                  | Passed, 0 warnings / 0 errors |
| `bun run format:check`          | Passed; source only           |
| `bun run build`                 | Passed                        |

Focused suites overlap with the full suite. Vitest ran under Node via the existing
scripts; this does not establish Bun/Deno runtime execution. No h2spec rerun was
performed for the standalone validators because they do not change listener
behavior. Isolated packed-package consumption remains unverified.

## 2026-12-21 — bounded header blocks and connection-scoped HPACK

### Changes and scope

- Added bounded HEADERS/CONTINUATION assembly, with a 64 KiB compressed-block
  default and a 1024-fragment cap. Overflow terminates the connection with
  ENHANCE_YOUR_CALM.
- Integrated one HPACK decoder per Node connection. Refused/discarded blocks
  still update compression state; malformed HPACK is a connection-level
  COMPRESSION_ERROR.
- Added `onHeaders` delivery before `onFrame` for a completed accepted block.
  Callback errors remain application errors, not protocol failures.
- Tracked local SETTINGS acknowledgements and HPACK table-size allowances.
  Graceful shutdown waits for pending field blocks.

### Recorded validation for that stage

| Command                         | Result                        |
| ------------------------------- | ----------------------------- |
| `bun run test`                  | Passed, 185 tests / 14 files  |
| `bun run test:connection-state` | Passed, 88 tests / 3 files    |
| `bun run test:node-server`      | Passed, 47 tests / 2 files    |
| `bun run typecheck`             | Passed                        |
| `bun run lint`                  | Passed, 0 warnings / 0 errors |
| `bun run format:check`          | Passed; source only           |
| `bun run build`                 | Passed                        |

The recorded 44-input-file fingerprint was
`20f25c2779b0a6df884e22efeb6cba05633628c46ca6f3cd1f21b664059fd4ed`.
It identifies that stage, not the current validator revision.

The h2spec run used the example listener and baseline client procedure:
**145 tests, 85 passed, 0 skipped, 60 failed**, exit code **1**, 120.3705 seconds.
[Captured output](./h2spec-2026-12-21-header-blocks.txt).
This run preceded final test/documentation-only edits and the standalone HTTP
validators; the latter do not change listener protocol behavior. h2spec targets
RFC 7540/7541 and does not establish complete RFC 9113 conformance. The listener
still lacks HTTP validation integration, request dispatch, and response scheduling.

The following sections preserve earlier stages and their fingerprints/results;
claims about open issues in those snapshots are historical.

## 2026-12-21 — unified adapter control-frame scheduling

### Changes and scope

- Reproduced four failing TCP regressions before the fix: graceful close during
  an outbound field block threw, resets on the same/sibling stream interrupted
  that block, and a connection error interleaved GOAWAY.
- Replaced the ACK-only queue with one FIFO for automatic PING/SETTINGS ACKs,
  stream-error RST_STREAM, and graceful GOAWAY. The combined limit is 128 frames;
  overflow aborts TCP and reports ENHANCE_YOUR_CALM through `onError`.
- `close()` starts local draining immediately, refusing new streams without
  advancing the accepted stream ID. GOAWAY waits for outbound END_HEADERS;
  repeated close calls do not enqueue another GOAWAY. Queued control frames are
  flushed before the socket is ended, and the server shutdown deadline still
  applies while GOAWAY is deferred.
- Stream errors close local stream state when the reset is scheduled. The
  pending field block can still complete even if its stream was reset.
- Connection-level errors during an unfinished outbound field block abort TCP
  without GOAWAY: a fatal error must not wait indefinitely for application-owned
  CONTINUATION output, and GOAWAY cannot interrupt the block. Without a pending
  outbound block, the existing GOAWAY-with-error-code path is retained.
- Direct application `send()` remains synchronous and strict: arbitrary frames
  are not automatically queued. DATA/backpressure scheduling is not implemented.
- No dependencies, package versions, or public options changed. Git metadata
  remains unavailable. Build output was regenerated.

### Validation

| Command                         | Result                        |
| ------------------------------- | ----------------------------- |
| `bun run test`                  | Passed, 163 tests / 13 files  |
| `bun run test:connection-state` | Passed, 66 tests / 2 files    |
| `bun run test:node-server`      | Passed, 36 tests / 2 files    |
| `bun run typecheck`             | Passed                        |
| `bun run lint`                  | Passed, 0 warnings / 0 errors |
| `bun run format:check`          | Passed; source only           |
| `bun run build`                 | Passed                        |

The added shutdown-deadline test initially assumed that the server-side socket
close event had fired when the client closed. It now waits for both sides; no
production lifecycle behavior was changed to satisfy that timing assumption.

Current input fingerprint (same 42-file recipe below):
`4a0802710a40f6239c023a65d3640201d02c79077a54bd8d6712ea89f9df91fc`.

The h2spec rerun used the same example listener and client commands as the
baseline: **145 tests, 77 passed, 0 skipped, 68 failed**, exit code **1**,
136.2041 seconds. [Captured output](./h2spec-2026-12-21-control-queue.txt).
The raw-TCP regressions, not an increase in this score, establish the specific
sequencing fixes. Header-block assembly, HPACK integration, HTTP dispatch,
backpressure, closed-stream history bounds and progress deadlines remain open.
Bun/Deno runtime execution and isolated packed-package checks were not run.

The following sections preserve earlier stages and their fingerprints/results;
claims about open issues in those snapshots are historical.

## 2026-12-21 — CONTINUATION and automatic acknowledgement fixes

This follow-up changes source and regression tests; the original audit below
remains a historical baseline, not a description of the latest tree.

### Stream refusal and drain follow-up

- Validated HEADERS framing before stream creation/refusal, with connection-level
  errors for malformed field-block framing.
- Preserved inbound CONTINUATION sequencing for refused streams and prevented
  graceful drain from ending TCP before the outbound field block completes.
- Local checks passed: 153 tests / 13 files, including 56 connection-state tests;
  typecheck, lint, formatting and build passed.
- Input fingerprint (same 42-file recipe below):
  `e9194f496946e790200060f36367ad041bfe50c66eddf8dbedf60f4cff7c3c81`.
- h2spec rerun: **145 tests, 77 passed, 0 skipped, 68 failed**, exit code **1**,
  136.3188 seconds. [Captured output](./h2spec-2026-12-21-continuation.txt).

### Automatic ACK follow-up

- Reproduced both PING and SETTINGS ACK failures during an unfinished outbound
  field block before changing the adapter.
- Automatic ACKs now wait in FIFO order until END_HEADERS is sent. They are
  flushed before graceful TCP shutdown. The internal queue holds at most 128
  ACKs; overflow aborts TCP and reports ENHANCE_YOUR_CALM to `onError` rather than
  inserting GOAWAY into an unfinished field block. This limit is an adapter
  resource policy, not an RFC-defined threshold.
- Regression tests cover both ACK types, intermediate CONTINUATION, draining,
  FIFO payload preservation, repeated queue reuse, and overflow.
- Latest input fingerprint (same 42-file recipe below):
  `cbac245e2e5e68becebaed7c20b78537879dad16b0631e134497f1f5f89c3c17`.

| Command                         | Result                        |
| ------------------------------- | ----------------------------- |
| `bun run test`                  | Passed, 156 tests / 13 files  |
| `bun run test:connection-state` | Passed, 59 tests / 2 files    |
| `bun run test:rfc9113`          | Passed, 29 tests / 3 files    |
| `bun run test:hpack`            | Passed, 35 tests / 5 files    |
| `bun run test:node-server`      | Passed, 29 tests / 2 files    |
| `bun run typecheck`             | Passed                        |
| `bun run lint`                  | Passed, 0 warnings / 0 errors |
| `bun run format:check`          | Passed; source only           |
| `bun run build`                 | Passed                        |

Latest h2spec run used the same loopback listener and client commands as the
baseline: **145 tests, 77 passed, 0 skipped, 68 failed**, exit code **1**,
136.2360 seconds. [Captured output](./h2spec-2026-12-21-ack-queue.txt).
No complete-conformance claim follows from these fixes: header-block assembly,
HPACK integration and HTTP responses are still absent. Full-suite failures
remain subject to the baseline's integration limitations.

The three source-identified CONTINUATION cases in the baseline now have focused
regressions. General outbound control scheduling is still incomplete: explicit
`send()`/`close()` during an unfinished field block remain subject to sequencing
checks, and error-generated RST_STREAM/GOAWAY writes are not covered by the new
automatic-ACK queue. Backpressure, closed-stream history bounds, progress
deadlines and runtime/package verification gaps listed below remain open.

## 2026-12-21 — h2engine 0.1.0, frame/state foundation

### Scope and environment

- Root: `/home/dirold2/dev/git/h2engine`.
- No Git metadata was available: `git status --short` reported “not a git repository”.
  No branch, commit, or clean-working-tree claim can be made.
- Linux `7.3.9-zen1-1-zen`, x86_64; Node `v26.15.1`; Bun `1.4.5`;
  npm `12.2.3`; TypeScript `7.0.2`; Vitest `5.1.2`.
- Existing `node_modules` and `bun.lock` were used; no dependency installation,
  upgrade, version bump, or publication was performed.
- Source, tests, and package configuration were not changed during this audit.
  Build output under `dist/` was regenerated by the existing build script.
- Baseline SHA-256:
  `3108e5827ca34d5f146c8d6a12b9b6bb898116f92f357ee6ea1de3c97ade4f39`.
  This identifies the 42 input files below, not the documentation or build output.

Reproduce the input fingerprint from the project root:

```bash
python3 - <<'PY'
from pathlib import Path
import hashlib
files = sorted([
    *Path('src').rglob('*.ts'), *Path('tests').rglob('*.ts'),
    *Path('tests/fixtures').glob('*.json'), *Path('examples').glob('*.ts'),
    Path('package.json'), Path('bun.lock'),
    Path('tsconfig.json'), Path('vitest.config.ts'),
], key=str)
h = hashlib.sha256()
for p in files:
    h.update(str(p).encode() + b'\0' + p.read_bytes() + b'\0')
print(len(files), h.hexdigest())
PY
```

### Local checks

| Command                         | Result                                                                 |
| ------------------------------- | ---------------------------------------------------------------------- |
| `bun run format:check`          | Passed, 20 source files; Oxfmt used defaults because no config exists  |
| `bun run typecheck`             | Passed                                                                 |
| `bun run lint`                  | Passed, 0 warnings / 0 errors                                          |
| `bun run test`                  | Passed, 139 tests / 13 files                                           |
| `bun run test:rfc9113`          | Passed, 29 tests / 3 files                                             |
| `bun run test:connection-state` | Passed, 42 tests / 2 files                                             |
| `bun run test:hpack`            | Passed, 35 tests / 5 files                                             |
| `bun run test:node-server`      | Passed, 21 tests / 2 files                                             |
| `bun run build`                 | Passed, including declaration generation and dist manifest preparation |

Focused suites overlap with the full suite; their counts must not be added.
`bun run` invoked the scripts; Vitest reported execution under Node `v26.15.1`.
This is not Bun/Deno runtime compatibility verification. The compiler checks
`src/**/*`; lint and formatting scripts also target `src`, not tests or docs.

A Node ESM self-reference smoke check of the built package also passed:
`h2engine`, `h2engine/hpack`, and `h2engine/node` imported successfully; a frame
and an HPACK block round-tripped, and a TCP server listened on an ephemeral port
and closed. This was not an isolated packed-package consumer/declaration test.

### External h2spec run

- Binary: `/home/dirold2/go/bin/h2spec` (not on this shell's `PATH`).
- Version: `2.0.0 ((Unknown))`.
- Target: current example listener, cleartext prior knowledge, loopback only.
- Default per-test timeout: 2 seconds; no `--strict`, TLS, or custom handler.
- Result: **145 tests, 77 passed, 0 skipped, 68 failed**; exit code **1**.
- Reported duration: 136.2910 seconds.
- [Complete captured output](./h2spec-2026-12-21.txt).

Exact server command (in one terminal):

```bash
HOST=127.0.0.1 PORT=18080 node --import tsx examples/node-server.ts
```

Exact client command (in another terminal):

```bash
/home/dirold2/go/bin/h2spec -h 127.0.0.1 -p 18080 http2 hpack generic
```

The audit harness waited for the listener's ready message and terminated that
listener after the run. The example logs frames but does not answer HTTP requests.
Do not substitute a synthetic always-success response to inflate this baseline.

### Failure classification

All 68 failures are assigned below using h2spec suite/section/case identifiers.
These are observed blockers, not claims that each named codec/state transition is
broken. Response-dependent cases must be rerun after HTTP integration; additional
protocol defects may be masked by the missing response path. No failed case has
been waived as an obsolete RFC expectation.

| Suite and cases                                                                      | Failed | Observed blocker / classification                                                                              |
| ------------------------------------------------------------------------------------ | -----: | -------------------------------------------------------------------------------------------------------------- |
| `generic/2`: 2, 3, 5                                                                 |      3 | Missing response/stream completion; cannot establish the intended half-closed/closed response behavior         |
| `generic/3.1`: 1–3; `3.2`: 1–3; `3.3`: 1–5; `3.9`: 2; `3.10`: 1–2                    |     14 | Missing HTTP response path; HEADERS/DATA expected, timeout instead                                             |
| `generic/4`: 1–4                                                                     |      4 | GET/HEAD/POST/trailer request dispatch not implemented                                                         |
| `generic/5`: 1–15                                                                    |     15 | Valid HPACK blocks are not connected to a request/response path                                                |
| `http2/4.2`: 1; `6.10`: 1                                                            |      2 | Valid frame/header-block cases require an HTTP response; timeout                                               |
| `http2/4.3`: 1                                                                       |      1 | Invalid HPACK is not decoded by the listener; missing COMPRESSION_ERROR handling at integration boundary       |
| `http2/5.1`: 11–13                                                                   |      3 | Closed-stream test setup/completion blocked by absent response path; re-evaluate error scope after integration |
| `http2/6.5.3`: 1; `6.9.1`: 1; `6.9.2`: 1–2                                           |      4 | “Unable to get server data length”; no response DATA to exercise outbound window behavior                      |
| `http2/8.1.2`: 1; `8.1.2.1`: 1, 2, 4; `8.1.2.2`: 1–2; `8.1.2.3`: 1–7; `8.1.2.6`: 1–2 |     15 | HTTP field/pseudo-header/content-length validation absent; timeout instead of rejection                        |
| `hpack/2.3.3`: 1; `4.2`: 1; `5.2`: 1–3; `6.1`: 1; `6.3`: 1                           |      7 | Standalone decoder not integrated; malformed blocks do not trigger connection-level COMPRESSION_ERROR          |
| **Total**                                                                            | **68** | `generic`: 36; `http2`: 25; `hpack`: 7                                                                         |

This is RFC 7540/7541 black-box coverage, not proof of RFC 9113 conformance.
The 77 passing cases also do not establish HTTP semantics or safe resource bounds.

### Architecture and resource audit

The working tree matches README's frame/state foundation, **not** the HTTP
integration snapshot previously described in ROADMAP.

Confirmed source observations:

- `src/frame`, `src/connection`, and `src/hpack` have no runtime-specific imports.
  Connection state enforces sequencing and flow-control accounting independently
  of sockets. HPACK is standalone, stateful, and bounded by codec options.
- `src/connection/state.ts`, `receiveHeaders()` / `receiveContinuation()`: header
  fragments are validated but not assembled or passed to HPACK. There is no
  `src/http` subsystem or application request/response API.
- `src/runtime/node/connection.ts`, `send()`: synchronous frame API; outbound
  DATA exceeding available credit throws rather than waits or queues.
- `writeEncodedFrame()` ignores `socket.write()`'s return value; no `drain`
  integration or application-visible transport backpressure exists.
- `src/connection/state.ts`, `streams`, `markStreamClosed()` and
  `addClosedStreamTombstone()`: closed records are retained without a history
  bound. Active-stream limits do not bound lifetime map growth.
- `src/runtime/node/server.ts`: default MAX_CONCURRENT_STREAMS is 100 only when
  `settings` is omitted; supplying custom settings replaces that default.
- The Node adapter owns preface processing, automatic control acknowledgements,
  error-to-wire handling, and drain completion. These responsibilities should
  become shared protocol orchestration before another runtime adapter duplicates
  them. Transport writes, close events and timers remain runtime responsibilities.
- `FrameDecoder.finish()` exists, but the Node adapter does not call it on EOF.
  There are no preface/header-block/idle progress deadlines or connection-count
  limits. The shutdown deadline is not an ordinary connection timeout.

Additional source-identified cases need focused reproductions/regression tests:

1. Graceful draining checks active streams but not pending outbound CONTINUATION;
   HEADERS with END_STREAM but without END_HEADERS can close the final stream
   before the complete header block is written.
2. Refusing a new stream during draining/concurrency exhaustion happens before
   inbound continuation state is recorded. Following CONTINUATION can therefore
   become a connection error instead of being consumed for compression-state
   synchronization.
3. Automatic PING/SETTINGS ACK sends can conflict with a pending outbound header
   block because `send()` enforces uninterrupted CONTINUATION output.

These cases were source-inspected, not added as passing regression tests; memory,
latency, slow-reader exhaustion and operational severity were not measured.

### Next work and remaining verification

1. Reproduce/fix continuation handling around stream refusal and graceful drain;
   add focused state and raw-TCP regressions without mixing in a new HTTP API.
2. Add bounded header-block assembly and connection-scoped HPACK integration,
   including blocks on rejected streams, then HTTP semantics/dispatch.
3. Bound closed-stream bookkeeping and outbound queues; connect HTTP/2 credit,
   socket backpressure and cancellation before exposing streaming bodies.

Phase 0 has a recorded local baseline, but not full conformance sign-off:
response-dependent failure dispositions remain provisional. Independent nghttp2
interop/load tests, TLS, soak/fault tests, coverage thresholds, clean lockfile
installation, packed-package consumers and Bun/Deno runtime checks were not run.
`nghttp` and `h2load` were not available on `PATH`.

### Historical results (not this run)

Earlier documents reported 36/145 and then 42/145 passes against TCP bootstrap
revisions. The imported roadmap additionally reported 77/145 before a separate
HTTP integration snapshot. Their exact revisions, commands and tool versions
are unavailable here. Retain these as historical reports only; the independently
recorded run above is the current working-tree baseline.
