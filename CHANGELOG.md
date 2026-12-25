# Changelog

## 0.1.3

### Added

- **Node compat stream timeouts (F-02C)**: `Http2ServerRequest.setTimeout()` returns the
  request facade; `Http2ServerResponse.setTimeout()` returns `undefined`. Both share one
  per-stream timer, support callback replacement, one-shot firing, `unref()`, zero-to-clear,
  overflow clamping with `TimeoutOverflowWarning`, and error reporting through the server.
- **Final stream lifecycle notification**: the protocol state now reports exactly one
  internal close notification for reset, final END_STREAM closure, and connection teardown.
  Compat timeout cleanup follows the final state transition rather than END_STREAM submission
  or Writable `finish` alone. Closed tombstones do not emit notifications.
- **Error-listener isolation**: an exception thrown by a server `error` listener is caught;
  a guarded, non-recursive `console.error` is the final best-effort fallback.
- **Regression coverage**: timeout API return contracts, callback firing, validation,
  zero-to-clear behavior, exact overflow warning text, throwing `warning` listener order,
  and guarded fallback after `destroy()` cleared the error reporter.

### Compatibility notes

- Timeout callback replacement is intentional; repeated `setTimeout()` calls replace the
  previous callback rather than accumulating callbacks as Node currently does.
- Timeout activity refreshes on validated inbound DATA and outbound HEADERS/DATA. HEADERS
  received as trailers, PING, SETTINGS, and WINDOW_UPDATE do not refresh the stream timer.
- Timeout callbacks are disarmed before invocation. Exceptions are reported through the
  server error reporter rather than escaping as `uncaughtException`; if teardown already
  cleared the reporter, a guarded `console.error` fallback is used. Timeout overflow
  emits Node's exact `TimeoutOverflowWarning` message and isolates throwing `warning`
  listeners (like `EventEmitter.emit()`, traversal stops at the first throwing listener,
  so later listeners are not guaranteed delivery); `undefined` `msecs` throws `TypeError`
  as in Node.

## 0.1.2

### Fixed

- **Request/response body ownership (`sendResponse`)**: `Buffer.prototype.slice()` returns
  a view rather than a copy, so on TLS backpressure a queued `readyResponses` entry could
  retain caller-owned bytes after `sendResponse()` returned. Queueing, partial-send
  remainder, and `pump()` fallback now use `Uint8Array.prototype.slice.call(...)`, which
  copies into an engine-owned `Uint8Array`. The `sendResponse()` contract (never retain
  the caller's body) is restored on all paths. Regression tests cover caller mutation
  after return, multi-response queues, and TLS `writeBlocked` → `WINDOW_UPDATE` playback.
- **Teardown accounting**: a late TLS `write()` callback after `destroy()` could subtract
  `inFlightBytes` a second time. `writeAccountingCleared` now guards teardown so late
  callbacks cannot double-decrement the counter.
- **Socket drain**: `flushResponses()` is now called on socket `drain` in addition to
  `pump()`, allowing queued DATA to advance when writability returns.

### Added

- **TLS response fast path (Option A)**: when the TLS queue is empty and flow-control /
  write-slot preconditions hold, `sendResponse()` copies caller bytes directly into a
  reusable `WriteSlot`, matching the TCP path. If fast-path admission fails after HPACK
  encoding, the pre-encoded `HEADERS` frame is carried into `readyResponses` so `pump()`
  never encodes the header block twice. Measured throughput effect was neutral in the
  recorded A/B runs; this change removes a redundant copy, not a proven speedup.
- **Node compat properties and header helpers (F-02A+B)**:
  - `Http2ServerRequest`: `authority`, `scheme`, `httpVersionMajor`, `httpVersionMinor`,
    `connection`, `rawTrailers`, and a lazy `headers` getter.
  - `Http2ServerResponse`: `connection`, `finished`, `getHeaderNames()`,
    `appendHeader()`, and `setTrailer()` (no-op after `end()`, matching `node:http2`).
- **Regression tests**: TLS response ownership, TLS fast path, HPACK fallback, in-flight
  teardown accounting, and Node compat API tests.

### Changed

- **Coalesced DATA encoding**: `trySendCoalescedResponse()` encodes frame headers and
  payloads directly into the target `WriteSlot` buffer without building an intermediate
  `Http2Frame[]`, while preserving HEADERS-first and per-DATA flow-control state updates.
- **Compat stream registry**: per-stream compat entries now store `Http2ServerResponse`
  directly and track whether the initial header block was dispatched via an internal
  symbol on the request, instead of a separate `{ request, response, opened }` object.
- **Request header validation**: ASCII field and pseudo-header predicates in
  `src/connection/request-headers.ts` were rewritten as character-code checks without
  regular expressions; validation semantics are unchanged.
- **Documentation**: README, conformance docs, ROADMAP, and PERFORMANCE_AUDIT were
  reconciled with the current implementation (TLS/ALPN, cluster workers, WP7 scheduler
  design parameters, native TLS write-path findings, and current test counts).

### Compatibility notes

- `sendResponse()` still never retains the caller's body; no API change is required.
- WP7 numeric budgets (`G = 8 MiB`, `Q_conn = 1 MiB`, `inFlight = 256 KiB/conn`,
  `reservedPerProducer = 64 KiB`) are design parameters, not proven universal memory
  bounds independent of kernel/TLS socket pending buffers.
- Known Node compat divergences: `appendHeader()` after headers are sent throws
  `Cannot append headers after they are sent` (Node uses `ERR_HTTP2_HEADERS_SENT`);
  `req.headers` still contains pseudo-headers; `req.socket` is the bound TCP socket
  rather than a Node `Http2Stream` proxy (`connection === socket` holds on both APIs);
  `rawTrailers` groups duplicate trailer names by key rather than preserving wire
  interleaving across other fields.
- Not implemented: informational 1xx responses, server push, extended CONNECT, and native
  Bun/Deno adapters (Bun/Deno run the Node adapter through their Node compatibility layers).

### Validation

- `npm test`: 466/466 passed (35 files).
- `npm run typecheck`, `npm run lint`, `npm run build`: passed.
- `h2spec -h 127.0.0.1 -p 8080 http2 hpack generic`: 145/145 passed, 0 skipped, 0 failed.
- `npm run format:check`: pre-existing failure in `src/connection/request-headers.ts`
  (unrelated to this release).
