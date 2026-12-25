# h2engine — Deep Performance Audit

**Date:** 2026-12-22
**Scope:** full engine (`src/**`), Node runtime adapter, benchmarks, HPACK, frame engine, connection/stream state.
**Mode:** research only. No source files were modified during the audit. All agent reports and raw profiles are in `.perf-audit/`.

---

## 1. Executive Summary

Seven independent subagents analysed CPU paths, allocations, frame engine, HPACK, connection state, Node I/O, and end-to-end data flow. Their static findings were cross-checked against three kinds of measurement collected by the lead agent:

- **CPU sampling profile** (`node --cpu-prof`) for a 21-byte response workload and a 64 KiB response workload;
- **Heap sampling profile** (`node --heap-prof`) plus RSS before/after;
- **Clean benchmark runs** (`h2load`, separate from profiling runs) and the existing `benchmarks/microbench.mjs`.

**Headline conclusion:** the engine's protocol logic is no longer the dominant cost on the measured paths. Native `socket.write()` accounts for **~29% of sampled CPU self time** in both workloads, and `Http2ConnectionState.sent()` is effectively free (~0.016 µs/op). The remaining confirmed overhead is concentrated in:

1. the **64 KiB response assembly path** (12% CPU self time in `trySendCoalescedResponse`, 6% in `writeFrameInto`, plus a fresh ~65.6 KiB buffer + full body copy per response — ~1.79 GiB/s transient allocation at 29k req/s);
2. **duplicate validation of inbound HEADERS** (twice per request) and **duplicate copying of the compressed header block**;
3. **per-field regex validation** of request headers (~22 `.test()` calls per 6-header request);
4. **HPACK decode work** (`utf8Length` rescans, Huffman bit-by-bit traversal), which is measurable but secondary;
5. **I/O-level inefficiencies** on paths not exercised by the simple GET benchmark (two WINDOW_UPDATE writes per inbound DATA frame, no cross-frame write batching, `flushResponses`/`finishDrainIfIdle` called twice per request).

The largest _measured_ end-to-end gap versus `node:http2` is on 64 KiB responses: 29,240 vs 34,833 req/s (1.19x). On 21-byte responses h2engine is **1.35x faster** (87,364 vs 64,476 req/s). A 10x further improvement cannot come from micro-optimising the state machine; it is bounded by the socket I/O floor (~1.0 µs per 30 B write, ~4.6 µs per 64 KiB write).

---

## 2. Project Architecture Overview

```
TCP input (node:net)
  -> NodeHttp2Connection.handleData          (src/runtime/node/connection.ts)
  -> FrameDecoder.push                       (src/frame/codec.ts)
  -> Http2ConnectionState.receive            (src/connection/state.ts)
  -> HeaderBlockDecoder.receive + HPACK      (src/connection/header-block.ts, src/hpack/*)
  -> Http2RequestLifecycle + validators      (src/connection/request-lifecycle.ts, request-headers.ts)
  -> onHeaders / onRequestStream / onRequest  (application callbacks)
  -> sendResponse / sendResponseStream       (src/runtime/node/connection.ts)
  -> statusPayload (cached HPACK) + frame encoder (src/frame/codec.ts)
  -> socket.write -> TCP output
```

Runtime-independent layers: `src/connection/*`, `src/frame/*`, `src/hpack/*`, `src/stream/*`, `src/errors.ts`, `src/constants.ts`.
Node adapter: `src/runtime/node/*`. Benchmarks: `benchmarks/`. Tests: `tests/` (22 files, 342 tests).

Key design facts relevant to performance:

- One HPACK encoder/decoder per connection (stateful, must stay synchronized).
- Frames returned by `FrameDecoder.push` are **owned copies** — required because the adapter queues them and the socket `Buffer` may be reused.
- `sendResponse` documents that body bytes are copied; the caller's buffer is never retained.
- `Http2BodyQueue` is a bounded FIFO with consumption-driven flow-control credit.
- Closed-stream history is bounded (default 128), response queue capped at 1 MiB, control-frame FIFO at 128.

---

## 3. Environment & Benchmark Methodology

| Item            | Value                                                 |
| --------------- | ----------------------------------------------------- |
| OS              | Linux dirold2 7.3.9-zen1-1-zen, x86_64                |
| CPU             | Intel Core i5-8600K @ 3.60GHz, 6 logical CPUs         |
| RAM             | 15 GiB total (≈2.4 GiB available during runs)         |
| Node.js         | v26.15.1                                              |
| Bun             | 1.4.5                                                 |
| h2load / nghttp | nghttp2 1.71.0 (`/usr/bin/h2load`, `/usr/bin/nghttp`) |
| Profiler        | Node built-in `--cpu-prof`, `--heap-prof`             |
| `perf`          | not available on PATH                                 |

**Methodology**

- Servers: `benchmarks/servers/h2engine.ts` and `benchmarks/servers/node-http2.ts` — identical 21 B / 64 KiB response bodies, no per-frame logging. h2engine server has `TCP_NODELAY` enabled by the adapter.
- Client: standalone `h2load`, 20 clients × 10 streams, 2,000-request warmup, 3 measured rounds, median reported.
- Profiling runs were **separate** from clean benchmark runs. Profile server was started with `--cpu-prof --heap-prof`, profiled for one 20,000-request (21 B) / 4,000-request (64 KiB) run, then stopped with a clean `process.exit(0)` via `SIGUSR2` so profiles flushed.
- Latency percentiles are those emitted by h2load (min, max, median, p95, p99, mean, sd). p75/p90/p99.9 were not collected — h2load does not emit them and no raw latency log was configured.
- Raw artifacts: `.perf-audit/h2load-*.txt`, `.perf-audit/profiling-summary.txt`, `.perf-audit/parsed-profiles.md`, `.perf-audit/cpu-*/`, `.perf-audit/heap-*/`.

**Limitations**

- Heap sampler output is dominated by startup (tsx module loading, Huffman table construction) because the measured runs are short; it does **not** give a reliable steady-state allocation breakdown. Allocation evidence below therefore combines static per-request/per-frame counts, CPU GC time, and RSS delta.
- CPU profile has ~400 samples per workload (≈250 ms of sampling); percentages are directional, not high-precision.

---

## 4. Current Performance Baseline

Clean benchmark run (recorded in `docs/benchmark-h2engine-vs-node-http2.txt`):

| Workload        | Engine     | Median req/s |     p50 |     p95 |      p99 |     RSS |
| --------------- | ---------- | -----------: | ------: | ------: | -------: | ------: |
| 21 B response   | h2engine   |   **87,364** | 2.10 ms | 3.05 ms |  3.63 ms | 118 MiB |
| 21 B response   | node:http2 |       64,476 | 2.88 ms | 3.21 ms |  3.59 ms | 177 MiB |
| 64 KiB response | h2engine   |       29,240 | 5.67 ms | 7.45 ms |  26.8 ms | 160 MiB |
| 64 KiB response | node:http2 |       34,833 | 4.99 ms | 6.84 ms | 27.22 ms | 146 MiB |

Profiling run (separate, with profiler overhead):

| Workload |  req/s |    RSS before → after |     p50 |      p95 |      p99 | GC self CPU |
| -------- | -----: | --------------------: | ------: | -------: | -------: | ----------: |
| 21 B     | 77,949 |  91,512 → 102,300 KiB | 2.41 ms |  3.12 ms |  3.78 ms |        2.4% |
| 64 KiB   | 26,853 | 147,120 → 171,796 KiB | 5.31 ms | 12.13 ms | 40.67 ms |        5.6% |

Microbench (`benchmarks/microbench.mjs`, Node v26.15.1):

| Operation                              |                µs/op | ops/sec |
| -------------------------------------- | -------------------: | ------: |
| `encodeFrame` HEADERS (9 B payload)    |                0.064 |  15.5 M |
| `encodeFrame` DATA (16 KiB)            | 1.39 (1.4–3.0 range) |   718 k |
| `HpackEncoder.encode(:status 200)`     |                0.080 |  12.5 M |
| `HpackDecoder.decode(0x88)`            |                0.064 |  15.6 M |
| `Http2ConnectionState.sent(DATA 64 B)` |                0.016 |    63 M |
| HPACK roundtrip (6 request headers)    |                 1.49 |   672 k |
| `net.Socket.write(30 B)`               |                 1.07 |   937 k |
| `net.Socket.write(64 KiB)`             |                 4.65 |   215 k |

---

## 5. CPU Profile Analysis

Top self-time functions (from `.perf-audit/parsed-profiles.md`):

| Function                                                           |   21 B self % | 64 KiB self % | Interpretation                          |
| ------------------------------------------------------------------ | ------------: | ------------: | --------------------------------------- |
| `writeBuffer` (native socket write)                                |         29.5% |         28.8% | I/O floor; cannot be removed            |
| `(idle)`                                                           |         15.0% |          9.1% | client/loop wait, not engine work       |
| `trySendCoalescedResponse` (`connection.ts`)                       |          2.1% |     **12.0%** | response assembly grows with body size  |
| `writeFrameInto` (`codec.ts`)                                      |          0.9% |      **6.0%** | per-frame payload memcpy                |
| `(garbage collector)`                                              |          2.4% |      **5.6%** | allocation pressure scales with body    |
| `validateHeadersPayload` (`state.ts`)                              |          2.8% |          1.4% | duplicate validation on inbound HEADERS |
| `validateFields` + `validateRequestHeaders` (`request-headers.ts`) | 4.7% combined | 1.6% combined | regex-heavy per-field validation        |
| `writeEncodedFrame` (`connection.ts`)                              |          2.3% |           <1% | Buffer wrapper + write per call         |
| `header-block.receive`                                             |          1.9% |          1.3% | block accumulation + decode             |
| `utf8Length` (`string.ts`)                                         |          1.4% |           <1% | rescans header strings                  |
| `trackClosedStream` (`state.ts`)                                   |          1.0% |           <1% | FIFO `shift()` on close                 |
| `decodeFrameHeader` (`codec.ts`)                                   |           <1% |          1.2% | per-frame DataView                      |

**Hot call paths**

- 64 KiB response: `onRequest` → `sendResponse` → `trySendCoalescedResponse` (12%) → `writeFrameInto` (6%) → `writeEncodedFrame` → `writeBuffer` (29%).
- Inbound request: `handleData` → `FrameDecoder.push` → `handleFrame` → `validateHeadersPayload` + `header-block.receive` + `validateFields` → callbacks.

CPU utilisation: single Node process; server thread stays near 100% of one core under load (consistent with 6 logins CPUs and h2load on the same host). Client and server times were not separately instrumented beyond h2load's own TTFB/request metrics.

---

## 6. Memory & Allocation Analysis

Measured directly:

- RSS 21 B: 91.5 → 102.3 MiB during profiling run; clean run ~118 MiB.
- RSS 64 KiB: 147.1 → 171.8 MiB during profiling run; clean run ~160 MiB.
- GC self CPU: 2.4% (21 B) vs 5.6% (64 KiB) — allocation pressure roughly doubles with large bodies.
- Heap sampler: startup-dominated (tsx module loading ~14% × several entries, Huffman table construction 14%); **not usable for steady-state allocation ranking**.

Static per-operation allocation counts (from agent reports, cross-checked against source):

| Source                                      | Per               | Allocation estimate                                                                                  |
| ------------------------------------------- | ----------------- | ---------------------------------------------------------------------------------------------------- |
| `trySendCoalescedResponse` combined buffer  | response          | 1 × `Uint8Array` (40 B for 21 B body, 65,582 B for 64 KiB) + full body `set` copy + `Buffer` wrapper |
| `FrameDecoder.push` payload                 | inbound frame     | 1 × `Uint8Array(len)` + copy, 1 `FrameHeader`, 1 `DataView`, 2 `subarray` views, 1 frame object      |
| `HeaderBlockDecoder.receive`                | request           | 1 pending object, 1 block buffer + copy, 3 `subarray` views, 1 discarded `HpackDecodeResult`         |
| `validateRequestHeaders` / `validateFields` | request           | ~22 RegExp `.test()`, 2 arrays + 3 objects + 1 `BigInt(0n)`                                          |
| HPACK literal decode                        | per field         | 1 `{name,value}` + 1 decoded string + dynamic-table entry objects                                    |
| `utf8Length`                                | per field         | zero allocations but O(len) rescan (including immutable static entries)                              |
| `creditRequestBody`                         | inbound DATA      | 2 × 13 B frame + 2 `Buffer` wrappers (body-bearing requests only)                                    |
| `notifyProgress`                            | WINDOW_UPDATE/ACK | 1 empty array from `[...this.progressWaiters]`                                                       |
| Closed-stream queue                         | per close         | 1 `MutableStream` retained up to 128 records (bounded, not a leak)                                   |

**Key derived figure:** at 29,240 req/s × 65,582 B per response, the 64 KiB path allocates roughly **1.79 GiB/s** of transient large-object data. The body copy itself is contractually required; the fresh allocation per response is not, but safe reuse requires a bounded in-flight write ring gated on `drain` (socket writes retain the backing `ArrayBuffer` until drained).

No unbounded retention found: `responses` ≤ 1 MiB, `pendingControlFrames` ≤ 128, closed streams ≤ 128. RSS of h2engine is lower than node:http2 in both workloads.

---

## 7. Top 10 Confirmed Hotspots

Ranked by measured impact first, then by provable per-request cost. Duplicate observations from multiple agents were merged (e.g. double HEADERS validation appears in agent 1 HOTSPOT-102, agent 2 HOTSPOT-205, agent 3 HOTSPOT-304, agent 7 HOTSPOT-701 — consolidated as HOTSPOT-002 below).

### HOTSPOT-001 — 64 KiB response assembly: fresh combined buffer + full body copy

**Priority:** P1
**File:** `src/runtime/node/connection.ts`
**Location:** 290–361
**Function:** `trySendCoalescedResponse`
**Code excerpt:**

```ts
const combined = new Uint8Array(totalLength);   // ~65,582 B per response
let offset = 0;
for (const frame of frames) offset = encodeFrameInto(combined, offset, frame, { maxFrameSize });
...
this.writeEncodedFrame(combined);              // 1 socket.write
```

**Execution path:** every buffered `sendResponse` with a non-empty body; 4 DATA frames for a 64 KiB body.
**Measured evidence:** 12.0% CPU self time in `trySendCoalescedResponse` and 6.0% in `writeFrameInto` on the 64 KiB profile; GC self CPU 5.6%; ~1.79 GiB/s transient allocation (static calculation). 64 KiB marginal cost vs 21 B ≈ 22.75 µs/req, of which only ~3.6 µs is the measured `socket.write` I/O-floor delta.
**Root cause:** a fresh `Uint8Array` plus a full body memcpy per response; frame descriptors and `{maxFrameSize}` options are rebuilt per frame.
**Performance impact:** measured — primary CPU cost on the 64 KiB path.
**Optimization proposal:** bounded 2–3 slot in-flight write buffer ring gated on `drain`; eliminate frame descriptor array by a single-pass direct writer; keep body copy contract (copy into the owned ring buffer only).
**Trade-offs:** more complex buffer lifetime; must not reuse a buffer still held by `socket.write`; preserves protocol semantics and backpressure.
**Regression tests:** `tests/server/node-response.test.ts` (body-copy ownership test at :96, :110–119), `tests/server/streaming.test.ts`, `tests/server/streaming-shutdown.test.ts`.
**Confidence:** Confirmed.

### HOTSPOT-002 — Inbound HEADERS validated twice and compressed block copied twice

**Priority:** P1
**File:** `src/connection/state.ts:635–659`, `src/connection/header-block.ts:74–124`
**Function:** `receiveHeaders` / `HeaderBlockDecoder.receive`
**Code excerpt:**

```ts
// state.ts:659 — first validation, result discarded
validateHeadersPayload(frame);
// header-block.ts:77 — second validation of the same payload
fragment = validateHeadersPayload(frame);
// ... copied again into a freshly allocated block buffer
block.set(chunk, offset);
```

**Execution path:** every inbound HEADERS/CONTINUATION block; 1 request per measured request.
**Measured evidence:** `validateHeadersPayload` 2.8% CPU self time on the 21 B profile; statically 2 calls + 1 wasted `subarray` + 1 extra block allocation/copy per request.
**Root cause:** overlapping validation responsibilities between state machine and header assembler; defensive copy retained even for a single-frame block decoded before any callback can observe the frame.
**Performance impact:** measured (validation) + static (copy).
**Optimization proposal:** pass a validated fragment view from state to block assembler; for single-frame `END_HEADERS`, decode the owned frame payload directly (lifetime argument: decode happens before `onFrame`/`onHeaders` callbacks).
**Trade-offs:** coupling between two layers; must keep validation for refused/discarded blocks (HPACK sync).
**Regression tests:** `tests/connection/header-block.test.ts`, `tests/connection/state.test.ts`, `tests/rfc9113/*`, `tests/server/node-state.test.ts`.
**Confidence:** Confirmed.

### HOTSPOT-003 — Per-field regex validation of request headers

**Priority:** P2
**File:** `src/connection/request-headers.ts:62–158`
**Function:** `validateRequestHeaders`, `validateFields`
**Code excerpt:**

```ts
if (!FIELD_NAME_RE.test(name)) ...
if (!VALUE_RE.test(value)) ...
if (SCHEME_RE.test(scheme) && HTTP_SCHEME_RE.test(scheme)) ...
```

**Execution path:** every request; ~22 `.test()` calls for the 6-header benchmark request.
**Measured evidence:** `validateFields` 2.4% + `validateRequestHeaders` 2.3% CPU self time on 21 B profile (4.7% combined); RegExp native self time 0.9%.
**Root cause:** multiple regexes per field; object/array allocations per validation stage.
**Performance impact:** measured.
**Optimization proposal:** single combined field-name regex; char-code scanning for value validation; avoid intermediate objects by writing into a result struct. Must preserve exact RFC 9113 semantics.
**Trade-offs:** readability; Unicode case-folding edge cases must be preserved.
**Regression tests:** `tests/connection/request-headers.test.ts` (79 tests).
**Confidence:** Confirmed.

### HOTSPOT-004 — `utf8Length` rescans immutable static-table entries

**Priority:** P2
**File:** `src/hpack/string.ts:68`, `src/hpack/decoder.ts:202–204`, `src/hpack/dynamic-table.ts:42,84,93`
**Function:** `utf8Length`, `sizeOf`, decode path
**Code excerpt:**

```ts
export function utf8Length(value: string): number {
  for (let i = 0; i < value.length; i++) {
    /* count UTF-8 bytes */
  }
}
```

**Execution path:** every HPACK field decode and every dynamic-table insert/eviction; ≥12 scans per 6-header block.
**Measured evidence:** `utf8Length` 1.4% CPU self time on 21 B profile; prior synthetic decode benchmark showed ~8% improvement after scratch-buffer changes.
**Root cause:** immutable static entries are re-measured on every hit; dynamic entry sizes recomputed on eviction.
**Performance impact:** measured (1.4% self CPU).
**Optimization proposal:** precompute static-table entry sizes at module load; store size alongside dynamic entry at insertion; use stored size on eviction.
**Trade-offs:** small memory increase (~61 numbers); no API change.
**Regression tests:** `tests/hpack/*` including RFC 7541 C.3/C.4 vectors.
**Confidence:** Confirmed.

### HOTSPOT-005 — HPACK Huffman decode is bit-by-bit over a node tree

**Priority:** P2
**File:** `src/hpack/huffman.ts`
**Function:** `decodeHpackHuffman`
**Code excerpt:** bit-by-bit traversal:

```ts
let node = ROOT;
for (let i = 0; i < bits; i++) {
  node = (bit ? node.one : node.zero) ?? ...;
  if (node.symbol !== undefined) { out[outOffset++] = node.symbol; node = ROOT; }
}
```

**Execution path:** every Huffman-coded literal in inbound headers; ~200 iterations for a 6-header block.
**Measured evidence:** not isolated in microbench; component of the 1.49 µs HPACK roundtrip; prior synthetic decode improvement ~8% after scratch changes.
**Root cause:** ~8 dependent memory loads per decoded byte; table-driven decode would reduce branch depth.
**Performance impact:** not measured in isolation — marked as secondary CPU cost.
**Optimization proposal:** canonical table-driven Huffman decode (e.g. 8-bit lookup table + state machine), keeping RFC 7541 EOS/padding checks.
**Trade-offs:** larger lookup tables (~KB); risk of subtle RFC edge-case divergence — requires full vector suite.
**Regression tests:** `tests/hpack/huffman.test.ts`, `tests/hpack/codec.test.ts`, RFC vectors.
**Confidence:** High (cost structure proven; magnitude unmeasured).

### HOTSPOT-006 — `flushResponses()` and `finishDrainIfIdle()` run twice per request

**Priority:** P2
**File:** `src/runtime/node/connection.ts:364,997` (calls at 242, ~987, etc.)
**Function:** `handleFrame` / `sendResponse`
**Code excerpt:**

```ts
this.flushResponses();
this.finishDrainIfIdle();
```

**Execution path:** once in `sendResponse`/coalesced path and again at the end of `handleFrame`.
**Measured evidence:** static — 2× calls per request; methods iterate maps and check ~10 conditions each. Not isolated in CPU profile.
**Root cause:** defensive double invocation makes each call cheap but redundant.
**Performance impact:** not measured; provable redundant work.
**Optimization proposal:** make these idempotent with a dirty flag or defer to one call site per frame event.
**Trade-offs:** must preserve shutdown correctness (producer finish triggers `finishDrainIfIdle`).
**Regression tests:** `tests/server/streaming-shutdown.test.ts`, `tests/server/node-state.test.ts`.
**Confidence:** Confirmed (redundancy), impact unmeasured.

### HOTSPOT-007 — Two WINDOW_UPDATE socket writes per inbound DATA frame

**Priority:** P2
**File:** `src/runtime/node/connection.ts:451–461`
**Function:** `creditRequestBody`
**Code excerpt:**

```ts
this.sendControlFrame(encodeWindowUpdate(0, bytes));
const stream = this.protocolState.getStream(streamId);
if (stream && stream.state !== "closed") this.sendControlFrame(encodeWindowUpdate(streamId, bytes));
```

**Execution path:** every consumed inbound DATA chunk when `onRequestStream` is used, or every DATA frame when no streaming listener (body-bearing requests).
**Measured evidence:** static — 2 × 13 B frames + 2 `send()` + 2 `socket.write` per DATA frame; measured `socket.write(30 B)` floor ≈1.07 µs → ≈2.14 µs I/O minimum per DATA frame. Not on the measured GET benchmark path.
**Root cause:** connection and stream credit emitted as two separate frames/writes.
**Performance impact:** not measured end-to-end; applicable to POST/streaming workloads.
**Optimization proposal:** coalesce both WINDOW_UPDATE frames into one `socket.write` (two frames, one write) when no pending header block; use a shared writer helper.
**Trade-offs:** must preserve stream/connection ordering and `protocolState.sent()` accounting; one extra buffer allocation avoided by using existing frame encoder into a small combined buffer.
**Regression tests:** `tests/server/streaming.test.ts` (credit tests), `tests/server/node-response.test.ts`.
**Confidence:** Confirmed (structure); High (I/O impact).

### HOTSPOT-008 — `notifyProgress()` spreads an empty waiter array

**Priority:** P3
**File:** `src/runtime/node/connection.ts:418–422`
**Function:** `notifyProgress`
**Code excerpt:**

```ts
const waiters = [...this.progressWaiters]; // allocates even when empty
this.progressWaiters.length = 0;
for (const resolve of waiters) resolve();
```

**Execution path:** every inbound WINDOW_UPDATE and SETTINGS ACK.
**Measured evidence:** static — 1 empty-array allocation per event; not isolated.
**Root cause:** unconditional copy of an usually-empty array.
**Performance impact:** negligible in measured workloads (no WINDOW_UPDATE on GET path).
**Optimization proposal:** `if (this.progressWaiters.length === 0) return;` before copying.
**Trade-offs:** none.
**Regression tests:** `tests/server/streaming.test.ts`, `tests/server/streaming-shutdown.test.ts`.
**Confidence:** Confirmed.

### HOTSPOT-009 — `FrameDecoder.push` DataView + multiple views per frame

**Priority:** P3
**File:** `src/frame/codec.ts:38–53,173–205`
**Function:** `decodeFrameHeader`, `FrameDecoder.push`
**Code excerpt:**

```ts
const view = new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength);
const header = decodeFrameHeader(bytes.subarray(offset, offset + 9));
...
payload: new Uint8Array(header.length) // + set copy
```

**Execution path:** every inbound frame (≥2 per request); 1 `DataView`, 2 `subarray` views, 1 payload copy per frame.
**Measured evidence:** `decodeFrameHeader` 1.2% CPU self time on 64 KiB profile; static per-frame allocation counts confirmed.
**Root cause:** defensive owned payload copy is required, but header decoding can bit-shift without a `DataView` and views can be reduced.
**Performance impact:** small but measurable on the frame-heavy path.
**Optimization proposal:** bit-shift header decode; reuse a single header object; avoid the `subarray` for the header by reading bytes at `offset`.
**Trade-offs:** slightly more verbose code; must keep FRAME_SIZE_ERROR semantics.
**Regression tests:** `tests/frame/codec.test.ts`, `tests/fuzz/frame-decoder.test.ts`, `tests/rfc9113/frame-format.test.ts`.
**Confidence:** Confirmed (allocation), magnitude Medium.

### HOTSPOT-010 — Closed-stream FIFO uses `Array.shift()` (O(N))

**Priority:** P3
**File:** `src/connection/state.ts:832–838`
**Function:** `trackClosedStream`
**Code excerpt:**

```ts
this.closedStreamQueue.push(stream.id);
while (this.closedStreamQueue.length > this.maxClosedStreams) {
  const evicted = this.closedStreamQueue.shift(); // O(128) element moves
  if (evicted !== undefined) this.streams.delete(evicted);
}
```

**Execution path:** every stream close; N = `maxClosedStreams` (128 default).
**Measured evidence:** `trackClosedStream` 1.0% CPU self time on 21 B profile (each request closes a stream); O(N) shift confirmed statically.
**Root cause:** array head removal shifts all remaining elements.
**Performance impact:** measured 1.0% self CPU in the 21 B workload.
**Optimization proposal:** head-indexed ring/queue with periodic compaction; amortized O(1) eviction.
**Trade-offs:** modest complexity; no semantic change.
**Regression tests:** `tests/connection/state.test.ts` (bounded-history tests), `tests/connection/state.test.ts` closed-stream tests.
**Confidence:** Confirmed.

---

## 8. Potential Hotspots (Unverified)

| ID   | Hypothesis                                                                                        | Why unproven                                                                                                                                                   | How to verify                                                                                                          |
| ---- | ------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------- |
| H-01 | 64 KiB p99 tail (26.8 ms; profiling 40.67 ms) is caused by GC from ~1.79 GiB/s large-buffer churn | GC self CPU 5.6% is consistent but no GC pause attribution per request; node:http2 p99 27.22 ms is nearly identical, suggesting a shared kernel/NIC bottleneck | `--trace-gc` with timestamps aligned to h2load latencies; compare with a preallocated write ring                       |
| H-02 | Many small frames (1-byte TCP chunks) are much more expensive per byte than one large frame       | Static O(n²) `concatBytes` calculation (≈134 MB memcpy for 16 KiB in 1-byte chunks) but no fragmented-input benchmark was run                                  | h2load cannot control TCP chunk size; use a raw socket client sending 1-byte chunks and instrument `FrameDecoder.push` |
| H-03 | Dynamic HPACK table reuse is slower than static-only headers                                      | Agent-4 static analysis only; no dynamic-vs-static request workload measured                                                                                   | Build a benchmark with repeated custom headers forcing dynamic-table hits                                              |
| H-04 | Huffman encode/decode of long header values dominates request processing                          | HPACK roundtrip 1.49 µs includes all fields; no long-value isolation                                                                                           | Microbench with 512-byte Huffman values                                                                                |
| H-05 | Refused-stream tombstones with `maxClosedStreams: 0` waste an 8-field object                      | Static observation only                                                                                                                                        | Benchmark high concurrency-limit rejection                                                                             |

---

## 9. Detailed Code Excerpts

The full per-hotspot code excerpts with exact line numbers are in the agent reports:

- `.perf-audit/agent-1-cpu.md` — CPU-path excerpts (HOTSPOT-101…112)
- `.perf-audit/agent-2-memory.md` — allocation excerpts (HOTSPOT-201…212)
- `.perf-audit/agent-3-frame.md` — frame engine excerpts (HOTSPOT-301…311)
- `.perf-audit/agent-4-hpack.md` — HPACK excerpts (HOTSPOT-401…409)
- `.perf-audit/agent-5-state.md` — state/flow-control excerpts (HOTSPOT-501…505)
- `.perf-audit/agent-6-io.md` — Node I/O excerpts (HOTSPOT-601…607)
- `.perf-audit/agent-7-arch.md` — architecture excerpts (HOTSPOT-701…707)

Representative excerpts are reproduced in section 7 above. All line numbers refer to the working tree at the audit date.

---

## 10. Benchmark Results

See section 4 for the full tables. Raw files:

- `.perf-audit/h2load-small21.txt`, `.perf-audit/h2load-large64k.txt` — profiling-run h2load output
- `.perf-audit/profiling-summary.txt` — RSS and summarized latency
- `docs/benchmark-h2engine-vs-node-http2.txt` — clean benchmark runs with historical analysis
- `.perf-audit/parsed-profiles.md` — parsed CPU/heap self-time tables

---

## 11. Flamegraph / Profile References

No flamegraph renderer was available (no external dependencies were added). Raw V8 profiles:

- `.perf-audit/cpu-small21/CPU.*.cpuprofile`
- `.perf-audit/cpu-large64k/CPU.*.cpuprofile`
- `.perf-audit/heap-small21/Heap.*.heapprofile`
- `.perf-audit/heap-large64k/Heap.*.heapprofile`

Parsed top-function tables: `.perf-audit/parsed-profiles.md`. The profiles can be loaded into Chrome DevTools (Performance → Load profile) or `speedscope` externally for a flamegraph view.

---

## 12. Optimization Roadmap

Ordered by expected benefit and confidence:

| Order | Hotspot                                                                         | Expected effect                                                         | Risk                       |
| ----: | ------------------------------------------------------------------------------- | ----------------------------------------------------------------------- | -------------------------- |
|     1 | HOTSPOT-001 — in-flight write ring for 64 KiB responses                         | Remove fresh 65.6 KiB allocation per response; target ~1.5–2× on 64 KiB | Medium (buffer lifetime)   |
|     2 | HOTSPOT-002 — single HEADERS validation + direct decode for single-frame blocks | Remove ~2.8% CPU + one block copy/request                               | Medium (layer coupling)    |
|     3 | HOTSPOT-003 — regex/validation rework                                           | Reduce ~4.7% CPU on small requests                                      | Low if semantics preserved |
|     4 | HOTSPOT-007 + 006 — coalesce WINDOW_UPDATEs, single flush/drain call            | Helps POST/streaming workloads (not measured GET path)                  | Low                        |
|     5 | HOTSPOT-004 + 005 — cache static sizes, table-driven Huffman                    | Secondary CPU (~1.4% + unmeasured)                                      | Medium (RFC edge cases)    |
|     6 | HOTSPOT-010 — O(1) closed-stream eviction                                       | Remove 1.0% CPU under high churn                                        | Low                        |
|     7 | HOTSPOT-008/009 — empty-array guard, bit-shift header decode                    | Marginal                                                                | Low                        |

Do **not** attempt to "beat" the ~1 µs `socket.write(30 B)` floor with protocol-level changes; that is a kernel/Native I/O bound.

---

## 13. Expected Benefits & Risks

- **Confirmed wins** are incremental: the engine already outperforms `node:http2` on small responses (1.35x) and trails by only 1.19x on 64 KiB. The largest remaining protocol-side cost is the large-body assembly path.
- **Risk concentration:** buffer-lifetime changes (HOTSPOT-001, zero-copy variants) can corrupt in-flight writes if a buffer is reused before `drain`. Any zero-copy proposal must keep the ownership contract documented in `sendResponse`.
- **Protocol safety:** all optimizations must preserve RFC 9113/7541 validation, HPACK table synchronization, flow-control accounting, and backpressure. No validation should be removed — only duplicated work eliminated.
- **10x expectation:** from the original Nagle-bound 4.8k req/s, the engine already improved ~18x to 87k req/s on small responses. A further 10x from 87k is not achievable within the protocol layer; it is bounded by socket I/O. This audit does not claim otherwise.

---

## 14. Regression Test Requirements

Any optimization must keep the following green:

- `bun run test` — 342 tests / 22 files (full suite).
- `bun run typecheck`, `bun run lint`, `bun run format:check`, `bun run build`.
- `h2spec -h 127.0.0.1 -p <port> http2 hpack generic` — 145/145.
- Specific guard tests:
  - `tests/server/node-response.test.ts` — body copy ownership (`data.fill(0)` regression), frame/connection window split, queue overflow, callback exceptions.
  - `tests/server/streaming.test.ts` — consumption-driven credit, zero-window wait, abort, trailers, sibling isolation.
  - `tests/server/streaming-shutdown.test.ts` — producer-aware graceful shutdown.
  - `tests/connection/header-block.test.ts` — refused/discarded blocks still decoded (HPACK sync).
  - `tests/connection/state.test.ts` — closed-stream error scopes, bounded history.
  - `tests/hpack/*` — RFC 7541 C.3/C.4 vectors, Huffman EOS/padding, dynamic table.
  - `tests/frame/*`, `tests/fuzz/*`, `tests/rfc9113/*` — frame size/error semantics.

---

## 15. Areas That Should Not Be Optimized

- `Http2ConnectionState.sent()` — 0.016 µs/op; negligible.
- Static indexed HPACK decode (`decode(0x88)` = 0.064 µs) and single-field static encode (0.080 µs) — already at the floor.
- `statusPayload` cached bytes — already zero-allocation on the benchmark path; table-size-update flushing is correct.
- The inbound payload copy in `FrameDecoder.push` — required for buffer ownership (socket `Buffer` may be reused); removing it without an ownership flag would create a correctness bug.
- `sendResponse`'s body copy — required by the documented contract and verified by a regression test (`data.fill(0)` after call).
- Backpressure machinery (`writeBlocked`/`drain`, 1 MiB queue cap, 128-frame control FIFO) — must not be weakened for speed.
- `TCP_NODELAY` — keep enabled; removing it reintroduces ~40 ms Nagle+delayed-ACK latency.
- Closed-stream history bound — keep; removing it creates unbounded memory growth.

---

## 16. Final Assessment

The engine is in a good performance state: **1.35x faster than node:http2 on small responses** and **1.19x slower on 64 KiB**, with full protocol conformance (h2spec 145/145) and 342 passing tests. The dominant costs are now native socket I/O and the large-body assembly path, not the state machine or HPACK encode of common headers.

Seven areas were audited; all findings were cross-checked against measured data or labelled as static proofs/hypotheses. The top 10 confirmed hotspots are listed with exact file/line references and code excerpts. The recommended next step is a **focused, separately-approved optimization pass** on HOTSPOT-001 (in-flight write ring for large responses) and HOTSPOT-002 (single HEADERS validation), with the regression suite above as the acceptance gate.

No source code was changed during this audit. No commits or tags were created.
