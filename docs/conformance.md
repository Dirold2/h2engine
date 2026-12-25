# h2engine conformance testing

This project separates protocol-primitive tests from black-box tests against a
running HTTP/2 endpoint. The current source tree includes HTTP field validation,
request dispatch, buffered and streaming response paths, and Node transport
integration. The 2026-12-21 statements retained in older sections of this file
are historical snapshots and must not be read as the current feature inventory.

## Current outbound backpressure status (Stage 23-D / 31)

The Node adapter implements a bounded per-connection TLS write scheduler (WP7):
one FIFO (`readyResponses`) serializes HEADERS encoding and outbound writes via
`pump()`, `WriteSlot` reuse with exact-once teardown accounting, composite TLS
backpressure (`writeBlocked` latch plus `inFlightBytes` via write callbacks),
and an ownership-safe fast path that copies caller bytes directly into an
engine-owned `WriteSlot` (Option A, Stage 23-D). TCP keeps its original fast
coalesced-write path. The numeric budgets (`G = 8 MiB`, `Q_conn = 1 MiB`,
`inFlight = 256 KiB/conn`, `reservedPerProducer = 64 KiB`) are **design
parameters**, not proven memory bounds independent of TLS/socket pending buffers.

Adversarial ordering/HPACK/teardown tests, `write() === false → drain`, caller
`Buffer` ownership regression, late write-callback teardown accounting, and
real-TLS slow-client soak (100 TLS × 1 KiB/s and 40-client RSS plateau) passed
with 0 protocol errors; they did not establish a universal memory upper bound.
Native TLS write-path attribution is documented separately in
[`NATIVE-TLS-PERFORMANCE-FINDINGS.md`](../.perf-audit/investigate/NATIVE-TLS-PERFORMANCE-FINDINGS.md).

## Local tests

Run the project tests with:

```bash
bun run test
bun run test:rfc9113
bun run test:connection-state
bun run test:hpack
bun run test:node-server
bun run typecheck
```

The test groups cover:

- RFC 9113 connection preface, frame headers, size limits, reserved bits, and
  control-frame wire encodings.
- Incremental decoder behavior over fragmented and coalesced TCP input.
- Connection/stream state transitions, odd monotonic stream IDs, idle/closed
  stream behavior, RST_STREAM, local draining, and maximum concurrent streams.
- Inbound/outbound SETTINGS ACK accounting, atomic INITIAL_WINDOW_SIZE deltas,
  and peer/local maximum-frame-size updates.
- CONTINUATION sequencing and header-block interruption errors, including
  refused streams and graceful drain with unfinished outbound field blocks.
- A shared bounded FIFO for automatic PING/SETTINGS ACKs, stream-error resets,
  and graceful GOAWAY; ordering, reuse, overflow abort, and flushing before TCP
  shutdown. Fatal connection errors during outbound field blocks abort without
  interleaving GOAWAY.
- HPACK integer/string coding, Huffman coding, static and dynamic table behavior,
  RFC 7541 Appendix C.3/C.4 request vectors, and malformed block limits.
- Connection and stream flow-control windows, DATA padding accounting,
  SETTINGS_INITIAL_WINDOW_SIZE updates, and WINDOW_UPDATE overflow.
- Real TCP adapter integration for SETTINGS ACK, stream errors, connection
  GOAWAY, and malformed HEADERS priority sections.
- Graceful GOAWAY draining of active streams and forced shutdown after a
  configurable deadline.

HPACK RFC 7541 Appendix C.3 (plain strings) and C.4 (Huffman strings) request
vectors are executed by `tests/hpack/codec.test.ts`, including byte-for-byte
encoder comparisons. The Huffman tables are defined by RFC 7541 Appendix B;
unit tests also cover all 256 byte values, malformed padding, EOS rejection,
integer boundaries, dynamic table eviction, and persistent encoder/decoder state.

## h2spec

[h2spec](https://github.com/summerwind/h2spec) is an independent black-box test
client for HTTP/2 servers. It tests HTTP/2 and HPACK behavior from RFC 7540 and
RFC 7541. RFC 9113 obsoletes RFC 7540, so h2spec is valuable coverage but not a
complete RFC 9113 conformance proof.

Install with Go:

```bash
go install github.com/summerwind/h2spec/cmd/h2spec@latest
```

Inspect the cases:

```bash
h2spec --dryrun
```

Start the Node cleartext listener in one terminal:

```bash
bun run dev:server
```

Run the external suite in another:

```bash
bun run test:conformance:h2spec -- -h 127.0.0.1 -p 8080 http2 hpack generic
```

For a TLS/ALPN listener, h2spec can be invoked with `-t` when testing the TLS
adapter. Use the cleartext command above only for the cleartext listener.

## Current h2spec baseline

The latest local run on 2026-12-24 (Stage 23-D) used h2spec against the
cleartext listener: **145 tests, 145 passed, 0 skipped, 0 failed**, exit code 0.
The earlier 2026-12-21 run against the response-path example listener also
passed 145/145 with h2spec `2.0.0 ((Unknown))`; see
[the results report](./conformance-results.md) for environment, exact commands,
and [complete output](./h2spec-response-path.txt).

The listener now assembles and validates field blocks, dispatches completed
requests, and schedules flow-controlled responses, so the response-dependent
cases run to completion. Earlier stages recorded 77/145, 85/145, 100/145, and
144/145; those are historical snapshots in the results report, not scores for
the current implementation. h2spec targets the RFC 7540/7541 suite and does not
prove complete RFC 9113 conformance; no failed cases were waived as obsolete.

Earlier documents reported 36/145 and 42/145 against TCP bootstrap revisions,
and the imported roadmap reported a pre-integration 77/145. Those are historical
reports without reproducible revision/tool metadata here, not substitutes for
the independently captured run.

## Interoperability and load testing

Compare with an independent
implementation such as [nghttp2](https://github.com/nghttp2/nghttp2):

```bash
nghttp -nv http://127.0.0.1:8080/
h2load -n 100000 -c 100 -m 100 http://127.0.0.1:8080/
```

Use identical payloads, concurrency, TLS settings, and duration. Report errors,
RPS, p50/p95/p99 latency, CPU, RSS, and connection/stream counts together.

## Coverage gates

- [x] Frame envelope encoding/decoding and incremental input.
- [x] Core control-frame wire encodings and malformed lengths/values.
- [x] Node TCP bootstrap and SETTINGS/PING acknowledgements.
- [x] Connection and stream lifecycle state tracking.
- [x] CONTINUATION sequencing and stream-ID validation.
- [x] Basic connection and stream flow-control accounting.
- [x] HPACK RFC 7541 Appendix C.3/C.4 vectors and malformed-block tests.
- [x] HEADERS / CONTINUATION assembly using the connection-scoped HPACK decoder.
- [x] Request/response dispatch and buffered responses.
- [x] Streaming request/response bodies with end-to-end backpressure and trailers.
- [x] Full h2spec pass against the implemented feature set (145/145).
- [x] nghttp2 interoperability: node:http2 client tests plus standalone nghttp 1.71.0 (GET, 256 KiB POST) and h2load 1.71.0 stress (2000 GETs, 500 POSTs), zero failures.
- [x] Basic outbound flow-control and socket-drain backpressure for buffered and
      streaming responses.
- [x] Unified per-connection outbound write scheduler under TLS backpressure
      (WP7; `pump()` FIFO, `WriteSlot` reuse, `G`/`Q_conn`/`inFlight` design
      budgets, composite TLS backpressure, ownership-safe fast path, and
      adversarial ordering/HPACK/teardown coverage).
- [x] Real-TLS slow-client soak (100 TLS × 1 KiB/s and 40-client RSS plateau,
      0 protocol errors; numeric memory bounds remain design parameters).
- [ ] Long-running load and network fault injection.
