
h2engine — Roadmap & Development Guide

    Project: h2engine
    Goal: a lightweight, high-performance, runtime-independent HTTP/2 protocol engine written in TypeScript.
    Current implementation target: HTTP/2 server first; client support and additional runtime adapters follow after the server protocol path is stable.

This document is both the implementation roadmap and the working agreement for development. Keep it updated whenever a phase changes, a feature is completed, or the project scope changes.
1. Project direction

h2engine owns the HTTP/2 protocol implementation. Runtime adapters own only the operating-system/runtime I/O boundary.
Core principles

    No protocol dependency on a runtime. Frame parsing, HPACK, connection state, stream state, flow control, HTTP/2 header processing, and scheduling must not import node:net, node:tls, node:http2, Bun APIs, or Deno APIs.
    No node:http2 in the implementation. It may be used as an independent test client/reference implementation, never as the engine behind h2engine.
    Runtime adapters stay thin. They accept bytes, pass them to the engine, write produced bytes, expose timers/abort/network primitives, and translate runtime events. They must not duplicate protocol rules.
    Connection state is connection-scoped. HPACK encoder/decoder contexts, SETTINGS state, flow-control connection windows, continuation state, and stream registry belong to one connection.
    Stream state is stream-scoped. Cancellation, trailers, body accounting, flow-control windows, and stream errors must not affect sibling streams.
    Bound every peer-controlled resource. Header block/list sizes, request bodies, dynamic tables, active streams, buffered output, and incomplete-frame state need explicit limits.
    Correctness before optimization. No performance claim without repeatable benchmarks against an independent implementation on the same machine and workload.
    Explicit error scope. Connection errors become GOAWAY; stream errors become RST_STREAM. Do not infer the scope only from whether a stream ID happens to be present in an error object.
    No silent protocol shortcuts. Unsupported features must be rejected or documented according to the RFC, not accidentally ignored when the RFC requires processing.
    Keep the public API smaller than the implementation. Expose stable concepts, not internal state-machine details.

Initial non-goals

    HTTP/3 and QUIC are outside this repository's initial scope.
    Cloudflare Workers are not a raw TCP server target: a normal Worker receives an already-terminated HTTP request through fetch(). A future fetch adapter may integrate the engine at the application boundary, but cannot replace Cloudflare's public HTTP/2 listener.
    HTTP/1.1 Upgrade to h2c is not required for the first server release. Cleartext HTTP/2 prior knowledge is sufficient for development and controlled deployments; TLS + ALPN is the production path.
    Server Push is not a priority for the first release. Do not send PUSH_PROMISE unless its protocol conditions and peer settings permit it.

2. Current state

> **Archive-review status (2026-12-24):** The dated 2026-12-21 snapshot below is
> historical and does not describe the full current source tree in this archive.
> The current tree includes the integrated HTTP request/response path, streaming
> request/response APIs, the Node TLS/ALPN and multi-worker adapter work, and the
> Stage 10 compatibility changes described in the development history supplied
> for this project. The archive does not contain the Stage 10–12 audit reports or
> Git history, so exact revision provenance and those historical test results
> cannot be independently verified from this ZIP alone.
>
> **Outbound write-path distinction:** Basic flow-control and socket-drain
> backpressure already exist. The current `src/runtime/node/connection.ts` does
> not contain the proposed unified per-connection write scheduler: there is no
> READY/IN_FLIGHT/FREE queue or common `pump()` serializing all outbound writes.
> When `writeBlocked` is set, the coalesced response fast path declines and the
> existing queued response path is used. Therefore WP7 / the TLS backpressure
> scheduler remains **not implemented and not validated** in this archive. The
> proposed numeric memory limits are design parameters, not proven guarantees.
>
> The 2026-12-21 snapshot below is retained as a historical baseline, not as the
> current feature inventory.

This snapshot was checked against the local h2engine 0.1.0 working tree on 2026-12-21. It is a frame/state foundation, not the separate HTTP integration archive previously described here. No Git metadata is available in that snapshot; the input fingerprint, environment, exact commands, results, and limitations are recorded in docs/conformance-results.md.
Implemented in the current code snapshot

    Incremental HTTP/2 frame decoder and frame encoder.
    SETTINGS, PING, RST_STREAM, WINDOW_UPDATE, GOAWAY, and PRIORITY codecs.
    Connection and stream state tracking, stream-ID validation, error-scope handling, CONTINUATION sequencing, graceful draining, and bounded closed-stream history (maxClosedStreams, 128 by default).
    Connection and stream flow-control accounting, SETTINGS_INITIAL_WINDOW_SIZE updates, WINDOW_UPDATE overflow checks, and DATA padding accounting.
    HPACK encoder/decoder, static table, bounded dynamic table, integer/string coding, Huffman coding, and header-list limits.
    Bounded HEADERS / CONTINUATION assembly and connection-scoped HPACK decoding, including refused/discarded blocks and onHeaders delivery after request field validation.
    Request header/trailer validation: field syntax, pseudo-header ordering and duplicates, CONNECT forms, connection-specific fields, and TE semantics; integrated into the listener.
    Runtime-independent request lifecycle and bigint Content-Length/body accounting, excluding DATA padding, with stream-scoped resets for malformed requests.
    Application request/response dispatch: onRequest for completed validated requests and sendResponse for buffered final responses with flow-control waits, TCP drain backpressure, and a 1 MiB connection-wide queue cap.
    Streaming bodies: onRequestStream delivers request DATA incrementally with WINDOW_UPDATE credit on consumption; sendResponseStream produces responses with end-to-end backpressure, trailers, and AbortSignal cancellation; Http2BodyQueue is the bounded runtime-independent queue.
    Node cleartext prior-knowledge listener implemented with node:net, not node:http2.
    Raw frame callbacks, SETTINGS/PING acknowledgements, error-to-wire mapping, and bounded graceful-shutdown deadline.
    Automated frame, connection, HPACK, RFC-vector, deterministic chunk-boundary, and Node TCP tests.

Not implemented in this working tree

    Host/authority consistency and full request-target grammar.
    Ordinary connection progress deadlines, TLS/ALPN, and additional runtime adapters.

Locally confirmed checks (2026-12-21; existing dependencies, Node v26.15.1 / Bun 1.4.5)

    bun run format:check — passed for src (Oxfmt defaults; no config file).
    bun run typecheck — passed for src.
    bun run lint — 0 warnings and 0 errors for src.
    bun run test — 337 tests passed in 21 files.
    bun run test:rfc9113 — 29 tests passed.
    bun run test:connection-state — 206 tests passed.
    bun run test:hpack — 35 tests passed.
    bun run test:node-server — 55 tests passed.
    bun run build — passed; built root/hpack/node Node ESM imports also passed.

Focused suites overlap with the full suite. Vitest ran under Node; this does not establish Bun/Deno runtime support. Clean install and isolated packed-package consumption remain unverified.

External conformance baseline

    Latest local h2spec 2.0.0 run on 2026-12-21 against the response-path example: 145/145 passed, 0 failed, 0 skipped; exit code 0. Raw output: docs/h2spec-response-path.txt.
    Earlier runs (36/145, 42/145, 77/145, 85/145, 100/145, 144/145) are historical snapshots recorded in docs/conformance-results.md, not scores for the current implementation.
    h2spec targets RFC 7540/7541, not complete RFC 9113 conformance. No failures have been waived as obsolete expectations in this audit.
    Independent nghttp2 interoperability is verified two ways: node:http2 (nghttp2-backed client) tests and standalone nghttp/h2load 1.71.0 runs — GET, a 256 KiB POST, 64 multiplexed streams, cancellation, 2000 GETs and 500 POSTs with 256 KiB bodies, zero failures. Details in docs/nghttp2-interop.txt and docs/conformance-results.md.

3. Standards to implement against

Use the RFCs as the source of truth. When a test or implementation decision conflicts with an old blog post, an old h2spec expectation, or a remembered behavior, check the RFC and record the reason.
Specification	Scope	Use in this project
RFC 9113 — HTTP/2	HTTP/2 framing, connections, streams, settings, errors, HTTP mapping	Primary protocol specification
RFC 7541 — HPACK	Header compression, Huffman, static/dynamic tables	HPACK encoder/decoder specification
RFC 9110 — HTTP Semantics	Methods, status codes, fields, message semantics	HTTP request/response behavior above framing
RFC 9218 — Extensible Prioritization Scheme for HTTP	Priority field and extensible priority signals	Future response scheduling; prefer this over building a large legacy priority dependency tree
RFC 7301 — ALPN	TLS application protocol negotiation	TLS listener/client integration

Important: RFC 9113 deprecates the old HTTP/2 stream-priority signaling model from RFC 7540. Accept and validate legacy PRIORITY frames as required for interoperability, but do not make a complex RFC 7540 dependency tree the foundation of the scheduler. Plan RFC 9218 priority signals as the forward-looking model.
4. Roadmap

Priority labels:

    P0 — blocks correctness, interoperability, or safe use of the current server.
    P1 — required for a useful production-capable HTTP/2 server.
    P2 — important expansion after the server path is stable.
    P3 — optional ecosystem or advanced capability.

Phase 0 — Re-establish a reproducible baseline [P0]

A local baseline is recorded for the current frame/state foundation. Phase 0 is not full conformance sign-off: response-dependent failure dispositions remain provisional until HTTP integration permits those assertions to run.

    Completed: inspect available source without replacing it with another archive; no Git metadata was present.
    Completed: formatting, type checking, lint, all 139 baseline Vitest tests (309 after HTTP integration), focused Node tests, and build.
    Completed: run h2spec 2.0.0 against the current example; save exact commands and output in docs/conformance-results.md.
    Completed: align current-state documentation with inspected code and distinguish historical results.
    Completed: rerun response-dependent cases after HTTP integration; latest h2spec run passes 145/145 with no waived failures.

Exit criteria: the repository has a repeatable, recorded local baseline. Every known failure has a confirmed disposition as an implementation defect, an unsupported feature, or an obsolete/unsuitable expectation with an RFC explanation; setup-blocked cases remain explicitly provisional.
Phase 1 — Close HTTP/2 protocol correctness gaps [P0]

Use the fresh h2spec output and RFC 9113 sections to select individual fixes. Do not chase failures only by their test names; identify their shared protocol cause.

    Completed: preserve CONTINUATION sequencing on refused streams, validate HEADERS framing before refusal, and finish outbound field blocks before graceful TCP shutdown.
    Completed: defer automatic PING/SETTINGS ACKs with a 128-frame FIFO bound, flush before graceful shutdown, and abort on overflow; focused TCP regressions pass.
    Completed: share the 128-frame FIFO across automatic ACKs, stream-error RST_STREAM and graceful GOAWAY. Close starts draining immediately; all queued control output waits for END_HEADERS. Fatal connection errors during an outbound field block abort TCP instead of interleaving GOAWAY. Direct application send() remains strict, not queued.
    Completed: validate closed-stream behavior; HEADERS after END_STREAM is a connection error of STREAM_CLOSED (RFC 9113 §5.1), while frames after RST_STREAM remain stream errors. Focused regressions pass.
    Completed: bound closed-stream history with a 128-record default and oldest-first eviction; stream-ID monotonicity is preserved. Focused regressions pass.
    Review all remaining frame-format and frame-size failures.
    Verify first-frame and SETTINGS synchronization rules, including multiple SETTINGS parameters and ACK accounting.
    Verify connection errors send the correct GOAWAY code when the outbound sequence permits it, or abort without interleaving a pending field block, then terminate correctly.
    Verify stream errors send the correct RST_STREAM without corrupting sibling streams.
    Complete idle, open, half-closed, and closed stream behavior, including frames received after a stream has closed.
    Verify stream ID monotonicity, concurrency limits, and bounded closed-stream history.
    Complete CONTINUATION sequencing and malformed/incomplete header-block handling.
    Verify flow-control window changes, overflow, padding, connection-level credit restoration, and SETTINGS_INITIAL_WINDOW_SIZE deltas.
    Verify unknown extension frames are ignored only where allowed; never ignore an extension frame that interrupts an unfinished header block.
    Check server handling of client PUSH_PROMISE and disabled server push.
    Add RFC 9113-specific tests for requirements not covered by h2spec.

Exit criteria: every implemented mandatory behavior has a focused regression test; all applicable h2spec cases pass or have a documented RFC-based disposition; no connection/stream error-scope regressions remain.
Phase 2 — Finish header-block and HTTP semantics [P0]

The working tree now assembles bounded field blocks, decodes them with one HPACK context per connection, validates completed request sections, dispatches completed requests, and schedules buffered responses. `onHeaders` stays a low-level decoded-block callback; `onRequest` is the application-level API.

    Completed: HEADERS with END_HEADERS, PADDED, PRIORITY, and valid combinations; split blocks and fragmented/coalesced TCP input.
    Completed: decompression of refused/discarded blocks, cross-stream dynamic-table synchronization, malformed HPACK mapped to connection COMPRESSION_ERROR.
    Completed: compressed byte and 1024-fragment limits, initial decoded-list limit, local table-size SETTINGS/ACK integration, and regressions for stream-scoped self-dependent priority errors.
    Remaining: dedicated field-count limit, live decoded-list limit changes, and more independent interoperability coverage.

    Test HEADERS with END_HEADERS, PADDED, PRIORITY, and all valid combinations.
    Test one and many CONTINUATION frames, arbitrary TCP fragmentation, and multiple frames coalesced in one read.
    Ensure every header block is decompressed even when the stream will subsequently be rejected or discarded, as required by HTTP/2 compression state rules.
    Verify HPACK dynamic table state remains synchronized across all streams on the same connection.
    Verify an HPACK decoding error becomes connection-level COMPRESSION_ERROR.
    Completed: standalone lowercase/token field-name and value validation, request pseudo-header ordering, allowed pseudo-headers, duplicates, forbidden connection-specific fields, and TE semantics.
    Completed: standalone trailer validation requiring END_STREAM and forbidding pseudo-headers; basic request-target and CONNECT forms.
    Completed: integrate validators into a stream-scoped request lifecycle without changing the low-level onHeaders callback contract.
    Remaining: validate :authority / Host consistency and full request-target grammar.
    Completed: validate Content-Length against the sum of DATA payload bytes, excluding padding.
    Completed: validate body-forbidden responses and HEAD / 1xx / 204 / 304 semantics in the response API.
    Remaining: configurable limits to header block size, decoded header-list size, field count, and buffered request body.
    Keep error mapping deterministic: malformed HPACK → GOAWAY/COMPRESSION_ERROR; malformed HTTP fields → stream error where specified.

Exit criteria: valid requests and responses interoperate with at least two independent HTTP/2 clients; malformed compression and header cases produce the correct protocol error scope.
Phase 3 — Streaming request/response API [P1]

A buffered API and a streaming API now exist. onRequestStream delivers request
DATA incrementally and sendResponseStream produces responses incrementally with
flow-control/TCP backpressure, trailers, and AbortSignal cancellation.

    Completed: runtime-independent bounded body queue (Http2BodyQueue) and AsyncIterable<Uint8Array> streaming bodies.
    Completed: deliver DATA chunks incrementally to the application and produce response chunks incrementally.
    Completed: tie cancellation to RST_STREAM, socket disconnect, and application AbortSignal.
    Completed: preserve independent flow-control windows and apply end-to-end backpressure across peer window, engine queue, socket writable state, and producer.
    Completed: bound queued bytes per stream and per connection.
    Completed: response trailers with streaming bodies; inbound request trailers finish the body stream.
    Completed: tests where one stream waits for credit while sibling streams continue normally.
    Completed: graceful shutdown waits for active streaming producers with a bounded deadline.

Exit criteria: large bodies can be transferred without buffering the whole message; cancellation and backpressure remain isolated to the affected stream.
Phase 4 — Production Node transport: TLS and ALPN [P1]

**Implementation present in the current archive.** `src/runtime/node/server.ts`
accepts TLS options, creates the Node TLS listener, and enforces ALPN `h2`. The
source tree also contains `tests/server/node-tls.test.ts` covering TLS 1.2/1.3,
ALPN selection/rejection, and an untrusted certificate, plus a TLS multi-worker
case in `tests/server/node-cluster.test.ts`. The test files are present, but this
ZIP-only review did not execute them; record current pass results against the
active revision before treating the phase as verified.

Remaining verification: run the TLS tests and full suite on the active revision;
run h2spec over TLS (`-t`) and independent TLS HTTP/2 interoperability; verify
shutdown and peer-disconnect behavior under load. Keep the protocol engine
runtime-independent and keep cleartext prior-knowledge mode for local tests and
trusted deployments. h2c HTTP/1.1 Upgrade remains a separate optional feature.

Exit criteria: HTTPS connections negotiate h2 via ALPN and pass the same
request/response and error tests as cleartext prior-knowledge mode, with results
recorded against the exact revision and tool versions.
Phase 5 — Client engine and connection pooling [P2]

Do this only after the server-side connection lifecycle and HPACK behavior are stable.

    Add a client role to the protocol state machine without mixing client-only assumptions into the server path.
    Implement client preface, SETTINGS, stream creation, response header/body parsing, trailers, and flow control.
    Add connection pooling by origin/security configuration.
    Add max concurrent stream scheduling and wait queues.
    Add connect, idle, request, and stream timeouts.
    Add AbortSignal cancellation and deterministic resource cleanup.
    Reconnect after a broken session, but do not automatically retry non-idempotent requests after an ambiguous failure.
    If retry support is added, make it opt-in and explicit about idempotency/replay guarantees.

Exit criteria: client interoperability with nghttp2 and at least one independent server, with multiplexing, cancellation, pool cleanup, and error recovery covered.
Phase 6 — Additional runtime adapters [P2]

The protocol core must remain unchanged when adding adapters.

    Define the minimal runtime adapter contract around accepted sockets/byte streams, writes, close, timers, and abort.
    Add Bun TCP adapter using Bun's public networking APIs or verified Node compatibility where appropriate.
    Add Deno TCP adapter using Deno's public networking APIs.
    Reuse the same protocol and conformance tests for every adapter.
    Add a platform support matrix for cleartext, TLS/ALPN, server, and client capabilities.
    Treat Worker/fetch integration as an application adapter, not as a raw TCP listener.
    Do not add runtime-specific branches inside frame codecs, HPACK, or connection state.

Exit criteria: each runtime adapter passes the same byte-level and protocol-level suites; platform-specific limitations are documented rather than hidden.
Phase 7 — Modern response prioritization [P2]

    Keep legacy PRIORITY frame parsing/validation for interoperability.
    Add RFC 9218 Priority field parsing.
    Evaluate support for the HTTP/2 PRIORITY_UPDATE frame.
    Implement a simple fair scheduler that respects urgency and incremental hints without starving low-priority streams.
    Add scheduler tests under mixed payload sizes, concurrency, and backpressure.
    Expose scheduling policy as configuration only if there is a concrete use case.

Exit criteria: priority hints affect response scheduling predictably and do not compromise fairness or stream isolation.
Phase 8 — Security, resilience, and resource lifecycle [P1]

    Add property-based tests for frame parsing, HPACK integer/string decoding, Huffman padding, and state-machine event sequences.
    Add fuzz targets for arbitrary byte chunks, malformed frames, malformed HPACK, and invalid header blocks.
    Add strict limits for header table size, header block size, decoded field list, request body, active streams, per-connection queued output, and global connections.
    Add idle, header-block, body-progress, and write-stall timeouts.
    Verify slow clients cannot retain unbounded buffers or streams.
    Verify socket close/error paths release all connection and stream state.
    Bound closed-stream bookkeeping; do not retain an unbounded Map entry for every stream ever seen.
    Test simultaneous GOAWAY, peer disconnect, stream reset, and local shutdown.
    Add network fault tests with tc netem or Toxiproxy: delay, jitter, reset, abrupt close, and constrained bandwidth.
    Add soak tests that watch RSS, active connections, active streams, queued bytes, and resource counts.

Exit criteria: resource usage stays bounded under malformed input, slow peers, repeated resets, and long-running traffic; no leaks remain after disconnect or shutdown.
Phase 9 — Benchmarks and performance work [P1 after correctness]

Do not optimize based on intuition or compare unlike workloads.

    Create a reproducible benchmark workspace separate from conformance tests.
    Use h2load and an independent client for HTTP/2 throughput and latency.
    Compare against Node's built-in HTTP/2 server and/or nghttp2 as reference implementations; these are baselines, not dependencies of h2engine.
    Fix hardware, OS, runtime version, TLS configuration, payload, warmup, duration, and concurrency across comparisons.
    Test payload sizes such as 0 B, 64 B, 1 KiB, 16 KiB, 64 KiB, and 1 MiB.
    Test multiple concurrent connections and multiple concurrent streams per connection.
    Record requests/s, bytes/s, p50/p95/p99 latency, CPU, RSS, errors, active streams, and connection count.
    Run multiple samples and report median plus spread; keep raw result files with environment metadata.
    Profile before optimizing; prioritize allocation count, buffer copies, parser hot paths, HPACK lookup, and scheduling only when profiles identify them.
    Re-run the full correctness suite after every performance change.

Exit criteria: published performance claims are reproducible, include test conditions and error rates, and do not trade away protocol correctness or bounded memory.
Phase 10 — Release hardening and 1.0.0 [P1]

    Finalize public API and package subpath exports.
    Publish a runtime compatibility matrix and supported Node versions.
    Document cleartext and TLS server setup, limits, lifecycle, errors, and streaming semantics.
    Add examples for simple request handling and streaming.
    Add a security reporting policy and supported-version policy.
    Run all unit, integration, conformance, interoperability, type, lint, format, build, and package checks in CI.
    Verify npm pack --dry-run contains only intended distribution files.
    Review ESM exports and generated .d.ts files.
    Update CHANGELOG.md and tag a release only after CI passes and release actions are explicitly authorized.

Exit criteria: stable API, documented support matrix, reproducible CI, no known critical protocol/security issues, and successful package installation/use from a clean project.
5. What to use

Use a small, consistent toolchain. Do not add a dependency just because a task can be done with it.
Purpose	Tool	How to use it
Package manager / scripts	Bun	Install dependencies, run scripts, keep bun.lock committed
Language	TypeScript	Strict mode, unknown at untrusted boundaries, no any, noUncheckedIndexedAccess
Unit/integration tests	Vitest	Default test runner; deterministic tests in tests/**
Coverage	Vitest + V8	Track critical protocol paths; set thresholds after a trustworthy baseline exists
Lint	Oxlint	Run on every source change and in CI
Formatting	Oxfmt	Run format first, then format:check
Node I/O	node:net and node:tls	TCP and TLS/ALPN only; not node:http2
External conformance	h2spec	Black-box checks against a running server; useful legacy RFC 7540/7541 coverage
Independent HTTP/2 implementation	nghttp2 (nghttp, h2load)	Interoperability/debugging and load testing
Reference client	Node node:http2	Test-only client/reference; never production engine implementation
HPACK differential checks	Python hpack or nghttp2 HPACK API	Compare encoded/decoded results independently
Property-based tests	fast-check (add as a dev dependency when useful)	Generate byte sequences, chunk boundaries, headers, and state transitions
Network fault injection	tc netem / Toxiproxy	Test delay, jitter, resets, disconnects, and bandwidth constraints
CI	GitHub Actions	Run quality gates on clean installs and supported runtime versions
Package validation	npm pack --dry-run	Check what will actually be published
Install external tools

h2spec (Go):
go install github.com/summerwind/h2spec/cmd/h2spec@latest
h2spec --dryrun

nghttp2 tools on Arch Linux can be installed from the distribution package repository where available. Verify the tools exist:
nghttp --version
h2load --version

Do not run load tests against public services. Run them only against a local or explicitly authorized test server.
6. Daily development workflow

Agent execution contract: follow [docs/agent-workflow.md](./docs/agent-workflow.md).
It defines stop conditions, subagent ownership, evidence requirements, and the
no-loop policy for implementation tasks.

Before changing code

    Inspect git status when Git metadata exists; preserve existing work and create a branch only when authorized.
    Read the relevant module and the matching RFC section.
    Identify the protocol layer: frame, connection, stream, HPACK, HTTP semantics, or runtime adapter.
    Write down the expected behavior and the error scope before coding.
    Add or update a failing test that demonstrates the requirement.

While implementing

    Keep the patch focused on one protocol behavior or one cohesive feature.
    Put protocol logic in runtime-independent modules.
    Keep Node socket/TLS handling in src/runtime/node/ only.
    Prefer small pure functions for frame/header validation and state transitions.
    Do not mutate connection or stream state until all validations for an incoming frame/settings update have passed; apply multi-field SETTINGS updates atomically.
    Ensure every asynchronous write path has backpressure and cancellation behavior.
    Add limits before exposing a new peer-controlled buffer or queue.
    Add regression tests for every bug fixed.

Before committing

Run the formatter before the format check:
bun run format
bun run format:check
bun run typecheck
bun run lint
bun run test
bun run test:rfc9113
bun run test:connection-state
bun run test:hpack
bun run test:node-server
bun run build

If only a focused subsystem changed, run its focused test during iteration, but run the complete suite before merging.

For wire-level or state-machine changes, also run the external suite against the local server:
# Terminal 1
bun run dev:server

# Terminal 2
bun run test:conformance:h2spec -- \
  -h 127.0.0.1 -p 8080 http2 hpack generic

Then use independent interoperability checks:
nghttp -nv http://127.0.0.1:8080/
h2load -n 10000 -c 10 -m 10 http://127.0.0.1:8080/

Use h2load only for local/authorized benchmark targets. A passing h2spec run does not replace independent client interoperability or RFC 9113-specific tests.
Issue and pull request workflow

Create one issue/PR per cohesive protocol task. Include:

    RFC: exact RFC and section(s).
    Layer: frame / connection / stream / HPACK / HTTP / runtime adapter.
    Requirement: MUST / MUST NOT / SHOULD / MAY behavior, where relevant.
    Reproduction: exact test, raw frame sequence, or client command.
    Expected vs actual: include expected error code and scope.
    Tests added: unit, integration, interoperability, conformance.
    Resource impact: new buffers, queues, maps, timers, or retained stream records.
    Compatibility: whether public API or runtime support changes.

Suggested branch names:
feat/http-streaming
fix/connection-error-scope
fix/hpack-table-limit
test/rfc9113-continuation
docs/conformance-matrix

Suggested commit prefixes:
feat(connection): add stream cancellation
fix(hpack): reject invalid table size updates
test(http): cover pseudo-header ordering
docs(roadmap): update streaming phase
Definition of Done

A task is complete only when:

    The behavior is mapped to the relevant RFC section or documented as a deliberate extension.
    A regression test covers the behavior and relevant negative cases.
    The implementation remains in the correct architectural layer.
    Connection-level and stream-level failures are classified correctly.
    Peer-controlled memory and work remain bounded.
    Typecheck, lint, formatting, and relevant tests pass.
    Wire-level changes pass relevant interoperability/conformance checks.
    Documentation and this roadmap are updated.
    Any performance claim includes reproducible benchmark evidence.

7. Repository organization

Keep the implementation grouped by protocol responsibility, not by runtime. Add folders only when they represent a real subsystem.
src/
  frame/           # Frame types, envelope codec, control-frame codecs
  connection/      # Connection and stream state, settings, flow control
  hpack/           # HPACK encoder/decoder, tables, integer/string/Huffman
  http/            # Header assembly, field validation, HTTP request/response mapping
  runtime/
    node/          # node:net and node:tls adapter only
    bun/           # Future Bun adapter
    deno/          # Future Deno adapter
  index.ts         # Public exports

tests/
  frame/
  rfc9113/
  connection/
  hpack/
  http/
  server/
  fuzz/
  fixtures/
  helpers/

examples/
docs/
  conformance.md
  conformance-results.md
  rfc-coverage.md
  decisions/        # Short ADRs for non-obvious architecture decisions
bench/

The tree is a target organization. Do not move files only to match the diagram if doing so creates noisy churn; move them when a subsystem is ready to be separated.
8. Required test layers

    Unit tests: deterministic tests for every codec, validator, state transition, and error mapping.
    RFC vectors: official examples and boundary conditions, especially HPACK Appendix B/C and HTTP/2 frame/connection rules.
    Property-based tests: random chunk boundaries, random valid/invalid frame headers, integer boundaries, header collections, and event sequences.
    Raw TCP integration: exact wire bytes, fragmented reads, coalesced frames, malformed frames, and connection close behavior.
    Independent interoperability: Node's built-in HTTP/2 client for convenient tests; nghttp2 as a separate implementation; grpcurl/grpc-js for gRPC-over-HTTP/2 integration where relevant.
    Conformance: h2spec plus project-owned RFC 9113 tests for uncovered/current requirements.
    Resilience: disconnects, slow peers, timeout, cancellation, flow-control stalls, and repeated connection churn.
    Performance: isolated benchmark suite with fixed workload and environment metadata.

Never use a single test layer as proof of overall correctness. Unit tests prove local logic, interop proves selected wire compatibility, conformance checks RFC behaviors, and soak/fault tests expose lifecycle defects.
9. Performance and memory rules

    Do not use a benchmark as a conformance test or a conformance test as a benchmark.
    Avoid concatenating buffers repeatedly in hot paths; prefer bounded incremental parsing and explicit ownership/lifetime rules.
    Avoid copying payload bytes unless ownership or mutation safety requires it.
    Keep per-connection HPACK tables and flow-control state isolated.
    Do not retain all closed streams forever; use protocol-correct stream history with bounded bookkeeping.
    Bound outbound queues and pause producers when the peer window or socket is blocked.
    Measure allocations and RSS alongside RPS and latency.
    Do not enable a complex scheduler until representative multiplexing tests show a benefit.
    Keep optional diagnostics off the hot path when disabled.

10. Release checklist

Before publishing a version:

    Full clean install from lockfile.
    bun run format:check.
    bun run typecheck.
    bun run lint.
    bun run test and coverage review.
    bun run build.
    Node cleartext and TLS/ALPN smoke tests, when TLS is implemented.
    h2spec result recorded with version and command.
    nghttp2 interoperability result recorded.
    No known unbounded buffer/queue/stream retention.
    Public exports and declaration files inspected.
    npm pack --dry-run reviewed.
    README, CHANGELOG, support matrix, and ROADMAP updated.
    CI green before creating the release tag.

11. Roadmap maintenance

Update this file as part of the same PR that changes project status.

    Mark [x] only after the feature exists and its acceptance checks pass.
    Keep “implemented” separate from “verified”; a source implementation without local test evidence is not complete.
    Record test counts with the exact revision and tool version.
    Do not overwrite historical conformance results; append a new dated result.
    When scope changes, update the goal, non-goals, phase ordering, and release criteria together.
    Keep the next 1–3 concrete tasks visible at the top of the active development issue/PR, not as a second competing roadmap.

Immediate next actions (2026-12-24, after WP7 and Stage 13):

    Completed: WP7 implemented a TLS-only bounded per-connection FIFO write
    scheduler with composite real-TLS backpressure (`writeBlocked` latch plus
    `inFlightBytes` via write callbacks), admission before HPACK encoding, and
    `release()` → `pump()`. Block 0 real-TLS slow-client soak (100 TLS × 1 KiB/s)
    went from 1600 `RangeError` on baseline to zero errors and bounded RSS.
    Controlled A/B: TLS 64 KiB +16.8%, TCP 64 KiB −0.7% (noise).
    Completed: Stage 13 final 36-cell benchmark against a real 4-worker
    `node:http2` cluster harness (`.perf-audit/investigate/stage13/FINAL-BENCHMARK.md`)
    — 36/36 cells, zero errors. h2engine leads `node:http2` on 21 B and 1 KiB for
    both 1 and 4 workers; low-level is at parity on 64 KiB; compat trails on
    TCP 64 KiB (0.89× / 0.92×) with higher p99.

    Next: investigate the remaining compat p99/throughput gap on TCP 64 KiB
    without weakening WP7 backpressure guarantees. Keep proposed numeric memory
    limits (G=8 MiB, Q_conn=1 MiB, inFlight=256 KiB/conn) as design parameters
    until broader slow-client/fault soak coverage confirms them. Do not resurrect
    the failed WP7-A single-parked-batch approach. No commit/tag was created.

Historical immediate next actions from the 2026-12-21 snapshot (not current):

    Reproduce continuation edge cases around refused streams and graceful drain; add focused regressions (see docs/conformance-results.md).
    Implement bounded header-block assembly and connection-scoped HPACK integration, then HTTP semantics/dispatch; rerun the setup-blocked h2spec cases.
    Bound closed-stream history and outgoing buffering; preserve the protocol/runtime boundary when adding backpressure and future adapters.
