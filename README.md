# h2engine

A lightweight, runtime-independent HTTP/2 protocol engine.

`h2engine` is an independent project. It does not depend on Hyperttp, Node's
`node:http2`, Bun, Deno, or a particular networking runtime.

## Project principles

- Implement the HTTP/2 protocol in TypeScript, independently of socket APIs.
- Keep byte-level protocol logic separate from runtime I/O adapters.
- Preserve unknown extension frame types where the protocol allows it.
- Make connection/stream transitions and flow-control accounting explicit.
- Validate behavior against RFC vectors and independent HTTP/2 clients.

## Current implementation

### Protocol-independent layer

- Incremental HTTP/2 frame decoder and frame encoder.
- SETTINGS, PING, RST_STREAM, WINDOW_UPDATE, GOAWAY, and PRIORITY codecs.
- `Http2ConnectionState` with first-frame validation, client stream-ID ordering,
  explicit connection lifecycle (`open` / `draining` / `closed`), stream
  lifecycle tracking, connection/stream error scope, and inbound/outbound
  CONTINUATION sequencing.
- Basic send/receive flow-control accounting, including SETTINGS_INITIAL_WINDOW_SIZE
  deltas, atomic SETTINGS updates, SETTINGS ACK accounting in both directions,
  WINDOW_UPDATE overflow checks, DATA padding accounting, and concurrent stream
  limits.
- Stateful HPACK encoder/decoder: complete 61-entry static table, bounded dynamic
  table with eviction, prefixed integer/string coding, RFC 7541 Huffman coding,
  never-indexed fields, table-size updates, and decoded header-list limits.
- Bounded HEADERS / CONTINUATION assembly with one HPACK decoder per connection,
  including decompression of refused/discarded blocks to preserve dynamic-table state.
- Request header/trailer validators for field syntax, request pseudo-headers,
  CONNECT forms, connection-specific fields, and TE semantics, integrated into
  the Node listener with stream-scoped `PROTOCOL_ERROR` handling.
- Runtime-independent request lifecycle tracking with exact `Content-Length`
  accounting across DATA and trailers, excluding DATA padding.
- Unknown extension frames are ignored by the protocol state layer unless a
  header block is awaiting CONTINUATION; valid frames remain observable to the
  runtime adapter's `onFrame` callback.

### Node runtime adapter

The `h2engine/node` subpath exposes a TCP/TLS listener built on `node:net` and
`node:tls` (not `node:http2`), plus `node:cluster` worker support (`workers > 1`,
`SCHED_NONE`). Prior-knowledge cleartext and TLS/ALPN (`h2` advertised first)
are supported. It validates the client preface, handles SETTINGS and PING
acknowledgements, tracks streams, applies flow-control windows, and maps
connection errors to GOAWAY and stream errors to RST_STREAM. Graceful shutdown
sends GOAWAY, allows active streams to finish, and force-closes remaining sockets
after `shutdownTimeoutMs` (30 seconds by default; `0` disables the deadline).

A bounded per-connection TLS write scheduler (WP7) serializes HEADERS encoding,
coalesced DATA writes, control frames, and queued responses through one FIFO
with `writeBlocked` + `inFlightBytes` backpressure, `WriteSlot` reuse, and
exact-once teardown accounting. Its numeric budgets (`G = 8 MiB`,
`Q_conn = 1 MiB`, `inFlight = 256 KiB/conn`, `reservedPerProducer = 64 KiB`)
are **design parameters**, not proven memory bounds independent of kernel/TLS
pending buffers; slow-client TLS soak found 0 protocol errors and bounded RSS,
but did not establish a universal upper bound.

Automatic ACKs, stream-error RST_STREAM, and graceful GOAWAY share a bounded
128-frame FIFO while an outbound field block is open. GOAWAY waits for
`END_HEADERS`; a fatal connection error during that block aborts TCP instead of
interleaving GOAWAY. Direct application `send()` remains strict and synchronous.

The listener assembles and decompresses inbound field blocks. `onHeaders(block,
connection)` receives `{ streamId, endStream, headers }` for completed accepted
blocks, before `onFrame` for the final frame. Callback errors are reported through
`onError` without becoming protocol failures. Initial fields and trailers are
validated before delivery; malformed sections are reset and not delivered.
`onHeaders` is a low-level decoded-block callback; the application-level API is
`onRequest` below.

The listener dispatches a completed request through `onRequest(request,
connection)`. It fires once per request, after the opening HEADERS carries
`END_STREAM`, after a terminal DATA frame, or after terminal trailers. `request`
is a `NodeHttp2Request`: the validated request fields plus `streamId`. Request
body bytes are not buffered.

For incremental bodies, use `onRequestStream(request, body, connection)`. It
fires after the opening headers (including split field blocks), with an
`AsyncIterable<Uint8Array>` of unpadded DATA chunks. WINDOW_UPDATE credit is
emitted as the application consumes each chunk, so an unread body applies real
backpressure to the peer. Without a streaming listener, body bytes are
acknowledged immediately and not retained. `onRequest` still fires at request
completion in either mode.

`connection.sendResponse(streamId, status, body)` sends a final response. It
emits one HEADERS frame carrying `:status`, copies `body` into an engine-owned
buffer before returning (never retaining the caller's body), and splits it into
DATA frames bounded by the peer's `SETTINGS_MAX_FRAME_SIZE`, the connection send
window, and the stream send window. When either window has no credit, bytes are
queued and resume on the next peer SETTINGS/WINDOW_UPDATE or socket `drain`;
queues are drained round-robin across streams. Queued/ready bytes are capped by
`Q_conn = 1 MiB` and the `G = 8 MiB` per-connection response budget (design
parameters); overflow throws `RangeError`. Statuses 204 and 304 require an empty
body, and callers must omit the body for HEAD responses. Callback exceptions are
reported through `onError`, never converted into protocol failures.

`connection.sendResponseStream(streamId, status, body, options?)` is the
incremental form. It sends response HEADERS first, then pulls chunks from an
`AsyncIterable<Uint8Array>` only when both send windows and the socket allow a
write, splitting each chunk to the frame/window limits. It ends with an empty
DATA frame or, when `options.trailers` is set, a final HEADERS frame. Passing
`options.signal` aborts the producer with RST_STREAM(CANCEL). The promise
resolves once END_STREAM is written and rejects on reset or abort.

The listener checks `Content-Length` against unpadded DATA bytes, rejects overruns
immediately, and checks equality at END_STREAM (including terminal HEADERS).
Exactly one decimal value is accepted; duplicate fields and comma lists are
rejected even when identical, and `Content-Length` is forbidden in trailers.
Counters use `bigint` to preserve precision. No body bytes are buffered by this
validation layer. A later body error cannot retract earlier callback deliveries.

`maxHeaderBlockSize` limits compressed bytes per block (64 KiB by default).
An internal 1024-fragment limit also bounds empty CONTINUATION floods. Exceeding
either terminates the connection with `ENHANCE_YOUR_CALM`, rather than discarding
compression state and continuing. Decoded list size uses the initial local
`SETTINGS_MAX_HEADER_LIST_SIZE`, or 64 KiB if absent; the current HPACK decoder
reports list-limit failures as connection-level `COMPRESSION_ERROR`. Live updates
to that list-size setting do not change this connection's initial resource cap.
Table-size allowances track local SETTINGS/ACKs, allowing changes before ACK
while enforcing acknowledged reductions.

Closed-stream records are bounded by `maxClosedStreams` (128 by default, `0`
disables retention). Older closed streams are evicted first; because stream IDs
are never reused and monotonicity is still enforced, a late frame on an evicted
stream is treated as an idle-stream protocol error.

## Not implemented yet

- Host/authority consistency and full request-target grammar.
- Native Bun/Deno runtime adapters (Bun and Deno can run the Node adapter via
  their Node compatibility layers; see Stage 31 of the functional audit).
- Client-side connection pool and reconnect policy.
- Server push, informational 1xx responses, and extended CONNECT.

The Node listener dispatches validated requests and schedules flow-controlled,
buffered or streaming responses, but it is not yet a general-purpose HTTP/2 web
server: it has no Host/authority consistency checks. HPACK is available both as
a standalone connection-scoped codec and integrated into inbound field-block
processing.

## Development

```bash
bun install --frozen-lockfile
bun run test
bun run test:rfc9113
bun run test:connection-state
bun run test:hpack
bun run test:node-server
bun run typecheck
bun run lint
bun run format:check
bun run build
```

Start the current Node cleartext listener:

```bash
bun run dev:server
```

It binds to `127.0.0.1:8080` by default. Configure it with `HOST` and `PORT`.

External conformance and interoperability procedures are documented in
[`docs/conformance.md`](./docs/conformance.md). `h2spec` exercises HTTP/2 and
HPACK server behavior, but its RFC 7540/7541 suite is not complete proof of RFC
9113 conformance.

The [2026-12-21 local report](./docs/conformance-results.md) records the baseline
and subsequent validation stages. The current tree passes **456 tests in 34 files**
(`bun run test`), and the latest separate h2spec run passes all **145 cases** with
0 failures (2026-12-24, Stage 23-D). An independent
client based on `node:http2` (which uses nghttp2 internally) interoperates with
the cleartext listener: GET, a 256 KiB POST, streamed responses with trailers,
64 multiplexed streams, and client stream cancellation all pass. Standalone
`nghttp`/`h2load` 1.71.0 also ran cleanly: 2000 GETs and 500 POSTs with 256 KiB
bodies, zero failures. A reproducible throughput/latency comparison against
`node:http2` lives in [`benchmarks/`](./benchmarks/) and its results in
[`docs/benchmark-h2engine-vs-node-http2.txt`](./docs/benchmark-h2engine-vs-node-http2.txt).
Those 2026-12-21 numbers (~1.35x faster on small responses, ~1.19x slower on 64 KiB)
are a **historical snapshot** of that optimization pass, not the current baseline;
see `.perf-audit/investigate/stage19/STAGE19-RESULT.md` and
`.perf-audit/investigate/NATIVE-TLS-PERFORMANCE-FINDINGS.md` for the current
36-cell matrix and native TLS write-path findings. This is not a complete RFC 9113
conformance claim: h2spec targets the RFC 7540/7541 suite.
The report includes exact commands and raw output.

### Current safety limits

The Node adapter enables `TCP_NODELAY`; without it, Nagle plus the peer's
delayed ACK added ~40ms to responses split across HEADERS and DATA writes.
Responses within the flow-control windows are written with a single coalesced
socket write.
Buffered responses are capped by the connection-wide `Q_conn = 1 MiB` queue,
`G = 8 MiB` response budget, and `inFlight = 256 KiB` TLS write cap (all design
parameters, not proven universal bounds), and by both HTTP/2 flow-control
windows; TCP `write()` backpressure is honored via `drain` and TLS via the
write scheduler. Streaming request bodies are bounded per stream (64 KiB by
default) and credit is restored only as the application reads. Closed-stream
records are bounded by `maxClosedStreams`. Do not expose this foundation as a
production HTTP/2 endpoint without the remaining lifecycle cases addressed. See
the baseline report for resource limits that still need regression tests.

## HPACK API

Keep one encoder and decoder per HTTP/2 connection because their dynamic tables
are stateful and must remain synchronized across header blocks:

```ts
import { HpackDecoder, HpackEncoder } from "h2engine/hpack";

const encoder = new HpackEncoder();
const decoder = new HpackDecoder({ maxHeaderListSize: 64 * 1024 });

const block = encoder.encode([
  { name: ":method", value: "GET" },
  { name: ":path", value: "/" },
  { name: "authorization", value: "Bearer token", sensitive: true },
]);

const headers = decoder.decode(block);
```

`HpackEncoder.setMaxTableSize()` applies the peer's
`SETTINGS_HEADER_TABLE_SIZE`; `HpackDecoder.setAllowedMaxTableSize()` applies the
local advertised limit. Decoding failures are surfaced as connection-level
`Http2ProtocolError` values with `COMPRESSION_ERROR`. Header names and values are
exposed as UTF-8 strings.

## Node request/response API

The `h2engine/node` subpath exposes `NodeHttp2Server` and `NodeHttp2Request`.
`onRequest` runs only for a fully received, validated request, and `sendResponse`
writes a buffered final response that respects both flow-control windows:

```ts
import { NodeHttp2Server } from "h2engine/node";

const server = new NodeHttp2Server({
  port: 8080,
  onRequest(request, connection) {
    const body = new TextEncoder().encode("Hello from h2engine!\n");
    // HEAD requests must send an empty body; 204/304 forbid bodies.
    connection.sendResponse(
      request.streamId,
      200,
      request.method === "HEAD" ? new Uint8Array() : body,
    );
  },
});

await server.listen();
```

`request` contains the validated fields (`method`, `scheme`, `path`, `authority`,
`headers`) plus `streamId`. Response bytes are copied by `sendResponse`; DATA is
queued within the peer's flow-control windows and resumes on SETTINGS,
WINDOW_UPDATE, or socket `drain`. The engine does not buffer request bodies, so
applications must apply their own limits if they choose to accumulate them.

For streaming, `onRequestStream` delivers the request body incrementally and
`sendResponseStream` produces a response incrementally. `Http2BodyQueue` is the
runtime-independent bounded queue used for inbound bodies; it is exported from
`h2engine`:

```ts
import { NodeHttp2Server } from "h2engine/node";

const server = new NodeHttp2Server({
  port: 8080,
  onRequestStream: async (request, body, connection) => {
    for await (const chunk of body) {
      // Each chunk read restores flow-control credit to the peer.
      console.log(request.streamId, chunk.byteLength);
    }
    await connection.sendResponseStream(
      request.streamId,
      200,
      (async function* () {
        yield new TextEncoder().encode("hello ");
        yield new TextEncoder().encode("streaming\n");
      })(),
    );
  },
});

await server.listen();
```

`sendResponseStream` accepts `trailers` and an `AbortSignal` in its options. An
abort sends RST_STREAM(CANCEL); a producer that blocks on a slow peer is only
resumed when flow-control credit and socket writability allow.

## Request field validation API

`validateRequestHeaders(block)` and `validateRequestTrailers(block)` are exported
from `h2engine`. Pass a completed `DecodedHeaderBlock` after connection-state and
HPACK processing. The caller must distinguish initial headers from trailers;
trailers must carry `END_STREAM` and cannot contain pseudo-headers.

Initial validation returns `{ method, scheme, path, authority, headers }`;
trailer validation returns regular fields. Input is not mutated, and regular
field order and duplicates are preserved. Invalid sections throw a stream-scoped
`Http2ProtocolError` with `PROTOCOL_ERROR` and the block's stream ID.

These are stateless field-section validators, not full request validation:
Host/authority equivalence, full URI grammar, field-specific trailer restrictions,
Cookie coalescing, and extended CONNECT remain unimplemented. Content-Length
body accounting is performed by the listener's request lifecycle, not by these
validators. `onHeaders` delivers decoded fields that already passed request
validation; callback exceptions are reported to `onError`, **not** mapped to
RST_STREAM. The validated, completed request is delivered through `onRequest`.

## License

MIT
