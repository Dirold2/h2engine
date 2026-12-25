// Self-contained microbenchmark for the h2engine response path.
// Run with: node benchmarks/microbench.mjs
// Source modules are loaded through tsx so no build step is required.
import { performance } from "node:perf_hooks";
import { createServer, connect } from "node:net";
import { once } from "node:events";
import { tsImport } from "tsx/esm/api";

const {
  encodeFrame,
  HpackEncoder,
  HpackDecoder,
  Http2ConnectionState,
  Http2FrameType,
  Http2FrameFlag,
  encodeWindowUpdate,
} = await tsImport("../src/index.ts", import.meta.url);
const { validateRequestHeaders } = await tsImport(
  "../src/connection/request-headers.ts",
  import.meta.url,
);

const WARMUP = 10_000;
const ROUNDS = 5;
const SMALL_ITERS = 200_000;
const BIG_ITERS = 2_000;

const median = (values) => {
  const sorted = [...values].sort((a, b) => a - b);
  const mid = sorted.length >> 1;
  return sorted.length % 2 ? sorted[mid] : (sorted[mid - 1] + sorted[mid]) / 2;
};
const fmtOps = (n) => Math.round(n).toLocaleString("en-US");
const padEnd = (s, n) => String(s).padEnd(n);
const padStart = (s, n) => String(s).padStart(n);

/** Runs a synchronous microbenchmark and returns the median µs/op. */
function measure(name, fn, iterations = SMALL_ITERS, rounds = ROUNDS, warmup = WARMUP) {
  for (let i = 0; i < warmup; i += 1) fn();
  const samples = [];
  for (let r = 0; r < rounds; r += 1) {
    const t0 = performance.now();
    for (let i = 0; i < iterations; i += 1) fn();
    const t1 = performance.now();
    samples.push(((t1 - t0) * 1000) / iterations);
  }
  const us = median(samples);
  return { name, us, ops: 1e6 / us, samples };
}

/**
 * Builds a connection state with an open client stream whose response HEADERS
 * have already been sent, so `sent(DATA)` exercises the real validation path.
 * Send windows are topped up so the loop never runs out of flow-control credit.
 */
function makeOpenState() {
  const state = new Http2ConnectionState();
  // First received frame after the preface must be a non-ACK SETTINGS frame.
  state.receive({
    type: Http2FrameType.SETTINGS,
    flags: 0,
    streamId: 0,
    payload: new Uint8Array(0),
  });
  // Client opens stream 1 with END_HEADERS.
  state.receive({
    type: Http2FrameType.HEADERS,
    flags: Http2FrameFlag.END_HEADERS,
    streamId: 1,
    payload: new Uint8Array(0),
  });
  // Server sends response HEADERS -> stream.sentHeaders = true, DATA is allowed.
  state.sent({
    type: Http2FrameType.HEADERS,
    flags: Http2FrameFlag.END_HEADERS,
    streamId: 1,
    payload: new Uint8Array(0),
  });
  // Give both windows a large (but legal) headroom for the measured loop.
  const headroom = 0x7fffffff - 65_535;
  state.receive(encodeWindowUpdate(0, headroom));
  state.receive(encodeWindowUpdate(1, headroom));
  return state;
}

/** Opens a loopback TCP connection with a server that discards incoming data. */
async function makeSocketPair() {
  const server = createServer((sock) => {
    sock.on("data", () => {});
    sock.on("error", () => {});
  });
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  const socket = connect({ host: "127.0.0.1", port: server.address().port });
  await once(socket, "connect");
  return { socket, server };
}

/** Waits (briefly) for socket backpressure to clear between rounds. */
async function awaitDrain(socket) {
  if (socket.writableLength === 0) return;
  await Promise.race([once(socket, "drain"), new Promise((resolve) => setTimeout(resolve, 2_000))]);
}

/**
 * Measures raw socket.write() cost over loopback (the I/O floor). Node queues
 * writes in userspace, so an unbounded tight loop measures queue growth rather
 * than the call itself. We drain in bounded bursts and time only the write()
 * calls, keeping the queue small and the result stable for both buffer sizes.
 */
async function measureSocket(name, buffer, totalOps, burst) {
  const { socket, server } = await makeSocketPair();
  try {
    // Warm up the write path with one burst.
    await awaitDrain(socket);
    for (let i = 0; i < burst; i += 1) socket.write(buffer);
    await awaitDrain(socket);
    const samples = [];
    for (let r = 0; r < ROUNDS; r += 1) {
      let elapsed = 0;
      let done = 0;
      while (done < totalOps) {
        await awaitDrain(socket);
        const n = Math.min(burst, totalOps - done);
        const t0 = performance.now();
        for (let i = 0; i < n; i += 1) socket.write(buffer);
        elapsed += performance.now() - t0;
        done += n;
      }
      await awaitDrain(socket);
      samples.push((elapsed * 1000) / totalOps);
    }
    const us = median(samples);
    return { name, us, ops: 1e6 / us, samples };
  } finally {
    socket.destroy();
    server.close();
  }
}

const results = [];

// 1. encodeFrame: a small HEADERS frame (9-byte payload) and a 16 KiB DATA frame.
const headersFrame = {
  type: Http2FrameType.HEADERS,
  flags: Http2FrameFlag.END_HEADERS,
  streamId: 1,
  payload: new Uint8Array(9),
};
const dataFrame16k = {
  type: Http2FrameType.DATA,
  flags: 0,
  streamId: 1,
  payload: new Uint8Array(16 * 1024),
};
results.push(measure("encodeFrame HEADERS (9B payload)", () => encodeFrame(headersFrame)));
results.push(measure("encodeFrame DATA (16 KiB)", () => encodeFrame(dataFrame16k), BIG_ITERS));

// 2. HpackEncoder.encode of a single indexed :status field.
const statusEncoder = new HpackEncoder();
const statusField = [{ name: ":status", value: "200" }];
results.push(measure("HpackEncoder.encode(:status 200)", () => statusEncoder.encode(statusField)));

// 3. HpackDecoder.decode of the single indexed byte 0x88 (:status 200).
const statusDecoder = new HpackDecoder();
const statusBlock = Uint8Array.of(0x88);
results.push(measure("HpackDecoder.decode(0x88)", () => statusDecoder.decode(statusBlock)));

// 4. Connection-state DATA accounting on an open stream.
const state = makeOpenState();
const dataFrame = {
  type: Http2FrameType.DATA,
  flags: 0,
  streamId: 1,
  payload: new Uint8Array(64),
};
results.push(measure("Http2ConnectionState.sent(DATA 64B)", () => state.sent(dataFrame)));

// 5. HPACK encode + decode roundtrip of a small request header block.
const rtEncoder = new HpackEncoder();
const rtDecoder = new HpackDecoder();
const requestHeaders = [
  { name: ":method", value: "GET" },
  { name: ":path", value: "/index.html" },
  { name: ":scheme", value: "https" },
  { name: ":authority", value: "example.com" },
  { name: "user-agent", value: "h2bench/1.0" },
  { name: "accept", value: "*/*" },
];
results.push(
  measure("HPACK roundtrip (6 request headers)", () =>
    rtDecoder.decode(rtEncoder.encode(requestHeaders)),
  ),
);

// 6. Request field-section validation on the six-field benchmark request.
const requestHeaderBlock = {
  streamId: 1,
  endStream: false,
  headers: [
    { name: ":method", value: "GET" },
    { name: ":path", value: "/index.html" },
    { name: ":scheme", value: "https" },
    { name: ":authority", value: "example.com" },
    { name: "user-agent", value: "h2bench/1.0" },
    { name: "accept", value: "*/*" },
  ],
};
results.push(
  measure("validateRequestHeaders (6 fields)", () => validateRequestHeaders(requestHeaderBlock)),
);

// 7. Raw socket.write() I/O floor.
results.push(await measureSocket("net.Socket.write(30B)", Buffer.alloc(30), SMALL_ITERS, 2000));
results.push(
  await measureSocket("net.Socket.write(64 KiB)", Buffer.alloc(64 * 1024), BIG_ITERS, 20),
);

// Report.
console.log("\n=== h2engine microbenchmark: response-path hotspot isolation ===");
console.log(
  `Node ${process.version}; warmup ${fmtOps(WARMUP)} (CPU) / 1 burst (I/O); ${ROUNDS} rounds; median reported.\n`,
);
const nameWidth = Math.max(...results.map((r) => r.name.length));
console.log(
  `| ${padEnd("Case", nameWidth)} | ${padStart("µs/op", 10)} | ${padStart("ops/sec", 14)} |`,
);
console.log(`| ${"-".repeat(nameWidth)} | ${"-".repeat(10)} | ${"-".repeat(14)} |`);
for (const r of results) {
  console.log(
    `| ${padEnd(r.name, nameWidth)} | ${padStart(r.us.toFixed(4), 10)} | ${padStart(fmtOps(r.ops), 14)} |`,
  );
}

console.log("\nRanking by cost (slowest first):");
[...results]
  .sort((a, b) => b.us - a.us)
  .forEach((r, i) => console.log(`  ${i + 1}. ${r.name} — ${r.us.toFixed(4)} µs/op`));
console.log();
