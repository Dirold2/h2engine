// HOTSPOT-010 isolated benchmark: bounded closed-stream FIFO under churn.
// Run with: node benchmarks/hotspot-010.mjs
import { performance } from "node:perf_hooks";
import { tsImport } from "tsx/esm/api";

const { Http2ConnectionState, Http2FrameFlag, Http2FrameType } = await tsImport(
  "../src/index.ts",
  import.meta.url,
);

const WARMUP = 10_000;
const ITERATIONS = 100_000;
const ROUNDS = 7;

const state = new Http2ConnectionState({ maxClosedStreams: 128 });
state.receive({
  type: Http2FrameType.SETTINGS,
  flags: 0,
  streamId: 0,
  payload: new Uint8Array(0),
});

let streamId = 1;
function closeOneStream() {
  const id = streamId;
  streamId += 2;
  state.receive({
    type: Http2FrameType.HEADERS,
    flags: Http2FrameFlag.END_HEADERS | Http2FrameFlag.END_STREAM,
    streamId: id,
    payload: new Uint8Array(0),
  });
  state.sent({
    type: Http2FrameType.HEADERS,
    flags: Http2FrameFlag.END_HEADERS | Http2FrameFlag.END_STREAM,
    streamId: id,
    payload: new Uint8Array(0),
  });
}

for (let i = 0; i < WARMUP; i += 1) closeOneStream();
const samples = [];
for (let round = 0; round < ROUNDS; round += 1) {
  const start = performance.now();
  for (let i = 0; i < ITERATIONS; i += 1) closeOneStream();
  samples.push(((performance.now() - start) * 1_000) / ITERATIONS);
}
samples.sort((a, b) => a - b);
const medianUs = samples[Math.floor(samples.length / 2)];
console.log(
  `Node ${process.version}; maxClosedStreams=128; warmup=${WARMUP}; iterations=${ITERATIONS}; rounds=${ROUNDS}`,
);
console.log(
  `closed stream open+close: ${medianUs.toFixed(4)} µs/op (${Math.round(1_000_000 / medianUs).toLocaleString("en-US")} ops/sec)`,
);
console.log(`samples µs/op: ${samples.map((sample) => sample.toFixed(4)).join(", ")}`);
