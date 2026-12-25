// Stage 7 controlled A/B: low-level vs compat (node:http2 replacement) vs node:http2.
// Same body, clients, streams, rounds, runtime, and h2load client.
import { spawn } from "node:child_process";
import { readFileSync } from "node:fs";
import { createConnection } from "node:net";

const H2LOAD = "/usr/bin/h2load";
const ROOT = new URL("..", import.meta.url).pathname.replace(/\/$/, "");
const FIXTURES = `${ROOT}/tests/fixtures/tls`;
const ROUNDS = 3;
const WARMUP = 2000;

const WORKLOADS = [
  { name: "21B", bodySize: 21, requests: 20000, clients: 20, streams: 10 },
  { name: "1KiB", bodySize: 1024, requests: 10000, clients: 20, streams: 10 },
  { name: "64KiB", bodySize: 64 * 1024, requests: 4000, clients: 20, streams: 10 },
];

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function waitForPort(port, timeoutMs = 10000) {
  const deadline = Date.now() + timeoutMs;
  return new Promise((resolve, reject) => {
    const attempt = () => {
      const socket = createConnection({ host: "127.0.0.1", port });
      socket.once("connect", () => {
        socket.destroy();
        resolve();
      });
      socket.once("error", () => {
        socket.destroy();
        if (Date.now() > deadline) reject(new Error(`port ${port} not ready`));
        else setTimeout(attempt, 50);
      });
    };
    attempt();
  });
}

async function startServer(kind, port, bodySize, tls = false) {
  const script =
    kind === "low-level"
      ? "benchmarks/servers/h2engine.ts"
      : kind === "compat" || kind === "compat-tls"
        ? "benchmarks/servers/h2engine-compat.ts"
        : tls
          ? "benchmarks/servers/node-http2-tls.ts"
          : "benchmarks/servers/node-http2.ts";
  const args =
    kind === "node-http2" && !tls ? ["node", script] : ["node", "--import", "tsx", script];
  const child = spawn(args[0], args.slice(1), {
    cwd: ROOT,
    env: {
      ...process.env,
      PORT: String(port),
      BODY_SIZE: String(bodySize),
      FIXTURES,
      TLS: kind === "compat-tls" ? "1" : "0",
    },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout.on("data", (c) => {
    output += c.toString();
  });
  child.stderr.on("data", (c) => {
    output += c.toString();
  });
  const deadline = Date.now() + 10000;
  while (!output.includes(`READY ${port}`)) {
    if (Date.now() > deadline) throw new Error(`server ${kind} did not start: ${output}`);
    await sleep(50);
  }
  await waitForPort(port);
  return child;
}

function rssKiB(pid) {
  try {
    return Number(readFileSync(`/proc/${pid}/status`, "utf8").match(/^VmRSS:\s+(\d+)/m)[1]);
  } catch {
    return 0;
  }
}

function runH2load(port, requests, clients, streams, tls = false) {
  return new Promise((resolve, reject) => {
    const args = [
      "-n",
      String(requests),
      "-c",
      String(clients),
      "-m",
      String(streams),
      `${tls ? "https" : "http"}://127.0.0.1:${port}/`,
    ];
    const child = spawn(H2LOAD, args, { cwd: ROOT, stdio: ["ignore", "pipe", "pipe"] });
    let out = "";
    let err = "";
    child.stdout.on("data", (c) => {
      out += c.toString();
    });
    child.stderr.on("data", (c) => {
      err += c.toString();
    });
    child.on("error", reject);
    child.on("close", (code) => {
      if (code !== 0) return reject(new Error(`h2load failed (${code}): ${err}`));
      const summary = out.match(/finished in ([\d.]+)(ms|s), ([\d.]+) req\/s/);
      const failures = out.match(/requests: .*?(\d+) failed, (\d+) errored, (\d+) timeout/);
      const latency = out.match(
        /^request\s*:\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)/m,
      );
      const ms = (value, unit) => (unit === "us" ? Number(value) / 1000 : Number(value));
      resolve({
        rps: summary ? Number(summary[3]) : 0,
        p50: latency ? ms(latency[5], latency[6]) : 0,
        p95: latency ? ms(latency[7], latency[8]) : 0,
        p99: latency ? ms(latency[9], latency[10]) : 0,
        failed: failures ? Number(failures[1]) : -1,
        errored: failures ? Number(failures[2]) : -1,
      });
    });
  });
}

const tls = process.argv.includes("--tls");
const kinds = tls ? ["compat-tls", "node-http2"] : ["low-level", "compat", "node-http2"];
const results = [];
for (const workload of WORKLOADS) {
  for (const kind of kinds) {
    const port = (tls ? 18800 : 18600) + results.length;
    let child;
    try {
      child = await startServer(kind, port, workload.bodySize, tls);
      await runH2load(port, WARMUP, workload.clients, workload.streams, tls);
      const rounds = [];
      let rss;
      for (let i = 0; i < ROUNDS; i += 1) {
        rounds.push(
          await runH2load(port, workload.requests, workload.clients, workload.streams, tls),
        );
        rss = rssKiB(child.pid) || rss;
      }
      results.push({ workload: workload.name, kind, rounds, rss });
    } catch (error) {
      console.error(`${workload.name} / ${kind}: ${error.message}`);
    } finally {
      child?.kill("SIGTERM");
      await sleep(150);
    }
  }
}

console.log(`\n=== Stage 7 compat A/B${tls ? " (TLS)" : ""} ===`);
console.log(
  `Node ${process.version}; ${WARMUP} warmup; ${ROUNDS} rounds; identical body and client settings.\n`,
);
for (const result of results) {
  const rps = result.rounds.map((r) => r.rps).sort((a, b) => a - b);
  const median = rps[Math.floor(rps.length / 2)];
  const last = result.rounds[result.rounds.length - 1];
  console.log(
    `${result.workload.padEnd(6)} | ${result.kind.padEnd(12)} | median ${median.toFixed(0).padStart(7)} req/s | p50 ${last.p50}ms p95 ${last.p95}ms p99 ${last.p99}ms | RSS ${result.rss} KiB | failed ${last.failed} errored ${last.errored}`,
  );
}
