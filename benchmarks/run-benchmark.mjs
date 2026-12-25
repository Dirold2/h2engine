import { spawn, execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { createConnection } from "node:net";

const H2LOAD = "/usr/bin/h2load";
const ROOT = new URL("..", import.meta.url).pathname.replace(/\/$/, "");
const ROUNDS = 3;
const WARMUP = 2000;

const WORKLOADS = [
  { name: "small 21B", bodySize: 21, requests: 20000, clients: 20, streams: 10 },
  { name: "medium 64KiB", bodySize: 64 * 1024, requests: 4000, clients: 20, streams: 10 },
];

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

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

async function startServer(kind, port, bodySize) {
  const args =
    kind === "h2engine"
      ? ["node", "--import", "tsx", "benchmarks/servers/h2engine.ts"]
      : ["node", "benchmarks/servers/node-http2.ts"];
  const child = spawn(args[0], args.slice(1), {
    cwd: ROOT,
    env: { ...process.env, PORT: String(port), BODY_SIZE: String(bodySize) },
    stdio: ["ignore", "pipe", "pipe"],
  });
  let output = "";
  child.stdout.on("data", (chunk) => {
    output += chunk.toString();
  });
  child.stderr.on("data", (chunk) => {
    output += chunk.toString();
  });
  const deadline = Date.now() + 10000;
  while (!output.includes(`READY ${port}`)) {
    if (Date.now() > deadline) throw new Error(`server ${kind} did not start: ${output}`);
    await sleep(50);
  }
  await waitForPort(port);
  return child;
}

function stopServer(child) {
  if (child && !child.killed) child.kill("SIGTERM");
}

function rssKiB(pid) {
  try {
    const status = readFileSync(`/proc/${pid}/status`, "utf8");
    const match = status.match(/^VmRSS:\s+(\d+)\s+kB/m);
    return match ? Number(match[1]) : undefined;
  } catch {
    return undefined;
  }
}

function runH2load(port, requests, clients, streams) {
  return new Promise((resolve, reject) => {
    const args = [
      "-n",
      String(requests),
      "-c",
      String(clients),
      "-m",
      String(streams),
      `http://127.0.0.1:${port}/`,
    ];
    const child = spawn(H2LOAD, args, { cwd: ROOT, stdio: ["ignore", "pipe", "pipe"] });
    let out = "";
    let err = "";
    child.stdout.on("data", (chunk) => (out += chunk.toString()));
    child.stderr.on("data", (chunk) => (err += chunk.toString()));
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
        duration: summary ? `${summary[1]}${summary[2]}` : "?",
        rps: summary ? Number(summary[3]) : 0,
        failed: failures ? Number(failures[1]) : -1,
        errored: failures ? Number(failures[2]) : -1,
        timeout: failures ? Number(failures[3]) : -1,
        p50: latency ? ms(latency[5], latency[6]) : 0,
        p95: latency ? ms(latency[7], latency[8]) : 0,
        p99: latency ? ms(latency[9], latency[10]) : 0,
      });
    });
  });
}

const results = [];
for (const workload of WORKLOADS) {
  for (const kind of ["h2engine", "node-http2"]) {
    const port = 18300 + results.length;
    let child;
    try {
      child = await startServer(kind, port, workload.bodySize);
      await runH2load(port, WARMUP, workload.clients, workload.streams);
      const rounds = [];
      let rss;
      for (let i = 0; i < ROUNDS; i++) {
        rounds.push(await runH2load(port, workload.requests, workload.clients, workload.streams));
        rss = rssKiB(child.pid) ?? rss;
      }
      results.push({ workload: workload.name, kind, rounds, rss });
    } catch (error) {
      console.error(`${workload.name} / ${kind}: ${error.message}`);
    } finally {
      stopServer(child);
      await sleep(200);
    }
  }
}

console.log("\n=== Benchmark: h2engine vs node:http2 (identical body, h2load client) ===");
console.log(
  `Node ${process.version}; h2load ${execFileSync(H2LOAD, ["--version"], { encoding: "utf8" }).trim()}`,
);
console.log(`Warmup ${WARMUP} requests; ${ROUNDS} measured rounds; RSS sampled after load.\n`);
for (const result of results) {
  const rps = result.rounds.map((r) => r.rps);
  const median = [...rps].sort((a, b) => a - b)[Math.floor(rps.length / 2)];
  const last = result.rounds[result.rounds.length - 1];
  console.log(
    `${result.workload} | ${result.kind.padEnd(10)} | median ${median.toFixed(0)} req/s | p50 ${last.p50}ms p95 ${last.p95}ms p99 ${last.p99}ms | RSS ${result.rss ?? "?"} KiB | failed ${last.failed} errored ${last.errored} timeout ${last.timeout}`,
  );
}
