// Stage 6 multi-process benchmark: 1, 2, 4 workers on final Stage 5/6 code.
// Reports throughput, p99, summed CPU and summed RSS of primary + workers.
import { spawn, execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const H2LOAD = "/usr/bin/h2load";
const FIXTURE = new URL("../tests/fixtures/cluster/server.mjs", import.meta.url).pathname;
const WORKERS = [1, 2, 4];
const BODIES = [
  { name: "21B", size: 21, requests: 20000 },
  { name: "64KiB", size: 65536, requests: 4000 },
];
const H2LOAD_CLIENTS = 4;
const WARMUP = 2000;
const ROUNDS = 3;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function rssKiB(pid) {
  try {
    const status = readFileSync(`/proc/${pid}/status`, "utf8");
    const match = status.match(/^VmRSS:\s+(\d+)\s+kB/m);
    return match ? Number(match[1]) : 0;
  } catch {
    return 0;
  }
}

function cpuTicks(pid) {
  try {
    const stat = readFileSync(`/proc/${pid}/stat`, "utf8").split(" ");
    // utime (field 14, index 13) + stime (field 15, index 14)
    return Number(stat[13]) + Number(stat[14]);
  } catch {
    return 0;
  }
}

function descendants(pid) {
  try {
    return execFileSync("pgrep", ["-P", String(pid)], { encoding: "utf8" })
      .trim()
      .split("\n")
      .filter(Boolean)
      .map(Number);
  } catch {
    return [];
  }
}

async function startFixture(workers, bodySize) {
  const child = spawn(process.execPath, [FIXTURE], {
    env: {
      ...process.env,
      PORT: "0",
      WORKERS: String(workers),
      BODY_SIZE: String(bodySize),
      LOW_LEVEL: "1",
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
  const deadline = Date.now() + 10_000;
  while (!output.includes("PRIMARY READY")) {
    if (Date.now() > deadline) throw new Error(`fixture failed to start: ${output}`);
    await sleep(50);
  }
  const line = output.split("\n").find((l) => l.includes("PRIMARY READY"));
  const port = Number(line.match(/"port":(\d+)/)[1]);
  return { child, port };
}

function runH2load(port, requests) {
  return new Promise((resolve, reject) => {
    const args = [
      "-n",
      String(Math.floor(requests / H2LOAD_CLIENTS)),
      "-c",
      "5",
      "-m",
      "10",
      `http://127.0.0.1:${port}/`,
    ];
    const procs = [];
    for (let i = 0; i < H2LOAD_CLIENTS; i += 1) {
      procs.push(
        new Promise((res, rej) => {
          const p = spawn(H2LOAD, args, { stdio: ["ignore", "pipe", "pipe"] });
          let out = "";
          let err = "";
          p.stdout.on("data", (c) => {
            out += c.toString();
          });
          p.stderr.on("data", (c) => {
            err += c.toString();
          });
          p.on("error", rej);
          p.on("exit", (code) => (code === 0 ? res(out + err) : rej(new Error(err))));
        }),
      );
    }
    Promise.all(procs).then((outs) => {
      const rps = outs.map((o) =>
        Number(o.match(/finished in [\d.]+(?:ms|s), ([\d.]+) req\/s/)[1]),
      );
      const p99s = outs.map((o) => {
        const m = o.match(
          /^request\s*:\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)/m,
        );
        return m ? (m[10] === "us" ? Number(m[9]) / 1000 : Number(m[9])) : 0;
      });
      const failed = outs.reduce((sum, o) => sum + Number(o.match(/(\d+) failed/)[1]), 0);
      resolve({ rps: rps.reduce((a, b) => a + b, 0), p99: Math.max(...p99s), failed });
    }, reject);
  });
}

function processTreePids(rootPid) {
  const children = descendants(rootPid);
  return [rootPid, ...children];
}

const rows = [];
for (const body of BODIES) {
  for (const workers of WORKERS) {
    const { child, port } = await startFixture(workers, body.size);
    try {
      await runH2load(port, WARMUP);
      const samples = [];
      for (let round = 0; round < ROUNDS; round += 1) {
        const pids = processTreePids(child.pid);
        const cpuBefore = pids.reduce((s, pid) => s + cpuTicks(pid), 0);
        const startedAt = performance.now();
        const result = await runH2load(port, body.requests);
        const elapsedSec = (performance.now() - startedAt) / 1000;
        const cpuAfter = processTreePids(child.pid).reduce((s, pid) => s + cpuTicks(pid), 0);
        const rss = processTreePids(child.pid).reduce((s, pid) => s + rssKiB(pid), 0);
        samples.push({
          ...result,
          cpuCores: (cpuAfter - cpuBefore) / (100 * elapsedSec),
          rssKiB: rss,
          pids: pids.length,
        });
      }
      samples.sort((a, b) => a.rps - b.rps);
      const median = samples[Math.floor(samples.length / 2)];
      rows.push({ body: body.name, workers, ...median });
    } finally {
      child.kill("SIGTERM");
      await new Promise((resolve) => child.once("exit", resolve));
    }
  }
}

console.log(
  `\n=== Stage 6 cluster benchmark (SCHED_NONE, ${H2LOAD_CLIENTS} h2load clients, ${ROUNDS} rounds) ===`,
);
console.log(
  `Node ${process.version}; ${execFileSync(H2LOAD, ["--version"], { encoding: "utf8" }).trim()}`,
);
console.log("CPU = summed server process cores; RSS = summed primary + all workers.\n");
for (const row of rows) {
  console.log(
    `${row.body.padEnd(6)} | workers=${row.workers} | ${row.rps.toFixed(0).padStart(8)} req/s | p99 ${row.p99.toFixed(2)}ms | CPU ${row.cpuCores.toFixed(2)} cores | RSS ${(row.rssKiB / 1024).toFixed(1)} MiB (${row.pids} procs) | failed ${row.failed}`,
  );
}
