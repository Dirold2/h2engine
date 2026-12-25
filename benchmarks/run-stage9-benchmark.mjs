// Stage 9 multi-process revalidation.
// Matrix: workers 1/2/4 × low-level/compat × cleartext/TLS × 21B/1KiB/64KiB.
// 5 independent runs per cell; reports req/s, p50/p95/p99, summed CPU, summed
// RSS, worker connection distribution, errors, and startup/shutdown timing.
import { spawn, execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";

const H2LOAD = "/usr/bin/h2load";
const FIXTURE = new URL("../tests/fixtures/cluster/server.mjs", import.meta.url).pathname;
const WORKERS = [1, 2, 4];
const MODES = ["low-level", "compat"];
const TLSES = [false, true];
const BODIES = [
  { name: "21B", size: 21, requests: 30000 },
  { name: "1KiB", size: 1024, requests: 30000 },
  { name: "64KiB", size: 65536, requests: 8000 },
];
const H2LOAD_CLIENTS = 4;
const WARMUP = 1000;
const ROUNDS = 5;
const H2LOAD_TIMEOUT_MS = 30000;

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

function pidsOf(pid) {
  try {
    return [
      pid,
      ...execFileSync("pgrep", ["-P", String(pid)], { encoding: "utf8" })
        .trim()
        .split("\n")
        .filter(Boolean)
        .map(Number),
    ];
  } catch {
    return [pid];
  }
}

function rssKiB(pid) {
  try {
    return Number(readFileSync(`/proc/${pid}/status`, "utf8").match(/^VmRSS:\s+(\d+)/m)[1]);
  } catch {
    return 0;
  }
}

function cpuTicks(pid) {
  try {
    const s = readFileSync(`/proc/${pid}/stat`, "utf8").split(" ");
    return Number(s[13]) + Number(s[14]);
  } catch {
    return 0;
  }
}

async function startFixture(workers, bodySize, mode, tls) {
  const started = Date.now();
  const child = spawn(process.execPath, [FIXTURE], {
    env: {
      ...process.env,
      PORT: "0",
      WORKERS: String(workers),
      BODY_SIZE: String(bodySize),
      LOW_LEVEL: mode === "low-level" ? "1" : "0",
      TLS: tls ? "1" : "0",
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
  const deadline = Date.now() + 15000;
  while (!output.includes("PRIMARY READY")) {
    if (Date.now() > deadline) throw new Error(`fixture failed: ${output.slice(0, 300)}`);
    await sleep(30);
  }
  const line = output.split("\n").find((l) => l.includes("PRIMARY READY"));
  const port = Number(line.match(/"port":(\d+)/)[1]);
  const startupMs = Date.now() - started;
  return { child, port, output: () => output, startupMs };
}

function runH2load(port, requests, tls) {
  return new Promise((resolve, reject) => {
    const args = [
      "-n",
      String(Math.ceil(requests / H2LOAD_CLIENTS)),
      "-c",
      "5",
      "-m",
      "10",
      `${tls ? "https" : "http"}://127.0.0.1:${port}/`,
    ];
    const procs = [];
    for (let i = 0; i < H2LOAD_CLIENTS; i += 1) {
      procs.push(
        new Promise((res, rej) => {
          const p = spawn(H2LOAD, args, { stdio: ["ignore", "pipe", "pipe"] });
          let out = "",
            err = "";
          p.stdout.on("data", (c) => {
            out += c.toString();
          });
          p.stderr.on("data", (c) => {
            err += c.toString();
          });
          p.on("error", rej);
          const timer = setTimeout(() => {
            p.kill("SIGKILL");
            rej(new Error("h2load timeout"));
          }, H2LOAD_TIMEOUT_MS);
          p.on("exit", (code) => {
            clearTimeout(timer);
            code === 0 ? res(out + err) : rej(new Error(err || `exit ${code}`));
          });
        }),
      );
    }
    Promise.all(procs).then((outs) => {
      const rps = outs.map((o) =>
        Number(o.match(/finished in [\d.]+(?:ms|s), ([\d.]+) req\/s/)[1]),
      );
      const lat = outs.map((o) => {
        const m = o.match(
          /^request\s*:\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)\s+([\d.]+)(us|ms)/m,
        );
        const ms = (v, u) => (u === "us" ? Number(v) / 1000 : Number(v));
        return m
          ? { p50: ms(m[5], m[6]), p95: ms(m[7], m[8]), p99: ms(m[9], m[10]) }
          : { p50: 0, p95: 0, p99: 0 };
      });
      const failed = outs.reduce((s, o) => s + Number(o.match(/(\d+) failed/)[1]), 0);
      const errored = outs.reduce((s, o) => s + Number(o.match(/(\d+) errored/)[1]), 0);
      resolve({
        rps: rps.reduce((a, b) => a + b, 0),
        p50: lat.reduce((s, l) => s + l.p50, 0) / lat.length,
        p95: Math.max(...lat.map((l) => l.p95)),
        p99: Math.max(...lat.map((l) => l.p99)),
        failed,
        errored,
      });
    }, reject);
  });
}

const rows = [];
const failures = [];
for (const tls of TLSES) {
  for (const body of BODIES) {
    for (const mode of MODES) {
      for (const workers of WORKERS) {
        let child, measurement;
        try {
          const fixture = await startFixture(workers, body.size, mode, tls);
          child = fixture.child;
          await runH2load(fixture.port, WARMUP, tls);
          const measurements = [];
          for (let run = 0; run < ROUNDS; run += 1) {
            const pids = pidsOf(child.pid);
            const cpuBefore = pids.reduce((s, p) => s + cpuTicks(p), 0);
            const t0 = performance.now();
            const r = await runH2load(fixture.port, body.requests, tls);
            const elapsed = (performance.now() - t0) / 1000;
            const cpuAfter = pidsOf(child.pid).reduce((s, p) => s + cpuTicks(p), 0);
            const rss = pidsOf(child.pid).reduce((s, p) => s + rssKiB(p), 0);
            measurements.push({
              ...r,
              cpu: (cpuAfter - cpuBefore) / (100 * elapsed),
              rssKiB: rss,
              procs: pids.length,
            });
          }
          const shutdownStart = Date.now();
          child.kill("SIGTERM");
          await new Promise((resolve) => {
            child.once("exit", resolve);
            setTimeout(resolve, 5000);
          });
          const shutdownMs = Date.now() - shutdownStart;
          const conns = fixture
            .output()
            .split("\n")
            .filter((l) => l.startsWith("CONN "))
            .map((l) => l.split(" ")[1]);
          const pids = [
            ...new Set(
              fixture
                .output()
                .split("\n")
                .filter((l) => l.startsWith("READY "))
                .map((l) => Number(l.split(" ")[1])),
            ),
          ].filter((pid) => pid !== child.pid);
          const counts = pids.map((pid) => conns.filter((c) => c === String(pid)).length);
          const median = (key) =>
            measurements.map((m) => m[key]).sort((a, b) => a - b)[Math.floor(ROUNDS / 2)];
          rows.push({
            tls,
            body: body.name,
            mode,
            workers,
            rps: median("rps"),
            p50: median("p50"),
            p95: median("p95"),
            p99: median("p99"),
            cpu: median("cpu"),
            rssMiB: median("rssKiB") / 1024,
            procs: measurements[0].procs,
            failed: measurements.reduce((s, m) => s + m.failed, 0),
            errored: measurements.reduce((s, m) => s + m.errored, 0),
            startupMs: fixture.startupMs,
            shutdownMs,
            distribution: counts.join("/"),
          });
        } catch (error) {
          const label = `${tls ? "TLS" : "TCP"} ${body.name} ${mode} w=${workers}`;
          failures.push(`${label}: ${error.message}`);
          console.error(`FAILED ${label}: ${error.message}`);
        } finally {
          if (child && child.exitCode === null) child.kill("SIGKILL");
          await sleep(100);
        }
      }
    }
  }
}

const fmt = (n, d = 0) => Number(n).toFixed(d);
console.log(
  `\n=== Stage 9 revalidation (${ROUNDS} runs/cell, ${H2LOAD_CLIENTS} h2load clients, Node ${process.version}) ===`,
);
console.log(
  "cell                           | req/s   | p50  | p95  | p99  | CPU   | RSS MiB | procs | dist      | err | start | stop",
);
for (const r of rows) {
  const label = `${r.tls ? "TLS " : "TCP "} ${r.body.padEnd(5)} ${r.mode.padEnd(9)} w=${r.workers}`;
  console.log(
    `${label.padEnd(30)} | ${fmt(r.rps).padStart(7)} | ${fmt(r.p50, 2).padStart(4)} | ${fmt(r.p95, 2).padStart(4)} | ${fmt(r.p99, 2).padStart(4)} | ${fmt(r.cpu, 2).padStart(4)} | ${fmt(r.rssMiB, 1).padStart(7)} | ${r.procs}     | ${r.distribution.padEnd(9)} | ${r.failed + r.errored}   | ${fmt(r.startupMs).padStart(4)}ms | ${fmt(r.shutdownMs).padStart(4)}ms`,
  );
}

const byKey = (r) => `${r.tls ? "TLS" : "TCP"}|${r.body}|${r.mode}`;
for (const key of [...new Set(rows.map(byKey))]) {
  const cells = rows.filter((r) => byKey(r) === key).sort((a, b) => a.workers - b.workers);
  const one = cells.find((c) => c.workers === 1);
  const four = cells.find((c) => c.workers === 4);
  if (one && four)
    console.log(
      `SCALE ${key.padEnd(22)} | 1w ${fmt(one.rps)} -> 4w ${fmt(four.rps)} = ${fmt(four.rps / one.rps, 2)}x | p99 ${fmt(one.p99, 2)} -> ${fmt(four.p99, 2)}ms | RSS ${fmt(one.rssMiB, 1)} -> ${fmt(four.rssMiB, 1)} MiB`,
    );
}
if (failures.length > 0) console.log(`\nFAILURES (${failures.length}):\n${failures.join("\n")}`);
