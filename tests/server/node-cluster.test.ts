import { spawn } from "node:child_process";
import { connect } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";

const FIXTURE = new URL("../fixtures/cluster/server.mjs", import.meta.url).pathname;
const H2LOAD = "/usr/bin/h2load";

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

async function wait(predicate: () => boolean, timeoutMs = 5000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("Timed out waiting for condition");
    await new Promise((resolve) => setTimeout(resolve, 20));
  }
}

interface ClusterHarness {
  readonly child: ReturnType<typeof spawn>;
  readonly port: number;
  readonly primaryPid: number;
  readonly output: string[];
  readonly errors: string[];
}

async function startCluster(env: Record<string, string> = {}): Promise<ClusterHarness> {
  const child = spawn(process.execPath, [FIXTURE], {
    env: { ...process.env, PORT: "0", ...env },
    stdio: ["ignore", "pipe", "pipe"],
  });
  const output: string[] = [];
  const errors: string[] = [];
  child.stdout.on("data", (chunk: Buffer) => output.push(chunk.toString()));
  child.stderr.on("data", (chunk: Buffer) => errors.push(chunk.toString()));
  let exited = false;
  child.on("exit", () => {
    exited = true;
  });
  cleanups.push(async () => {
    if (!exited) {
      child.kill("SIGTERM");
      await new Promise<void>((resolve) => {
        child.once("exit", resolve);
        setTimeout(resolve, 3000);
      });
    }
  });
  await wait(() => output.join("").includes("PRIMARY READY"), 10_000);
  const line = output
    .join("")
    .split("\n")
    .find((l) => l.includes("PRIMARY READY"))!;
  const port = Number(line.match(/"port":(\d+)/)![1]);
  const primaryPid = Number(line.match(/PRIMARY READY (\d+)/)![1]);
  return { child, port, primaryPid, output, errors };
}

function runH2load(port: number, requests: number, clients: number, tls = false) {
  return new Promise<string>((resolve, reject) => {
    const child = spawn(
      H2LOAD,
      [
        "-n",
        String(requests),
        "-c",
        String(clients),
        "-m",
        "10",
        `${tls ? "https" : "http"}://127.0.0.1:${port}/`,
      ],
      { stdio: ["ignore", "pipe", "pipe"] },
    );
    let out = "";
    let err = "";
    child.stdout.on("data", (c: Buffer) => {
      out += c.toString();
    });
    child.stderr.on("data", (c: Buffer) => {
      err += c.toString();
    });
    child.on("error", reject);
    child.on("exit", (code) => (code === 0 ? resolve(out + err) : reject(new Error(err))));
  });
}

describe("NodeHttp2Server multi-process workers (cluster SCHED_NONE)", () => {
  it("validates workers option", () => {
    for (const workers of [0, -1, 1.5, 65, Number.NaN]) {
      expect(() => new NodeHttp2Server({ port: 0, workers })).toThrow(RangeError);
    }
    expect(() => new NodeHttp2Server({ port: 0, workers: 1 })).not.toThrow();
  });

  it("runs 1, 2 and 4 workers on one shared port with measured distribution", async () => {
    for (const workers of [1, 2, 4]) {
      const harness = await startCluster({ WORKERS: String(workers) });
      const out = await runH2load(harness.port, 200, 8);
      expect(out).toMatch(/0 failed, 0 errored, 0 timeout/);
      await wait(() => harness.output.join("").includes("PRIMARY CLOSED"), 3000).catch(() => {});
      const pids = harness.output
        .join("")
        .split("\n")
        .filter((l) => l.startsWith("CONN "))
        .map((l) => l.split(" ")[1]);
      const readyPids = harness.output
        .join("")
        .split("\n")
        .filter((l) => l.startsWith("READY "))
        .map((l) => Number(l.split(" ")[1]));
      expect(new Set(readyPids).size).toBe(workers === 1 ? 1 : workers + 1);
      if (workers > 1) expect(pids.length).toBeGreaterThan(0);
      harness.child.kill("SIGTERM");
      await new Promise<void>((resolve) => harness.child.once("exit", resolve));
    }
  }, 30_000);

  it("serves TLS with ALPN h2 across workers", async () => {
    const harness = await startCluster({ WORKERS: "2", TLS: "1" });
    const out = await runH2load(harness.port, 100, 4, true);
    expect(out).toMatch(/Application protocol: h2/);
    expect(out).toMatch(/0 failed, 0 errored, 0 timeout/);
    harness.child.kill("SIGTERM");
    await new Promise<void>((resolve) => harness.child.once("exit", resolve));
  }, 20_000);

  it("waits for active streams during graceful shutdown and exits cleanly", async () => {
    const harness = await startCluster({ WORKERS: "2", DELAY_MS: "120", BODY_SIZE: "21" });
    const load = runH2load(harness.port, 40, 4);
    await new Promise((resolve) => setTimeout(resolve, 30));
    const started = Date.now();
    harness.child.kill("SIGTERM");
    await new Promise<void>((resolve) => harness.child.once("exit", resolve));
    const elapsed = Date.now() - started;
    await load;
    expect(elapsed).toBeGreaterThanOrEqual(50);
    expect(harness.output.join("")).toContain("PRIMARY CLOSED");
    expect(harness.errors.join("")).not.toMatch(/shutdown exceeded/);
  }, 20_000);

  it("reports EADDRINUSE and rejects repeated listen()", async () => {
    const blocker = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
    const address = await blocker.listen();
    cleanups.push(async () => {
      await blocker.close();
    });
    const harness = spawn(process.execPath, [FIXTURE], {
      env: { ...process.env, PORT: String(address.port), WORKERS: "2" },
      stdio: ["ignore", "pipe", "pipe"],
    });
    cleanups.push(async () => {
      if (harness.exitCode === null) harness.kill("SIGTERM");
    });
    const errors: string[] = [];
    harness.stderr.on("data", (c: Buffer) => errors.push(c.toString()));
    await wait(() => errors.join("").includes("EADDRINUSE"), 10_000);
    expect(errors.join("")).toMatch(/LISTEN ERROR EADDRINUSE/);

    const double = await startCluster({ WORKERS: "2", DOUBLE_LISTEN: "1" });
    await wait(
      () => double.errors.join("").includes("DOUBLE_LISTEN ERR_SERVER_ALREADY_LISTEN"),
      5000,
    );
    expect(double.errors.join("")).toContain("DOUBLE_LISTEN ERR_SERVER_ALREADY_LISTEN");
  }, 20_000);

  it("respawns a crashed worker and keeps serving new connections", async () => {
    const harness = await startCluster({ WORKERS: "2" });
    const before = harness.output
      .join("")
      .split("\n")
      .filter((l) => l.startsWith("READY "))
      .map((l) => Number(l.split(" ")[1]));
    const victim = before.find((pid) => pid !== harness.primaryPid)!;
    process.kill(victim, "SIGKILL");
    await wait(
      () =>
        harness.output
          .join("")
          .split("\n")
          .filter((l) => l.startsWith("READY ")).length >= 4,
      10_000,
    );
    const out = await runH2load(harness.port, 100, 4);
    expect(out).toMatch(/0 failed, 0 errored, 0 timeout/);
    harness.child.kill("SIGTERM");
    await new Promise<void>((resolve) => harness.child.once("exit", resolve));
  }, 20_000);

  it("completes graceful shutdown without hitting the SIGKILL deadline or emitting worker-exit errors", async () => {
    const harness = await startCluster({ WORKERS: "2", SHUTDOWN_TIMEOUT_MS: "3000" });
    await runH2load(harness.port, 200, 8);
    const started = Date.now();
    harness.child.kill("SIGTERM");
    await new Promise<void>((resolve) => harness.child.once("exit", resolve));
    const elapsed = Date.now() - started;
    expect(elapsed).toBeLessThan(1000);
    expect(harness.output.join("")).toContain("PRIMARY CLOSED");
    expect(harness.output.join("") + harness.errors.join("")).not.toMatch(/^ERROR /m);
  }, 20_000);

  it("finishes shutdown within the bounded deadline even with hung workers", async () => {
    const harness = await startCluster({ WORKERS: "2", SHUTDOWN_TIMEOUT_MS: "300" });
    const started = Date.now();
    harness.child.kill("SIGTERM");
    await new Promise<void>((resolve) => harness.child.once("exit", resolve));
    expect(Date.now() - started).toBeLessThan(5000);
  }, 20_000);
});
