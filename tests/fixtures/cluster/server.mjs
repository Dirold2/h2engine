import cluster from "node:cluster";
import { readFileSync } from "node:fs";
import { NodeHttp2Server } from "../../../dist/runtime/node/index.js";

const workers = Number(process.env.WORKERS ?? 2);
const port = Number(process.env.PORT ?? 0);
const bodySize = Number(process.env.BODY_SIZE ?? 21);
const delayMs = Number(process.env.DELAY_MS ?? 0);
const useTls = process.env.TLS === "1";
const fixture = (name) => readFileSync(new URL(`../tls/${name}`, import.meta.url));
const body = Buffer.alloc(bodySize, 0x78);

const server = new NodeHttp2Server({
  port,
  host: "127.0.0.1",
  workers,
  shutdownTimeoutMs: Number(process.env.SHUTDOWN_TIMEOUT_MS ?? 3000),
  ...(process.env.LOW_LEVEL === "1"
    ? {
        onRequest(request, connection) {
          connection.sendResponse(request.streamId, 200, body);
        },
      }
    : {}),
  ...(useTls ? { tls: { key: fixture("server.key"), cert: fixture("server.crt") } } : {}),
  onConnection(connection) {
    if (process.send) {
      process.send({ cmd: "h2engine:test:connection", pid: process.pid });
    }
    connection.state; // keep connection reference observable
  },
});

if (process.env.LOW_LEVEL !== "1") {
  server.on("request", (_req, res) => {
    if (delayMs > 0) {
      setTimeout(() => res.end(body), delayMs);
    } else {
      res.end(body);
    }
  });
}

server.on("listening", () => {
  console.log(`READY ${process.pid} ${JSON.stringify(server.address())}`);
});

server.on("error", (error) => {
  console.error(`ERROR ${process.pid} ${error.message}`);
});

let address;
try {
  address = await server.listen();
} catch (error) {
  console.error(`LISTEN ERROR ${error.code ?? ""} ${error.message}`);
  process.exit(1);
}
if (cluster.isPrimary) {
  const tapWorker = (worker) => {
    worker.on("message", (message) => {
      if (
        typeof message === "object" &&
        message !== null &&
        message.cmd === "h2engine:test:connection"
      ) {
        console.log(`CONN ${message.pid}`);
      }
    });
  };
  for (const worker of Object.values(cluster.workers)) if (worker) tapWorker(worker);
  cluster.on("fork", tapWorker);
  console.log(
    `PRIMARY READY ${process.pid} ${JSON.stringify(address)} workers=${server.workerCount}`,
  );
  if (process.env.DOUBLE_LISTEN === "1") {
    try {
      await server.listen();
    } catch (error) {
      console.error(`DOUBLE_LISTEN ${error.code ?? ""}`);
    }
  }
  const shutdown = async () => {
    await server.close();
    console.log(`PRIMARY CLOSED ${process.pid}`);
    process.exit(0);
  };
  process.once("SIGTERM", () => void shutdown());
  process.once("SIGINT", () => void shutdown());
}
