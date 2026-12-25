import { NodeHttp2Server } from "../src/runtime/node/index.js";

const port = Number(process.env.PORT ?? 8080);
const server = new NodeHttp2Server({
  host: process.env.HOST ?? "127.0.0.1",
  port,
  onRequest(request, connection) {
    connection.sendResponse(
      request.streamId,
      200,
      request.method === "HEAD"
        ? new Uint8Array()
        : new TextEncoder().encode("Hello from h2engine!\n"),
    );
  },
  onFrame(frame, connection) {
    console.info("[h2engine] frame", {
      type: frame.type,
      flags: frame.flags,
      streamId: frame.streamId,
      length: frame.payload.byteLength,
      peer: `${connection.remoteAddress ?? "unknown"}:${connection.remotePort ?? 0}`,
    });
  },
  onError(error) {
    console.error("[h2engine] connection error:", error.message);
  },
});

const address = await server.listen();
console.info(`[h2engine] cleartext HTTP/2 listener: ${address.address}:${address.port}`);
console.info("[h2engine] supports validated requests and flow-controlled responses");

const shutdown = async (): Promise<void> => {
  console.info("[h2engine] shutting down");
  await server.close();
};

process.once("SIGINT", () => void shutdown().then(() => process.exit(0)));
process.once("SIGTERM", () => void shutdown().then(() => process.exit(0)));
