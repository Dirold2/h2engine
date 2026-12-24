import { readFileSync } from "node:fs";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";

const port = Number(process.env.PORT ?? 8443);
const size = Number(process.env.BODY_SIZE ?? 21);
const fixtures = process.env.FIXTURES ?? "tests/fixtures/tls";
const body = Buffer.alloc(size, 0x78);

const server = new NodeHttp2Server({
  port,
  host: "127.0.0.1",
  tls: {
    key: readFileSync(`${fixtures}/server.key`),
    cert: readFileSync(`${fixtures}/server.crt`),
  },
  onRequest: (request, connection) => {
    connection.sendResponse(request.streamId, 200, body);
  },
});

await server.listen();
console.log(`READY ${port}`);
