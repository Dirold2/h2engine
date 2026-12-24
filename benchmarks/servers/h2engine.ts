import { NodeHttp2Server } from "../../src/runtime/node/index.js";

const port = Number(process.env.PORT ?? 8080);
const size = Number(process.env.BODY_SIZE ?? 21);
const body = Buffer.alloc(size, 0x78);

const server = new NodeHttp2Server({
  port,
  host: "127.0.0.1",
  onRequest: (request, connection) => {
    connection.sendResponse(request.streamId, 200, body);
  },
});

await server.listen();
console.log(`READY ${port}`);
