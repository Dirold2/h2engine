import { readFileSync } from "node:fs";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";

const port = Number(process.env.PORT ?? 8080);
const size = Number(process.env.BODY_SIZE ?? 21);
const fixtures = process.env.FIXTURES ?? "tests/fixtures/tls";
const body = Buffer.alloc(size, 0x78);
const tls = process.env.TLS === "1";

const server = new NodeHttp2Server({
  port,
  host: "127.0.0.1",
  ...(tls
    ? {
        tls: {
          key: readFileSync(`${fixtures}/server.key`),
          cert: readFileSync(`${fixtures}/server.crt`),
        },
      }
    : {}),
});
server.on("request", (_req, res) => {
  res.end(body);
});

await server.listen();
console.log(`READY ${port}`);
