import { readFileSync } from "node:fs";
import { createSecureServer } from "node:http2";

const port = Number(process.env.PORT ?? 8443);
const size = Number(process.env.BODY_SIZE ?? 21);
const fixtures = process.env.FIXTURES ?? "tests/fixtures/tls";
const body = Buffer.alloc(size, 0x78);

const server = createSecureServer({
  key: readFileSync(`${fixtures}/server.key`),
  cert: readFileSync(`${fixtures}/server.crt`),
});
server.on("stream", (stream) => {
  stream.respond({ ":status": 200 });
  stream.end(body);
});

server.listen(port, "127.0.0.1", () => console.log(`READY ${port}`));
