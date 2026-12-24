import { createServer } from "node:http2";

const port = Number(process.env.PORT ?? 8080);
const size = Number(process.env.BODY_SIZE ?? 21);
const body = Buffer.alloc(size, 0x78);

const server = createServer();
server.on("stream", (stream) => {
  stream.respond({ ":status": 200 });
  stream.end(body);
});

server.listen(port, "127.0.0.1", () => console.log(`READY ${port}`));
