import { connect as http2Connect, constants as http2Constants } from "node:http2";
import type { ClientHttp2Session, ClientHttp2Stream } from "node:http2";
import { afterEach, describe, expect, it } from "vitest";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

interface Harness {
  readonly client: ClientHttp2Session;
}

async function harness(server: NodeHttp2Server): Promise<Harness> {
  const address = await server.listen();
  const client = http2Connect(`http://${address.address}:${address.port}`);
  cleanups.push(async () => {
    client.close();
    await server.close();
  });
  await new Promise<void>((resolve, reject) => {
    client.once("connect", resolve);
    client.once("error", reject);
  });
  return { client };
}

function request(
  client: ClientHttp2Session,
  method: string,
  path = "/",
  body?: string,
): Promise<{
  status: number;
  body: string;
  trailers: Record<string, string | string[] | undefined>;
}> {
  return new Promise((resolve, reject) => {
    const stream: ClientHttp2Stream = client.request({
      ":method": method,
      ":scheme": "http",
      ":path": path,
      ":authority": "localhost",
    });
    let status = 0;
    let data = "";
    let trailers: Record<string, string | string[] | undefined> = {};
    stream.on("response", (headers) => {
      status = Number(headers[":status"]);
    });
    stream.setEncoding("utf8");
    stream.on("data", (chunk: string) => {
      data += chunk;
    });
    stream.on("trailers", (headers) => {
      trailers = headers;
    });
    stream.on("end", () => resolve({ status, body: data, trailers }));
    stream.on("error", reject);
    if (body !== undefined) stream.end(body);
    else stream.end();
  });
}

describe("nghttp2-backed Node client interoperability", () => {
  it("serves a GET request through an independent node:http2 (nghttp2) client", async () => {
    const server = new NodeHttp2Server({
      port: 0,
      onRequest: (request, connection) => {
        connection.sendResponse(request.streamId, 200, new TextEncoder().encode("hello h2\n"));
      },
    });
    const { client } = await harness(server);
    const result = await request(client, "GET");
    expect(result.status).toBe(200);
    expect(result.body).toBe("hello h2\n");
  });

  it("accepts a POST body larger than the flow-control window and restores credit", async () => {
    let received = 0;
    const server = new NodeHttp2Server({
      port: 0,
      onRequestStream: async (request, body, connection) => {
        let count = 0;
        for await (const chunk of body) count += chunk.byteLength;
        received = count;
        connection.sendResponse(request.streamId, 200, new TextEncoder().encode(String(count)));
      },
    });
    const { client } = await harness(server);
    const payload = "x".repeat(256 * 1024);
    const result = await request(client, "POST", "/upload", payload);
    expect(result.status).toBe(200);
    expect(result.body).toBe(String(256 * 1024));
    expect(received).toBe(256 * 1024);
  });

  it("delivers a streamed response with trailers", async () => {
    const server = new NodeHttp2Server({
      port: 0,
      onRequest: (request, connection) => {
        void connection.sendResponseStream(
          request.streamId,
          200,
          (async function* () {
            yield new TextEncoder().encode("one-");
            yield new TextEncoder().encode("two");
          })(),
          { trailers: [{ name: "x-check", value: "nghttp2" }] },
        );
      },
    });
    const { client } = await harness(server);
    const result = await request(client, "GET");
    expect(result.status).toBe(200);
    expect(result.body).toBe("one-two");
    expect(result.trailers["x-check"]).toBe("nghttp2");
  });

  it("multiplexes 64 concurrent streams on one connection", async () => {
    const server = new NodeHttp2Server({
      port: 0,
      onRequest: (request, connection) => {
        connection.sendResponse(
          request.streamId,
          200,
          new TextEncoder().encode(`stream-${request.streamId}`),
        );
      },
    });
    const { client } = await harness(server);
    const results = await Promise.all(
      Array.from({ length: 64 }, (_, index) => request(client, "GET", `/resource-${index}`)),
    );
    expect(results).toHaveLength(64);
    expect(results.every((result) => result.status === 200)).toBe(true);
    expect(new Set(results.map((result) => result.body)).size).toBe(64);
    expect(results.every((result) => result.body.startsWith("stream-"))).toBe(true);
  });

  it("keeps sibling streams alive when nghttp2 resets one stream", async () => {
    const server = new NodeHttp2Server({
      port: 0,
      onRequest: (request, connection) => {
        connection.sendResponse(request.streamId, 200, new TextEncoder().encode("ok"));
      },
    });
    const { client } = await harness(server);
    const cancelled = new Promise<void>((resolve) => {
      const stream = client.request({
        ":method": "GET",
        ":scheme": "http",
        ":path": "/cancel",
        ":authority": "localhost",
      });
      stream.on("error", () => resolve());
      stream.on("close", () => resolve());
      stream.end();
      stream.close(http2Constants.NGHTTP2_CANCEL);
    });
    await cancelled;
    const result = await request(client, "GET", "/survivor");
    expect(result.status).toBe(200);
    expect(result.body).toBe("ok");
  });
});
