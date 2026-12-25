import { connect } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import { encodeSettings } from "../../src/frame/control.js";
import type { Http2Frame } from "../../src/frame/types.js";
import type { NodeHttp2Connection, NodeHttp2Request } from "../../src/runtime/node/index.js";
import { HpackDecoder } from "../../src/hpack/decoder.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import type { HpackHeaderField } from "../../src/hpack/types.js";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

async function client(onRequest: (req: NodeHttp2Request, conn: NodeHttp2Connection) => void) {
  const server = new NodeHttp2Server({ port: 0, host: "127.0.0.1", onRequest });
  const address = await server.listen();
  const socket = connect(address.port, address.address);
  const frames: Http2Frame[] = [];
  const decoder = new FrameDecoder();
  socket.on("data", (chunk: Buffer) => frames.push(...decoder.push(chunk)));
  await new Promise<void>((resolve, reject) => {
    socket.once("connect", resolve);
    socket.once("error", reject);
  });
  cleanups.push(async () => {
    socket.destroy();
    await server.close();
  });
  socket.write(HTTP2_CONNECTION_PREFACE);
  socket.write(encodeFrame(encodeSettings([])));
  await wait(() => frames.filter((f) => f.type === 4).length === 2);
  return { socket, frames };
}

async function wait(predicate: () => boolean, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("Timed out waiting for frames");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function requestFrame(streamId: number, method = "GET", flags = 5) {
  return encodeFrame({
    type: 1,
    streamId,
    flags,
    payload: new HpackEncoder().encode([
      { name: ":method", value: method },
      { name: ":scheme", value: "http" },
      { name: ":path", value: "/" },
    ]),
  });
}

function decodeHeaders(
  frames: Http2Frame[],
  streamId: number,
  decoder = new HpackDecoder(),
): readonly HpackHeaderField[] {
  const block = frames.find((f) => f.type === 1 && f.streamId === streamId);
  expect(block).toBeDefined();
  return decoder.decode(block!.payload);
}

describe("response headers", () => {
  it("sends custom response fields after :status", async () => {
    const { socket, frames } = await client((req: NodeHttp2Request, conn: NodeHttp2Connection) => {
      conn.sendResponse(req.streamId, 200, new TextEncoder().encode("ok"), {
        headers: [
          { name: "content-type", value: "application/json" },
          { name: "x-custom", value: "hello" },
        ],
      });
    });
    socket.write(requestFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    expect(decodeHeaders(frames, 1)).toEqual([
      { name: ":status", value: "200" },
      { name: "content-type", value: "application/json" },
      { name: "x-custom", value: "hello" },
    ]);
  });

  it("preserves duplicate fields and order", async () => {
    const { socket, frames } = await client((req: NodeHttp2Request, conn: NodeHttp2Connection) => {
      conn.sendResponse(req.streamId, 201, new Uint8Array(), {
        headers: [
          { name: "set-cookie", value: "a=1" },
          { name: "set-cookie", value: "b=2" },
        ],
      });
    });
    socket.write(requestFrame(1));
    await wait(() => frames.some((f) => f.type === 1 && f.streamId === 1 && (f.flags & 1) !== 0));
    expect(decodeHeaders(frames, 1)).toEqual([
      { name: ":status", value: "201" },
      { name: "set-cookie", value: "a=1" },
      { name: "set-cookie", value: "b=2" },
    ]);
  });

  it("keeps the cached single-byte :status fast path when no headers are supplied", async () => {
    const { socket, frames } = await client((req: NodeHttp2Request, conn: NodeHttp2Connection) => {
      conn.sendResponse(req.streamId, 200, new TextEncoder().encode("ok"));
    });
    socket.write(requestFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    const headers = frames.find((f) => f.type === 1 && f.streamId === 1)!;
    expect(headers.payload).toEqual(new Uint8Array([0x88]));
  });

  it("keeps the HPACK dynamic table synchronized across responses with custom headers", async () => {
    const { socket, frames } = await client((req: NodeHttp2Request, conn: NodeHttp2Connection) => {
      conn.sendResponse(req.streamId, 200, new TextEncoder().encode("a"), {
        headers: [{ name: "x-shared", value: "value" }],
      });
    });
    const decoder = new HpackDecoder();
    socket.write(requestFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    expect(decodeHeaders(frames, 1, decoder)).toEqual([
      { name: ":status", value: "200" },
      { name: "x-shared", value: "value" },
    ]);
    socket.write(requestFrame(3));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 3));
    expect(decodeHeaders(frames, 3, decoder)).toEqual([
      { name: ":status", value: "200" },
      { name: "x-shared", value: "value" },
    ]);
  });

  it("supports custom headers with sendResponseStream and trailers", async () => {
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      onRequestStream(req, _body, conn) {
        void conn.sendResponseStream(
          req.streamId,
          200,
          (async function* () {
            yield new TextEncoder().encode("abc");
          })(),
          {
            headers: [{ name: "content-type", value: "text/plain" }],
            trailers: [{ name: "x-checksum", value: "1234" }],
          },
        );
      },
    });
    const address = await server.listen();
    const socket = connect(address.port, address.address);
    const frames: Http2Frame[] = [];
    const decoder = new FrameDecoder();
    socket.on("data", (chunk: Buffer) => frames.push(...decoder.push(chunk)));
    await new Promise<void>((resolve) => socket.once("connect", resolve));
    cleanups.push(async () => {
      socket.destroy();
      await server.close();
    });
    socket.write(HTTP2_CONNECTION_PREFACE);
    socket.write(encodeFrame(encodeSettings([])));
    await wait(() => frames.filter((f) => f.type === 4).length === 2);
    socket.write(requestFrame(1));
    await wait(() => frames.filter((f) => f.type === 1 && f.streamId === 1).length === 2);
    const hpack = new HpackDecoder();
    const headerBlocks = frames.filter((f) => f.type === 1 && f.streamId === 1);
    expect(hpack.decode(headerBlocks[0]!.payload)).toEqual([
      { name: ":status", value: "200" },
      { name: "content-type", value: "text/plain" },
    ]);
    expect(hpack.decode(headerBlocks[1]!.payload)).toEqual([{ name: "x-checksum", value: "1234" }]);
  });

  it.each([
    { name: ":status", value: "404" },
    { name: "X-Custom", value: "v" },
    { name: "x y", value: "v" },
    { name: "connection", value: "close" },
    { name: "transfer-encoding", value: "chunked" },
    { name: "x-test", value: "a\nb" },
    { name: "x-test", value: " padded" },
  ])("rejects invalid response field %j", (field) => {
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      onRequest(req, conn) {
        expect(() =>
          conn.sendResponse(req.streamId, 200, new Uint8Array(), { headers: [field] }),
        ).toThrow(RangeError);
      },
    });
    return server.close();
  });

  it.each([
    { name: ":status", value: "404" },
    { name: "X-Custom", value: "v" },
    { name: "connection", value: "close" },
    { name: "x-test", value: "a\nb" },
    { name: "x-test", value: " padded" },
  ])("rejects invalid trailer field %j", async (field) => {
    let result: Promise<unknown> | undefined;
    const { socket, frames } = await client((req, conn) => {
      result = conn
        .sendResponseStream(
          req.streamId,
          200,
          (async function* () {
            yield new TextEncoder().encode("a");
          })(),
          { trailers: [field] },
        )
        .catch((error: unknown) => error);
    });
    socket.write(requestFrame(1, "POST", 4));
    socket.write(
      encodeFrame({
        type: 0,
        streamId: 1,
        flags: 1,
        payload: new TextEncoder().encode("a"),
      }),
    );
    await wait(() => result !== undefined);
    expect(await result).toBeInstanceOf(RangeError);
    expect(frames.filter((f) => f.type === 1)).toHaveLength(0);
  });

  it("rejects oversized trailer blocks before mutating HPACK state", async () => {
    let result: Promise<unknown> | undefined;
    const { socket, frames } = await client((req, conn) => {
      result = conn
        .sendResponseStream(
          req.streamId,
          200,
          (async function* () {
            yield new TextEncoder().encode("a");
          })(),
          { trailers: [{ name: "x-trailer", value: "x".repeat(20_000) }] },
        )
        .catch((error: unknown) => error);
    });
    socket.write(requestFrame(1, "POST", 4));
    socket.write(
      encodeFrame({
        type: 0,
        streamId: 1,
        flags: 1,
        payload: new TextEncoder().encode("a"),
      }),
    );
    await wait(() => result !== undefined);
    expect(await result).toBeInstanceOf(RangeError);
    await wait(() => frames.some((f) => f.type === 1));
    expect(frames.filter((f) => f.type === 1)).toHaveLength(1);
    expect(frames.filter((f) => f.type === 1 && (f.flags & 1) !== 0)).toHaveLength(0);
  });
});
