import { connect, type Socket } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import {
  decodeWindowUpdate,
  encodeRstStream,
  encodeSettings,
  encodeWindowUpdate,
  Http2SettingId,
} from "../../src/frame/control.js";
import { Http2ErrorCode } from "../../src/errors.js";
import type { Http2Frame } from "../../src/frame/types.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import { HpackDecoder } from "../../src/hpack/decoder.js";
import { NodeHttp2Server, type NodeHttp2ServerOptions } from "../../src/runtime/node/index.js";

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

async function client(options: Omit<NodeHttp2ServerOptions, "port"> = {}) {
  const server = new NodeHttp2Server({ ...options, port: 0 });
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

function headers(streamId: number, flags = 5, method = "POST", path = "/") {
  const payload = new HpackEncoder().encode([
    { name: ":method", value: method },
    { name: ":scheme", value: "http" },
    { name: ":path", value: path },
  ]);
  return encodeFrame({ type: 1, streamId, flags, payload });
}

function data(streamId: number, payload: Uint8Array, flags = 0) {
  return encodeFrame({ type: 0, streamId, flags, payload });
}

async function* chunks(...parts: Uint8Array[]) {
  for (const part of parts) yield part;
}

describe("Node streaming API", () => {
  it("delivers the request body incrementally and restores credit as it is read", async () => {
    const seen: string[] = [];
    let completedCalls = 0;
    let creditWrites = 0;
    const { socket, frames } = await client({
      onRequestStream: async (_request, body, connection) => {
        const serverSocket = (connection as unknown as { socket: Socket }).socket;
        const originalWrite = serverSocket.write.bind(serverSocket) as unknown as (
          ...args: unknown[]
        ) => boolean;
        serverSocket.write = ((...args: unknown[]) => {
          creditWrites += 1;
          return originalWrite(...args);
        }) as Socket["write"];
        for await (const chunk of body) seen.push(new TextDecoder().decode(chunk));
      },
      onRequest: () => {
        completedCalls += 1;
      },
    });
    socket.write(headers(1, 4));
    socket.write(data(1, new TextEncoder().encode("one")));
    await wait(() => seen.length === 1);
    await wait(() => frames.filter((frame) => frame.type === 8).length >= 2);
    const firstCredit = frames.filter((frame) => frame.type === 8).slice(0, 2);
    expect(firstCredit.map((frame) => frame.streamId)).toEqual([0, 1]);
    expect(firstCredit.map((frame) => decodeWindowUpdate(frame).increment)).toEqual([3, 3]);
    expect(creditWrites).toBe(1);
    expect(completedCalls).toBe(0);
    socket.write(data(1, new TextEncoder().encode("two"), 1));
    await wait(() => completedCalls === 1);
    expect(seen).toEqual(["one", "two"]);
    await wait(() => frames.filter((f) => f.type === 8).length >= 3);
  });

  it("streams a response body and ends it with an empty DATA frame", async () => {
    const { socket, frames } = await client({
      onRequestStream: (_request, body, connection) => {
        void (async () => {
          for await (const _chunk of body) {
            // discard the request body
          }
          await connection.sendResponseStream(
            _request.streamId,
            200,
            chunks(new TextEncoder().encode("a"), new TextEncoder().encode("b")),
          );
        })();
      },
    });
    socket.write(headers(1, 4));
    socket.write(data(1, new TextEncoder().encode("x"), 1));
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    const dataFrames = frames.filter((f) => f.type === 0);
    expect(dataFrames.map((f) => new TextDecoder().decode(f.payload))).toEqual(["a", "b", ""]);
    const responseHeaders = frames.find((f) => f.type === 1 && f.streamId === 1)!;
    expect(new HpackDecoder().decode(responseHeaders.payload)).toEqual([
      { name: ":status", value: "200" },
    ]);
  });

  it("waits for flow-control credit before sending response DATA", async () => {
    const { socket, frames } = await client({
      onRequest: (_request, connection) => {
        void connection.sendResponseStream(
          _request.streamId,
          200,
          chunks(new TextEncoder().encode("blocked")),
        );
      },
    });
    // The client advertises a zero initial stream window; the response must wait.
    socket.write(
      encodeFrame(encodeSettings([{ id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 0 }])),
    );
    socket.write(headers(1, 5));
    await wait(() => frames.some((f) => f.type === 1 && f.streamId === 1));
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(frames.filter((f) => f.type === 0 && f.streamId === 1)).toEqual([]);
    socket.write(encodeFrame(encodeWindowUpdate(0, 1024)));
    socket.write(encodeFrame(encodeWindowUpdate(1, 1024)));
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(
      frames.filter((f) => f.type === 0).map((f) => new TextDecoder().decode(f.payload)),
    ).toEqual(["blocked", ""]);
  });

  it("sends RST_STREAM CANCEL when a response producer is aborted", async () => {
    const controller = new AbortController();
    const { socket, frames } = await client({
      onRequest: (_request, connection) => {
        void connection
          .sendResponseStream(
            _request.streamId,
            200,
            (async function* () {
              yield new TextEncoder().encode("partial");
              await new Promise<void>((resolve) => {
                controller.signal.addEventListener("abort", () => resolve(), { once: true });
              });
              yield new TextEncoder().encode("never");
            })(),
            { signal: controller.signal },
          )
          .catch(() => {});
      },
    });
    socket.write(headers(1, 5));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    controller.abort();
    await wait(() => frames.some((f) => f.type === 3 && f.streamId === 1));
    const reset = frames.find((f) => f.type === 3)!;
    expect([...reset.payload]).toEqual([0, 0, 0, 8]);
  });

  it("ends a streamed response with trailers instead of empty DATA", async () => {
    const { socket, frames } = await client({
      onRequest: (_request, connection) => {
        void connection.sendResponseStream(
          _request.streamId,
          200,
          chunks(new TextEncoder().encode("body")),
          { trailers: [{ name: "x-check", value: "ok" }] },
        );
      },
    });
    socket.write(headers(1, 5));
    await wait(() => frames.filter((f) => f.type === 1 && f.streamId === 1).length === 2);
    const finalHeaders = frames.filter((f) => f.type === 1 && f.streamId === 1)[1]!;
    expect(finalHeaders.flags & 1).toBe(1);
    expect(new HpackDecoder().decode(finalHeaders.payload)).toEqual([
      { name: "x-check", value: "ok" },
    ]);
    expect(frames.filter((f) => f.type === 0 && (f.flags & 1) !== 0)).toEqual([]);
  });

  it("keeps sibling streams independent when one waits for credit", async () => {
    const { socket, frames } = await client({
      onRequest: (request, connection) => {
        void connection
          .sendResponseStream(
            request.streamId,
            200,
            chunks(new TextEncoder().encode(`body-${request.streamId}`)),
          )
          .catch(() => {});
      },
    });
    // The client advertises a zero initial stream window, so both responses wait.
    socket.write(
      encodeFrame(encodeSettings([{ id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 0 }])),
    );
    socket.write(headers(1, 5));
    socket.write(headers(3, 5));
    await wait(() => frames.some((f) => f.type === 1 && f.streamId === 3));
    // Unblock only stream 3; stream 1 still has a zero stream window.
    socket.write(encodeFrame(encodeWindowUpdate(3, 1024)));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 3 && (f.flags & 1) !== 0));
    expect(frames.some((f) => f.type === 0 && f.streamId === 1 && (f.flags & 1) !== 0)).toBe(false);
  });

  it("restores receive credit for non-streamed request bodies", async () => {
    let calls = 0;
    const { socket, frames } = await client({
      onRequest: () => {
        calls += 1;
      },
    });
    socket.write(headers(1, 4));
    socket.write(data(1, new TextEncoder().encode("payload"), 1));
    await wait(() => calls === 1);
    await wait(() => frames.filter((f) => f.type === 8).length >= 2);
    expect(frames.filter((f) => f.type === 8).length).toBeGreaterThanOrEqual(2);
  });

  it("aborts an overflowing streaming request body and restores connection credit", async () => {
    const { socket, frames } = await client({
      maxRequestBodyBufferBytes: 4,
      onRequestStream() {
        // Leave the body queue undrained so overflow triggers.
      },
    });
    socket.write(headers(1, 4));
    socket.write(data(1, new TextEncoder().encode("123456")));
    await wait(() => frames.some((f) => f.type === 3 && f.streamId === 1));
    const rst = frames.find((f) => f.type === 3 && f.streamId === 1)!;
    expect(rst.payload.byteLength).toBe(4);
    await wait(() => frames.filter((f) => f.type === 8 && f.streamId === 0).length >= 1);
    expect(
      decodeWindowUpdate(frames.find((f) => f.type === 8 && f.streamId === 0)!).increment,
    ).toBe(6);
  });

  it("restores full padded DATA credit for a streaming request body", async () => {
    const seen: string[] = [];
    const { socket, frames } = await client({
      onRequestStream: async (_request, body) => {
        for await (const chunk of body) seen.push(new TextDecoder().decode(chunk));
      },
    });
    // Padded DATA: 1 pad-length byte + 5 content bytes + 3 padding bytes = 9 bytes total.
    const padded = new Uint8Array([3, ...new TextEncoder().encode("hello"), 0, 0, 0]);
    socket.write(headers(1, 4));
    socket.write(data(1, padded, 8 | 1));
    await wait(() => seen.join("") === "hello");
    await wait(() => frames.filter((f) => f.type === 8).length >= 2);
    const credits = frames.filter((f) => f.type === 8).slice(0, 2);
    expect(credits.map((f) => f.streamId)).toEqual([0, 1]);
    expect(credits.map((f) => decodeWindowUpdate(f).increment)).toEqual([9, 9]);
  });

  it("keeps streaming body intact across CONTINUATION, trailers and RST_STREAM", async () => {
    const seen: string[] = [];
    let trailersSeen = false;
    const { socket, frames } = await client({
      onRequestStream: async (_request, body) => {
        try {
          for await (const chunk of body) seen.push(new TextDecoder().decode(chunk));
        } catch {
          // Stream reset aborts the body iterator; asserted via seen below.
        }
      },
      onHeaders(block) {
        if (block.headers.some((f) => f.name === "x-trailer")) trailersSeen = true;
      },
    });
    const payload = new HpackEncoder().encode([
      { name: ":method", value: "POST" },
      { name: ":scheme", value: "http" },
      { name: ":path", value: "/" },
    ]);
    socket.write(encodeFrame({ type: 1, streamId: 1, flags: 0, payload: payload.subarray(0, 2) }));
    socket.write(encodeFrame({ type: 9, streamId: 1, flags: 4, payload: payload.subarray(2) }));
    socket.write(data(1, new TextEncoder().encode("body")));
    socket.write(
      encodeFrame({
        type: 1,
        streamId: 1,
        flags: 5,
        payload: new HpackEncoder().encode([{ name: "x-trailer", value: "t" }]),
      }),
    );
    await wait(() => trailersSeen);
    expect(seen).toEqual(["body"]);
    socket.write(headers(3, 4));
    socket.write(data(3, new TextEncoder().encode("aborted")));
    socket.write(encodeFrame(encodeRstStream(3, Http2ErrorCode.CANCEL)));
    socket.write(headers(5, 4));
    socket.write(data(5, new TextEncoder().encode("after"), 1));
    await wait(() => seen.join("") === "bodyafter");
  });

  it("suppresses a field block completed after RST_STREAM", async () => {
    let delivered = 0;
    const { socket, frames } = await client({
      onRequestStream: () => {
        delivered += 1;
      },
    });
    const payload = new HpackEncoder().encode([
      { name: ":method", value: "POST" },
      { name: ":scheme", value: "http" },
      { name: ":path", value: "/" },
    ]);
    socket.write(encodeFrame({ type: 1, streamId: 1, flags: 0, payload: payload.subarray(0, 2) }));
    socket.write(encodeFrame(encodeRstStream(1, Http2ErrorCode.CANCEL)));
    socket.write(encodeFrame({ type: 9, streamId: 1, flags: 4, payload: payload.subarray(2) }));
    await new Promise((resolve) => setTimeout(resolve, 30));
    expect(delivered).toBe(0);
    expect(frames.some((f) => f.type === 7)).toBe(false);
  });

  it("rejects a non-empty body for status 204", async () => {
    let rejected: Error | undefined;
    const { socket } = await client({
      onRequest: (request, connection) => {
        void connection
          .sendResponseStream(request.streamId, 204, chunks(new TextEncoder().encode("nope")))
          .catch((error: Error) => {
            rejected = error;
          });
      },
    });
    socket.write(headers(1, 5));
    await wait(() => rejected !== undefined);
    expect(rejected).toBeInstanceOf(RangeError);
  });

  it("keeps streamed DATA intact across reused pooled slots", async () => {
    const first = new Uint8Array(16_000).fill(0x11);
    const second = new Uint8Array(16_000).fill(0x22);
    let count = 0;
    const producers: Promise<void>[] = [];
    const { socket, frames } = await client({
      onRequestStream: (_request, _body, connection) => {
        const chunk = count++ === 0 ? first : second;
        producers.push(connection.sendResponseStream(_request.streamId, 200, chunks(chunk)));
      },
    });
    socket.write(headers(1, 4, "GET"));
    socket.write(data(1, new Uint8Array(0), 1));
    await wait(() => producers.length === 1);
    await Promise.all(producers);
    first.fill(0);
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    socket.write(headers(3, 4, "GET"));
    socket.write(data(3, new Uint8Array(0), 1));
    await wait(() => producers.length === 2);
    await Promise.all(producers);
    second.fill(0);
    await wait(() => frames.filter((f) => f.type === 0 && (f.flags & 1) !== 0).length === 2);
    const byStream = (id: number) =>
      Buffer.concat(
        frames.filter((f) => f.type === 0 && f.streamId === id).map((f) => Buffer.from(f.payload)),
      );
    expect(byStream(1).every((b) => b === 0x11)).toBe(true);
    expect(byStream(3).every((b) => b === 0x22)).toBe(true);
  });
});
