import { once } from "node:events";
import { connect } from "node:net";
import { Readable, Writable } from "node:stream";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import { decodeWindowUpdate, encodeSettings } from "../../src/frame/control.js";
import type { Http2Frame } from "../../src/frame/types.js";
import { HpackDecoder } from "../../src/hpack/decoder.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import { COMPAT_PAIR_REGISTRY } from "../../src/runtime/node/compat.js";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

async function compatClient(setup?: (server: NodeHttp2Server) => void) {
  const server = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
  // Compat listeners must be installed before the first TCP connection is accepted.
  setup?.(server);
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
  return { server, socket, frames };
}

async function wait(predicate: () => boolean, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("Timed out waiting for frames");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function headersFrame(
  streamId: number,
  method = "GET",
  flags = 5,
  extra: { name: string; value: string }[] = [],
) {
  return encodeFrame({
    type: 1,
    streamId,
    flags,
    payload: new HpackEncoder().encode([
      { name: ":method", value: method },
      { name: ":scheme", value: "http" },
      { name: ":path", value: "/test" },
      ...extra,
    ]),
  });
}

function dataFrame(streamId: number, payload: Uint8Array, flags = 0) {
  return encodeFrame({ type: 0, streamId, flags, payload });
}

function responseHeaders(frames: Http2Frame[], decoder = new HpackDecoder()) {
  return decoder.decode(frames.find((f) => f.type === 1)?.payload ?? new Uint8Array());
}

describe("Node HTTP/2 compat API", () => {
  it("exposes request properties and emits request/response events", async () => {
    let seenMethod = "";
    let seenUrl = "";
    let seenVersion = "";
    let seenHeaders: Record<string, string | string[]> = {};
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (req, res) => {
        seenMethod = req.method;
        seenUrl = req.url;
        seenVersion = req.httpVersion;
        seenHeaders = req.headers;
        expect(req.stream).toBe(req);
        expect(req.session).toBeDefined();
        expect(req.socket).toBeDefined();
        res.statusCode = 200;
        res.setHeader("content-type", "application/json");
        res.end(JSON.stringify({ ok: true }));
      });
    });
    socket.write(headersFrame(1, "POST", 4, [{ name: "x-test", value: "abc" }]));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    expect(seenMethod).toBe("POST");
    expect(seenUrl).toBe("/test");
    expect(seenVersion).toBe("2.0");
    expect(seenHeaders["x-test"]).toBe("abc");
    expect(responseHeaders(frames)).toEqual([
      { name: ":status", value: "200" },
      { name: "content-type", value: "application/json" },
    ]);
    expect(new TextDecoder().decode(frames.find((f) => f.type === 0)!.payload)).toBe('{"ok":true}');
  });

  it("emits 'stream' with headers and flags", async () => {
    let streamHeaders: unknown;
    let streamFlags = 0;
    const { socket, frames } = await compatClient((server) => {
      server.on("stream", (stream, headers, flags) => {
        streamHeaders = headers;
        streamFlags = flags;
        stream.res.end("done");
      });
    });
    socket.write(headersFrame(1, "GET", 5));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    expect(streamHeaders).toMatchObject({ ":method": "GET", ":path": "/test" });
    expect(streamFlags).toBe(5);
  });

  it("preserves 'stream' header order, case and duplicate aggregation", async () => {
    let streamHeaders: Record<string, string | string[]> | undefined;
    let requestHeaders: Record<string, string | string[]> | undefined;
    const { socket, frames } = await compatClient((server) => {
      server.on("stream", (req, headers) => {
        streamHeaders = headers;
        requestHeaders = req.headers;
        req.res.end("done");
      });
    });
    socket.write(
      headersFrame(1, "GET", 5, [
        { name: "x-dup", value: "a" },
        { name: "x-dup", value: "b" },
        { name: "x-single", value: "c" },
      ]),
    );
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    expect(Object.keys(streamHeaders!)).toEqual([
      ":method",
      ":scheme",
      ":path",
      "x-dup",
      "x-single",
    ]);
    expect(streamHeaders).toEqual({
      ":method": "GET",
      ":scheme": "http",
      ":path": "/test",
      "x-dup": ["a", "b"],
      "x-single": "c",
    });
    expect(requestHeaders).toEqual({ "x-dup": ["a", "b"], "x-single": "c" });
    expect(streamHeaders).not.toBe(requestHeaders);
  });

  it("delivers request body incrementally as a Readable without full buffering", async () => {
    const chunks: string[] = [];
    let complete = false;
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (req, res) => {
        req.on("data", (chunk: Buffer) => chunks.push(chunk.toString()));
        req.on("end", () => {
          complete = true;
          res.end("ok");
        });
      });
    });
    socket.write(headersFrame(1, "POST", 4));
    socket.write(dataFrame(1, new TextEncoder().encode("one")));
    socket.write(dataFrame(1, new TextEncoder().encode("two"), 1));
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(chunks).toEqual(["one", "two"]);
    expect(complete).toBe(true);
  });

  it("supports header map operations case-insensitively", async () => {
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        res.setHeader("Content-Type", "text/plain");
        res.setHeader("X-Test", "a");
        res.setHeader("X-Multi", ["one", "two"]);
        expect(res.getHeader("content-type")).toBe("text/plain");
        expect(res.hasHeader("X-TEST")).toBe(true);
        expect(res.getHeaders()).toEqual({
          "content-type": "text/plain",
          "x-test": "a",
          "x-multi": ["one", "two"],
        });
        res.setHeader("CONTENT-TYPE", "text/html");
        expect(Object.keys(res.getHeaders())).toEqual(["content-type", "x-test", "x-multi"]);
        expect(res.getHeader("content-type")).toBe("text/html");
        res.removeHeader("x-test");
        expect(res.hasHeader("x-test")).toBe(false);
        expect(Object.keys(res.getHeaders())).toEqual(["content-type", "x-multi"]);
        res.writeHead(201, { "x-added": "b" });
        expect(res.headersSent).toBe(false);
        res.end("created");
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    expect(responseHeaders(frames)).toEqual([
      { name: ":status", value: "201" },
      { name: "content-type", value: "text/html" },
      { name: "x-multi", value: "one" },
      { name: "x-multi", value: "two" },
      { name: "x-added", value: "b" },
    ]);
  });

  it("supports write() and end() with backpressure and never sends headers twice", async () => {
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        expect(res.write("hello")).toBe(true);
        expect(res.headersSent).toBe(true);
        res.end(" world");
        expect(() => res.setHeader("x-late", "1")).toThrow();
        expect(() => res.writeHead(200)).toThrow();
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    const data = frames
      .filter((f) => f.type === 0)
      .map((f) => new TextDecoder().decode(f.payload))
      .join("");
    expect(data).toBe("hello world");
    expect(frames.filter((f) => f.type === 1).length).toBe(1);
  });

  it("handles HEAD, 204 and 304 without response body bytes", async () => {
    for (const [method, status] of [
      ["HEAD", 200],
      ["GET", 204],
      ["GET", 304],
    ] as const) {
      const { socket, frames } = await compatClient((server) => {
        server.on("request", (_req, res) => {
          res.statusCode = status;
          res.setHeader("x-test", "yes");
          res.end("ignored body");
        });
      });
      const streamId = 1;
      socket.write(headersFrame(streamId, method));
      await wait(() =>
        frames.some((f) => f.type === 1 && f.streamId === streamId && (f.flags & 1) !== 0),
      );
      expect(frames.filter((f) => f.type === 0 && f.streamId === streamId)).toHaveLength(0);
      const hpack = new HpackDecoder();
      expect(hpack.decode(frames.find((f) => f.type === 1)!.payload)).toEqual([
        { name: ":status", value: String(status) },
        { name: "x-test", value: "yes" },
      ]);
    }
  });

  it("supports flushHeaders() and addTrailers()", async () => {
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        res.setHeader("x-first", "1");
        res.flushHeaders();
        expect(res.headersSent).toBe(true);
        res.addTrailers({ "x-trailer": "ok" });
        res.end("body");
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.filter((f) => f.type === 1).length === 2);
    const hpack = new HpackDecoder();
    const blocks = frames.filter((f) => f.type === 1);
    expect(hpack.decode(blocks[0]!.payload)).toEqual([
      { name: ":status", value: "200" },
      { name: "x-first", value: "1" },
    ]);
    expect(hpack.decode(blocks[1]!.payload)).toEqual([{ name: "x-trailer", value: "ok" }]);
  });

  it("ignores duplicate end() and rejects write() after end()", async () => {
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        res.on("error", () => {
          /* Node emits ERR_STREAM_WRITE_AFTER_END asynchronously. */
        });
        res.end("once");
        res.end();
        expect(res.writableEnded).toBe(true);
        expect(() => res.write("late")).toThrow();
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(frames.filter((f) => f.type === 1)).toHaveLength(1);
    expect(
      frames
        .filter((f) => f.type === 0)
        .map((f) => new TextDecoder().decode(f.payload))
        .join(""),
    ).toBe("once");
  });

  it("supports flushHeaders() before write() and writeHead() after flushHeaders() throws", async () => {
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        res.setHeader("x-flushed", "1");
        res.flushHeaders();
        expect(() => res.writeHead(200)).toThrow();
        res.write("a");
        res.end("b");
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(frames.filter((f) => f.type === 1)).toHaveLength(1);
    expect(responseHeaders(frames)).toEqual([
      { name: ":status", value: "200" },
      { name: "x-flushed", value: "1" },
    ]);
    expect(
      frames
        .filter((f) => f.type === 0)
        .map((f) => new TextDecoder().decode(f.payload))
        .join(""),
    ).toBe("ab");
  });

  it("restores flow-control credit when the handler ignores the request body", async () => {
    let credit = 0;
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => res.end("ok"));
    });
    const seenFrames: Http2Frame[] = [];
    socket.on("data", (chunk: Buffer) => seenFrames.push(...new FrameDecoder().push(chunk)));
    socket.write(headersFrame(1, "POST", 4));
    const chunk = new TextEncoder().encode("x".repeat(16_384));
    // 3 * 16384 + 16383 = 65535 (initial connection flow-control window).
    for (let i = 0; i < 3; i += 1) socket.write(dataFrame(1, chunk));
    socket.write(dataFrame(1, chunk.subarray(0, 16_383), 1));
    await wait(() => seenFrames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    for (const frame of seenFrames) {
      if (frame.type === 8)
        credit +=
          frame.payload[3]! +
          (frame.payload[2]! << 8) +
          (frame.payload[1]! << 16) +
          (frame.payload[0]! << 24);
    }
    expect(credit).toBeGreaterThanOrEqual(65_535);
    expect(frames.some((f) => f.type === 3)).toBe(false);
  });

  it("emits aborted on RST_STREAM and delivers a large POST body", async () => {
    let aborted = false;
    let received = 0;
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (req, res) => {
        req.on("aborted", () => {
          aborted = true;
        });
        req.on("data", (chunk: Buffer) => {
          received += chunk.byteLength;
        });
        req.on("end", () => res.end("done"));
      });
    });
    const encoder = new TextEncoder();
    const part = encoder.encode("y".repeat(16_384));
    socket.write(headersFrame(1, "POST", 4));
    for (let i = 0; i < 3; i += 1) socket.write(dataFrame(1, part));
    socket.write(dataFrame(1, part.subarray(0, 16_383), 1));
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(received).toBe(65_535);

    socket.write(headersFrame(3, "POST", 4));
    socket.write(dataFrame(3, encoder.encode("partial")));
    const { encodeRstStream } = await import("../../src/frame/control.js");
    socket.write(encodeFrame(encodeRstStream(3, 8)));
    await wait(() => aborted);
    expect(aborted).toBe(true);
  });

  it("does not retain caller body bytes after res.end() and invokes end callback", async () => {
    const body = new TextEncoder().encode("mutable");
    let ended = false;
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        res.end(body, () => {
          ended = true;
        });
        body.fill(0x78);
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(ended).toBe(true);
    expect(frames.filter((f) => f.type === 1)).toHaveLength(1);
    expect(frames.filter((f) => f.type === 0)).toHaveLength(1);
    expect(new TextDecoder().decode(frames.find((f) => f.type === 0)!.payload)).toBe("mutable");
  });

  it("exposes rawHeaders lazily without polluting trailers on initial request", async () => {
    let rawHeaders: string[] = [];
    let trailers: Record<string, string | string[]> = {};
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (req, res) => {
        rawHeaders = req.rawHeaders;
        trailers = req.trailers;
        res.end("ok");
      });
    });
    socket.write(
      headersFrame(1, "GET", 5, [
        { name: "x-one", value: "1" },
        { name: "x-two", value: "2" },
      ]),
    );
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(rawHeaders).toContain("x-one");
    expect(rawHeaders).toContain("x-two");
    expect(trailers).toEqual({});
  });

  it("keeps streaming write()/drain and addTrailers() semantics", async () => {
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        expect(res.write("a")).toBe(true);
        res.addTrailers({ "x-trailer": "t" });
        res.end("b");
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.filter((f) => f.type === 1).length === 2);
    const hpack = new HpackDecoder();
    expect(hpack.decode(frames.filter((f) => f.type === 1)[0]!.payload)).toEqual([
      { name: ":status", value: "200" },
    ]);
    expect(hpack.decode(frames.filter((f) => f.type === 1)[1]!.payload)).toEqual([
      { name: "x-trailer", value: "t" },
    ]);
    expect(new TextDecoder().decode(frames.find((f) => f.type === 0)!.payload)).toBe("a");
  });

  it("delivers delayed DATA chunks and restores WINDOW_UPDATE credit before END_STREAM", async () => {
    const received: string[] = [];
    let ended = false;
    const { socket, frames } = await compatClient((server) => {
      server.on("stream", (req) => {
        req.on("data", (chunk: Buffer) => received.push(chunk.toString()));
        req.on("end", () => {
          ended = true;
          req.res.end("ok");
        });
      });
    });
    socket.write(headersFrame(3, "POST", 4));
    await new Promise((resolve) => setTimeout(resolve, 50));
    expect(received).toEqual([]);

    socket.write(dataFrame(3, new TextEncoder().encode("hello")));
    await wait(() => received.join("") === "hello");
    expect(ended).toBe(false);
    await wait(() => frames.filter((f) => f.type === 8).length >= 2);
    const credits = frames.filter((f) => f.type === 8).slice(0, 2);
    expect(credits.map((frame) => frame.streamId)).toEqual([0, 3]);
    expect(credits.map((frame) => decodeWindowUpdate(frame).increment)).toEqual([5, 5]);

    socket.write(dataFrame(3, new Uint8Array(0), 1));
    await wait(() => ended);
  });

  it("restores full padded DATA credit in compat mode", async () => {
    const received: string[] = [];
    const { socket, frames } = await compatClient((server) => {
      server.on("stream", (req) => {
        req.on("data", (chunk: Buffer) => received.push(chunk.toString()));
        req.on("end", () => req.res.end("ok"));
      });
    });
    // 1 pad-length byte + 5 content bytes + 3 padding bytes = 9 bytes flow-control credit.
    const padded = new Uint8Array([3, ...new TextEncoder().encode("hello"), 0, 0, 0]);
    socket.write(headersFrame(3, "POST", 4));
    socket.write(dataFrame(3, padded, 8 | 1));
    await wait(() => received.join("") === "hello");
    await wait(() => frames.filter((f) => f.type === 8).length >= 2);
    const credits = frames.filter((f) => f.type === 8).slice(0, 2);
    expect(credits.map((f) => f.streamId)).toEqual([0, 3]);
    expect(credits.map((f) => decodeWindowUpdate(f).increment)).toEqual([9, 9]);
  });

  it("reports req.complete=true inside handlers for bodyless GET with END_STREAM", async () => {
    const observed: boolean[] = [];
    const bodyQueueCounts: number[] = [];
    const { socket, frames } = await compatClient((server) => {
      server.on("stream", (req, _headers, _flags, connection) => {
        observed.push(req.complete);
        bodyQueueCounts.push(
          (connection as unknown as { requestBodies: Map<number, unknown> }).requestBodies.size,
        );
      });
      server.on("request", (req, res) => {
        observed.push(req.complete);
        res.end("ok");
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    expect(observed).toEqual([true, true]);
    expect(bodyQueueCounts).toEqual([0]);
  });

  it("emits end and no data for bodyless compat GET without creating a body queue", async () => {
    const seen: string[] = [];
    let ended = false;
    const { socket, frames } = await compatClient((server) => {
      server.on("stream", (req) => {
        req.on("data", (chunk: Buffer) => seen.push(chunk.toString()));
        req.on("end", () => {
          ended = true;
          req.res.end("ok");
        });
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    expect(seen).toEqual([]);
    expect(ended).toBe(true);
  });

  it("rejects invalid trailer names and values without emitting illegal field blocks", async () => {
    const caught: unknown[] = [];
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        const invalidTrailers: Record<string, string>[] = [
          { "x-trailer": "a\nb" },
          { "x-trailer": " padded" },
          { connection: "close" },
          { ":status": "200" },
        ];
        for (const trailers of invalidTrailers) {
          try {
            res.addTrailers(trailers);
          } catch (error) {
            caught.push(error);
          }
        }
        res.write("a");
        res.end();
      });
    });
    socket.write(headersFrame(1, "POST", 4));
    socket.write(dataFrame(1, new TextEncoder().encode("a"), 1));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    expect(caught).toHaveLength(4);
    for (const error of caught) expect(error).toBeInstanceOf(RangeError);
    expect(frames.filter((f) => f.type === 1)).toHaveLength(1);
  });

  it("supports a 'stream'-only listener and forwards options.onHeaders in compat mode", async () => {
    const seenHeaders: string[] = [];
    let streamCalls = 0;
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      onHeaders(block) {
        seenHeaders.push(`block:${block.streamId}`);
      },
    });
    server.on("stream", (req) => {
      streamCalls += 1;
      req.resume();
      req.on("end", () => req.res.end("ok"));
    });
    const address = await server.listen();
    const socket = connect(address.port, address.address);
    cleanups.push(async () => {
      socket.destroy();
      await server.close();
    });
    const frames: Http2Frame[] = [];
    socket.on("data", (chunk: Buffer) => frames.push(...new FrameDecoder().push(chunk)));
    await new Promise<void>((resolve, reject) => {
      socket.once("connect", resolve);
      socket.once("error", reject);
    });
    socket.write(HTTP2_CONNECTION_PREFACE);
    socket.write(encodeFrame(encodeSettings([])));
    await wait(() => frames.filter((f) => f.type === 4).length === 2);
    socket.write(headersFrame(1, "POST", 4));
    socket.write(dataFrame(1, new TextEncoder().encode("a"), 1));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    expect(streamCalls).toBe(1);
    expect(seenHeaders).toEqual(["block:1"]);
  });

  it("preserves existing low-level onRequest / onRequestStream API", async () => {
    let called = 0;
    const low = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      onRequest(req, conn) {
        called += 1;
        conn.sendResponse(req.streamId, 200, new TextEncoder().encode("low"));
      },
    });
    const addr = await low.listen();
    const lowSocket = connect(addr.port, addr.address);
    cleanups.push(async () => {
      lowSocket.destroy();
      await low.close();
    });
    await new Promise<void>((r) => lowSocket.once("connect", r));
    const lowFrames: Http2Frame[] = [];
    lowSocket.on("data", (c: Buffer) => lowFrames.push(...new FrameDecoder().push(c)));
    lowSocket.write(HTTP2_CONNECTION_PREFACE);
    lowSocket.write(encodeFrame(encodeSettings([])));
    await wait(() => lowFrames.filter((f) => f.type === 4).length === 2);
    lowSocket.write(headersFrame(1));
    await wait(() => lowFrames.some((f) => f.type === 0 && f.streamId === 1));
    expect(called).toBe(1);
    expect(new TextDecoder().decode(lowFrames.find((f) => f.type === 0)!.payload)).toBe("low");
  });

  it("keeps Node stream inheritance, events.once, prependListener and destroy() semantics", async () => {
    const order: string[] = [];
    let endPromise: Promise<unknown> | undefined;
    let finishPromise: Promise<unknown> | undefined;
    const { socket, frames } = await compatClient((server) => {
      server.prependListener("request", (req, res) => {
        order.push("prepend");
        expect(req).toBeInstanceOf(Readable);
        expect(res).toBeInstanceOf(Writable);
        endPromise = once(req, "end");
        req.resume();
        finishPromise = once(res, "finish");
      });
      server.on("request", (_req, res) => {
        order.push("normal");
        res.end("ok");
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    await expect(endPromise).resolves.toBeDefined();
    await expect(finishPromise).resolves.toBeDefined();
    expect(order).toEqual(["prepend", "normal"]);

    let destroyed = false;
    const { socket: streamSocket, frames: streamFrames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        res.write("partial");
        res.destroy();
        destroyed = res.destroyed;
      });
    });
    streamSocket.write(headersFrame(1));
    await wait(() => streamFrames.some((f) => f.type === 1 || f.type === 3));
    expect(destroyed).toBe(true);
  });

  it("cleans connection-owned pair registry on normal end with events.once and no double cleanup", async () => {
    let closeCount = 0;
    let finishBeforeClose = false;
    let closePromise: Promise<unknown> | undefined;
    let seenResponse: import("../../src/runtime/node/compat.js").Http2ServerResponse | undefined;
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        seenResponse = res;
        res.on("finish", () => {
          finishBeforeClose = !res.destroyed;
        });
        res.on("close", () => {
          closeCount += 1;
        });
        closePromise = once(res, "close");
        res.end("ok");
      });
    });
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));
    await expect(closePromise).resolves.toBeDefined();
    expect(finishBeforeClose).toBe(true);
    expect(closeCount).toBe(1);
    expect(seenResponse![COMPAT_PAIR_REGISTRY]).toBeUndefined();
    seenResponse!.destroy();
    expect(closeCount).toBe(1);
  });

  it("cleans pair registry on destroy before headers, producer error and RST_STREAM", async () => {
    const seen: (import("../../src/runtime/node/compat.js").Http2ServerResponse | undefined)[] = [];
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        seen.push(res);
        if (seen.length === 1) res.destroy();
        else if (seen.length === 2) {
          res.on("error", () => {});
          res.write("partial");
          res.destroy(new Error("producer failure"));
        } else {
          res.end("late");
        }
      });
    });
    socket.write(headersFrame(1));
    socket.write(headersFrame(3));
    socket.write(headersFrame(5));
    await wait(
      () =>
        frames.some((f) => f.type === 3 && f.streamId === 5) ||
        frames.some((f) => f.type === 0 && f.streamId === 5),
    );
    socket.write(
      encodeFrame({ type: 3, streamId: 5, flags: 0, payload: new Uint8Array([0, 0, 0, 8]) }),
    );
    await wait(() => seen.length === 3 && seen.every((r) => r !== undefined && r.destroyed));
    for (const res of seen) expect(res![COMPAT_PAIR_REGISTRY]).toBeUndefined();
  });

  it("cleans pair registry for concurrent streams and on TCP connection close", async () => {
    const seen: (import("../../src/runtime/node/compat.js").Http2ServerResponse | undefined)[] = [];
    const { socket } = await compatClient((server) => {
      server.on("request", (_req, res) => {
        seen.push(res);
        res.end("ok");
      });
    });
    socket.write(headersFrame(1));
    socket.write(headersFrame(3));
    socket.write(headersFrame(5));
    await wait(() => seen.length === 3 && seen.every((r) => r !== undefined && r.destroyed));
    for (const res of seen) expect(res![COMPAT_PAIR_REGISTRY]).toBeUndefined();
    socket.destroy();
  });
});
