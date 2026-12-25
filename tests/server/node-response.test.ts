import { connect, type Socket } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import { encodeSettings, encodeWindowUpdate, Http2SettingId } from "../../src/frame/control.js";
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

async function wait(predicate: () => boolean) {
  const deadline = Date.now() + 2000;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("Timed out waiting for response frames");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function request(socket: Socket, method = "GET", flags = 5, streamId = 1) {
  socket.write(
    encodeFrame({
      type: 1,
      streamId,
      flags,
      payload: new HpackEncoder().encode([
        { name: ":method", value: method },
        { name: ":scheme", value: "http" },
        { name: ":path", value: "/" },
      ]),
    }),
  );
}

const body = new TextEncoder().encode("response body");

describe("Node response path", () => {
  it("dispatches complete requests and emits decodable response headers and DATA", async () => {
    const { socket, frames } = await client({
      onRequest(req, conn) {
        expect(req.method).toBe("GET");
        conn.sendResponse(req.streamId, 200, body);
      },
    });
    request(socket);
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    const headers = frames.find((f) => f.type === 1)!;
    expect(new HpackDecoder().decode(headers.payload)).toEqual([{ name: ":status", value: "200" }]);
    expect(frames.find((f) => f.type === 0)?.payload).toEqual(body);
  });

  it("ends an empty HEAD response in HEADERS without DATA", async () => {
    const { socket, frames } = await client({
      onRequest(req, conn) {
        conn.sendResponse(req.streamId);
      },
    });
    request(socket, "HEAD");
    await wait(() => frames.some((f) => f.type === 1));
    expect(frames.find((f) => f.type === 1)?.flags).toBe(5);
    expect(frames.some((f) => f.type === 0)).toBe(false);
  });

  it.each([false, true])("waits for POST completion (trailers=%s)", async (trailers) => {
    let calls = 0;
    const { socket, frames } = await client({
      onRequest(req, conn) {
        calls++;
        conn.sendResponse(req.streamId);
      },
    });
    request(socket, "POST", 4);
    socket.write(encodeFrame({ type: 0, streamId: 1, flags: trailers ? 0 : 1, payload: body }));
    if (trailers) {
      await new Promise((resolve) => setTimeout(resolve, 20));
      expect(calls).toBe(0);
      socket.write(encodeFrame({ type: 1, streamId: 1, flags: 5, payload: new Uint8Array() }));
    }
    await wait(() => frames.some((f) => f.type === 1));
    expect(calls).toBe(1);
  });

  it("queues DATA at a zero window and resumes on SETTINGS and WINDOW_UPDATE", async () => {
    const { socket, frames } = await client({
      onRequest(req, conn) {
        conn.sendResponse(req.streamId, 200, body);
      },
    });
    socket.write(
      encodeFrame(encodeSettings([{ id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 0 }])),
    );
    request(socket);
    await wait(() => frames.some((f) => f.type === 1));
    expect(frames.some((f) => f.type === 0)).toBe(false);
    socket.write(
      encodeFrame(encodeSettings([{ id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 1 }])),
    );
    await wait(() => frames.some((f) => f.type === 0));
    expect(frames.find((f) => f.type === 0)?.payload.byteLength).toBe(1);
    socket.write(encodeFrame(encodeWindowUpdate(1, body.byteLength - 1)));
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(
      Buffer.concat(frames.filter((f) => f.type === 0).map((f) => Buffer.from(f.payload))),
    ).toEqual(Buffer.from(body));
  });

  it("splits at frame and connection-window limits and copies queued body bytes", async () => {
    const data = new Uint8Array(70_000).fill(42);
    const { socket, frames } = await client({
      onRequest(req, conn) {
        conn.sendResponse(req.streamId, 200, data);
        data.fill(0);
      },
    });
    request(socket);
    await wait(
      () =>
        frames.filter((f) => f.type === 0).reduce((n, f) => n + f.payload.byteLength, 0) === 65535,
    );
    expect(
      frames
        .filter((f) => f.type === 0)
        .every((f) => f.payload.byteLength <= 16384 && f.flags === 0),
    ).toBe(true);
    socket.write(encodeFrame(encodeWindowUpdate(0, 10_000)));
    socket.write(encodeFrame(encodeWindowUpdate(1, 10_000)));
    await wait(() => frames.some((f) => f.type === 0 && f.flags === 1));
    const received = Buffer.concat(
      frames.filter((f) => f.type === 0).map((f) => Buffer.from(f.payload)),
    );
    expect(received.length).toBe(70_000);
    expect(received.every((b) => b === 42)).toBe(true);
  });

  it("applies peer HPACK table-size settings to the next response", async () => {
    const { socket, frames } = await client({
      onRequest(req, conn) {
        conn.sendResponse(req.streamId);
      },
    });
    socket.write(encodeFrame(encodeSettings([{ id: Http2SettingId.HEADER_TABLE_SIZE, value: 0 }])));
    request(socket);
    await wait(() => frames.some((f) => f.type === 1));
    const decoder = new HpackDecoder({ maxTableSize: 0 });
    expect(decoder.decode(frames.find((f) => f.type === 1)!.payload)[0]?.value).toBe("200");
  });

  it("rejects oversize responses before writing headers and allows a fallback", async () => {
    const { socket, frames } = await client({
      onRequest(req, conn) {
        expect(() => conn.sendResponse(req.streamId, 200, new Uint8Array(1024 * 1024 + 1))).toThrow(
          RangeError,
        );
        conn.sendResponse(req.streamId, 500);
        expect(() => conn.sendResponse(req.streamId)).toThrow();
      },
    });
    request(socket);
    await wait(() => frames.some((f) => f.type === 1));
    expect(new HpackDecoder().decode(frames.find((f) => f.type === 1)!.payload)[0]?.value).toBe(
      "500",
    );
  });

  it("never dispatches malformed requests", async () => {
    let calls = 0;
    const { socket, frames } = await client({
      onRequest() {
        calls++;
      },
    });
    socket.write(encodeFrame({ type: 1, streamId: 1, flags: 5, payload: new Uint8Array() }));
    await wait(() => frames.some((f) => f.type === 3));
    expect(calls).toBe(0);
  });

  it("reports application exceptions without a protocol reset", async () => {
    const errors: Error[] = [];
    const { socket, frames } = await client({
      onRequest(req, conn) {
        conn.sendResponse(req.streamId);
        throw new Error("application");
      },
      onError(error) {
        errors.push(error);
      },
    });
    request(socket);
    await wait(() => errors.length === 1);
    expect(errors[0]?.message).toBe("application");
    expect(frames.some((f) => f.type === 3 || f.type === 7)).toBe(false);
  });

  it("keeps response bodies correct across concurrent streams that exceed the write-slot ring", async () => {
    const streams = 8;
    const bodies = Array.from({ length: streams }, (_, i) => {
      const b = new Uint8Array(4_000);
      b.fill(i + 1);
      return b;
    });
    const { socket, frames } = await client({
      onRequest(req, conn) {
        conn.sendResponse(req.streamId, 200, bodies[(req.streamId - 1) / 2]!);
      },
    });
    for (let i = 0; i < streams; i++) {
      const payload = new HpackEncoder().encode([
        { name: ":method", value: "GET" },
        { name: ":scheme", value: "http" },
        { name: ":path", value: "/" },
      ]);
      socket.write(encodeFrame({ type: 1, streamId: 2 * i + 1, flags: 5, payload }));
    }
    await wait(() => frames.filter((f) => f.type === 0 && (f.flags & 1) !== 0).length === streams);
    for (let i = 0; i < streams; i++) {
      const received = Buffer.concat(
        frames
          .filter((f) => f.type === 0 && f.streamId === 2 * i + 1)
          .map((f) => Buffer.from(f.payload)),
      );
      expect(received.length).toBe(4_000);
      expect(received.every((b) => b === i + 1)).toBe(true);
    }
  });

  it("does not retain caller body bytes across reused write slots", async () => {
    const first = new Uint8Array(16_000).fill(0x11);
    const second = new Uint8Array(16_000).fill(0x22);
    let count = 0;
    const { socket, frames } = await client({
      onRequest(req, conn) {
        // Mutate every body immediately after sendResponse so a stale slot view
        // would corrupt a later response on the same connection.
        const body = count++ === 0 ? first : second;
        conn.sendResponse(req.streamId, 200, body);
        body.fill(0);
      },
    });
    request(socket);
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    request(socket, "GET", 5, 3);
    await wait(() => frames.filter((f) => f.type === 0 && (f.flags & 1) !== 0).length === 2);
    const byStream = (id: number) =>
      Buffer.concat(
        frames.filter((f) => f.type === 0 && f.streamId === id).map((f) => Buffer.from(f.payload)),
      );
    expect(byStream(1).every((b) => b === 0x11)).toBe(true);
    expect(byStream(3).every((b) => b === 0x22)).toBe(true);
  });

  it("copies Buffer body bytes before returning (Buffer.slice is a view)", async () => {
    const first = Buffer.alloc(16_000, 0x11);
    const second = Buffer.alloc(16_000, 0x22);
    let count = 0;
    const { socket, frames } = await client({
      onRequest(req, conn) {
        const body = count++ === 0 ? first : second;
        conn.sendResponse(req.streamId, 200, body);
        body.fill(0);
      },
    });
    request(socket);
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    request(socket, "GET", 5, 3);
    await wait(() => frames.filter((f) => f.type === 0 && (f.flags & 1) !== 0).length === 2);
    const byStream = (id: number) =>
      Buffer.concat(
        frames.filter((f) => f.type === 0 && f.streamId === id).map((f) => Buffer.from(f.payload)),
      );
    expect(byStream(1).every((b) => b === 0x11)).toBe(true);
    expect(byStream(3).every((b) => b === 0x22)).toBe(true);
  });

  it("ignores duplicate write callbacks on a reused ring slot", async () => {
    const first = new Uint8Array(16_000).fill(0x11);
    const second = new Uint8Array(16_000).fill(0x22);
    let count = 0;
    let firstCallback: (() => void) | undefined;
    const { socket, frames } = await client({
      onRequest(req, conn) {
        const body = count++ === 0 ? first : second;
        const socket = (conn as unknown as { socket: import("node:net").Socket }).socket;
        const original = socket.write.bind(socket) as (...args: unknown[]) => boolean;
        socket.write = ((chunk: Buffer | Uint8Array, cb?: () => void) => {
          if (count === 1 && cb) firstCallback = cb;
          return original(chunk, cb);
        }) as typeof socket.write;
        conn.sendResponse(req.streamId, 200, body);
        body.fill(0);
      },
    });
    request(socket);
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    // Replay the first write's callback after the slot may have been reused.
    firstCallback?.();
    firstCallback?.();
    request(socket, "GET", 5, 3);
    await wait(() => frames.filter((f) => f.type === 0 && (f.flags & 1) !== 0).length === 2);
    const byStream = (id: number) =>
      Buffer.concat(
        frames.filter((f) => f.type === 0 && f.streamId === id).map((f) => Buffer.from(f.payload)),
      );
    expect(byStream(1).every((b) => b === 0x11)).toBe(true);
    expect(byStream(3).every((b) => b === 0x22)).toBe(true);
  });
});
