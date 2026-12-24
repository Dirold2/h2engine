import { connect, type Socket } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import { decodeWindowUpdate, encodeSettings } from "../../src/frame/control.js";
import type { Http2Frame } from "../../src/frame/types.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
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
  return { socket, frames, server, address };
}

async function wait(predicate: () => boolean, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("Timed out waiting for frames");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function headers(streamId: number, flags = 4) {
  return encodeFrame({
    type: 1,
    streamId,
    flags,
    payload: new HpackEncoder().encode([
      { name: ":method", value: "POST" },
      { name: ":scheme", value: "http" },
      { name: ":path", value: "/" },
    ]),
  });
}

function data(streamId: number, payload: Uint8Array, flags = 0) {
  return encodeFrame({ type: 0, streamId, flags, payload });
}

/** Counts outbound socket.write() calls and the bytes in each, without touching buffers. */
function instrumentWrites(server: NodeHttp2Server): { writes: number; bytes: number[] } {
  const state = { writes: 0, bytes: [] as number[] };
  const connections = (server as unknown as { connections: Iterable<unknown> }).connections;
  for (const connection of connections) {
    const socket = (connection as unknown as { socket: Socket }).socket;
    const originalWrite = socket.write.bind(socket) as unknown as (...args: unknown[]) => boolean;
    socket.write = ((chunk: unknown, ...args: unknown[]) => {
      state.writes += 1;
      state.bytes.push((chunk as { length?: number } | undefined)?.length ?? 0);
      return originalWrite(chunk, ...args);
    }) as Socket["write"];
  }
  return state;
}

function creditFrames(frames: Http2Frame[]): Http2Frame[] {
  return frames.filter((f) => f.type === 8);
}

describe("receive credit coalescing", () => {
  it("emits one combined WINDOW_UPDATE write for multiple DATA frames in one TCP chunk", async () => {
    const { socket, frames, server } = await client();
    const spy = instrumentWrites(server);
    const one = new TextEncoder().encode("one");
    const two = new TextEncoder().encode("two");
    const three = new TextEncoder().encode("three");

    // All frames arrive in a single TCP chunk, so they share one inbound data event.
    socket.write(Buffer.concat([headers(1, 4), data(1, one), data(1, two), data(1, three, 1)]));

    await wait(() => creditFrames(frames).length >= 2);
    const credits = creditFrames(frames);
    expect(credits.map((f) => f.streamId)).toEqual([0, 1]);
    expect(credits.map((f) => decodeWindowUpdate(f).increment)).toEqual([11, 11]);
    // 1 WU write + 1 response write (HEADERS+DATA); no per-DATA-frame WU writes.
    expect(spy.bytes[0]).toBe(26);
    expect(spy.bytes).not.toContain(13); // no per-frame WU writes
  });

  it("coalesces credit across multiple streams into one connection update and one update per stream", async () => {
    const { socket, frames, server } = await client();
    const spy = instrumentWrites(server);
    const body = new TextEncoder().encode("ab");

    socket.write(Buffer.concat([headers(1, 4), headers(3, 4), data(1, body, 1), data(3, body, 1)]));

    await wait(() => creditFrames(frames).length >= 3);
    const credits = creditFrames(frames);
    expect(credits.map((f) => f.streamId)).toEqual([0, 1, 3]);
    expect(credits.map((f) => decodeWindowUpdate(f).increment)).toEqual([4, 2, 2]);
    expect(spy.bytes[0]).toBe(39); // 3 * 13 bytes in one write
  });

  it("keeps exact connection credit when a stream is closed before the batch flush", async () => {
    const { socket, frames } = await client();
    const one = new TextEncoder().encode("one");
    // HEADERS with END_STREAM closes the stream on receipt of DATA(END_STREAM).
    socket.write(Buffer.concat([headers(1, 4), data(1, one, 1), headers(3, 4), data(3, one, 1)]));

    await wait(() => creditFrames(frames).length >= 3);
    const credits = creditFrames(frames);
    expect(credits.map((f) => f.streamId)).toEqual([0, 1, 3]);
    expect(credits.map((f) => decodeWindowUpdate(f).increment)).toEqual([6, 3, 3]);
  });

  it("flushes credit immediately for a streaming consumer outside a data event", async () => {
    let chunksSeen = 0;
    const { socket, frames } = await client({
      onRequestStream: async (_request, body) => {
        for await (const _chunk of body) chunksSeen += 1;
      },
    });

    socket.write(headers(1, 4));
    socket.write(data(1, new TextEncoder().encode("one")));
    await wait(() => chunksSeen === 1);
    await wait(() => creditFrames(frames).length >= 2);
    const firstCredit = creditFrames(frames).slice(0, 2);
    expect(firstCredit.map((f) => f.streamId)).toEqual([0, 1]);
    expect(firstCredit.map((f) => decodeWindowUpdate(f).increment)).toEqual([3, 3]);
    socket.write(data(1, new TextEncoder().encode("two"), 1));
    await wait(() => chunksSeen === 2);
    await wait(() => creditFrames(frames).length >= 4);
    expect(
      creditFrames(frames)
        .slice(2, 4)
        .map((f) => decodeWindowUpdate(f).increment),
    ).toEqual([3, 3]);
  });

  it("preserves total credit over many DATA frames arriving in separate chunks", async () => {
    const { socket, frames } = await client();
    const part = new TextEncoder().encode("abcdef");
    socket.write(headers(1, 4));
    for (let batch = 0; batch < 4; batch += 1) {
      const framesInBatch: Buffer[] = [];
      for (let i = 0; i < 5; i += 1) {
        const index = batch * 5 + i;
        framesInBatch.push(Buffer.from(data(1, part, index === 19 ? 1 : 0)));
      }
      socket.write(Buffer.concat(framesInBatch));
    }

    await wait(() => creditFrames(frames).length >= 2);
    const connectionCredit = creditFrames(frames)
      .filter((f) => f.streamId === 0)
      .reduce((sum, f) => sum + decodeWindowUpdate(f).increment, 0);
    const streamCredit = creditFrames(frames)
      .filter((f) => f.streamId === 1)
      .reduce((sum, f) => sum + decodeWindowUpdate(f).increment, 0);
    expect(connectionCredit).toBe(120);
    expect(streamCredit).toBe(120);
  });
});
