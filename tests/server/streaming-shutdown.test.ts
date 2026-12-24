import { connect, type Socket } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import { encodeSettings, encodeWindowUpdate, Http2SettingId } from "../../src/frame/control.js";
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
  let closing: Promise<void> | undefined;
  const closeServer = () => (closing ??= server.close());
  cleanups.push(async () => {
    socket.destroy();
    await closeServer();
  });
  socket.write(HTTP2_CONNECTION_PREFACE);
  socket.write(encodeFrame(encodeSettings([])));
  await wait(() => frames.filter((frame) => frame.type === 4).length === 2);
  return { socket, frames, closeServer };
}

async function wait(predicate: () => boolean, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("Timed out waiting for a shutdown condition");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

async function within<T>(promise: Promise<T>, timeoutMs = 1500): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(() => reject(new Error(`Timed out after ${timeoutMs}ms`)), timeoutMs);
  });
  try {
    return await Promise.race([promise, timeout]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

async function waitForClose(socket: Socket, timeoutMs = 1500) {
  if (socket.destroyed) return;
  await within(
    new Promise<void>((resolve) => socket.once("close", () => resolve())),
    timeoutMs,
  );
  expect(socket.destroyed).toBe(true);
}

function headers(streamId: number, flags = 5, method = "POST", path = "/") {
  const payload = new HpackEncoder().encode([
    { name: ":method", value: method },
    { name: ":scheme", value: "http" },
    { name: ":path", value: path },
  ]);
  return encodeFrame({ type: 1, streamId, flags, payload });
}

async function* chunks(...parts: Uint8Array[]) {
  for (const part of parts) yield part;
}

/** Advertises a zero initial stream window so response DATA cannot be sent. */
function zeroStreamWindow(socket: Socket) {
  socket.write(
    encodeFrame(encodeSettings([{ id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 0 }])),
  );
}

describe("graceful shutdown with streaming response producers", () => {
  it("waits for a credit-blocked producer and finishes the response after WINDOW_UPDATE", async () => {
    let producerDone = false;
    let producerError: Error | undefined;
    const { socket, frames, closeServer } = await client({
      onRequest: (request, connection) => {
        void connection
          .sendResponseStream(request.streamId, 200, chunks(new TextEncoder().encode("blocked")))
          .then(
            () => {
              producerDone = true;
            },
            (error: Error) => {
              producerError = error;
            },
          );
      },
    });
    zeroStreamWindow(socket);
    socket.write(headers(1, 5));
    await wait(() => frames.some((frame) => frame.type === 1 && frame.streamId === 1));
    expect(frames.filter((frame) => frame.type === 0 && frame.streamId === 1)).toEqual([]);

    const closing = closeServer();
    let closeSettled = false;
    void closing.then(() => {
      closeSettled = true;
    });
    await wait(() => frames.some((frame) => frame.type === 7));
    expect(closeSettled).toBe(false);
    expect(producerDone).toBe(false);
    expect(socket.destroyed).toBe(false);

    socket.write(encodeFrame(encodeWindowUpdate(1, 1024)));
    await within(closing);
    expect(producerError).toBeUndefined();
    expect(producerDone).toBe(true);
    expect(
      frames
        .filter((frame) => frame.type === 0 && frame.streamId === 1)
        .map((frame) => new TextDecoder().decode(frame.payload)),
    ).toEqual(["blocked", ""]);
  });

  it("destroys a stalled producer's socket when the shutdown deadline expires", async () => {
    let producerError: Error | undefined;
    const { socket, frames, closeServer } = await client({
      shutdownTimeoutMs: 50,
      onRequest: (request, connection) => {
        void connection
          .sendResponseStream(request.streamId, 200, chunks(new TextEncoder().encode("blocked")))
          .catch((error: Error) => {
            producerError = error;
          });
      },
    });
    zeroStreamWindow(socket);
    socket.write(headers(1, 5));
    await wait(() => frames.some((frame) => frame.type === 1 && frame.streamId === 1));

    await within(closeServer());
    await wait(() => producerError !== undefined);
    expect(frames.some((frame) => frame.type === 7)).toBe(true);
    await waitForClose(socket);
  });

  it("waits for multiple concurrent producers, including a rejecting one", async () => {
    const settled: string[] = [];
    const { socket, frames, closeServer } = await client({
      onRequest(request, connection) {
        const body =
          request.streamId === 3
            ? (async function* () {
                throw new Error("producer failed");
              })()
            : chunks(new TextEncoder().encode(`p${request.streamId}`));
        const promise = connection.sendResponseStream(request.streamId, 200, body);
        if (request.streamId === 3) {
          void promise.catch(() => settled.push("3:rejected"));
        } else {
          void promise.then(() => settled.push(`${request.streamId}:done`));
        }
      },
    });
    zeroStreamWindow(socket);
    socket.write(headers(1, 5));
    socket.write(headers(3, 5));
    socket.write(headers(5, 5));
    await wait(() => frames.filter((f) => f.type === 1 && f.streamId !== 0).length === 3);

    // Producer 3 rejects via its async generator once credit is available.
    socket.write(encodeFrame(encodeWindowUpdate(3, 1024)));
    await wait(() => settled.includes("3:rejected"));

    const closing = closeServer();
    let closeSettled = false;
    void closing.then(() => {
      closeSettled = true;
    });
    await wait(() => frames.some((f) => f.type === 7));
    expect(closeSettled).toBe(false);

    // Shutdown still waits for producers 1 and 5, completing out of creation order.
    socket.write(encodeFrame(encodeWindowUpdate(5, 1024)));
    await wait(() => settled.includes("5:done"));
    expect(closeSettled).toBe(false);
    socket.write(encodeFrame(encodeWindowUpdate(1, 1024)));
    await within(closing);
    expect(settled.sort()).toEqual(["1:done", "3:rejected", "5:done"]);
  });

  it("shuts down promptly when no streaming producers are active", async () => {
    const { socket, closeServer } = await client();
    const started = Date.now();
    await within(closeServer());
    expect(Date.now() - started).toBeLessThan(1500);
    await waitForClose(socket);
  });
});
