import { readFileSync } from "node:fs";
import { createServer as createHttp2Server } from "node:http2";
import { connect as connectTcp } from "node:net";
import { connect as connectTls } from "node:tls";
import type { TLSSocket } from "node:tls";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import { decodeGoaway, encodeSettings } from "../../src/frame/control.js";
import { Http2FrameType } from "../../src/frame/types.js";
import type { Http2Frame } from "../../src/frame/types.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";

const fixture = (name: string): Buffer =>
  readFileSync(new URL(`../fixtures/tls/${name}`, import.meta.url));

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

async function wait(predicate: () => boolean, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("Timed out waiting for condition");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

function headersFrame(streamId: number) {
  return encodeFrame({
    type: Http2FrameType.HEADERS,
    streamId,
    flags: 5,
    payload: new HpackEncoder().encode([
      { name: ":method", value: "GET" },
      { name: ":scheme", value: "http" },
      { name: ":path", value: "/" },
      { name: ":authority", value: "localhost" },
    ]),
  });
}

describe("NodeHttp2Server lifecycle", () => {
  it("transitions idle -> listening -> closing -> closed with events", async () => {
    const events: string[] = [];
    const server = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
    server.on("listening", () => events.push(`listening:${server.status}`));
    server.on("close", () => events.push(`close:${server.status}`));
    expect(server.status).toBe("idle");
    expect(server.listening).toBe(false);
    expect(server.closing).toBe(false);
    expect(server.closed).toBe(false);
    expect(server.address()).toBeNull();

    const address = await server.listen();
    expect(server.status).toBe("listening");
    expect(server.listening).toBe(true);
    expect(server.address()).toEqual(address);

    const closing = server.close();
    expect(server.status).toBe("closing");
    expect(server.closing).toBe(true);
    expect(server.listening).toBe(false);
    await closing;
    expect(server.status).toBe("closed");
    expect(server.closed).toBe(true);
    expect(server.address()).toBeNull();
    expect(events).toEqual(["listening:listening", "close:closed"]);
  });

  it("supports Node-style listen(port, host, callback) and listen(options, callback)", async () => {
    const server = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
    cleanups.push(async () => {
      if (!server.closed) await server.close();
    });
    let listeningEvents = 0;
    let callbackCalls = 0;
    server.on("listening", () => {
      listeningEvents += 1;
    });
    expect(
      server.listen(0, "127.0.0.1", () => {
        callbackCalls += 1;
      }),
    ).toBe(server);
    await wait(() => server.listening);
    expect(callbackCalls).toBe(1);
    expect(listeningEvents).toBe(1);
    const firstPort = server.address()!.port;
    await new Promise<void>((resolve) => server.close(() => resolve()));
    expect(server.closed).toBe(true);

    expect(
      server.listen({ port: 0, host: "127.0.0.1" }, () => {
        callbackCalls += 1;
      }),
    ).toBe(server);
    await wait(() => server.listening);
    expect(callbackCalls).toBe(2);
    expect(listeningEvents).toBe(2);
    expect(listeningEvents).toBe(2);
    expect(server.address()!.port).not.toBe(firstPort);
  });

  it("rejects repeated listen() with ERR_SERVER_ALREADY_LISTEN", async () => {
    const server = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
    await server.listen();
    cleanups.push(async () => {
      await server.close();
    });
    await expect(server.listen()).rejects.toMatchObject({ code: "ERR_SERVER_ALREADY_LISTEN" });
    expect(() => server.listen(0)).toThrowError(
      expect.objectContaining({ code: "ERR_SERVER_ALREADY_LISTEN" }),
    );
    expect(server.listening).toBe(true);
  });

  it("reports EADDRINUSE via error event, onError and rejected listen()", async () => {
    const first = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
    const address = await first.listen();
    cleanups.push(async () => {
      await first.close();
    });
    const errors: Error[] = [];
    const optionErrors: Error[] = [];
    const second = new NodeHttp2Server({
      port: address.port,
      host: "127.0.0.1",
      onError(error) {
        optionErrors.push(error);
      },
    });
    second.on("error", (error) => errors.push(error));
    await expect(second.listen()).rejects.toMatchObject({ code: "EADDRINUSE" });
    await wait(() => errors.length > 0 && optionErrors.length > 0);
    expect(errors[0]).toMatchObject({ code: "EADDRINUSE" });
    expect(second.listening).toBe(false);
    expect(second.status).toBe("idle");
  });

  it("sends GOAWAY to active sessions and waits for active streams before closing", async () => {
    const server = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
    let responseFinished = false;
    server.on("request", (_req, res) => {
      setTimeout(() => {
        res.end("late");
        responseFinished = true;
      }, 60);
    });
    const address = await server.listen();
    const socket = connectTcp(address.port, address.address);
    const decoder = new FrameDecoder();
    const frames: Http2Frame[] = [];
    socket.on("data", (chunk: Buffer) => frames.push(...decoder.push(chunk)));
    socket.on("error", () => {});
    cleanups.push(async () => {
      socket.destroy();
    });
    await new Promise<void>((resolve) => {
      socket.once("connect", resolve);
    });
    socket.write(HTTP2_CONNECTION_PREFACE);
    socket.write(encodeFrame(encodeSettings([])));
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === Http2FrameType.SETTINGS && (f.flags & 1) !== 0));

    let closeResolved = false;
    const closing = server.close().then(() => {
      closeResolved = true;
    });
    expect(server.status).toBe("closing");
    await wait(() => frames.some((f) => f.type === Http2FrameType.GOAWAY));
    expect(decodeGoaway(frames.find((f) => f.type === Http2FrameType.GOAWAY)!).errorCode).toBe(0);
    expect(closeResolved).toBe(false);
    expect(responseFinished).toBe(false);
    await closing;
    expect(responseFinished).toBe(true);
    expect(server.status).toBe("closed");
    expect(server.connectionCount).toBe(0);
  });

  it("deduplicates concurrent close() calls and supports close(callback)", async () => {
    const server = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
    await server.listen();
    let callbacks = 0;
    expect(
      server.close(() => {
        callbacks += 1;
      }),
    ).toBe(server);
    const second = server.close();
    const third = server.close();
    expect(second).toBe(third);
    await second;
    await wait(() => callbacks === 1);
    expect(server.closed).toBe(true);

    const errors: (Error | undefined)[] = [];
    server.close((error) => errors.push(error));
    await wait(() => errors.length === 1);
    expect(errors[0]).toMatchObject({ code: "ERR_SERVER_NOT_RUNNING" });
  });

  it("keeps session goaway() independent from server listening state", async () => {
    const server = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
    let session: import("../../src/runtime/node/index.js").NodeHttp2Connection | undefined;
    server.on("request", () => {});
    const address = await server.listen();
    const socket = connectTcp(address.port, address.address);
    const frames: Http2Frame[] = [];
    socket.on("data", (chunk: Buffer) => frames.push(...new FrameDecoder().push(chunk)));
    socket.on("error", () => {});
    cleanups.push(async () => {
      socket.destroy();
      await server.close();
    });
    await new Promise<void>((resolve) => {
      socket.once("connect", resolve);
    });
    socket.write(HTTP2_CONNECTION_PREFACE);
    socket.write(encodeFrame(encodeSettings([])));
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === Http2FrameType.SETTINGS && (f.flags & 1) !== 0));
    session = (server as unknown as { connections: Set<typeof session> }).connections
      .values()
      .next().value;
    expect(session).toBeDefined();
    session!.goaway();
    await wait(() => frames.some((f) => f.type === Http2FrameType.GOAWAY));
    expect(server.status).toBe("listening");
    expect(server.listening).toBe(true);
  });

  it("matches the node:http2 event order for listen/close/double-close", async () => {
    const reference = createHttp2Server();
    const referenceEvents: string[] = [];
    reference.on("listening", () => referenceEvents.push("listening"));
    reference.on("close", () => referenceEvents.push("close"));
    await new Promise<void>((resolve) => reference.listen(0, "127.0.0.1", resolve));
    const referenceError = await new Promise<Error | undefined>((resolve) =>
      reference.close((error) => resolve(error)),
    );
    const referenceDoubleError = await new Promise<Error | undefined>((resolve) =>
      reference.close((error) => resolve(error)),
    );
    expect(referenceEvents).toEqual(["listening", "close", "close"]);
    expect(referenceError).toBeUndefined();
    expect(referenceDoubleError).toMatchObject({ code: "ERR_SERVER_NOT_RUNNING" });

    const events: string[] = [];
    const server = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
    server.on("listening", () => events.push("listening"));
    server.on("close", () => events.push("close"));
    await server.listen();
    await server.close();
    const doubleError = await new Promise<Error | undefined>((resolve) =>
      server.close((error) => resolve(error)),
    );
    expect(events).toEqual(referenceEvents);
    expect(doubleError as NodeJS.ErrnoException | undefined).toMatchObject({
      code: (referenceDoubleError as NodeJS.ErrnoException).code,
    });
  });

  it("uses the same lifecycle model over TLS", async () => {
    const events: string[] = [];
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      tls: { key: fixture("server.key"), cert: fixture("server.crt") },
    });
    server.on("listening", () => events.push("listening"));
    server.on("close", () => events.push("close"));
    server.on("request", (_req, res) => res.end("tls"));
    const address = await server.listen();
    expect(server.status).toBe("listening");
    expect(server.address()).toEqual(address);

    const socket = connectTls({
      host: "127.0.0.1",
      port: address.port,
      servername: "localhost",
      ca: fixture("ca.crt"),
      ALPNProtocols: ["h2"],
    });
    const frames: Http2Frame[] = [];
    socket.on("data", (chunk: Buffer) => frames.push(...new FrameDecoder().push(chunk)));
    socket.on("error", () => {});
    cleanups.push(async () => {
      (socket as TLSSocket).destroy();
    });
    await new Promise<void>((resolve, reject) => {
      socket.once("secureConnect", resolve);
      socket.once("error", reject);
    });
    socket.write(HTTP2_CONNECTION_PREFACE);
    socket.write(encodeFrame(encodeSettings([])));
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === Http2FrameType.DATA && (f.flags & 1) !== 0));

    await server.close();
    expect(server.status).toBe("closed");
    expect(server.connectionCount).toBe(0);
    expect(events).toEqual(["listening", "close"]);
  });

  it("destroys with buffered request bodies without spurious protocol error or GOAWAY", async () => {
    const errors: Error[] = [];
    let target: import("../../src/runtime/node/connection.js").NodeHttp2Connection | undefined;
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      onConnection(connection) {
        target = connection;
      },
      onError(error) {
        errors.push(error);
      },
      onRequestStream() {
        // Leave DATA buffered in Http2BodyQueue.
      },
    });
    const address = await server.listen();
    const socket = connectTcp(address.port, address.address);
    cleanups.push(async () => {
      socket.destroy();
      await server.close();
    });
    const frames: Http2Frame[] = [];
    socket.on("data", (chunk: Buffer) => frames.push(...new FrameDecoder().push(chunk)));
    socket.on("error", () => {});
    await new Promise<void>((resolve, reject) => {
      socket.once("connect", resolve);
      socket.once("error", reject);
    });
    socket.write(HTTP2_CONNECTION_PREFACE);
    socket.write(encodeFrame(encodeSettings([])));
    socket.write(
      encodeFrame({
        type: Http2FrameType.HEADERS,
        streamId: 1,
        flags: 4,
        payload: new HpackEncoder().encode([
          { name: ":method", value: "POST" },
          { name: ":scheme", value: "http" },
          { name: ":path", value: "/" },
          { name: ":authority", value: "localhost" },
        ]),
      }),
    );
    socket.write(
      encodeFrame({
        type: Http2FrameType.DATA,
        streamId: 1,
        flags: 0,
        payload: new TextEncoder().encode("body"),
      }),
    );
    await wait(() => {
      const bodies = (
        target as unknown as { requestBodies?: Map<number, { bufferedBytes: number }> }
      )?.requestBodies;
      return bodies?.get(1)?.bufferedBytes === 4;
    });
    const before = frames.length;
    target!.destroy(new Error("maintenance"));
    await wait(() => socket.destroyed);
    expect(errors.map((error) => error.message)).toEqual(["maintenance"]);
    expect(frames.slice(before).filter((f) => f.type === Http2FrameType.GOAWAY)).toHaveLength(0);
  });
});
