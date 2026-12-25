import { connect } from "node:net";
import type { Socket } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { Http2ErrorCode } from "../../src/errors.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import {
  decodeSettings,
  encodePing,
  encodeSettings,
  Http2SettingId,
} from "../../src/frame/control.js";
import { Http2FrameType } from "../../src/frame/types.js";
import type { Http2Frame } from "../../src/frame/types.js";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";

const sockets: Socket[] = [];
const servers: NodeHttp2Server[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.destroy();
  await Promise.all(servers.splice(0).map((server) => server.close()));
});

describe("NodeHttp2Server", () => {
  it("listens on an ephemeral TCP port and sends server SETTINGS", async () => {
    const server = new NodeHttp2Server({ port: 0 });
    servers.push(server);
    const address = await server.listen();
    const socket = connect(address.port, address.address);
    sockets.push(socket);
    await waitForConnect(socket);

    const frame = await readFrame(socket);
    expect(frame.type).toBe(Http2FrameType.SETTINGS);
    expect(frame.streamId).toBe(0);
  });

  it("advertises a configured inbound maximum frame size", async () => {
    const server = new NodeHttp2Server({ port: 0, maxFrameSize: 32_768 });
    servers.push(server);
    const address = await server.listen();
    const socket = connect(address.port, address.address);
    sockets.push(socket);
    await waitForConnect(socket);

    const frame = await readFrame(socket);
    const settings = decodeSettings(frame);
    expect(settings.settings).toContainEqual({
      id: Http2SettingId.MAX_FRAME_SIZE,
      value: 32_768,
    });
  });

  it("rejects conflicting local and advertised maximum frame sizes", () => {
    expect(
      () =>
        new NodeHttp2Server({
          port: 0,
          maxFrameSize: 32_768,
          settings: [{ id: Http2SettingId.MAX_FRAME_SIZE, value: 65_536 }],
        }),
    ).toThrow(RangeError);
  });

  it("accepts a fragmented client preface and acknowledges SETTINGS", async () => {
    const server = new NodeHttp2Server({ port: 0 });
    servers.push(server);
    const address = await server.listen();
    const socket = connect(address.port, address.address);
    sockets.push(socket);
    await waitForConnect(socket);
    await readFrame(socket); // server connection preface

    const clientSettings = encodeFrame(encodeSettings());
    const preface = concat(HTTP2_CONNECTION_PREFACE, clientSettings);
    socket.write(preface.subarray(0, 3));
    socket.write(preface.subarray(3, 17));
    socket.write(preface.subarray(17, 25));
    socket.write(preface.subarray(25));

    const ack = await readFrame(socket);
    expect(ack.type).toBe(Http2FrameType.SETTINGS);
    expect(ack.flags & 0x1).toBe(0x1);
    expect(ack.payload.byteLength).toBe(0);
  });

  it("keeps decoded frame payloads as plain Uint8Array when input is a Buffer", () => {
    const encoded = encodeFrame({
      type: Http2FrameType.PING,
      flags: 0,
      streamId: 0,
      payload: Uint8Array.from([1, 2, 3, 4, 5, 6, 7, 8]),
    });
    const frames = new FrameDecoder().push(Buffer.from(encoded));

    expect(Object.getPrototypeOf(frames[0]!.payload)).toBe(Uint8Array.prototype);
  });

  it("answers PING with an ACK carrying the same opaque data", async () => {
    const server = new NodeHttp2Server({ port: 0 });
    servers.push(server);
    const address = await server.listen();
    const socket = connect(address.port, address.address);
    sockets.push(socket);
    await waitForConnect(socket);
    await readFrame(socket);

    const preface = concat(HTTP2_CONNECTION_PREFACE, encodeFrame(encodeSettings()));
    socket.write(preface);
    await readFrame(socket); // SETTINGS ACK

    const opaque = Uint8Array.from([0, 1, 2, 3, 4, 5, 6, 7]);
    socket.write(encodeFrame(encodePing(opaque)));

    const ack = await readFrame(socket);
    expect(ack.type).toBe(Http2FrameType.PING);
    expect(ack.flags & 0x1).toBe(0x1);
    expect(ack.payload).toEqual(opaque);
  });

  it("rejects HEADERS as the first frame with connection-level GOAWAY", async () => {
    const server = new NodeHttp2Server({ port: 0 });
    servers.push(server);
    const address = await server.listen();
    const socket = connect(address.port, address.address);
    sockets.push(socket);
    await waitForConnect(socket);
    await readFrame(socket);

    socket.write(
      concat(
        HTTP2_CONNECTION_PREFACE,
        encodeFrame({
          type: Http2FrameType.HEADERS,
          flags: 0,
          streamId: 1,
          payload: new Uint8Array(0),
        }),
      ),
    );

    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    expect(new DataView(goaway.payload.buffer, goaway.payload.byteOffset).getUint32(4)).toBe(1);
  });

  it("sends connection-level GOAWAY for PING with a non-zero stream ID", async () => {
    const server = new NodeHttp2Server({ port: 0 });
    servers.push(server);
    const address = await server.listen();
    const socket = connect(address.port, address.address);
    sockets.push(socket);
    await waitForConnect(socket);
    await readFrame(socket);
    socket.write(concat(HTTP2_CONNECTION_PREFACE, encodeFrame(encodeSettings())));
    await readFrame(socket);

    socket.write(
      encodeFrame({
        type: Http2FrameType.PING,
        flags: 0,
        streamId: 1,
        payload: new Uint8Array(8),
      }),
    );

    const failure = await readFrame(socket);
    expect(failure.type).toBe(Http2FrameType.GOAWAY);
    expect(new DataView(failure.payload.buffer, failure.payload.byteOffset).getUint32(4)).toBe(
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("sends connection-level GOAWAY for SETTINGS with a non-zero stream ID", async () => {
    const server = new NodeHttp2Server({ port: 0 });
    servers.push(server);
    const address = await server.listen();
    const socket = connect(address.port, address.address);
    sockets.push(socket);
    await waitForConnect(socket);
    await readFrame(socket);
    socket.write(concat(HTTP2_CONNECTION_PREFACE, encodeFrame(encodeSettings())));
    await readFrame(socket);

    socket.write(
      encodeFrame({
        type: Http2FrameType.SETTINGS,
        flags: 0,
        streamId: 1,
        payload: new Uint8Array(0),
      }),
    );

    const failure = await readFrame(socket);
    expect(failure.type).toBe(Http2FrameType.GOAWAY);
    expect(new DataView(failure.payload.buffer, failure.payload.byteOffset).getUint32(4)).toBe(
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("surfaces unknown extension frames to the application", async () => {
    const received: Http2Frame[] = [];
    const server = new NodeHttp2Server({
      port: 0,
      onFrame(frame) {
        received.push(frame);
      },
    });
    servers.push(server);
    const address = await server.listen();
    const socket = connect(address.port, address.address);
    sockets.push(socket);
    await waitForConnect(socket);
    await readFrame(socket);

    const preface = concat(HTTP2_CONNECTION_PREFACE, encodeFrame(encodeSettings()));
    socket.write(preface);
    await readFrame(socket);
    socket.write(
      encodeFrame({
        type: 0xf0,
        flags: 0,
        streamId: 0,
        payload: new Uint8Array([9]),
      }),
    );

    await waitUntil(() => received.some((frame) => frame.type === 0xf0));
    expect(received.some((frame) => frame.type === 0xf0)).toBe(true);
  });
});

function waitForConnect(socket: Socket): Promise<void> {
  if (socket.connecting) {
    return new Promise((resolve, reject) => {
      socket.once("connect", resolve);
      socket.once("error", reject);
    });
  }
  return Promise.resolve();
}

function readFrame(socket: Socket, timeoutMs = 1_000): Promise<Http2Frame> {
  const decoder = new FrameDecoder();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => finish(new Error("Timed out waiting for HTTP/2 frame")),
      timeoutMs,
    );
    const onData = (chunk: Buffer): void => {
      try {
        const frames = decoder.push(chunk);
        if (frames.length > 0) finish(undefined, frames[0]);
      } catch (error) {
        finish(error instanceof Error ? error : new Error(String(error)));
      }
    };
    const onError = (error: Error): void => finish(error);
    const onClose = (): void => finish(new Error("Socket closed before an HTTP/2 frame arrived"));
    const finish = (error?: Error, frame?: Http2Frame): void => {
      clearTimeout(timer);
      socket.off("data", onData);
      socket.off("error", onError);
      socket.off("close", onClose);
      if (error) reject(error);
      else if (frame) resolve(frame);
      else reject(new Error("No HTTP/2 frame decoded"));
    };
    socket.on("data", onData);
    socket.once("error", onError);
    socket.once("close", onClose);
  });
}

function concat(left: Uint8Array, right: Uint8Array): Buffer {
  return Buffer.concat([Buffer.from(left), Buffer.from(right)]);
}

async function waitUntil(predicate: () => boolean, timeoutMs = 1_000): Promise<void> {
  const start = Date.now();
  while (!predicate()) {
    if (Date.now() - start > timeoutMs) {
      throw new Error("Condition was not reached in time");
    }
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}
