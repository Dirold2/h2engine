import { connect } from "node:net";
import type { Socket } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { Http2ErrorCode } from "../../src/errors.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import { encodeSettings, Http2SettingId } from "../../src/frame/control.js";
import { Http2FrameType } from "../../src/frame/types.js";
import type { Http2Frame } from "../../src/frame/types.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import type { DecodedHeaderBlock } from "../../src/runtime/node/index.js";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";
import type { NodeHttp2Connection } from "../../src/runtime/node/index.js";

const requestFields = [
  { name: ":method", value: "GET" },
  { name: ":scheme", value: "http" },
  { name: ":path", value: "/" },
];

const sockets: Socket[] = [];
const servers: NodeHttp2Server[] = [];

afterEach(async () => {
  for (const socket of sockets.splice(0)) socket.destroy();
  await Promise.all(servers.splice(0).map((server) => server.close()));
});

describe("NodeHttp2Connection state machine integration", () => {
  it("tracks an opened client stream and its remote half-close", async () => {
    let connection: NodeHttp2Connection | undefined;
    let receivedResolve: (() => void) | undefined;
    const received = new Promise<void>((resolve) => {
      receivedResolve = resolve;
    });
    const server = new NodeHttp2Server({
      port: 0,
      onConnection(current) {
        connection = current;
      },
      onFrame(frame) {
        if (frame.type === Http2FrameType.HEADERS) receivedResolve?.();
      },
    });
    const { socket } = await connectClient(server);

    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5)));
    await received;

    expect(connection?.activeStreamCount).toBe(1);
    expect(connection?.lastAcceptedStreamId).toBe(1);
  });

  it("sends GOAWAY for a client-initiated even stream identifier", async () => {
    const { socket } = await connectClient(new NodeHttp2Server({ port: 0 }));
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 2, 0x5)));

    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    expect(readErrorCode(goaway)).toBe(Http2ErrorCode.PROTOCOL_ERROR);
  });

  it("sends GOAWAY for DATA on an idle stream", async () => {
    const { socket } = await connectClient(new NodeHttp2Server({ port: 0 }));
    socket.write(encodeFrame(frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(1))));

    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    expect(readErrorCode(goaway)).toBe(Http2ErrorCode.PROTOCOL_ERROR);
  });

  it("sends RST_STREAM for DATA after END_STREAM", async () => {
    const { socket } = await connectClient(new NodeHttp2Server({ port: 0 }));
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5)));
    await waitFor(() => socket.bytesRead > 0);
    socket.write(encodeFrame(frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(1))));

    const reset = await readFrame(socket);
    expect(reset.type).toBe(Http2FrameType.RST_STREAM);
    expect(readErrorCode(reset)).toBe(Http2ErrorCode.STREAM_CLOSED);
  });

  it("rejects interleaved frames while a header block awaits CONTINUATION", async () => {
    const { socket } = await connectClient(new NodeHttp2Server({ port: 0 }));
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0)));
    socket.write(encodeFrame(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8))));

    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    expect(readErrorCode(goaway)).toBe(Http2ErrorCode.PROTOCOL_ERROR);
  });

  it("continues processing sibling frames after a stream-level error", async () => {
    const { socket } = await connectClient(new NodeHttp2Server({ port: 0 }));
    socket.write(
      Buffer.concat([
        Buffer.from(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5))),
        Buffer.from(encodeFrame(frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(1)))),
        Buffer.from(encodeFrame(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8)))),
      ]),
    );

    const frames = await readFrames(socket, 2);
    expect(frames[0]?.type).toBe(Http2FrameType.RST_STREAM);
    expect(readErrorCode(frames[0]!)).toBe(Http2ErrorCode.STREAM_CLOSED);
    expect(frames[1]?.type).toBe(Http2FrameType.PING);
    expect(frames[1]!.flags & 0x1).toBe(0x1);
  });

  it("uses the highest accepted peer stream ID in graceful GOAWAY", async () => {
    let connection: NodeHttp2Connection | undefined;
    let resolveHeaders: (() => void) | undefined;
    const headersSeen = new Promise<void>((resolve) => {
      resolveHeaders = resolve;
    });
    const server = new NodeHttp2Server({
      port: 0,
      onConnection(current) {
        connection = current;
      },
      onFrame(frame) {
        if (frame.type === Http2FrameType.HEADERS) resolveHeaders?.();
      },
    });
    const { socket } = await connectClient(server);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 7, 0x4)));
    await headersSeen;
    connection?.close();

    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    expect(
      new DataView(
        goaway.payload.buffer,
        goaway.payload.byteOffset,
        goaway.payload.byteLength,
      ).getUint32(0, false) & 0x7fff_ffff,
    ).toBe(7);
  });

  it("does not include a refused stream ID in graceful GOAWAY", async () => {
    let connection: NodeHttp2Connection | undefined;
    const server = new NodeHttp2Server({
      port: 0,
      settings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 1 }],
      onConnection(current) {
        connection = current;
      },
    });
    const { socket } = await connectClient(server);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x4)));
    await waitFor(() => connection?.activeStreamCount === 1);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 3, 0x5)));

    const reset = await readFrame(socket);
    expect(reset.type).toBe(Http2FrameType.RST_STREAM);
    expect(readErrorCode(reset)).toBe(Http2ErrorCode.REFUSED_STREAM);
    expect(connection?.lastAcceptedStreamId).toBe(1);

    connection?.close();
    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    expect(
      new DataView(
        goaway.payload.buffer,
        goaway.payload.byteOffset,
        goaway.payload.byteLength,
      ).getUint32(0, false) & 0x7fff_ffff,
    ).toBe(1);
  });

  it("keeps active streams alive until their local and remote halves close", async () => {
    let connection: NodeHttp2Connection | undefined;
    const server = new NodeHttp2Server({
      port: 0,
      onConnection(current) {
        connection = current;
      },
    });
    const { socket } = await connectClient(server);

    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5)));
    await waitFor(() => connection?.activeStreamCount === 1);

    const closing = server.close();
    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    expect(connection?.isDraining).toBe(true);
    expect(connection?.activeStreamCount).toBe(1);
    expect(socket.destroyed).toBe(false);

    const ended = new Promise<void>((resolve) => socket.once("end", resolve));
    connection?.send(frame(Http2FrameType.HEADERS, 1, 0x5, Uint8Array.of(0x88)));
    const responseHeaders = await readFrame(socket);
    expect(responseHeaders.type).toBe(Http2FrameType.HEADERS);
    await ended;
    await closing;
    expect(connection?.activeStreamCount).toBe(0);
  });

  it("finishes an outbound header block before ending a draining connection", async () => {
    let connection: NodeHttp2Connection | undefined;
    let pingSeen = false;
    const server = new NodeHttp2Server({
      port: 0,
      onConnection(current) {
        connection = current;
      },
      onFrame(inbound) {
        if (inbound.type === Http2FrameType.PING) pingSeen = true;
      },
    });
    const { socket } = await connectClient(server);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5)));
    await waitFor(() => connection?.activeStreamCount === 1);

    const closing = server.close();
    expect((await readFrame(socket)).type).toBe(Http2FrameType.GOAWAY);
    const ended = new Promise<void>((resolve) => socket.once("end", resolve));
    connection!.send(frame(Http2FrameType.HEADERS, 1, 0x1, Uint8Array.of(0x88)));
    expect((await readFrame(socket)).type).toBe(Http2FrameType.HEADERS);
    expect(connection!.activeStreamCount).toBe(0);

    // Receiving a PING proves processing continues after END_STREAM; its ACK
    // must be flushed after CONTINUATION and before the socket is ended.
    socket.write(encodeFrame(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8))));
    await waitFor(() => pingSeen || socket.readableEnded);
    expect(socket.readableEnded).toBe(false);
    expect(connection!.isClosed).toBe(false);

    const continuation = readFrames(socket, 2);
    connection!.send(frame(Http2FrameType.CONTINUATION, 1, 0x4));
    expect((await continuation).map((reply) => reply.type)).toEqual([
      Http2FrameType.CONTINUATION,
      Http2FrameType.PING,
    ]);
    await ended;
    await closing;
  });

  it.each([Http2FrameType.PING, Http2FrameType.SETTINGS])(
    "defers automatic ACK type=%i until the outbound header block completes",
    async (type) => {
      let connection: NodeHttp2Connection | undefined;
      let controlSeen = false;
      const errors: Error[] = [];
      const server = new NodeHttp2Server({
        port: 0,
        onConnection(current) {
          connection = current;
        },
        onFrame(inbound) {
          if (inbound.type === type) controlSeen = true;
        },
        onError(error) {
          errors.push(error);
        },
      });
      const { socket } = await connectClient(server);
      controlSeen = false;
      socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5)));
      await waitFor(() => connection?.activeStreamCount === 1);
      connection!.send(frame(Http2FrameType.HEADERS, 1, 0x1, Uint8Array.of(0x88)));
      expect((await readFrame(socket)).type).toBe(Http2FrameType.HEADERS);

      const payload =
        type === Http2FrameType.PING ? Uint8Array.of(1, 2, 3, 4, 5, 6, 7, 8) : new Uint8Array();
      socket.write(encodeFrame(frame(type, 0, 0, payload)));
      await waitFor(() => controlSeen || errors.length > 0);
      expect(errors).toEqual([]);
      expect(controlSeen).toBe(true);

      const replies = readFrames(socket, 3);
      connection!.send(frame(Http2FrameType.CONTINUATION, 1, 0));
      connection!.send(frame(Http2FrameType.CONTINUATION, 1, 0x4));
      const frames = await replies;
      expect(frames.map((reply) => reply.type)).toEqual([
        Http2FrameType.CONTINUATION,
        Http2FrameType.CONTINUATION,
        type,
      ]);
      expect(frames[2]!.flags).toBe(0x1);
      expect(frames[2]!.payload).toEqual(payload);
    },
  );

  it("bounds deferred ACKs and preserves FIFO payloads across repeated header blocks", async () => {
    let connection: NodeHttp2Connection | undefined;
    let pings = 0;
    const errors: Error[] = [];
    const server = new NodeHttp2Server({
      port: 0,
      onConnection(current) {
        connection = current;
      },
      onFrame(inbound) {
        if (inbound.type === Http2FrameType.PING) pings += 1;
      },
      onError(error) {
        errors.push(error);
      },
    });
    const { socket } = await connectClient(server);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5)));
    await waitFor(() => connection?.activeStreamCount === 1);
    for (let round = 0; round < 2; round += 1) {
      connection!.send(frame(Http2FrameType.HEADERS, 1));
      await readFrame(socket);
      socket.write(
        Buffer.concat(
          Array.from({ length: 128 }, (_, index) =>
            Buffer.from(
              encodeFrame(
                frame(Http2FrameType.PING, 0, 0, Uint8Array.of(round, index, 0, 0, 0, 0, 0, 0)),
              ),
            ),
          ),
        ),
      );
      await waitFor(() => pings === (round + 1) * 128 || errors.length > 0);
      expect(errors).toEqual([]);
      const replies = readFrames(socket, 129);
      connection!.send(frame(Http2FrameType.CONTINUATION, 1, 0x4));
      const frames = await replies;
      expect(frames[0]!.type).toBe(Http2FrameType.CONTINUATION);
      for (let index = 0; index < 128; index += 1) {
        expect(frames[index + 1]!.type).toBe(Http2FrameType.PING);
        expect(frames[index + 1]!.flags).toBe(1);
        expect(frames[index + 1]!.payload).toEqual(Uint8Array.of(round, index, 0, 0, 0, 0, 0, 0));
      }
    }
    connection!.send(frame(Http2FrameType.HEADERS, 1));
    await readFrame(socket);
    const closed = new Promise<void>((resolve) => socket.once("close", () => resolve()));
    socket.write(
      Buffer.concat(
        Array.from({ length: 129 }, () =>
          Buffer.from(encodeFrame(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8)))),
        ),
      ),
    );
    await closed;
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ code: Http2ErrorCode.ENHANCE_YOUR_CALM });
  });

  it("defers graceful GOAWAY until END_HEADERS and refuses new streams immediately", async () => {
    let connection: NodeHttp2Connection | undefined;
    const errors: Error[] = [];
    const server = new NodeHttp2Server({
      port: 0,
      onConnection(current) {
        connection = current;
      },
      onError(error) {
        errors.push(error);
      },
    });
    const { socket } = await connectClient(server);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5)));
    await waitFor(() => connection?.activeStreamCount === 1);
    connection!.send(frame(Http2FrameType.HEADERS, 1, 0x1, Uint8Array.of(0x88)));
    await readFrame(socket);
    const closing = server.close();
    connection!.close(); // Repeated close must not enqueue another GOAWAY.
    expect(connection!.isDraining).toBe(true);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 3, 0x5)));
    await waitFor(() => errors.length > 0);
    expect(errors[0]).toMatchObject({ code: Http2ErrorCode.REFUSED_STREAM, streamId: 3 });
    expect(connection!.lastAcceptedStreamId).toBe(1);
    expect(socket.readableEnded).toBe(false);
    const ended = new Promise<void>((resolve) => socket.once("end", resolve));
    const replies = readFrames(socket, 3);
    connection!.send(frame(Http2FrameType.CONTINUATION, 1, 0x4));
    const frames = await replies;
    expect(frames.map((reply) => reply.type)).toEqual([
      Http2FrameType.CONTINUATION,
      Http2FrameType.GOAWAY,
      Http2FrameType.RST_STREAM,
    ]);
    expect(readErrorCode(frames[1]!)).toBe(Http2ErrorCode.NO_ERROR);
    expect(
      new DataView(frames[1]!.payload.buffer, frames[1]!.payload.byteOffset).getUint32(0),
    ).toBe(1);
    expect(frames[2]!.streamId).toBe(3);
    await ended;
    await closing;
  });

  it.each([1, 3])(
    "defers RST_STREAM on stream %i without interrupting outbound headers",
    async (streamId) => {
      let connection: NodeHttp2Connection | undefined;
      let pingSeen = false;
      const errors: Error[] = [];
      const server = new NodeHttp2Server({
        port: 0,
        onConnection(current) {
          connection = current;
        },
        onFrame(inbound) {
          if (inbound.type === Http2FrameType.PING) pingSeen = true;
        },
        onError(error) {
          errors.push(error);
        },
      });
      const { socket } = await connectClient(server);
      socket.write(
        Buffer.concat(
          [1, 3].map((id) => Buffer.from(encodeFrame(frame(Http2FrameType.HEADERS, id, 0x5)))),
        ),
      );
      await waitFor(() => connection?.activeStreamCount === 2);
      connection!.send(frame(Http2FrameType.HEADERS, 1));
      await readFrame(socket);
      // Register a persistent observer before triggering the error, so an early
      // RST_STREAM cannot be lost by a later readFrame call.
      const decoder = new FrameDecoder();
      const observed: Http2Frame[] = [];
      socket.on("data", (chunk: Buffer) => observed.push(...decoder.push(chunk)));
      socket.write(
        Buffer.concat([
          Buffer.from(encodeFrame(frame(Http2FrameType.DATA, streamId, 0, Uint8Array.of(1)))),
          Buffer.from(encodeFrame(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8)))),
        ]),
      );
      await waitFor(() => pingSeen);
      expect(errors).toHaveLength(1);
      expect(errors[0]).toMatchObject({ code: Http2ErrorCode.STREAM_CLOSED, streamId });
      expect(connection!.activeStreamCount).toBe(1);
      connection!.send(frame(Http2FrameType.CONTINUATION, 1, 0x4));
      await waitFor(() => observed.length === 3);
      expect(observed.map((reply) => reply.type)).toEqual([
        Http2FrameType.CONTINUATION,
        Http2FrameType.RST_STREAM,
        Http2FrameType.PING,
      ]);
      expect(observed[1]!.streamId).toBe(streamId);
      expect(readErrorCode(observed[1]!)).toBe(Http2ErrorCode.STREAM_CLOSED);
      expect(connection!.isClosed).toBe(false);
    },
  );

  it("aborts on a connection error rather than interleaving GOAWAY into outbound headers", async () => {
    let connection: NodeHttp2Connection | undefined;
    const errors: Error[] = [];
    const server = new NodeHttp2Server({
      port: 0,
      onConnection(current) {
        connection = current;
      },
      onError(error) {
        errors.push(error);
      },
    });
    const { socket } = await connectClient(server);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5)));
    await waitFor(() => connection?.activeStreamCount === 1);
    connection!.send(frame(Http2FrameType.HEADERS, 1));
    await readFrame(socket);
    const observed: Http2Frame[] = [];
    const decoder = new FrameDecoder();
    socket.on("data", (chunk: Buffer) => observed.push(...decoder.push(chunk)));
    const closed = new Promise<void>((resolve) => socket.once("close", () => resolve()));
    socket.write(encodeFrame(frame(Http2FrameType.DATA, 5)));
    await closed;
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ code: Http2ErrorCode.PROTOCOL_ERROR });
    expect(observed).toEqual([]);
    expect(() => connection!.send(frame(Http2FrameType.CONTINUATION, 1, 0x4))).toThrow();
  });

  it.each(["close", "reset"] as const)("bounds %s together with deferred ACKs", async (action) => {
    let connection: NodeHttp2Connection | undefined;
    let pings = 0;
    const errors: Error[] = [];
    const server = new NodeHttp2Server({
      port: 0,
      onConnection(current) {
        connection = current;
      },
      onFrame(inbound) {
        if (inbound.type === Http2FrameType.PING) pings += 1;
      },
      onError(error) {
        errors.push(error);
      },
    });
    const { socket } = await connectClient(server);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5)));
    await waitFor(() => connection?.activeStreamCount === 1);
    connection!.send(frame(Http2FrameType.HEADERS, 1));
    await readFrame(socket);
    socket.write(
      Buffer.concat(
        Array.from({ length: 128 }, () =>
          Buffer.from(encodeFrame(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8)))),
        ),
      ),
    );
    await waitFor(() => pings === 128);
    const decoder = new FrameDecoder();
    const observed: Http2Frame[] = [];
    socket.on("data", (chunk: Buffer) => observed.push(...decoder.push(chunk)));
    const closed = new Promise<void>((resolve) => socket.once("close", () => resolve()));
    if (action === "close") expect(() => connection!.close()).not.toThrow();
    else socket.write(encodeFrame(frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(1))));
    await closed;
    expect(errors.at(-1)).toMatchObject({ code: Http2ErrorCode.ENHANCE_YOUR_CALM });
    expect(errors).toHaveLength(action === "close" ? 1 : 2);
    expect(observed).toEqual([]);
  });

  it("applies the shutdown deadline while graceful GOAWAY waits for CONTINUATION", async () => {
    let connection: NodeHttp2Connection | undefined;
    const server = new NodeHttp2Server({
      port: 0,
      shutdownTimeoutMs: 30,
      onConnection(current) {
        connection = current;
      },
    });
    const { socket } = await connectClient(server);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x5)));
    await waitFor(() => connection?.activeStreamCount === 1);
    connection!.send(frame(Http2FrameType.HEADERS, 1, 0x1));
    await readFrame(socket);
    const closed = new Promise<void>((resolve) => socket.once("close", () => resolve()));
    await server.close();
    await closed;
    await waitFor(() => connection!.isClosed);
    expect(socket.destroyed).toBe(true);
  });

  it("force-closes streams after the configured graceful-shutdown deadline", async () => {
    const server = new NodeHttp2Server({ port: 0, shutdownTimeoutMs: 30 });
    const { socket } = await connectClient(server);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x4)));

    const socketClosed = new Promise<void>((resolve) => socket.once("close", () => resolve()));
    const closing = server.close();
    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    await closing;
    await socketClosed;
    expect(socket.destroyed).toBe(true);
  });

  it("consumes CONTINUATION after refusing a stream without closing sibling streams", async () => {
    const { socket } = await connectClient(
      new NodeHttp2Server({
        port: 0,
        settings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 1 }],
      }),
    );
    const replies = readFrames(socket, 2);
    socket.write(
      Buffer.concat([
        Buffer.from(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x4))),
        Buffer.from(encodeFrame(frame(Http2FrameType.HEADERS, 3))),
        Buffer.from(encodeFrame(frame(Http2FrameType.CONTINUATION, 3))),
        Buffer.from(encodeFrame(frame(Http2FrameType.CONTINUATION, 3, 0x4))),
        Buffer.from(encodeFrame(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8)))),
      ]),
    );
    const [reset, ack] = await replies;
    expect(reset!.type).toBe(Http2FrameType.RST_STREAM);
    expect(reset!.streamId).toBe(3);
    expect(readErrorCode(reset!)).toBe(Http2ErrorCode.REFUSED_STREAM);
    expect(ack!.type).toBe(Http2FrameType.PING);
    expect(ack!.flags & 1).toBe(1);
  });

  it.each([
    [0x8, new Uint8Array(), Http2ErrorCode.FRAME_SIZE_ERROR],
    [0x20, new Uint8Array(4), Http2ErrorCode.FRAME_SIZE_ERROR],
    [0x8, Uint8Array.of(1), Http2ErrorCode.PROTOCOL_ERROR],
  ] as const)(
    "sends GOAWAY for malformed HEADERS flags=%i payload=%j",
    async (flags, payload, code) => {
      const { socket } = await connectClient(new NodeHttp2Server({ port: 0 }));
      const reply = readFrame(socket);
      socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, flags, payload)));
      const goaway = await reply;
      expect(goaway.type).toBe(Http2FrameType.GOAWAY);
      expect(readErrorCode(goaway)).toBe(code);
    },
  );

  it("resets a stream with a self-dependent HEADERS priority section", async () => {
    const payload = Uint8Array.of(0x80, 0, 0, 1, 15);
    const { socket } = await connectClient(new NodeHttp2Server({ port: 0 }));
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 0x24, payload)));

    const reset = await readFrame(socket);
    expect(reset.type).toBe(Http2FrameType.RST_STREAM);
    expect(readErrorCode(reset)).toBe(Http2ErrorCode.PROTOCOL_ERROR);
  });
});

describe("Node header-block integration", () => {
  it("decodes fragmented TCP input and coalesced CONTINUATION frames once", async () => {
    const blocks: DecodedHeaderBlock[] = [];
    const { socket } = await connectClient(
      new NodeHttp2Server({
        port: 0,
        onHeaders: (b) => {
          blocks.push(b);
        },
      }),
    );
    const encoder = new HpackEncoder();
    const headers = [...requestFields, { name: "x-test", value: "fragmented" }];
    const block = encoder.encode(headers);
    const wire = encodeFrame(frame(Http2FrameType.HEADERS, 1, 1, block.slice(0, 2)));
    socket.write(wire.slice(0, 4));
    socket.write(
      Buffer.concat([
        wire.slice(4),
        encodeFrame(frame(Http2FrameType.CONTINUATION, 1, 0, block.slice(2, 3))),
        encodeFrame(frame(Http2FrameType.CONTINUATION, 1, 4, block.slice(3))),
      ]),
    );
    await waitFor(() => blocks.length === 1);
    expect(blocks[0]).toEqual({ streamId: 1, endStream: true, headers });
  });

  it.each([false, true])("decompresses a refused block, split=%s", async (split) => {
    const blocks: DecodedHeaderBlock[] = [];
    let connection: NodeHttp2Connection | undefined;
    const { socket } = await connectClient(
      new NodeHttp2Server({
        port: 0,
        settings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 1 }],
        onConnection: (c) => {
          connection = c;
        },
        onHeaders: (b) => {
          blocks.push(b);
        },
      }),
    );
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 4)));
    await waitFor(() => blocks.length === 1);
    const encoder = new HpackEncoder();
    const headers = [...requestFields, { name: "x-shared", value: "from-refused-stream" }];
    const encoded = encoder.encode(headers);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 3, split ? 0 : 4, encoded)));
    expect((await readFrame(socket)).type).toBe(Http2FrameType.RST_STREAM);
    if (split) socket.write(encodeFrame(frame(Http2FrameType.CONTINUATION, 3, 4)));
    connection!.send(frame(Http2FrameType.RST_STREAM, 1, 0, new Uint8Array(4)));
    await readFrame(socket);
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 5, 5, encoder.encode(headers))));
    await waitFor(() => blocks.length === 2);
    expect(blocks[1]?.headers).toEqual(headers);
    expect(blocks.map((b) => b.streamId)).toEqual([1, 5]);
  });

  it.each([false, true])(
    "decodes rejected self-dependent priority blocks, split=%s",
    async (split) => {
      const blocks: DecodedHeaderBlock[] = [];
      const { socket } = await connectClient(
        new NodeHttp2Server({
          port: 0,
          onHeaders: (b) => {
            blocks.push(b);
          },
        }),
      );
      const encoder = new HpackEncoder();
      const headers = [...requestFields, { name: "x-shared", value: "from-invalid-priority" }];
      socket.write(
        encodeFrame(
          frame(
            Http2FrameType.HEADERS,
            1,
            32 | (split ? 0 : 4),
            Uint8Array.of(0, 0, 0, 1, 0, ...encoder.encode(headers)),
          ),
        ),
      );
      expect((await readFrame(socket)).type).toBe(Http2FrameType.RST_STREAM);
      if (split) socket.write(encodeFrame(frame(Http2FrameType.CONTINUATION, 1, 4)));
      socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 3, 5, encoder.encode(headers))));
      await waitFor(() => blocks.length === 1);
      expect(blocks[0]?.headers).toEqual(headers);
      expect(blocks[0]?.streamId).toBe(3);
    },
  );

  it("maps malformed HPACK to connection COMPRESSION_ERROR", async () => {
    const { socket } = await connectClient(new NodeHttp2Server({ port: 0 }));
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 4, Uint8Array.of(0x80))));
    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    expect(readErrorCode(goaway)).toBe(Http2ErrorCode.COMPRESSION_ERROR);
  });

  it("rejects oversized compressed blocks before HPACK decoding", async () => {
    const { socket } = await connectClient(new NodeHttp2Server({ port: 0, maxHeaderBlockSize: 1 }));
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 4, Uint8Array.of(0x82, 0x82))));
    const goaway = await readFrame(socket);
    expect(readErrorCode(goaway)).toBe(Http2ErrorCode.ENHANCE_YOUR_CALM);
  });

  it("enforces a reduced table limit only after the initial SETTINGS ACK", async () => {
    const blocks: DecodedHeaderBlock[] = [];
    const { socket } = await connectClient(
      new NodeHttp2Server({
        port: 0,
        settings: [{ id: Http2SettingId.HEADER_TABLE_SIZE, value: 0 }],
        onHeaders: (b) => {
          blocks.push(b);
        },
      }),
    );
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 4, Uint8Array.of(0x82, 0x86, 0x84))));
    await waitFor(() => blocks.length === 1);
    socket.write(
      Buffer.concat([
        encodeFrame(encodeSettings([], true)),
        encodeFrame(frame(Http2FrameType.HEADERS, 3, 4, Uint8Array.of(0x82, 0x86, 0x84))),
      ]),
    );
    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    expect(readErrorCode(goaway)).toBe(Http2ErrorCode.COMPRESSION_ERROR);
  });

  it("accepts the required table reduction after SETTINGS ACK", async () => {
    const blocks: DecodedHeaderBlock[] = [];
    const { socket } = await connectClient(
      new NodeHttp2Server({
        port: 0,
        settings: [{ id: Http2SettingId.HEADER_TABLE_SIZE, value: 0 }],
        onHeaders: (b) => {
          blocks.push(b);
        },
      }),
    );
    socket.write(
      Buffer.concat([
        encodeFrame(encodeSettings([], true)),
        encodeFrame(frame(Http2FrameType.HEADERS, 1, 4, Uint8Array.of(0x20, 0x82, 0x86, 0x84))),
      ]),
    );
    await waitFor(() => blocks.length === 1);
    expect(blocks[0]?.headers).toEqual(requestFields);
  });

  it("treats invalid compression on refused streams as a connection error", async () => {
    const { socket } = await connectClient(
      new NodeHttp2Server({
        port: 0,
        settings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 0 }],
      }),
    );
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 4, Uint8Array.of(0x80))));
    const goaway = await readFrame(socket);
    expect(goaway.type).toBe(Http2FrameType.GOAWAY);
    expect(readErrorCode(goaway)).toBe(Http2ErrorCode.COMPRESSION_ERROR);
  });

  it("does not revoke a newer table allowance when an older SETTINGS is ACKed", async () => {
    const blocks: DecodedHeaderBlock[] = [];
    let connection: NodeHttp2Connection | undefined;
    const { socket } = await connectClient(
      new NodeHttp2Server({
        port: 0,
        onConnection: (c) => {
          connection = c;
        },
        onHeaders: (b) => {
          blocks.push(b);
        },
      }),
    );
    socket.write(encodeFrame(encodeSettings([], true)));
    connection!.send(encodeSettings([{ id: Http2SettingId.HEADER_TABLE_SIZE, value: 0 }]));
    connection!.send(encodeSettings([{ id: Http2SettingId.HEADER_TABLE_SIZE, value: 8192 }]));
    await readFrames(socket, 2);
    const encoder = new HpackEncoder();
    encoder.setMaxTableSize(0);
    encoder.setMaxTableSize(8192);
    const headers = [...requestFields, { name: "x-size", value: "updated-before-ack" }];
    socket.write(encodeFrame(frame(Http2FrameType.HEADERS, 1, 4, encoder.encode(headers))));
    await waitFor(() => blocks.length === 1);
    socket.write(
      Buffer.concat([
        encodeFrame(encodeSettings([], true)),
        encodeFrame(frame(Http2FrameType.HEADERS, 3, 4, encoder.encode(headers))),
        encodeFrame(encodeSettings([], true)),
        encodeFrame(frame(Http2FrameType.HEADERS, 5, 4, encoder.encode(headers))),
      ]),
    );
    await waitFor(() => blocks.length === 3);
    expect(blocks.map((b) => b.headers)).toEqual([headers, headers, headers]);
  });
});

describe("Node request validation", () => {
  it.each([
    {
      label: "missing pseudo-headers",
      fields: [{ name: "x-test", value: "shared" }],
      flags: 5,
      data: undefined,
    },
    {
      label: "empty body with nonzero length",
      fields: [...requestFields, { name: "content-length", value: "1" }],
      flags: 5,
      data: undefined,
    },
    {
      label: "DATA underrun",
      fields: [...requestFields, { name: "content-length", value: "2" }],
      flags: 4,
      data: frame(Http2FrameType.DATA, 1, 1, Uint8Array.of(42)),
    },
    {
      label: "DATA overrun before END_STREAM",
      fields: [...requestFields, { name: "content-length", value: "0" }],
      flags: 4,
      data: frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(42)),
    },
    {
      label: "pseudo-header in trailers",
      fields: requestFields,
      flags: 4,
      data: frame(Http2FrameType.HEADERS, 1, 5, Uint8Array.of(0x82)),
    },
  ])("resets only the malformed request: $label", async ({ fields, flags, data }) => {
    const blocks: DecodedHeaderBlock[] = [];
    const { socket } = await connectClient(
      new NodeHttp2Server({
        port: 0,
        onHeaders: (b) => {
          blocks.push(b);
        },
      }),
    );
    const encoder = new HpackEncoder();
    const bad = encodeFrame(frame(Http2FrameType.HEADERS, 1, flags, encoder.encode(fields)));
    // Reuse dynamic entries from the rejected request on the sibling stream.
    const goodFields = [...requestFields, { name: "x-test", value: "shared" }];
    const sibling = encodeFrame(frame(Http2FrameType.HEADERS, 3, 5, encoder.encode(goodFields)));
    socket.write(
      Buffer.concat([
        bad,
        ...(data ? [encodeFrame(data)] : []),
        sibling,
        encodeFrame(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8))),
      ]),
    );
    const replies = await readFrames(socket, 2);
    expect(replies.map((f) => f.type)).toEqual([Http2FrameType.RST_STREAM, Http2FrameType.PING]);
    expect(replies[0]?.streamId).toBe(1);
    expect(readErrorCode(replies[0]!)).toBe(Http2ErrorCode.PROTOCOL_ERROR);
    expect(blocks.find((b) => b.streamId === 3)?.headers).toEqual(goodFields);
  });

  it.each([false, true])("accepts exact unpadded content length, trailers=%s", async (trailers) => {
    let dataSeen = 0;
    const blocks: DecodedHeaderBlock[] = [];
    const { socket } = await connectClient(
      new NodeHttp2Server({
        port: 0,
        onHeaders: (b) => {
          blocks.push(b);
        },
        onFrame: (f) => {
          if (f.type === Http2FrameType.DATA) dataSeen++;
        },
      }),
    );
    const encoder = new HpackEncoder();
    const initial = encoder.encode([...requestFields, { name: "content-length", value: "2" }]);
    socket.write(
      Buffer.concat([
        encodeFrame(frame(Http2FrameType.HEADERS, 1, 0, initial.slice(0, 1))),
        encodeFrame(frame(Http2FrameType.CONTINUATION, 1, 4, initial.slice(1))),
        encodeFrame(
          frame(Http2FrameType.DATA, 1, 8 | (trailers ? 0 : 1), Uint8Array.of(3, 65, 66, 0, 0, 0)),
        ),
        ...(trailers
          ? [
              encodeFrame(
                frame(
                  Http2FrameType.HEADERS,
                  1,
                  5,
                  encoder.encode([{ name: "x-end", value: "yes" }]),
                ),
              ),
            ]
          : []),
        encodeFrame(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8))),
      ]),
    );
    const received = await readFrames(socket, 3);
    expect(received.some((f) => f.type === Http2FrameType.PING)).toBe(true);
    expect(dataSeen).toBe(1);
    expect(blocks).toHaveLength(trailers ? 2 : 1);
  });

  it("does not convert application callback exceptions into protocol errors", async () => {
    const errors: Error[] = [];
    const { socket } = await connectClient(
      new NodeHttp2Server({
        port: 0,
        onHeaders: () => {
          throw new Error("application headers");
        },
        onFrame: (f) => {
          if (f.type === Http2FrameType.HEADERS) throw new Error("application frame");
        },
        onError: (error) => {
          errors.push(error);
        },
      }),
    );
    socket.write(
      Buffer.concat([
        encodeFrame(frame(Http2FrameType.HEADERS, 1, 5)),
        encodeFrame(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8))),
      ]),
    );
    expect((await readFrame(socket)).type).toBe(Http2FrameType.PING);
    expect(errors.map((e) => e.message)).toEqual(["application headers", "application frame"]);
  });
});

function frame(
  type: Http2FrameType,
  streamId: number,
  flags = 0,
  payload: Uint8Array = type === Http2FrameType.HEADERS
    ? Uint8Array.of(0x82, 0x86, 0x84)
    : new Uint8Array(),
): Http2Frame {
  return { type, streamId, flags, payload };
}

async function connectClient(server: NodeHttp2Server): Promise<{ socket: Socket }> {
  servers.push(server);
  const address = await server.listen();
  const socket = connect(address.port, address.address);
  sockets.push(socket);
  await new Promise<void>((resolve, reject) => {
    socket.once("connect", resolve);
    socket.once("error", reject);
  });
  await readFrame(socket); // server SETTINGS
  socket.write(
    Buffer.concat([
      Buffer.from(HTTP2_CONNECTION_PREFACE),
      Buffer.from(encodeFrame(encodeSettings())),
    ]),
  );
  const ack = await readFrame(socket);
  if (ack.type !== Http2FrameType.SETTINGS || (ack.flags & 1) === 0) {
    throw new Error("Expected SETTINGS ACK from server");
  }
  return { socket };
}

function readFrame(socket: Socket, timeoutMs = 1_000): Promise<Http2Frame> {
  const decoder = new FrameDecoder();
  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => finish(new Error("Timed out waiting for frame")), timeoutMs);
    const onData = (chunk: Buffer): void => {
      try {
        const frames = decoder.push(chunk);
        if (frames.length > 0) finish(undefined, frames[0]);
      } catch (error) {
        finish(error instanceof Error ? error : new Error(String(error)));
      }
    };
    const onClose = (): void => finish(new Error("Socket closed before frame"));
    const onError = (error: Error): void => finish(error);
    const finish = (error?: Error, value?: Http2Frame): void => {
      clearTimeout(timer);
      socket.off("data", onData);
      socket.off("close", onClose);
      socket.off("error", onError);
      if (error) reject(error);
      else if (value) resolve(value);
      else reject(new Error("No frame decoded"));
    };
    socket.on("data", onData);
    socket.once("close", onClose);
    socket.once("error", onError);
  });
}

function readFrames(socket: Socket, count: number, timeoutMs = 1_000): Promise<Http2Frame[]> {
  const decoder = new FrameDecoder();
  const queue: Http2Frame[] = [];
  return new Promise((resolve, reject) => {
    const timer = setTimeout(
      () => finish(new Error("Timed out waiting for HTTP/2 frames")),
      timeoutMs,
    );
    const onData = (chunk: Buffer): void => {
      try {
        queue.push(...decoder.push(chunk));
        if (queue.length >= count) finish(undefined, queue.slice(0, count));
      } catch (error) {
        finish(error instanceof Error ? error : new Error(String(error)));
      }
    };
    const onClose = (): void => finish(new Error("Socket closed before expected frames arrived"));
    const onError = (error: Error): void => finish(error);
    const finish = (error?: Error, frames?: Http2Frame[]): void => {
      clearTimeout(timer);
      socket.off("data", onData);
      socket.off("close", onClose);
      socket.off("error", onError);
      if (error) reject(error);
      else if (frames) resolve(frames);
      else reject(new Error("No HTTP/2 frames decoded"));
    };
    socket.on("data", onData);
    socket.once("close", onClose);
    socket.once("error", onError);
  });
}

function readErrorCode(frame: Http2Frame): number {
  const offset = frame.type === Http2FrameType.GOAWAY ? 4 : 0;
  return new DataView(
    frame.payload.buffer,
    frame.payload.byteOffset,
    frame.payload.byteLength,
  ).getUint32(offset, false);
}

async function waitFor(predicate: () => boolean, timeoutMs = 1_000): Promise<void> {
  const start = Date.now();
  while (!predicate()) {
    if (Date.now() - start > timeoutMs) throw new Error("Condition timed out");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}
