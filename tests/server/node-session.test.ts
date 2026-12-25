import { connect as connectTcp } from "node:net";
import { connect as connectHttp2 } from "node:http2";
import type { ClientHttp2Session } from "node:http2";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import {
  decodeGoaway,
  decodePing,
  decodeSettings,
  encodePing,
  encodeSettings,
  Http2SettingId,
} from "../../src/frame/control.js";
import { Http2ErrorCode } from "../../src/errors.js";
import { Http2FrameType } from "../../src/frame/types.js";
import type { Http2Frame } from "../../src/frame/types.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import { NodeHttp2Connection } from "../../src/runtime/node/connection.js";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";
import type {
  Http2SessionGoawayPayload,
  Http2SessionPingPayload,
  Http2SessionSettings,
} from "../../src/runtime/node/index.js";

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

interface TestClient {
  readonly socket: ReturnType<typeof connectTcp>;
  readonly frames: Http2Frame[];
  readonly connection: NodeHttp2Connection;
  readonly errors: Error[];
}

async function rawClient(
  onConnection?: (connection: NodeHttp2Connection) => void,
): Promise<TestClient> {
  let connection: NodeHttp2Connection | undefined;
  const errors: Error[] = [];
  const server = new NodeHttp2Server({
    port: 0,
    host: "127.0.0.1",
    onError(error) {
      errors.push(error);
    },
    onConnection(current) {
      connection = current;
      onConnection?.(current);
    },
  });
  const address = await server.listen();
  const socket = connectTcp(address.port, address.address);
  const decoder = new FrameDecoder();
  const frames: Http2Frame[] = [];
  socket.on("data", (chunk: Buffer) => frames.push(...decoder.push(chunk)));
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
  await wait(() => frames.filter((f) => f.type === Http2FrameType.SETTINGS).length === 2);
  // ACK the server's initial SETTINGS so its ACK queue is in sync.
  socket.write(encodeFrame(encodeSettings([], true)));
  return { socket, frames, connection: connection!, errors };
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

describe("Node HTTP/2 Session API", () => {
  it("settings() sends SETTINGS and resolves on ACK with localSettings event", async () => {
    const localEvents: Http2SessionSettings[] = [];
    const { socket, frames, connection } = await rawClient((session) => {
      session.on("localSettings", (settings) => localEvents.push(settings));
    });
    const promise = connection.settings([
      { id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 7 },
      { id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 131_072 },
    ]);
    await wait(() =>
      frames.some(
        (f) =>
          f.type === Http2FrameType.SETTINGS &&
          (f.flags & 1) === 0 &&
          f.streamId === 0 &&
          decodeSettings(f).settings.length === 2,
      ),
    );
    const sent = frames.find(
      (f) =>
        f.type === Http2FrameType.SETTINGS &&
        (f.flags & 1) === 0 &&
        decodeSettings(f).settings.length === 2,
    )!;
    expect(decodeSettings(sent).settings).toEqual([
      { id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 7 },
      { id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 131_072 },
    ]);
    socket.write(encodeFrame(encodeSettings([], true)));
    await promise;
    expect(localEvents.at(-1)).toMatchObject({ 3: 7, 4: 131_072 });
    expect(connection.state.localSettings).toMatchObject({ 3: 7, 4: 131_072 });
    expect(connection.state.status).toBe("open");
    expect(connection.state.prefaceComplete).toBe(true);
  });

  it("emits remoteSettings and exposes flow-control state", async () => {
    const remoteEvents: Http2SessionSettings[] = [];
    const { socket, frames, connection } = await rawClient((session) => {
      session.on("remoteSettings", (settings) => remoteEvents.push(settings));
    });
    socket.write(
      encodeFrame(
        encodeSettings([
          { id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 32_768 },
          { id: Http2SettingId.MAX_FRAME_SIZE, value: 32_768 },
        ]),
      ),
    );
    await wait(() => remoteEvents.length > 1);
    expect(remoteEvents.at(-1)).toMatchObject({ 4: 32_768, 5: 32_768 });
    expect(connection.remoteSettings).toMatchObject({ 4: 32_768, 5: 32_768 });
    expect(connection.state.flowControl.connectionSendWindow).toBe(65_535);
    expect(connection.state.flowControl.connectionReceiveWindow).toBe(65_535);
  });

  it("ping() resolves on ACK, emits ping events, and supports concurrent pings", async () => {
    const pings: Http2SessionPingPayload[] = [];
    const { socket, frames, connection } = await rawClient((session) => {
      session.on("ping", (payload) => pings.push(payload));
    });
    const first = new Uint8Array([1, 2, 3, 4, 5, 6, 7, 8]);
    const second = new Uint8Array([8, 7, 6, 5, 4, 3, 2, 1]);
    const p1 = connection.ping(first);
    const p2 = connection.ping(second);
    await wait(
      () =>
        frames.filter((f) => f.type === Http2FrameType.PING && (f.flags & 1) === 0).length === 2,
    );
    socket.write(encodeFrame(encodePing(second, true)));
    socket.write(encodeFrame(encodePing(first, true)));
    expect(Buffer.from(await p1).equals(Buffer.from(first))).toBe(true);
    expect(Buffer.from(await p2).equals(Buffer.from(second))).toBe(true);
    expect(pings.filter((p) => p.ack).map((p) => p.opaqueData.toString("hex"))).toEqual([
      Buffer.from(second).toString("hex"),
      Buffer.from(first).toString("hex"),
    ]);
  });

  it("ping() rejects on timeout", async () => {
    const { connection } = await rawClient();
    await expect(connection.ping(new Uint8Array(8), 25)).rejects.toThrow("PING timed out");
  });

  it("goaway() sends explicit lastStreamID, error code and debug data", async () => {
    const { socket, frames, connection } = await rawClient();
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === Http2FrameType.SETTINGS && (f.flags & 1) !== 0));
    const errors: Error[] = [];
    connection.on("error", (error) => errors.push(error));
    connection.goaway(1, Http2ErrorCode.ENHANCE_YOUR_CALM, new TextEncoder().encode("bye"));
    await wait(() => frames.some((f) => f.type === Http2FrameType.GOAWAY));
    const goaway = decodeGoaway(frames.find((f) => f.type === Http2FrameType.GOAWAY)!);
    expect(goaway.lastStreamId).toBe(1);
    expect(goaway.errorCode).toBe(Http2ErrorCode.ENHANCE_YOUR_CALM);
    expect(new TextDecoder().decode(goaway.debugData)).toBe("bye");
    expect(connection.state.status === "draining" || connection.state.status === "closed").toBe(
      true,
    );
    expect(errors).toEqual([]);
  });

  it("emits goaway, close and error events and rejects pending operations", async () => {
    const goaways: Http2SessionGoawayPayload[] = [];
    const errors: Error[] = [];
    let closes = 0;
    const { socket, connection } = await rawClient((session) => {
      session.on("goaway", (payload) => goaways.push(payload));
      session.on("close", () => {
        closes += 1;
      });
      session.on("error", (error) => errors.push(error));
    });
    socket.write(
      encodeFrame({
        type: Http2FrameType.GOAWAY,
        streamId: 0,
        flags: 0,
        payload: new Uint8Array([0, 0, 0, 3, 0, 0, 0, 0]),
      }),
    );
    await wait(() => goaways.length === 1);
    expect(goaways[0]).toMatchObject({ lastStreamId: 3, errorCode: 0 });

    const pendingSettings = connection.settings([
      { id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 42 },
    ]);
    const pendingPing = connection.ping();
    socket.destroy();
    await expect(pendingSettings).rejects.toThrow("Connection closed");
    await expect(pendingPing).rejects.toThrow("Connection closed");
    await wait(() => closes === 1);
    expect(connection.state.status).toBe("closed");
    expect(errors.some((error) => error.message.includes("ECONNRESET"))).toBe(true);
  });

  it("interoperates with node:http2 client settings(), ping() and goaway()", async () => {
    const remoteEvents: Http2SessionSettings[] = [];
    const pingEvents: Http2SessionPingPayload[] = [];
    const goawayEvents: Http2SessionGoawayPayload[] = [];
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      onConnection(connection) {
        connection.on("remoteSettings", (settings) => remoteEvents.push(settings));
        connection.on("ping", (payload) => pingEvents.push(payload));
        connection.on("goaway", (payload) => goawayEvents.push(payload));
      },
    });
    server.on("request", (_req, res) => res.end("ok"));
    const address = await server.listen();
    cleanups.push(async () => {
      await server.close();
    });

    const client: ClientHttp2Session = connectHttp2(`http://127.0.0.1:${address.port}`);
    cleanups.push(async () => {
      client.destroy();
    });
    await new Promise<void>((resolve, reject) => {
      client.once("connect", resolve);
      client.once("error", reject);
    });
    await new Promise<void>((resolve, reject) => {
      client.settings({ maxConcurrentStreams: 11 }, (error) => (error ? reject(error) : resolve()));
    });
    await new Promise<void>((resolve, reject) => {
      client.ping((error) => (error ? reject(error) : resolve()));
    });
    expect(remoteEvents.at(-1)).toMatchObject({ [Http2SettingId.MAX_CONCURRENT_STREAMS]: 11 });
    expect(pingEvents.some((p) => !p.ack)).toBe(true);

    client.goaway(0, Http2ErrorCode.NO_ERROR);
    await wait(() => goawayEvents.length === 1);
    expect(goawayEvents[0]).toMatchObject({ lastStreamId: 0, errorCode: 0 });
  });
});
