import { readFileSync } from "node:fs";
import { createServer } from "node:net";
import { connect as connectTls } from "node:tls";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import {
  encodeRstStream,
  encodeSettings,
  encodeWindowUpdate,
  Http2SettingId,
} from "../../src/frame/control.js";
import { Http2ErrorCode } from "../../src/errors.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import { NodeHttp2Connection } from "../../src/runtime/node/connection.js";
import type { NodeHttp2Request } from "../../src/runtime/node/connection.js";

const FIXTURE = new URL("../fixtures/tls/", import.meta.url);
const KEY = readFileSync(new URL("server.key", FIXTURE));
const CERT = readFileSync(new URL("server.crt", FIXTURE));
const PREFACE = Buffer.from(HTTP2_CONNECTION_PREFACE);

function clientHeaders(streamId: number, encoder: HpackEncoder): Buffer {
  return Buffer.from(
    encodeFrame({
      type: 1,
      streamId,
      flags: 0x5,
      payload: encoder.encode([
        { name: ":method", value: "GET" },
        { name: ":scheme", value: "https" },
        { name: ":path", value: "/" },
      ]),
    }),
  );
}

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const fn of cleanups.splice(0)) await fn();
});

describe("TLS response body ownership (S7)", () => {
  it("does not retain caller body bytes in readyResponses after sendResponse returns", async () => {
    const markers = [0x11, 0x22, 0x33, 0x44, 0x55, 0x66];
    const bodies = markers.map((m) => Buffer.alloc(64 * 1024, m));
    let served = 0;
    let parked = 0;
    let connection!: NodeHttp2Connection;

    const net = createServer((plain) => {
      const { TLSSocket } = require("node:tls") as typeof import("node:tls");
      const socket = new TLSSocket(plain, {
        isServer: true,
        key: KEY,
        cert: CERT,
        ALPNProtocols: ["h2"],
      });
      plain.on("error", () => {});
      socket.on("error", () => {});
      connection = new NodeHttp2Connection(socket as never, {
        settings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 100 }],
        onRequestStream: (request: NodeHttp2Request, _body, current) => {
          const index = served++;
          const callerBody = bodies[index]!;
          current.sendResponse(request.streamId, 200, callerBody);
          callerBody.fill(0); // allowed immediately after sendResponse() returns
          const state = current as unknown as { readyResponses: { body: Uint8Array }[] };
          if (state.readyResponses.length > 0) {
            parked++;
            expect(state.readyResponses.every((e) => e.body[0] !== 0)).toBe(true);
          }
        },
      });
    });
    await new Promise<void>((resolve) => net.listen(0, "127.0.0.1", resolve));
    const port = (net.address() as { port: number }).port;
    const client = connectTls({
      port,
      host: "127.0.0.1",
      rejectUnauthorized: false,
      ALPNProtocols: ["h2"],
    });
    await new Promise<void>((resolve, reject) => {
      client.once("secureConnect", resolve);
      client.once("error", reject);
    });
    client.pause(); // Do not read: forces TLS + TCP backpressure (writeBlocked).
    cleanups.push(async () => {
      client.destroy();
      await new Promise<void>((resolve) => net.close(() => resolve()));
    });

    const encoder = new HpackEncoder();
    const frames = [PREFACE, encodeFrame(encodeSettings([]))];
    for (let i = 0; i < markers.length; i += 1) frames.push(clientHeaders(2 * i + 1, encoder));
    client.write(Buffer.concat(frames));
    await new Promise((r) => setTimeout(r, 150));

    expect(served).toBe(markers.length);
    expect(parked).toBeGreaterThan(0);

    const decoder = new FrameDecoder();
    const byStream = new Map<number, Set<number>>();
    client.on("data", (chunk) => {
      for (const frame of decoder.push(chunk)) {
        if (frame.type === 0 && frame.payload.byteLength > 0) {
          const set = byStream.get(frame.streamId) ?? new Set<number>();
          for (const b of frame.payload) set.add(b);

          byStream.set(frame.streamId, set);
          client.write(encodeFrame(encodeWindowUpdate(0, frame.payload.byteLength)));
          client.write(encodeFrame(encodeWindowUpdate(frame.streamId, frame.payload.byteLength)));
        }
      }
    });
    client.resume();
    await new Promise((r) => setTimeout(r, 600));

    for (let i = 0; i < markers.length; i += 1) {
      const set = byStream.get(2 * i + 1);
      expect(set).toBeDefined();
      expect([...set!]).toEqual([markers[i]]);
    }
  });

  it("releases Buffer body references on RST_STREAM and connection close", async () => {
    const body = Buffer.alloc(64 * 1024, 0x5a);
    let connection!: NodeHttp2Connection;
    const errors: Error[] = [];
    const net = createServer((plain) => {
      const { TLSSocket } = require("node:tls") as typeof import("node:tls");
      const socket = new TLSSocket(plain, {
        isServer: true,
        key: KEY,
        cert: CERT,
        ALPNProtocols: ["h2"],
      });
      plain.on("error", () => {});
      socket.on("error", () => {});
      connection = new NodeHttp2Connection(socket as never, {
        settings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 100 }],
        onError: (error) => errors.push(error),
        onRequestStream: (request, _body, current) => {
          current.sendResponse(request.streamId, 200, body);
          body.fill(0);
        },
      });
    });
    await new Promise<void>((resolve) => net.listen(0, "127.0.0.1", resolve));
    const port = (net.address() as { port: number }).port;
    const client = connectTls({
      port,
      host: "127.0.0.1",
      rejectUnauthorized: false,
      ALPNProtocols: ["h2"],
    });
    await new Promise<void>((resolve, reject) => {
      client.once("secureConnect", resolve);
      client.once("error", reject);
    });
    client.pause();
    cleanups.push(async () => {
      client.destroy();
      await new Promise<void>((resolve) => net.close(() => resolve()));
    });
    const encoder = new HpackEncoder();
    client.write(
      Buffer.concat([
        PREFACE,
        encodeFrame(encodeSettings([])),
        clientHeaders(1, encoder),
        clientHeaders(3, encoder),
      ]),
    );
    await new Promise((r) => setTimeout(r, 100));
    const state = connection as unknown as {
      readyResponses: { body: Uint8Array }[];
      responses: Map<number, { body: Uint8Array }>;
      queuedResponseBytes: number;
      readyResponseBytes: number;
    };
    expect(state.responses.size + state.readyResponses.length).toBeGreaterThan(0);
    // RST_STREAM stream 1, then close the connection entirely.
    client.write(encodeFrame(encodeRstStream(1, Http2ErrorCode.CANCEL)));
    await new Promise((r) => setTimeout(r, 80));
    expect(errors.map((e) => e.message)).toEqual([]);
    client.destroy();
    await new Promise((r) => setTimeout(r, 80));
    expect(state.readyResponses.length).toBe(0);
    expect(state.responses.size).toBe(0);
    expect(state.queuedResponseBytes).toBe(0);
    expect(state.readyResponseBytes).toBe(0);
  });
});
