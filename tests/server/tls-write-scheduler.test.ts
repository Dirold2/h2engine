import { EventEmitter } from "node:events";
import { describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import {
  encodeRstStream,
  encodeSettings,
  encodeWindowUpdate,
  Http2SettingId,
} from "../../src/frame/control.js";
import { Http2ErrorCode } from "../../src/errors.js";
import type { Http2Frame } from "../../src/frame/types.js";
import { HpackDecoder } from "../../src/hpack/decoder.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import { NodeHttp2Connection } from "../../src/runtime/node/connection.js";

class FakeTlsSocket extends EventEmitter {
  readonly written: Buffer[] = [];
  readonly callbacks: (() => void)[] = [];
  writableLength = 0;
  destroyed = false;
  blocked = false;
  corks = 0;
  uncorks = 0;

  write(chunk: Uint8Array, callback?: () => void): boolean {
    this.written.push(Buffer.from(chunk));
    this.writableLength += chunk.byteLength;
    if (callback) this.callbacks.push(callback);
    return !this.blocked;
  }

  cork(): void {
    this.corks += 1;
  }

  uncork(): void {
    this.uncorks += 1;
  }

  end(): void {}

  destroy(): void {
    this.destroyed = true;
  }

  drain(): void {
    this.blocked = false;
    const callbacks = this.callbacks.splice(0);
    this.writableLength = 0;
    for (const cb of callbacks) cb();
    this.emit("drain");
  }
}

function clientHeaders(streamId: number, encoder: HpackEncoder): Buffer {
  return Buffer.from(
    encodeFrame({
      type: 1,
      streamId,
      flags: 0x5,
      payload: encoder.encode([
        { name: ":method", value: "GET" },
        { name: ":scheme", value: "http" },
        { name: ":path", value: "/" },
      ]),
    }),
  );
}

function responseBytes(body: Uint8Array): Uint8Array {
  const fill = new Uint8Array(body.byteLength);
  const marker = body[0]!;
  fill.fill(marker);
  return fill;
}

describe("WP7 Block 1 — unified outbound write serialization", () => {
  it("parks HEADERS-bearing batches on write()===false → drain without overtaking or HPACK desync", () => {
    const socket = new FakeTlsSocket();
    const errors: Error[] = [];
    const connection = new NodeHttp2Connection(socket as never, {
      settings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 100 }],
      onError: (error) => errors.push(error),
    });

    const push = (connection as unknown as { handleData(chunk: Buffer): void }).handleData.bind(
      connection,
    );
    push(Buffer.from(HTTP2_CONNECTION_PREFACE));
    push(Buffer.from(encodeFrame(encodeSettings([]))));

    const clientEncoder = new HpackEncoder();
    const streams = 20;
    const bodySize = 64 * 1024;
    for (let i = 0; i < streams; i++) {
      push(clientHeaders(2 * i + 1, clientEncoder));
    }

    socket.blocked = true;
    const bodies: Uint8Array[] = [];
    for (let i = 0; i < streams; i++) bodies.push(new Uint8Array(bodySize).fill(i + 1));
    const pending = Array.from({ length: streams }, (_, i) => i);
    let rejected = 0;

    const decoder = new FrameDecoder();
    const hpack = new HpackDecoder({ maxTableSize: 4096, maxHeaderListSize: 64 * 1024 });
    const seenHeaders: number[] = [];
    const seenData: Map<number, number> = new Map();
    const receivedBodies: Map<number, Uint8Array[]> = new Map();
    let maxInFlight = 0;
    let maxInFlightDetail = "";
    let overflow = false;

    const consume = () => {
      const credit = new Map<number, number>();
      let batchBytes = 0;
      const frameCounts = new Map<number, number>();
      for (const chunk of socket.written.splice(0)) {
        batchBytes += chunk.byteLength;
        for (const frame of decoder.push(chunk)) {
          frameCounts.set(frame.type, (frameCounts.get(frame.type) ?? 0) + 1);
          if (frame.type === 1) {
            const block = hpack.decode(frame.payload);
            const status = block.find((f) => f.name === ":status")?.value;
            if (status === "200") seenHeaders.push(frame.streamId);
          } else if (frame.type === 0) {
            credit.set(0, (credit.get(0) ?? 0) + frame.payload.byteLength);
            credit.set(
              frame.streamId,
              (credit.get(frame.streamId) ?? 0) + frame.payload.byteLength,
            );
            const parts = receivedBodies.get(frame.streamId) ?? [];
            parts.push(frame.payload);
            receivedBodies.set(frame.streamId, parts);
            if ((frame.flags & 1) !== 0) {
              const expected = bodies[(frame.streamId - 1) / 2]!;
              const bytes = responseBytes(expected);
              const total = parts.reduce((sum, p) => sum + p.byteLength, 0);
              const joined = new Uint8Array(total);
              let cursor = 0;
              for (const p of parts) {
                joined.set(p, cursor);
                cursor += p.byteLength;
              }
              if (
                joined.byteLength !== bytes.byteLength ||
                !joined.every((value, index) => value === bytes[index])
              ) {
                overflow = true;
              }
              seenData.set(frame.streamId, (seenData.get(frame.streamId) ?? 0) + 1);
            }
          }
        }
      }
      if (batchBytes > 0) {
        maxInFlight = Math.max(maxInFlight, batchBytes);
        maxInFlightDetail = `batch=${batchBytes} types=${JSON.stringify([...frameCounts])}`;
      }
      for (const [streamId, increment] of credit) {
        push(Buffer.from(encodeFrame(encodeWindowUpdate(streamId, increment))));
      }
    };

    for (let i = 0; i < 2000 && (pending.length > 0 || seenData.size < streams); i++) {
      consume();
      socket.drain();
      for (let j = 0; j < pending.length;) {
        const index = pending[j]!;
        try {
          connection.sendResponse(2 * index + 1, 200, bodies[index]!, {
            headers: [{ name: "x-response-id", value: `resp-${index}` }],
          });
          pending.splice(j, 1);
        } catch (error) {
          if (!(error instanceof RangeError)) throw error;
          rejected++;
          j++;
        }
      }
    }

    expect(errors.map((e) => e.message)).toEqual([]);
    expect(overflow).toBe(false);
    expect(pending).toEqual([]);
    expect(seenHeaders.length).toBe(streams);
    expect(seenHeaders).toEqual(Array.from({ length: streams }, (_, i) => 2 * i + 1));
    expect(seenData.size).toBe(streams);
    expect(maxInFlight, maxInFlightDetail).toBeLessThanOrEqual(512 * 1024);
    expect(rejected).toBeGreaterThan(0);
  });

  it("does not burn send-window credit when a queued response is reset before flush", () => {
    const socket = new FakeTlsSocket();
    const errors: Error[] = [];
    const connection = new NodeHttp2Connection(socket as never, {
      settings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 100 }],
      onError: (error) => errors.push(error),
    });
    const push = (connection as unknown as { handleData(chunk: Buffer): void }).handleData.bind(
      connection,
    );
    push(Buffer.from(HTTP2_CONNECTION_PREFACE));
    push(Buffer.from(encodeFrame(encodeSettings([]))));
    const clientEncoder = new HpackEncoder();
    push(clientHeaders(1, clientEncoder));
    push(clientHeaders(3, clientEncoder));

    // One coalesced 64 KiB write saturates the initial connection window.
    socket.blocked = true;
    connection.sendResponse(1, 200, new Uint8Array(64 * 1024).fill(1));
    // RST stream 1 before any drain, then unlock writes and grant credit.
    push(Buffer.from(encodeFrame(encodeRstStream(1, Http2ErrorCode.CANCEL))));
    socket.drain();
    push(Buffer.from(encodeFrame(encodeWindowUpdate(0, 64 * 1024))));

    const decoder = new FrameDecoder();
    let stream3Data = 0;
    for (const chunk of socket.written.splice(0)) {
      for (const frame of decoder.push(chunk)) {
        if (frame.type === 0 && frame.streamId === 3) stream3Data += frame.payload.byteLength;
      }
    }
    const state = connection as unknown as { protocolState: { sendConnectionWindow: number } };
    expect(errors.map((e) => e.message)).toEqual([]);
    expect(state.protocolState.sendConnectionWindow).toBeGreaterThanOrEqual(0);
    expect(stream3Data).toBe(0);

    // Sibling stream 3 must still be able to send its full body.
    connection.sendResponse(3, 200, new Uint8Array(4096).fill(3));
    let sibling = 0;
    for (const chunk of socket.written.splice(0)) {
      for (const frame of decoder.push(chunk)) {
        if (frame.type === 0 && frame.streamId === 3) sibling += frame.payload.byteLength;
      }
    }
    expect(sibling).toBe(4096);
    for (const chunk of socket.written.splice(0)) decoder.push(chunk);
  });
});
