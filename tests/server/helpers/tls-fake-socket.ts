import { EventEmitter } from "node:events";
import { TLSSocket } from "node:tls";
import { HTTP2_CONNECTION_PREFACE } from "../../../src/constants.js";
import { encodeFrame } from "../../../src/frame/codec.js";
import { encodeSettings, Http2SettingId } from "../../../src/frame/control.js";
import { HpackEncoder } from "../../../src/hpack/encoder.js";
import { NodeHttp2Connection } from "../../../src/runtime/node/connection.js";

/** Deterministic TLS-like socket: satisfies `instanceof TLSSocket` and exposes write callbacks. */
export class TlsLikeFakeSocket extends EventEmitter {
  readonly callbacks: (() => void)[] = [];
  readonly written: Buffer[] = [];
  writableLength = 0;
  destroyed = false;
  blocked = false;
  corks = 0;
  uncorks = 0;

  override on(...args: Parameters<EventEmitter["on"]>): this {
    EventEmitter.prototype.on.apply(this, args);
    return this;
  }

  override once(...args: Parameters<EventEmitter["once"]>): this {
    EventEmitter.prototype.once.apply(this, args);
    return this;
  }

  override emit(...args: Parameters<EventEmitter["emit"]>): boolean {
    return EventEmitter.prototype.emit.apply(this, args);
  }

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

  /** Replays every pending write callback, as teardown of the socket may do. */
  invokeAllCallbacks(): void {
    const callbacks = this.callbacks.splice(0);
    for (const cb of callbacks) {
      cb();
      cb(); // duplicate-callback guard
    }
  }

  drain(): void {
    const callbacks = this.callbacks.splice(0);
    this.blocked = false;
    this.writableLength = 0;
    for (const cb of callbacks) cb();
    this.emit("drain");
  }
}
Object.setPrototypeOf(TlsLikeFakeSocket.prototype, TLSSocket.prototype);

export function clientHeaders(streamId: number, encoder: HpackEncoder): Buffer {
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

export function openConnection(
  socket: TlsLikeFakeSocket,
  errors: Error[] = [],
  streamIds: number[] = [1],
): NodeHttp2Connection {
  const connection = new NodeHttp2Connection(socket as never, {
    settings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 100 }],
    onError: (error) => errors.push(error),
  });
  pushData(connection, Buffer.from(HTTP2_CONNECTION_PREFACE));
  pushData(connection, Buffer.from(encodeFrame(encodeSettings([]))));
  const encoder = new HpackEncoder();
  for (const streamId of streamIds) pushData(connection, clientHeaders(streamId, encoder));
  return connection;
}

export function pushData(connection: NodeHttp2Connection, chunk: Buffer): void {
  (connection as unknown as { handleData(chunk: Buffer): void }).handleData(chunk);
}

export interface ConnectionState {
  inFlightBytes: number;
  readyResponseBytes: number;
  queuedResponseBytes: number;
  readyResponses: { streamId: number; status: number; body: Uint8Array; headers?: unknown }[];
  responses: Map<number, { body: Uint8Array; offset: number }>;
  writeBlocked: boolean;
  pumping: boolean;
  flushingResponses: boolean;
  encoder: { dynamicTable: { length: number } };
}

export function readState(connection: NodeHttp2Connection): ConnectionState {
  return connection as unknown as ConnectionState;
}
