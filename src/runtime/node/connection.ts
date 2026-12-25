import { EventEmitter } from "node:events";
import { randomBytes } from "node:crypto";
import type { Socket } from "node:net";
import { TLSSocket } from "node:tls";
import { Buffer } from "node:buffer";
import {
  DEFAULT_MAX_FRAME_SIZE,
  FRAME_HEADER_SIZE,
  HTTP2_CONNECTION_PREFACE,
  MAX_WINDOW_SIZE,
} from "../../constants.js";
import { Http2ErrorCode, Http2ProtocolError } from "../../errors.js";
import { FrameDecoder, encodeFrame, encodeFrameInto } from "../../frame/codec.js";
import {
  encodeGoaway,
  encodePing,
  encodeRstStream,
  encodeSettings,
  encodeWindowUpdate,
  decodePing,
  decodeSettings,
  decodeGoaway,
  Http2SettingId,
} from "../../frame/control.js";
import { Http2RequestLifecycle } from "../../connection/request-lifecycle.js";
import { HeaderBlockDecoder } from "../../connection/header-block.js";
import type { DecodedHeaderBlock } from "../../connection/header-block.js";
import type { Http2RequestHeaders } from "../../connection/request-headers.js";
import { HpackEncoder } from "../../hpack/encoder.js";
import { HPACK_STATIC_TABLE } from "../../hpack/static-table.js";
import type { HpackHeaderField } from "../../hpack/types.js";
import { HpackDecoder } from "../../hpack/decoder.js";
import { Http2BodyQueue } from "../../stream/body.js";
import { Http2FrameType } from "../../frame/types.js";
import { Http2ConnectionState } from "../../connection/state.js";
import type { Http2ConnectionLifecycle } from "../../connection/state.js";
import type { Http2Frame } from "../../frame/types.js";
import type { Http2Setting } from "../../frame/control.js";
import { validateResponseFields } from "./response-fields.js";

// Static-table `:status` entries encode as one indexed HPACK byte and never touch the dynamic table.
/** Shared default so the common response path allocates no options object. */
const EMPTY_RESPONSE_OPTIONS: NodeHttp2ResponseOptions = Object.freeze({});

const STATIC_STATUS_PAYLOADS = new Map<number, Uint8Array>();
for (const [index, entry] of HPACK_STATIC_TABLE.entries()) {
  if (entry.name === ":status") {
    STATIC_STATUS_PAYLOADS.set(Number(entry.value), new Uint8Array([0x80 | (index + 1)]));
  }
}
const EMPTY_PAYLOAD = new Uint8Array(0);
// Module-internal marker for the Node-compatible adapter's zero-copy DATA enqueue.
// Kept out of the exported class surface so public types stay unchanged.
const zeroCopyConnections = new WeakSet<NodeHttp2Connection>();

/** @internal Enables zero-copy DATA enqueue for the Node-compatible adapter. */
export function enableZeroCopyRequestBody(connection: NodeHttp2Connection): void {
  zeroCopyConnections.add(connection);
}
const EMPTY_BODY_DONE: IteratorResult<Uint8Array, undefined> = Object.freeze({
  done: true,
  value: undefined,
});
/** Shared empty async iterable for opening HEADERS that already carry END_STREAM. */
export const EMPTY_BODY: AsyncIterableIterator<Uint8Array> = Object.freeze({
  [Symbol.asyncIterator]() {
    return this;
  },
  next(): Promise<IteratorResult<Uint8Array, undefined>> {
    return Promise.resolve(EMPTY_BODY_DONE);
  },
});

/** A final response waiting for admission into the unified outbound FIFO. */
interface PendingResponse {
  readonly streamId: number;
  readonly status: number;
  readonly options: NodeHttp2ResponseOptions | undefined;
  readonly body: Uint8Array;
  /** Pre-encoded HEADERS from a fast-path attempt; must be reused to keep HPACK state in sync. */
  readonly headers?: Http2Frame;
}

/** A reusable write buffer; occupied until the write callback for its contents fires. */
interface WriteSlot {
  buffer: Uint8Array;
  busy: boolean;
  /** Stable write callback; guarded by `inFlight` so a late callback cannot free a reused slot. */
  readonly release: () => void;
  inFlight: boolean;
}

/** @ru Завершённый запрос без буферизации тела. @en Completed validated request; body bytes are not retained. */
/** @ru Дополнительные поля ответа HTTP/2. @en Optional HTTP/2 response header fields. */
export interface NodeHttp2ResponseOptions {
  /** @ru Поля заголовка ответа после `:status`. @en Response header fields appended after `:status`. */
  readonly headers?: readonly HpackHeaderField[];
}

export interface NodeHttp2Request extends Http2RequestHeaders {
  /** @ru Идентификатор потока. @en Peer stream identifier. */
  readonly streamId: number;
}

/** SETTINGS values keyed by their numeric RFC 9113 identifier. */
export interface Http2SessionSettings {
  readonly [id: number]: number;
}

/** Payload of a received PING frame. */
export interface Http2SessionPingPayload {
  readonly ack: boolean;
  readonly opaqueData: Buffer;
}

/** Payload of a received GOAWAY frame. */
export interface Http2SessionGoawayPayload {
  readonly lastStreamId: number;
  readonly errorCode: number;
  readonly debugData: Buffer;
}

/** Connection state and flow-control snapshot exposed by the Session API. */
export interface Http2SessionState {
  readonly status: Http2ConnectionLifecycle;
  readonly prefaceComplete: boolean;
  readonly activeStreams: number;
  readonly lastStreamId: number;
  readonly remoteSettings: Http2SessionSettings;
  readonly localSettings: Http2SessionSettings;
  readonly flowControl: {
    readonly connectionSendWindow: number;
    readonly connectionReceiveWindow: number;
  };
}

/** Typed Session API events emitted by `NodeHttp2Connection`. */
export interface NodeHttp2ConnectionEventMap {
  remoteSettings: [settings: Http2SessionSettings];
  localSettings: [settings: Http2SessionSettings];
  ping: [payload: Http2SessionPingPayload];
  goaway: [payload: Http2SessionGoawayPayload];
  close: [];
  error: [error: Error];
}

export interface NodeHttp2ConnectionOptions {
  /** @ru Завершённый валидный запрос. @en Called once after the complete request has been validated. */
  readonly onRequest?: (request: NodeHttp2Request, connection: NodeHttp2Connection) => void;
  /**
   * @ru Потоковый запрос: вызывается после начальных заголовков, тело читается по частям.
   * @en Called after the opening headers of a request; the body is delivered incrementally.
   * Request body bytes are acknowledged with WINDOW_UPDATE as the application reads them.
   */
  readonly onRequestStream?: (
    request: NodeHttp2Request,
    body: AsyncIterable<Uint8Array>,
    connection: NodeHttp2Connection,
  ) => void;
  /** @ru Лимит буфера тела запроса на поток, 64 KiB по умолчанию. @en Per-stream request body buffer cap; defaults to 64 KiB. */
  readonly maxRequestBodyBufferBytes?: number;
  readonly settings: readonly Http2Setting[];
  readonly maxInboundFrameSize?: number;
  /** @ru Лимит сжатого блока, 64 KiB по умолчанию. @en Compressed block byte limit; defaults to 64 KiB. */
  readonly maxHeaderBlockSize?: number;
  /** @ru Максимум закрытых потоков в истории соединения. @en Maximum retained closed-stream records; defaults to 128. */
  readonly maxClosedStreams?: number;
  /** @ru Декодированные поля после проверки семантики запроса. @en Decoded fields after request semantic validation. */
  readonly onHeaders?: (block: DecodedHeaderBlock, connection: NodeHttp2Connection) => void;
  readonly onFrame?: (frame: Http2Frame, connection: NodeHttp2Connection) => void;
  readonly onError?: (error: Error, connection: NodeHttp2Connection) => void;
  readonly onClose?: (connection: NodeHttp2Connection) => void;
  /** @ru Хук совместимого адаптера на открытие входящего потока. @en Compat adapter hook on inbound stream open. */
  readonly onStreamOpen?: (streamId: number) => void;
  /** @ru Хук совместимого адаптера на прерывание потока. @en Compat adapter hook on stream abort. */
  readonly onStreamAbort?: (streamId: number, error: Error) => void;
  /** @internal Compat lifecycle hook; not a public server option. */
  readonly onCompatStreamClose?: (
    streamId: number,
    reason: "reset" | "end-stream" | "connection",
  ) => void;
  /** @internal Compat activity hook; not a public server option. */
  readonly onCompatStreamActivity?: (streamId: number) => void;
  /** @ru Хук нулевого копирования для тела запроса; очередь становится владельцем фрагмента. @en Zero-copy request body hook; must enqueue the borrowed chunk. */
  readonly onRequestBodyChunk?: (
    streamId: number,
    chunk: Uint8Array,
    creditBytes: number,
  ) => boolean;
}

/**
 * A minimal Node TCP binding for the h2engine protocol primitives.
 * It performs the HTTP/2 prior-knowledge preface, connection-level control-frame
 * handling, stream lifecycle validation, flow-control accounting, and bounded
 * connection-scoped HPACK decoding, request field validation, and body-length
 * accounting, and completed-request dispatch.
 */
export class NodeHttp2Connection extends EventEmitter<NodeHttp2ConnectionEventMap> {
  private readonly encoder = new HpackEncoder();
  private encoderPendingTableSizeUpdate = false;
  private readonly responses = new Map<number, { body: Uint8Array; offset: number }>();
  /** Unencoded responses in strict enqueue order; HEADERS are encoded only in pump(). */
  private readonly readyResponses: PendingResponse[] = [];
  private readyResponseBytes = 0;
  private pumping = false;
  private readonly requestBodies = new Map<number, Http2BodyQueue>();
  /** Response producers that may still emit frames after drain begins. */
  private activeProducerCount = 0;
  private readonly progressWaiters: (() => void)[] = [];
  private queuedResponseBytes = 0;
  private writeBlocked = false;
  /** Bytes submitted to socket.write() whose completion callback has not fired. */
  private inFlightBytes = 0;
  /** Set when teardown takes over inFlightBytes accounting; late callbacks must not subtract again. */
  private writeAccountingCleared = false;
  private tlsCorked = false;
  private flushingResponses = false;
  private readonly decoder: FrameDecoder;
  private readonly hpackDecoder: HpackDecoder;
  private readonly headerBlocks: HeaderBlockDecoder;
  private readonly requests = new Http2RequestLifecycle();
  private readonly pendingLocalSettings: {
    readonly settings: readonly Http2Setting[];
    readonly waiter?: {
      readonly resolve: () => void;
      readonly reject: (error: Error) => void;
    };
  }[] = [];
  private nextSettingsWaiter:
    | { readonly resolve: () => void; readonly reject: (error: Error) => void }
    | undefined;
  private acknowledgedTableSize = 4096;
  private readonly expectedPreface = HTTP2_CONNECTION_PREFACE;
  private prefaceOffset = 0;
  private prefaceComplete = false;
  private readonly protocolState: Http2ConnectionState;
  private closed = false;
  private endRequested = false;
  private readonly pendingControlFrames: Http2Frame[] = [];
  private static readonly maxPendingControlFrames = 128;
  private static readonly defaultMaxRequestBodyBufferBytes = 64 * 1024;
  private static readonly maxWriteSlots = 16;
  private static readonly ringThreshold = 4096;
  /** Design parameter (WP6.1 V2): cap on TLS + kernel bytes not yet acked by write callbacks. */
  private static readonly maxInFlightBytesPerConnection = 256 * 1024;
  /** Design parameter (WP6.1 V2): per-connection response memory budget. */
  private static readonly responseBudgetLimit = 8 * 1024 * 1024;
  private static readonly queuedResponseLimit = 1024 * 1024;
  private static readonly reservedPerProducer = 64 * 1024;
  /** Bounded pool of coalesced-write buffers; a slot is free only after its write callback. */
  private readonly writeSlots: WriteSlot[] = [];
  /** Connection-level receive credit accumulated in the current batch, not yet emitted. */
  private pendingConnectionCredit = 0;
  /** Per-stream receive credit accumulated in the current batch, not yet emitted. */
  private readonly pendingStreamCredits = new Map<number, number>();
  /** HEADERS frame that opened the most recent inbound request stream. */
  private lastHeadersFrameValue: Http2Frame | undefined;
  /** Latest peer-advertised SETTINGS values, keyed by setting ID. */
  private readonly remoteSettingsMap = new Map<number, number>();
  /** Latest acknowledged local SETTINGS values, keyed by setting ID. */
  private readonly localSettingsMap = new Map<number, number>();

  private readonly pendingPings = new Map<
    string,
    {
      readonly resolve: (data: Buffer) => void;
      readonly reject: (error: Error) => void;
      readonly timer: ReturnType<typeof setTimeout>;
    }
  >();

  /** True inside the synchronous per-chunk frame loop; defers credit writes to its end. */
  private inDataBatch = false;
  /** Bound on distinct streams tracked in one pending-credit batch. */
  private static readonly maxPendingCreditStreams = 512;

  constructor(
    private readonly socket: Socket,
    private readonly options: NodeHttp2ConnectionOptions,
  ) {
    super();
    for (const setting of options.settings) this.localSettingsMap.set(setting.id, setting.value);
    this.decoder = new FrameDecoder({
      maxFrameSize: options.maxInboundFrameSize ?? DEFAULT_MAX_FRAME_SIZE,
    });
    this.hpackDecoder = new HpackDecoder({
      maxTableSize: Math.max(
        4096,
        options.settings.filter((s) => s.id === Http2SettingId.HEADER_TABLE_SIZE).at(-1)?.value ??
          4096,
      ),
      maxHeaderListSize:
        options.settings.filter((s) => s.id === Http2SettingId.MAX_HEADER_LIST_SIZE).at(-1)
          ?.value ?? 64 * 1024,
    });
    this.headerBlocks = new HeaderBlockDecoder(this.hpackDecoder, options.maxHeaderBlockSize);
    this.pendingLocalSettings.push({ settings: [...options.settings] });
    this.protocolState = new Http2ConnectionState({
      localSettings: options.settings,
      localSettingsOutstanding: true,
      maxClosedStreams: options.maxClosedStreams,
      onStreamClose: options.onCompatStreamClose,
      onStreamActivity: options.onCompatStreamActivity,
    });

    socket.on("data", (chunk: Buffer) => this.handleData(chunk));
    socket.on("drain", () => {
      this.writeBlocked = false;
      this.notifyProgress();
      try {
        this.flushResponses();
        this.pump();
      } catch (error) {
        this.handleProtocolFailure(error);
      }
    });
    socket.on("error", (error: Error) => this.reportError(error));
    socket.on("close", () => {
      this.closed = true;
      this.inFlightBytes = 0;
      this.writeAccountingCleared = true;
      this.releaseWriteSlots();
      this.pendingControlFrames.length = 0;
      this.headerBlocks.clear();
      this.requests.clear();
      this.responses.clear();
      this.queuedResponseBytes = 0;
      this.readyResponses.length = 0;
      this.readyResponseBytes = 0;
      this.abortRequestBodies(new Error("Connection closed"));
      this.protocolState.markClosed();
      this.rejectPendingSessionOperations(new Error("Connection closed"));
      this.notifyProgress();
      this.options.onClose?.(this);
      this.safeEmit("close");
    });

    // The server connection preface is a SETTINGS frame. It may be sent
    // immediately after accepting the TCP connection.
    this.writeFrame(encodeSettings(options.settings));
  }

  get isClosed(): boolean {
    return this.closed;
  }

  get isPrefaceComplete(): boolean {
    return this.prefaceComplete;
  }

  get isDraining(): boolean {
    return this.protocolState.isDraining;
  }

  get activeStreamCount(): number {
    return this.protocolState.activeStreamCount;
  }

  get lastAcceptedStreamId(): number {
    return this.protocolState.lastAcceptedPeerStreamId;
  }

  /** Opening HEADERS frame for the latest request stream (compat adapter). */
  get lastHeadersFrame(): Http2Frame {
    return (
      this.lastHeadersFrameValue ?? {
        type: Http2FrameType.HEADERS,
        flags: 0,
        streamId: 0,
        payload: new Uint8Array(),
      }
    );
  }

  /**
   * @ru Передаёт заимствованный фрагмент тела в очередь потока без копирования.
   * @en Hands a borrowed body chunk to the stream's queue without copying.
   * Used by the zero-copy compat adapter; the queue takes ownership of `chunk`.
   */
  tryPushRequestBodyChunk(streamId: number, chunk: Uint8Array, creditBytes: number): boolean {
    const queue = this.requestBodies.get(streamId);
    return queue ? queue.tryPushBorrowed(chunk, creditBytes) : false;
  }

  /** Underlying TCP socket (compat adapter). */
  get tcpSocket(): Socket {
    return this.socket;
  }

  get remoteAddress(): string | undefined {
    return this.socket.remoteAddress;
  }

  get remotePort(): number | undefined {
    return this.socket.remotePort;
  }

  /**
   * @ru Отправляет конечный ответ с ограниченной очередью тела.
   * @en Sends a final response with a connection-wide 1 MiB body queue limit.
   * Never retains the caller's body: only bytes queued for later DATA frames
   * are copied before returning. Queued DATA waits for peer windows and TCP
   * drain; streams are visited round-robin. No response trailers or streaming
   * body API.
   * The caller must omit bodies for HEAD; 204 and 304 require an empty body.
   * @param streamId Existing request stream, with no response headers sent yet.
   * @param status Final status code (200–599).
   * @param body Complete response body, empty by default.
   * @param options Optional response header fields appended after `:status`.
   * @throws {RangeError} Invalid status, forbidden body, invalid headers, or queue limit exceeded.
   * @throws {Error} Closed connection, invalid stream, or pending raw header block.
   */
  sendResponse(
    streamId: number,
    status = 200,
    body: Uint8Array = new Uint8Array(),
    options: NodeHttp2ResponseOptions = EMPTY_RESPONSE_OPTIONS,
  ): void {
    const stream = this.protocolState.getStream(streamId);
    if (
      this.closed ||
      this.socket.destroyed ||
      this.endRequested ||
      !stream ||
      stream.sentHeaders ||
      stream.state === "closed" ||
      stream.state === "half-closed-local" ||
      this.protocolState.hasPendingOutboundHeaderBlock
    ) {
      throw new Error("Response requires a writable stream and no pending header block");
    }
    if (
      !Number.isInteger(status) ||
      status < 200 ||
      status > 599 ||
      ((status === 204 || status === 304) && body.byteLength !== 0)
    ) {
      throw new RangeError("Invalid final response status or body");
    }
    if (options.headers) validateResponseFields(options.headers);
    if (!this.canAdmitResponse(body.byteLength)) {
      throw new RangeError("Response memory budget exhausted");
    }
    if (!(this.socket instanceof TLSSocket)) {
      const headers: Http2Frame = {
        type: Http2FrameType.HEADERS,
        streamId,
        flags: 4 | (body.byteLength === 0 ? 1 : 0),
        payload: this.responsePayload(status, options?.headers),
      };
      if (body.byteLength === 0) {
        this.send(headers);
        return;
      }
      if (this.trySendCoalescedResponse(headers, streamId, body)) return;
      const copy = Uint8Array.prototype.slice.call(body);
      this.send(headers);
      this.responses.set(streamId, { body: copy, offset: 0 });
      this.queuedResponseBytes += copy.byteLength;
      this.flushResponses();
      return;
    }
    // Fast path: copy caller bytes directly into an engine-owned WriteSlot,
    // matching the TCP path. Only permitted with an empty TLS queue and no
    // pending header/control frames, because HPACK encoding happens here.
    if (this.canBypassTlsQueue(body)) {
      try {
        const headers: Http2Frame = {
          type: Http2FrameType.HEADERS,
          streamId,
          flags: 4,
          payload: this.responsePayload(status, options?.headers),
        };
        if (this.trySendCoalescedResponse(headers, streamId, body)) return;
        // Defensive: preconditions should prevent a false return after HPACK
        // encoding. Carry the encoded frame so pump() never encodes twice.
        const owned = Uint8Array.prototype.slice.call(body);
        this.readyResponses.push({ streamId, status, options, body: owned, headers });
        this.readyResponseBytes += owned.byteLength;
        this.pump();
        return;
      } catch (error) {
        this.handleProtocolFailure(error);
        return;
      }
    }
    // `pump()` can park entries in `readyResponses` on `!canSubmitResponse`
    // (writeBlocked / in-flight cap / pending header block) and can also copy
    // into `responses` before returning. Take ownership up front so no queue
    // or async operation can observe caller-owned bytes after this returns.
    const owned = Uint8Array.prototype.slice.call(body);
    this.readyResponses.push({ streamId, status, options, body: owned });
    this.readyResponseBytes += owned.byteLength;
    this.pump();
  }

  /** Guards required before HPACK encoding; remaining checks live in trySendCoalescedResponse. */
  private canBypassTlsQueue(body: Uint8Array): boolean {
    return (
      body.byteLength > 0 &&
      !this.pumping &&
      this.readyResponses.length === 0 &&
      !this.writeBlocked &&
      !this.protocolState.hasPendingOutboundHeaderBlock &&
      this.pendingControlFrames.length === 0 &&
      this.protocolState.connectionSendWindow > 0 &&
      this.canSubmitResponse(FRAME_HEADER_SIZE + this.protocolState.maxOutboundFrameSize) &&
      this.hasFreeWriteSlot()
    );
  }

  private hasFreeWriteSlot(): boolean {
    for (const slot of this.writeSlots) {
      if (!slot.busy) return true;
    }
    return this.writeSlots.length < NodeHttp2Connection.maxWriteSlots;
  }

  /** Single serialization point for response HEADERS encoding and outbound writes. */
  private pump(): void {
    if (this.pumping || this.closed || this.socket.destroyed || this.endRequested) return;
    this.pumping = true;
    try {
      while (this.readyResponses.length > 0) {
        const entry = this.readyResponses[0]!;
        const stream = this.protocolState.getStream(entry.streamId);
        if (!stream || stream.state === "closed" || stream.state === "half-closed-local") {
          this.readyResponses.shift();
          this.readyResponseBytes -= entry.body.byteLength;
          continue;
        }
        if (
          this.protocolState.hasPendingOutboundHeaderBlock ||
          this.pendingControlFrames.length !== 0 ||
          !this.canSubmitResponse(FRAME_HEADER_SIZE + this.protocolState.maxOutboundFrameSize)
        ) {
          break;
        }
        const headers: Http2Frame = entry.headers ?? {
          type: Http2FrameType.HEADERS,
          streamId: entry.streamId,
          flags: 4 | (entry.body.byteLength === 0 ? 1 : 0),
          payload: this.responsePayload(entry.status, entry.options?.headers),
        };
        this.readyResponses.shift();
        this.readyResponseBytes -= entry.body.byteLength;
        if (entry.body.byteLength === 0) {
          this.send(headers);
        } else if (!this.trySendCoalescedResponse(headers, entry.streamId, entry.body)) {
          const copy = Uint8Array.prototype.slice.call(entry.body);
          this.send(headers);
          this.responses.set(entry.streamId, { body: copy, offset: 0 });
          this.queuedResponseBytes += copy.byteLength;
          this.flushResponses();
        }
      }
    } catch (error) {
      this.handleProtocolFailure(error);
    } finally {
      this.pumping = false;
    }
  }

  /**
   * @ru Возвращает байты HPACK-поля `:status` для финального ответа.
   * @en Returns the HPACK bytes for a final `:status` field. Static-table
   * statuses reuse a cached single indexed byte; other statuses use literal
   * incremental indexing, which mutates the encoder's dynamic table, so they
   * must be encoded on every use. A pending table-size update is emitted once,
   * keeping the peer's decoder table synchronized with ours.
   */
  private statusPayload(status: number): Uint8Array {
    const prefix = this.flushHpackTableSizeUpdate();
    const payload =
      STATIC_STATUS_PAYLOADS.get(status) ??
      this.encoder.encode([{ name: ":status", value: String(status) }]);
    if (prefix.byteLength === 0) return payload;
    const combined = new Uint8Array(prefix.byteLength + payload.byteLength);
    combined.set(prefix);
    combined.set(payload, prefix.byteLength);
    return combined;
  }

  /**
   * @ru Кодирует блок `:status` и дополнительных полей ответа.
   * @en Encodes the `:status` field together with optional response headers.
   * The cached single-byte `:status` fast path is preserved when no custom
   * headers are supplied.
   */
  private responsePayload(status: number, headers?: readonly HpackHeaderField[]): Uint8Array {
    if (headers === undefined || headers.length === 0) return this.statusPayload(status);
    validateResponseFields(headers);
    const fields: HpackHeaderField[] = [{ name: ":status", value: String(status) }, ...headers];
    return this.encodeHeaderBlock(fields, "Response");
  }

  /** Encodes an outbound HEADERS payload with a pre-check against maxOutboundFrameSize. */
  private encodeHeaderBlock(fields: readonly HpackHeaderField[], label: string): Uint8Array {
    // Outbound HEADERS never uses CONTINUATION; reject oversized blocks before
    // the encoder mutates its dynamic table.
    const estimated = fields.reduce((sum, f) => sum + f.name.length + f.value.length + 32, 0);
    if (estimated > this.protocolState.maxOutboundFrameSize) {
      throw new RangeError(`${label} header block exceeds SETTINGS_MAX_FRAME_SIZE`);
    }
    const prefix = this.flushHpackTableSizeUpdate();
    const payload = this.encoder.encode(fields);
    if (
      FRAME_HEADER_SIZE + prefix.byteLength + payload.byteLength >
      this.protocolState.maxOutboundFrameSize
    ) {
      throw new RangeError(`${label} header block exceeds SETTINGS_MAX_FRAME_SIZE`);
    }
    if (prefix.byteLength === 0) return payload;
    const combined = new Uint8Array(prefix.byteLength + payload.byteLength);
    combined.set(prefix);
    combined.set(payload, prefix.byteLength);
    return combined;
  }

  /**
   * @ru Выводит отложенное обновление размера таблицы HPACK, если оно есть.
   * @en Emits a pending HPACK dynamic table-size update once, if any, and
   * returns its bytes. It must lead the next header block so the peer shrinks
   * or grows its table in lockstep with the encoder.
   */
  private flushHpackTableSizeUpdate(): Uint8Array {
    if (!this.encoderPendingTableSizeUpdate) return EMPTY_PAYLOAD;
    this.encoderPendingTableSizeUpdate = false;
    return this.encoder.encode([]);
  }

  /**
   * @ru Объединяет HEADERS и все DATA-кадры, влезающие в текущие окна, в одну запись в сокет, когда безопасно.
   * @en Writes response HEADERS together with every DATA frame that fits the
   * current flow-control windows in one socket write when TCP backpressure and
   * frame state allow it. Only an unsent remainder is copied for later flushes.
   * Returns false without side effects when the queued path is required instead.
   */
  private trySendCoalescedResponse(
    headers: Http2Frame,
    streamId: number,
    body: Uint8Array,
  ): boolean {
    if (
      this.flushingResponses ||
      this.closed ||
      this.socket.destroyed ||
      this.endRequested ||
      this.writeBlocked ||
      this.protocolState.hasPendingOutboundHeaderBlock ||
      this.pendingControlFrames.length !== 0
    ) {
      return false;
    }
    const stream = this.protocolState.getStream(streamId);
    if (!stream || stream.state === "closed" || stream.state === "half-closed-local") {
      return false;
    }
    const available = Math.min(this.protocolState.connectionSendWindow, stream.sendWindow);
    const sendable = Math.min(body.byteLength, available);
    if (sendable <= 0) return false;

    const maxFrameSize = this.protocolState.maxOutboundFrameSize;

    const frameCount = Math.ceil(sendable / maxFrameSize);

    // One buffer for HEADERS plus every DATA frame; each payload is copied
    // straight from the caller's body into its final wire position.
    const totalLength =
      FRAME_HEADER_SIZE + headers.payload.byteLength + frameCount * FRAME_HEADER_SIZE + sendable;
    // Small responses allocate a fresh buffer with no write callback; the ring
    // only amortizes the cost of large buffers where allocation dominates.
    if (!this.canSubmitResponse(totalLength)) return false;
    const useRing = totalLength >= NodeHttp2Connection.ringThreshold;
    const slot = useRing ? this.acquireWriteSlot(totalLength) : undefined;
    if (useRing && !slot) return false; // every ring slot is in flight; the queued path owns a copy
    const buffer = slot ? slot.buffer : new Uint8Array(totalLength);

    try {
      let cursor = encodeFrameInto(buffer, 0, headers, { maxFrameSize });
      const dataFrame: { -readonly [K in keyof Http2Frame]: Http2Frame[K] } = {
        type: Http2FrameType.DATA,
        streamId,
        flags: 0,
        payload: EMPTY_PAYLOAD,
      };
      for (let offset = 0; offset < sendable; offset += maxFrameSize) {
        const size = Math.min(maxFrameSize, sendable - offset);
        const payload = body.subarray(offset, offset + size);
        // END_STREAM is only valid when the entire body is on the wire.
        const flags = offset + size === sendable && sendable === body.byteLength ? 1 : 0;
        buffer[cursor] = (size >>> 16) & 0xff;
        buffer[cursor + 1] = (size >>> 8) & 0xff;
        buffer[cursor + 2] = size & 0xff;
        buffer[cursor + 3] = Http2FrameType.DATA;
        buffer[cursor + 4] = flags;
        buffer[cursor + 5] = (streamId >>> 24) & 0xff;
        buffer[cursor + 6] = (streamId >>> 16) & 0xff;
        buffer[cursor + 7] = (streamId >>> 8) & 0xff;
        buffer[cursor + 8] = streamId & 0xff;
        buffer.set(payload, cursor + FRAME_HEADER_SIZE);
        dataFrame.flags = flags;
        dataFrame.payload = payload;
        // sent() must observe HEADERS first, then charge both flow-control
        // windows for every DATA frame in order.
        if (offset === 0) this.protocolState.sent(headers);
        this.protocolState.sent(dataFrame as Http2Frame);
        cursor += FRAME_HEADER_SIZE + size;
      }
      this.decoder.setMaxFrameSize(this.protocolState.maxInboundFrameSize);

      this.writeEncodedFrame(buffer.subarray(0, cursor), slot);
    } catch (error) {
      if (slot) slot.busy = false; // encoding or state accounting failed before the write
      throw error;
    }

    if (sendable < body.byteLength) {
      // The connection must own any bytes it keeps for later flushes, and only
      // those bytes, so discardResponse subtracts the stored slice length.
      this.responses.set(streamId, {
        body: Uint8Array.prototype.slice.call(body, sendable),
        offset: 0,
      });
      this.queuedResponseBytes += body.byteLength - sendable;
    }
    // send() performs these once per frame; a coalesced write needs them once.
    this.flushResponses();
    this.finishDrainIfIdle();
    return true;
  }

  /** @ru Продвигает очередь с учётом обоих окон и TCP. @en Advances queued bodies within both flow-control windows and TCP backpressure. */
  private flushResponses(): void {
    if (
      this.flushingResponses ||
      this.closed ||
      this.socket.destroyed ||
      this.endRequested ||
      this.protocolState.hasPendingOutboundHeaderBlock
    )
      return;
    this.flushingResponses = true;
    try {
      let progress = true;
      while (progress && !this.writeBlocked && this.hasInFlightCapacity()) {
        progress = false;
        for (const [streamId, pending] of this.responses) {
          if (!this.canSubmitResponse(FRAME_HEADER_SIZE + this.protocolState.maxOutboundFrameSize))
            break;
          const stream = this.protocolState.getStream(streamId);
          if (!stream || stream.state === "closed" || stream.state === "half-closed-local") {
            this.discardResponse(streamId);
            continue;
          }
          const size = Math.min(
            pending.body.byteLength - pending.offset,
            this.protocolState.maxOutboundFrameSize,
            this.protocolState.connectionSendWindow,
            stream.sendWindow,
          );
          if (size <= 0) continue;
          const end = pending.offset + size;
          this.send({
            type: Http2FrameType.DATA,
            streamId,
            flags: end === pending.body.byteLength ? 1 : 0,
            payload: pending.body.subarray(pending.offset, end),
          });
          pending.offset = end;
          // Retained bodies are charged in full until released (not only unsent bytes).
          if (end === pending.body.byteLength) this.discardResponse(streamId);
          progress = true;
        }
      }
    } finally {
      this.flushingResponses = false;
    }
  }

  /** @ru Освобождает тело завершённого или сброшенного ответа. @en Releases a completed or reset response body. */
  private discardResponse(streamId: number): void {
    const pending = this.responses.get(streamId);
    if (pending) this.queuedResponseBytes -= pending.body.byteLength;
    this.responses.delete(streamId);
  }

  /** Wakes async response producers waiting for flow-control credit or TCP writability. */
  private notifyProgress(): void {
    if (this.progressWaiters.length === 0) return;
    const waiters = [...this.progressWaiters];
    this.progressWaiters.length = 0;
    for (const resolve of waiters) resolve();
  }

  /** Resolves when credit, TCP writability, or connection termination changes. */
  private waitForProgress(signal?: AbortSignal): Promise<void> {
    if (signal?.aborted) return Promise.reject(this.abortError(signal));
    return new Promise<void>((resolve, reject) => {
      const done = () => {
        const index = this.progressWaiters.indexOf(onProgress);
        if (index >= 0) this.progressWaiters.splice(index, 1);
        signal?.removeEventListener("abort", onAbort);
      };
      const onProgress = () => {
        done();
        resolve();
      };
      const onAbort = () => {
        done();
        reject(this.abortError(signal!));
      };
      this.progressWaiters.push(onProgress);
      signal?.addEventListener("abort", onAbort, { once: true });
    });
  }

  private abortError(signal: AbortSignal): Error {
    return new Error("Response stream aborted", { cause: signal.reason });
  }

  /**
   * Accumulates receive credit for consumed request-body bytes. Credit is
   * emitted once per inbound data event; a consumer reading outside such an
   * event (a streaming body) is flushed immediately so the peer cannot stall.
   */
  private creditRequestBody(streamId: number, bytes: number): void {
    if (bytes === 0 || this.closed || this.socket.destroyed) return;
    // Flush before an increment would breach RFC 9113 section 6.9 bounds or
    // before the bounded pending map could grow past its cap.
    if (
      this.pendingConnectionCredit + bytes > MAX_WINDOW_SIZE ||
      (this.pendingStreamCredits.get(streamId) ?? 0) + bytes > MAX_WINDOW_SIZE ||
      (!this.pendingStreamCredits.has(streamId) &&
        this.pendingStreamCredits.size >= NodeHttp2Connection.maxPendingCreditStreams)
    ) {
      this.flushPendingCredits();
    }
    this.pendingConnectionCredit += bytes;
    this.pendingStreamCredits.set(streamId, (this.pendingStreamCredits.get(streamId) ?? 0) + bytes);
    if (!this.inDataBatch) this.flushPendingCredits();
  }

  /**
   * Emits accumulated request-body receive credit once per inbound batch. One
   * connection-level WINDOW_UPDATE carries the batch total and one stream-level
   * WINDOW_UPDATE is emitted per still-open stream; all frames share a single
   * socket write unless an outbound field block is pending, in which case the
   * bounded control queue preserves wire ordering. Closed or evicted streams
   * contribute only to the connection-level credit.
   */
  private flushPendingCredits(): void {
    const connectionCredit = this.pendingConnectionCredit;
    if (connectionCredit === 0) return;
    const frames: Http2Frame[] = [encodeWindowUpdate(0, connectionCredit)];
    for (const [streamId, bytes] of this.pendingStreamCredits) {
      const stream = this.protocolState.getStream(streamId);
      if (stream && stream.state !== "closed") {
        frames.push(encodeWindowUpdate(streamId, bytes));
      }
    }
    const creditBytes = frames.length * (FRAME_HEADER_SIZE + 4);
    if (
      this.closed ||
      this.socket.destroyed ||
      this.endRequested ||
      this.protocolState.hasPendingOutboundHeaderBlock
    ) {
      return;
    }
    this.pendingConnectionCredit = 0;
    this.pendingStreamCredits.clear();
    try {
      const combined = new Uint8Array(creditBytes);
      let offset = 0;
      try {
        for (const frame of frames) {
          this.protocolState.sent(frame);
          offset = encodeFrameInto(combined, offset, frame, {
            maxFrameSize: this.protocolState.maxOutboundFrameSize,
          });
        }
      } catch (error) {
        // Keep credit already charged before a later frame was rejected.
        if (offset > 0) this.writeEncodedFrame(combined.subarray(0, offset));
        throw error;
      }
      this.writeEncodedFrame(combined.subarray(0, offset));
    } catch (error) {
      this.handleProtocolFailure(error);
    }
    this.finishDrainIfIdle();
  }

  /** Restores connection-level receive credit for discarded request body bytes. */
  private creditDiscardedRequestBody(bytes: number): void {
    if (
      bytes === 0 ||
      this.closed ||
      this.socket.destroyed ||
      this.endRequested ||
      this.protocolState.lifecycle === "closed"
    )
      return;
    try {
      this.sendControlFrame(encodeWindowUpdate(0, bytes));
    } catch (error) {
      this.handleProtocolFailure(error);
    }
  }

  /** Fails and removes all active streaming request bodies. */
  private abortRequestBodies(error: Error): void {
    for (const queue of this.requestBodies.values()) queue.abort(error);
    this.requestBodies.clear();
  }

  /** Fails and removes one streaming request body. */
  private abortStreamRequestBody(streamId: number, error: Error): void {
    this.requestBodies.get(streamId)?.abort(error);
    this.requestBodies.delete(streamId);
  }

  /**
   * @ru Отправляет потоковый ответ с обратным давлением по окнам и TCP.
   * @en Sends a streaming final response with flow-control and TCP backpressure.
   * HEADERS carrying `:status` is sent first. Chunks are pulled from `body` only
   * when both send windows and the socket allow writing. If `trailers` is set,
   * it ends the stream with a final HEADERS frame; otherwise an empty DATA frame
   * with END_STREAM is sent. Aborting `signal` sends RST_STREAM with CANCEL.
   * Graceful shutdown keeps the socket writable until every in-flight producer
   * settles; the server's bounded deadline remains the force-close backstop.
   * @param streamId Existing writable request stream.
   * @param status Final status code (200–599).
   * @param body Incremental response body producer.
   * @param options Optional trailers and cancellation signal.
   * @throws {RangeError} Invalid status or trailers containing pseudo-headers.
   * @throws {Error} Closed connection, invalid stream, reset, or abort.
   */
  async sendResponseStream(
    streamId: number,
    status: number,
    body: AsyncIterable<Uint8Array>,
    options: {
      headers?: readonly HpackHeaderField[];
      trailers?: readonly HpackHeaderField[];
      signal?: AbortSignal;
    } = {},
  ): Promise<void> {
    this.activeProducerCount += 1;
    try {
      await this.runResponseStream(streamId, status, body, options);
    } finally {
      this.activeProducerCount -= 1;
      // A producer may have been the last thing keeping a draining socket open.
      this.finishDrainIfIdle();
    }
  }

  /** Drives one registered response producer to completion. */
  private async runResponseStream(
    streamId: number,
    status: number,
    body: AsyncIterable<Uint8Array>,
    options: {
      headers?: readonly HpackHeaderField[];
      trailers?: readonly HpackHeaderField[];
      signal?: AbortSignal;
    } = {},
  ): Promise<void> {
    const stream = this.protocolState.getStream(streamId);
    if (
      this.closed ||
      this.socket.destroyed ||
      this.endRequested ||
      !stream ||
      stream.sentHeaders ||
      stream.state === "closed" ||
      stream.state === "half-closed-local" ||
      this.protocolState.hasPendingOutboundHeaderBlock
    ) {
      throw new Error("Response requires a writable stream and no pending header block");
    }
    if (!Number.isInteger(status) || status < 200 || status > 599) {
      throw new RangeError("Invalid final response status");
    }
    if (options.trailers) {
      if (options.trailers.some((field) => field.name.startsWith(":"))) {
        throw new RangeError("Response trailers must not contain pseudo-header fields");
      }
      validateResponseFields(options.trailers);
    }
    this.send({
      type: Http2FrameType.HEADERS,
      streamId,
      flags: 4,
      payload: this.responsePayload(status, options.headers),
    });

    const signal = options.signal;
    const iterator = body[Symbol.asyncIterator]();
    try {
      while (true) {
        await this.waitForResponseCapacity(streamId, signal);
        const next = await iterator.next();
        if (next.done) break;
        const chunk = next.value;
        if (!(chunk instanceof Uint8Array)) {
          throw new TypeError("Response body chunks must be Uint8Array values");
        }
        if ((status === 204 || status === 304) && chunk.byteLength > 0) {
          throw new RangeError("Status 204 and 304 responses must not carry a body");
        }
        let offset = 0;
        while (offset < chunk.byteLength) {
          await this.waitForResponseCapacity(streamId, signal);
          const current = this.protocolState.getStream(streamId)!;
          const size = Math.min(
            chunk.byteLength - offset,
            this.protocolState.maxOutboundFrameSize,
            this.protocolState.connectionSendWindow,
            current.sendWindow,
          );
          if (size <= 0) continue;
          const end = offset + size;
          this.sendStreamData(streamId, chunk.subarray(offset, end), 0);
          offset = end;
        }
      }
      await this.waitForResponseCapacity(streamId, signal);
      await this.waitForResponseCapacity(streamId, signal);
      if (options.trailers) {
        this.send({
          type: Http2FrameType.HEADERS,
          streamId,
          flags: 4 | 1,
          payload: this.encodeHeaderBlock(options.trailers, "Trailer"),
        });
      } else {
        this.sendStreamData(streamId, EMPTY_PAYLOAD, 1);
      }
    } catch (error) {
      const current = this.protocolState.getStream(streamId);
      if (
        current &&
        current.state !== "closed" &&
        current.state !== "half-closed-local" &&
        !this.closed &&
        !this.socket.destroyed
      ) {
        this.send(encodeRstStream(streamId, Http2ErrorCode.CANCEL));
      }
      throw error;
    } finally {
      try {
        await iterator.return?.();
      } catch {
        // Producer cleanup failures must not mask the streaming error.
      }
    }
  }

  /** Enqueues a streaming DATA frame in the unified FIFO scheduler. */
  private sendStreamData(streamId: number, payload: Uint8Array, flags: number): void {
    this.send({ type: Http2FrameType.DATA, streamId, flags, payload });
  }

  private async waitForResponseCapacity(streamId: number, signal?: AbortSignal): Promise<void> {
    while (true) {
      if (signal?.aborted) throw this.abortError(signal);
      if (this.closed || this.socket.destroyed || this.endRequested) {
        throw new Error("Cannot send an HTTP/2 frame on a closed connection");
      }
      if (this.protocolState.hasPendingOutboundHeaderBlock) {
        await this.waitForProgress(signal);
        continue;
      }
      const stream = this.protocolState.getStream(streamId);
      if (!stream || stream.state === "closed" || stream.state === "half-closed-local") {
        throw new Error("Response stream closed before completion");
      }
      if (!this.canSubmitResponse(FRAME_HEADER_SIZE + this.protocolState.maxOutboundFrameSize)) {
        await this.waitForProgress(signal);
        continue;
      }
      if (
        Math.min(
          this.protocolState.maxOutboundFrameSize,
          this.protocolState.connectionSendWindow,
          stream.sendWindow,
        ) > 0
      ) {
        return;
      }
      await this.waitForProgress(signal);
    }
  }

  /** Sends a frame using the peer's advertised maximum frame size. */
  send(frame: Http2Frame): void {
    if (this.closed || this.socket.destroyed || this.endRequested) {
      throw new Error("Cannot send an HTTP/2 frame on a closed connection");
    }
    const encoded = encodeFrame(frame, {
      maxFrameSize: this.protocolState.maxOutboundFrameSize,
    });
    const hadPendingHeaderBlock = this.protocolState.hasPendingOutboundHeaderBlock;
    this.protocolState.sent(frame);
    if (hadPendingHeaderBlock && !this.protocolState.hasPendingOutboundHeaderBlock) {
      this.notifyProgress();
    }
    if (frame.type === Http2FrameType.SETTINGS && (frame.flags & 1) === 0) {
      const settings = decodeSettings(frame).settings;
      this.pendingLocalSettings.push({ settings, waiter: this.nextSettingsWaiter });
      this.nextSettingsWaiter = undefined;
      for (const setting of settings) {
        if (
          setting.id === Http2SettingId.HEADER_TABLE_SIZE &&
          setting.value > this.hpackDecoder.maxTableSize
        ) {
          this.hpackDecoder.setAllowedMaxTableSize(setting.value);
        }
      }
    }
    if (frame.type === Http2FrameType.RST_STREAM) {
      this.headerBlocks.discard(frame.streamId);
      this.requests.discard(frame.streamId);
      this.discardResponse(frame.streamId);
      this.abortStreamRequestBody(frame.streamId, new Error("Stream reset"));
    }
    this.decoder.setMaxFrameSize(this.protocolState.maxInboundFrameSize);
    this.writeEncodedFrame(encoded);
    if (!this.protocolState.hasPendingOutboundHeaderBlock) {
      while (this.pendingControlFrames.length > 0) {
        const control = this.pendingControlFrames[0]!;
        // Stream errors close local state when the reset is scheduled, not
        // when it reaches the wire. This also permits resets of idle PRIORITY.
        if (control.type !== Http2FrameType.RST_STREAM) this.protocolState.sent(control);
        this.writeFrame(control);
        this.pendingControlFrames.shift();
      }
    }
    this.flushResponses();
    this.pump();
    this.finishDrainIfIdle();
  }

  /**
   * @ru Начинает graceful shutdown немедленно; GOAWAY ждёт завершения исходящего блока заголовков.
   * @en Starts draining immediately; GOAWAY waits for any outbound field block.
   * TCP is half-closed after queued control frames are written and all active
   * streams, outbound field blocks, and in-flight response producers complete.
   * Repeated calls are no-ops. Queue overflow aborts TCP and reports an error
   * through onError.
   */
  close(): void {
    if (this.closed || this.socket.destroyed || this.protocolState.isDraining) return;
    this.protocolState.beginDrain();
    try {
      this.sendControlFrame(
        encodeGoaway(this.protocolState.lastAcceptedPeerStreamId, Http2ErrorCode.NO_ERROR),
      );
    } catch (error) {
      this.handleProtocolFailure(error);
    }
  }

  /** Aborts the underlying TCP connection without a protocol-level shutdown. */
  destroy(error?: Error): void {
    if (this.closed) return;
    this.closed = true;
    this.inFlightBytes = 0;
    this.writeAccountingCleared = true;
    this.releaseWriteSlots();
    this.pendingControlFrames.length = 0;
    this.headerBlocks.clear();
    this.requests.clear();
    this.responses.clear();
    this.queuedResponseBytes = 0;
    this.readyResponses.length = 0;
    this.readyResponseBytes = 0;
    this.abortRequestBodies(error ?? new Error("Connection destroyed"));
    this.rejectPendingSessionOperations(error ?? new Error("Connection destroyed"));
    this.notifyProgress();
    this.socket.destroy(error);
  }

  /** Latest peer-advertised SETTINGS. */
  get remoteSettings(): Http2SessionSettings {
    return settingsObject(this.remoteSettingsMap);
  }

  /** Latest acknowledged local SETTINGS. */
  get localSettings(): Http2SessionSettings {
    return settingsObject(this.localSettingsMap);
  }

  /** Connection state and flow-control snapshot. */
  get state(): Http2SessionState {
    return {
      status: this.protocolState.lifecycle,
      prefaceComplete: this.prefaceComplete,
      activeStreams: this.protocolState.activeStreamCount,
      lastStreamId: this.protocolState.lastAcceptedPeerStreamId,
      remoteSettings: this.remoteSettings,
      localSettings: this.localSettings,
      flowControl: {
        connectionSendWindow: this.protocolState.connectionSendWindow,
        connectionReceiveWindow: this.protocolState.connectionReceiveWindow,
      },
    };
  }

  /**
   * @ru Отправляет SETTINGS и ожидает подтверждения ACK.
   * @en Sends SETTINGS and resolves when the peer acknowledges them.
   * @throws {RangeError|Http2ProtocolError} Invalid SETTINGS values.
   * @throws {Error} Connection closed before the acknowledgment.
   */
  settings(values: readonly Http2Setting[]): Promise<void> {
    const frame = encodeSettings(values);
    return new Promise<void>((resolve, reject) => {
      if (this.closed || this.socket.destroyed || this.endRequested) {
        reject(new Error("Cannot send SETTINGS on a closed connection"));
        return;
      }
      this.nextSettingsWaiter = { resolve, reject };
      try {
        this.send(frame);
      } catch (error) {
        this.nextSettingsWaiter = undefined;
        reject(error instanceof Error ? error : new Error(String(error)));
      }
    });
  }

  /**
   * @ru Отправляет PING и ожидает ACK с заданным таймаутом.
   * @en Sends a PING and resolves with its eight-byte opaque data on ACK.
   * @param opaqueData Optional eight-byte payload; random bytes are generated when omitted.
   * @param timeoutMs Acknowledgment timeout in milliseconds; defaults to 5000.
   * @throws {RangeError} Invalid opaque data or timeout.
   * @throws {Error} Connection closed or PING timed out.
   */
  ping(opaqueData?: Uint8Array, timeoutMs = 5000): Promise<Buffer> {
    const payload = opaqueData === undefined ? randomBytes(8) : Buffer.from(opaqueData);
    if (payload.byteLength !== 8) throw new RangeError("PING payload must contain exactly 8 bytes");
    if (!Number.isFinite(timeoutMs) || timeoutMs <= 0) {
      throw new RangeError("timeoutMs must be a positive finite number");
    }
    if (this.closed || this.socket.destroyed || this.endRequested) {
      return Promise.reject(new Error("Cannot send PING on a closed connection"));
    }
    const key = payload.toString("hex");
    return new Promise<Buffer>((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pendingPings.delete(key);
        reject(new Error("PING timed out"));
      }, timeoutMs);
      this.pendingPings.set(key, { resolve, reject, timer });
      try {
        this.sendControlFrame(encodePing(payload, false));
      } catch (error) {
        const pending = this.pendingPings.get(key);
        if (pending) {
          clearTimeout(pending.timer);
          this.pendingPings.delete(key);
        }
        reject(error instanceof Error ? error : new Error(String(error)));
      }
    });
  }

  /**
   * @ru Отправляет GOAWAY с явным lastStreamID и кодом ошибки.
   * @en Sends GOAWAY with an explicit last accepted stream ID and error code.
   * @throws {RangeError} Invalid lastStreamID, errorCode, or debugData size.
   * @throws {Error} Connection closed or control queue overflow.
   */
  goaway(lastStreamID?: number, errorCode = Http2ErrorCode.NO_ERROR, debugData?: Uint8Array): void {
    if (this.closed || this.socket.destroyed) {
      throw new Error("Cannot send GOAWAY on a closed connection");
    }
    const frame = encodeGoaway(
      lastStreamID ?? this.protocolState.lastAcceptedPeerStreamId,
      errorCode,
      debugData,
    );
    this.protocolState.beginDrain();
    this.sendControlFrame(frame);
  }

  private rejectPendingSessionOperations(error: Error): void {
    for (const entry of this.pendingLocalSettings.splice(0)) entry.waiter?.reject(error);
    this.nextSettingsWaiter = undefined;
    for (const pending of this.pendingPings.values()) {
      clearTimeout(pending.timer);
      pending.reject(error);
    }
    this.pendingPings.clear();
  }

  private safeEmit<K extends keyof NodeHttp2ConnectionEventMap>(
    event: K,
    ...args: NodeHttp2ConnectionEventMap[K]
  ): void {
    const emit = this.emit.bind(this) as <T extends keyof NodeHttp2ConnectionEventMap>(
      name: T,
      ...values: NodeHttp2ConnectionEventMap[T]
    ) => boolean;
    try {
      emit(event, ...args);
    } catch (error) {
      this.reportError(asError(error));
    }
  }

  private handleData(chunk: Uint8Array): void {
    if (this.closed || this.socket.destroyed || this.endRequested) return;
    this.inDataBatch = true;

    try {
      let offset = 0;
      if (!this.prefaceComplete) {
        const remaining = this.expectedPreface.byteLength - this.prefaceOffset;
        const take = Math.min(remaining, chunk.byteLength);

        for (let index = 0; index < take; index += 1) {
          const actual = chunk[index];
          const expected = this.expectedPreface[this.prefaceOffset + index];
          if (actual !== expected) {
            throw new Http2ProtocolError(
              "Invalid HTTP/2 client connection preface",
              Http2ErrorCode.PROTOCOL_ERROR,
            );
          }
        }

        this.prefaceOffset += take;
        offset = take;
        if (this.prefaceOffset !== this.expectedPreface.byteLength) return;
        this.prefaceComplete = true;
      }

      if (offset < chunk.byteLength) {
        const frames = this.decoder.push(chunk.subarray(offset));
        for (const frame of frames) {
          if (this.closed || this.socket.destroyed || this.endRequested) break;
          try {
            this.handleFrame(frame);
          } catch (error) {
            if (this.handleProtocolFailure(error)) break;
          }
        }
      }
    } catch (error) {
      this.handleProtocolFailure(error);
    } finally {
      this.inDataBatch = false;
      this.flushPendingCredits();
    }
  }

  private handleFrame(frame: Http2Frame): void {
    let headerFragment: Uint8Array | undefined;
    let streamFailure: Http2ProtocolError | undefined;
    try {
      headerFragment = this.protocolState.receive(frame);
    } catch (error) {
      if (
        !(error instanceof Http2ProtocolError) ||
        error.streamId === undefined ||
        error.streamId === 0
      )
        throw error;
      streamFailure = error;
    }
    // Even refused/closed-stream HEADERS must update the connection's HPACK context.
    const block = this.headerBlocks.receive(frame, streamFailure !== undefined, headerFragment);
    if (streamFailure) throw streamFailure;
    let completed = block ? this.requests.receiveHeaders(block) : undefined;

    if (block && !this.requestBodies.has(block.streamId) && this.options.onRequestStream) {
      const fields = completed ?? this.requests.getPendingHeaders(block.streamId);
      if (fields) {
        let body: AsyncIterable<Uint8Array> = EMPTY_BODY;
        if (!block.endStream) {
          const queue = new Http2BodyQueue({
            maxBufferedBytes:
              this.options.maxRequestBodyBufferBytes ??
              NodeHttp2Connection.defaultMaxRequestBodyBufferBytes,
            onConsume: (bytes) => this.creditRequestBody(block.streamId, bytes),
            onDiscard: (bytes) => this.creditDiscardedRequestBody(bytes),
          });
          this.requestBodies.set(block.streamId, queue);
          body = queue;
        }
        this.lastHeadersFrameValue = frame;
        this.options.onStreamOpen?.(block.streamId);
        try {
          this.options.onRequestStream({ ...fields, streamId: block.streamId }, body, this);
        } catch (error) {
          this.reportError(asError(error));
        }
      }
    }

    if (frame.type === Http2FrameType.DATA) {
      // Padding was validated by protocolState.receive(); it consumes flow control,
      // but is not part of the HTTP message content.
      const padded = (frame.flags & 8) !== 0;
      const bytes = frame.payload.byteLength - (padded ? 1 + frame.payload[0]! : 0);
      completed = this.requests.receiveData(frame.streamId, bytes, (frame.flags & 1) !== 0);
      const body = this.requestBodies.get(frame.streamId);
      if (body) {
        const payload = frame.payload.subarray(padded ? 1 : 0, padded ? 1 + bytes : bytes);
        const pushed = zeroCopyConnections.has(this)
          ? body.tryPushBorrowed(payload, frame.payload.byteLength)
          : this.options.onRequestBodyChunk
            ? this.options.onRequestBodyChunk(frame.streamId, payload, frame.payload.byteLength)
            : body.tryPush(payload, frame.payload.byteLength);
        if (!pushed) {
          body.abort(new Error("Request body buffer exceeded"));
          this.requestBodies.delete(frame.streamId);
          if (!this.closed && !this.socket.destroyed) {
            try {
              this.send(encodeRstStream(frame.streamId, Http2ErrorCode.ENHANCE_YOUR_CALM));
            } catch {
              // The stream may already be closed.
            }
          }
          try {
            this.sendControlFrame(encodeWindowUpdate(0, frame.payload.byteLength));
          } catch {
            // Connection credit is best-effort once the stream is overloaded.
          }
        }
      } else {
        // No streaming consumer retains these bytes; restore credit immediately.
        this.creditRequestBody(frame.streamId, frame.payload.byteLength);
      }
    } else if (frame.type === Http2FrameType.RST_STREAM) {
      this.requests.discard(frame.streamId);
      this.discardResponse(frame.streamId);
      this.headerBlocks.discard(frame.streamId);
      this.abortStreamRequestBody(frame.streamId, new Error("Stream reset"));
      this.options.onStreamAbort?.(frame.streamId, new Error("Stream reset"));
    }
    if (frame.type === Http2FrameType.WINDOW_UPDATE) {
      this.notifyProgress();
      this.flushResponses();
      this.pump();
    }
    if (frame.type === Http2FrameType.SETTINGS && (frame.flags & 1) !== 0) {
      const entry = this.pendingLocalSettings.shift()!;
      for (const setting of entry.settings) {
        this.localSettingsMap.set(setting.id, setting.value);
        if (setting.id === Http2SettingId.HEADER_TABLE_SIZE) {
          this.acknowledgedTableSize = setting.value;
        }
      }
      // Older ACKs cannot revoke allowances advertised by newer SETTINGS.
      let allowed = this.acknowledgedTableSize;
      for (const pending of this.pendingLocalSettings) {
        for (const setting of pending.settings) {
          if (setting.id === Http2SettingId.HEADER_TABLE_SIZE)
            allowed = Math.max(allowed, setting.value);
        }
      }
      this.hpackDecoder.setAllowedMaxTableSize(allowed);
      entry.waiter?.resolve();
      this.safeEmit("localSettings", this.localSettings);
      this.notifyProgress();
      this.flushResponses();
      this.pump();
    }

    if (frame.type === Http2FrameType.SETTINGS && (frame.flags & 0x1) === 0) {
      const decoded = decodeSettings(frame);
      for (const setting of decoded.settings) {
        this.remoteSettingsMap.set(setting.id, setting.value);
        if (setting.id === Http2SettingId.HEADER_TABLE_SIZE) {
          this.encoder.setMaxTableSize(Math.min(setting.value, 4096));
          this.encoderPendingTableSizeUpdate = true;
        }
      }
      this.sendControlFrame(encodeSettings([], true));
      this.safeEmit("remoteSettings", this.remoteSettings);
    } else if (frame.type === Http2FrameType.PING) {
      const decoded = decodePing(frame);
      const opaqueData = Buffer.from(decoded.opaqueData);
      if (decoded.ack) {
        const pending = this.pendingPings.get(opaqueData.toString("hex"));
        if (pending) {
          this.pendingPings.delete(opaqueData.toString("hex"));
          clearTimeout(pending.timer);
          pending.resolve(opaqueData);
        }
      } else {
        this.sendControlFrame(encodePing(decoded.opaqueData, true));
      }
      this.safeEmit("ping", { ack: decoded.ack, opaqueData });
    } else if (frame.type === Http2FrameType.GOAWAY) {
      const decoded = decodeGoaway(frame);
      this.safeEmit("goaway", {
        lastStreamId: decoded.lastStreamId,
        errorCode: decoded.errorCode,
        debugData: Buffer.from(decoded.debugData),
      });
    }

    if (block) {
      try {
        this.options.onHeaders?.(block, this);
      } catch (error) {
        this.reportError(asError(error));
      }
    }
    if (completed) {
      const body = this.requestBodies.get(frame.streamId);
      if (body) {
        body.finish();
        this.requestBodies.delete(frame.streamId);
      }
      try {
        this.options.onRequest?.({ ...completed, streamId: frame.streamId }, this);
      } catch (error) {
        this.reportError(asError(error));
      }
    }
    // Outbound DATA can become writable only when peer flow-control credit
    // changes. Other frame paths either leave send windows unchanged or call
    // send(), which already advances queued responses.
    if (frame.type === Http2FrameType.WINDOW_UPDATE) {
      this.flushResponses();
      this.pump();
    }
    try {
      this.options.onFrame?.(frame, this);
    } catch (error) {
      this.reportError(asError(error));
    }
    this.finishDrainIfIdle();
  }

  /**
   * @ru Откладывает служебные кадры до конца исходящего блока заголовков; переполнение закрывает TCP.
   * @en Defers adapter-generated control frames until the outbound field block ends.
   * @param frame Automatic ACK, stream-error reset, or graceful GOAWAY.
   * @throws {Http2ProtocolError} If the bounded control-frame queue is full.
   */
  private sendControlFrame(frame: Http2Frame): void {
    if (!this.protocolState.hasPendingOutboundHeaderBlock) {
      if (frame.type === Http2FrameType.RST_STREAM) {
        this.writeFrame(frame);
        this.finishDrainIfIdle();
      } else {
        this.send(frame);
      }
      return;
    }
    if (this.pendingControlFrames.length >= NodeHttp2Connection.maxPendingControlFrames) {
      const error = new Http2ProtocolError(
        "Too many control frames pending an outbound CONTINUATION",
        Http2ErrorCode.ENHANCE_YOUR_CALM,
      );
      // GOAWAY cannot interrupt the field block either; abort the transport.
      this.destroy();
      throw error;
    }
    this.pendingControlFrames.push(frame);
  }

  private handleProtocolFailure(error: unknown): boolean {
    const normalized = asError(error);
    this.reportError(normalized);

    if (this.closed || this.socket.destroyed) return true;

    if (
      normalized instanceof Http2ProtocolError &&
      normalized.streamId !== undefined &&
      normalized.streamId > 0
    ) {
      try {
        this.protocolState.closeStream(normalized.streamId);
        this.headerBlocks.discard(normalized.streamId);
        this.requests.discard(normalized.streamId);
        this.discardResponse(normalized.streamId);
        this.abortStreamRequestBody(normalized.streamId, normalized);
        this.options.onStreamAbort?.(normalized.streamId, normalized);
        this.sendControlFrame(encodeRstStream(normalized.streamId, normalized.code));
        return false;
      } catch (resetError) {
        return this.handleProtocolFailure(resetError);
      }
    }

    // A fatal error cannot wait for application-owned CONTINUATION output.
    // Abort rather than emitting an illegal, interleaved GOAWAY.
    if (this.protocolState.hasPendingOutboundHeaderBlock) {
      this.destroy();
      return true;
    }

    const code =
      normalized instanceof Http2ProtocolError ? normalized.code : Http2ErrorCode.INTERNAL_ERROR;

    try {
      this.protocolState.beginDrain();
      this.writeFrame(encodeGoaway(this.protocolState.lastAcceptedPeerStreamId, code));
      this.endRequested = true;
      this.socket.end();
    } catch {
      this.socket.destroy(normalized);
      return true;
    }
    return true;
  }

  private writeFrame(frame: Http2Frame): void {
    const encoded = encodeFrame(frame, {
      maxFrameSize: this.protocolState.maxOutboundFrameSize,
    });
    this.writeEncodedFrame(encoded);
  }

  /** Acquires a free buffer of at least `required` bytes, or undefined when all slots are busy. */
  private acquireWriteSlot(required: number): WriteSlot | undefined {
    for (const slot of this.writeSlots) {
      if (!slot.busy) {
        if (slot.buffer.byteLength < required) {
          slot.buffer = new Uint8Array(Math.max(required, slot.buffer.byteLength * 2));
        }
        slot.busy = true;
        slot.inFlight = true;
        return slot;
      }
    }
    if (this.writeSlots.length < NodeHttp2Connection.maxWriteSlots) {
      const slot: WriteSlot = {
        buffer: new Uint8Array(required),
        busy: true,
        inFlight: true,
        release: () => {
          if (!slot.inFlight) return;
          slot.inFlight = false;
          slot.busy = false;
        },
      };
      this.writeSlots.push(slot);
      return slot;
    }
    return undefined;
  }

  /** Frees every slot on socket teardown; per-write release callbacks are idempotent. */
  private releaseWriteSlots(): void {
    for (const slot of this.writeSlots) {
      slot.inFlight = false;
      slot.busy = false;
    }
  }

  private writeEncodedFrame(encoded: Uint8Array, slot?: WriteSlot): void {
    const view = Buffer.from(encoded.buffer, encoded.byteOffset, encoded.byteLength);
    // TLS encrypts one record per write() call. Corking for the rest of this
    // microtask lets Node coalesce multiple responses into fewer TLS records
    // and syscalls without changing HTTP/2 framing or flow-control semantics.
    // Cleartext sockets keep the original per-write behavior.
    const corked = this.socket instanceof TLSSocket && !this.tlsCorked;
    if (corked) {
      this.tlsCorked = true;
      this.socket.cork();
      queueMicrotask(() => {
        this.tlsCorked = false;
        this.socket.uncork();
      });
    }
    // TCP keeps the original write path without per-write callback allocations.
    if (!(this.socket instanceof TLSSocket)) {
      if (slot === undefined) {
        if (!this.socket.write(view)) this.writeBlocked = true;
        return;
      }
      let released = false;
      const releaseSlot = (): void => {
        if (released) return;
        released = true;
        slot.release();
      };
      if (!this.socket.write(view, releaseSlot)) this.writeBlocked = true;
      return;
    }
    const bytes = view.byteLength;
    this.inFlightBytes += bytes;
    let released = false;
    const release = (): void => {
      if (released) return;
      released = true;
      if (!this.writeAccountingCleared) this.inFlightBytes -= bytes;
      slot?.release();
      this.notifyProgress();
      this.pump();
      this.flushResponses();
    };
    if (!this.socket.write(view, release)) this.writeBlocked = true;
  }

  /** Composite TLS/kernel backpressure: highWaterMark latch plus unacked write bytes. */
  private hasInFlightCapacity(): boolean {
    return (
      !(this.socket instanceof TLSSocket) ||
      this.inFlightBytes < NodeHttp2Connection.maxInFlightBytesPerConnection
    );
  }

  private canSubmitResponse(bytes: number): boolean {
    if (this.writeBlocked) return false;
    if (!(this.socket instanceof TLSSocket)) return true;
    return this.inFlightBytes + bytes <= NodeHttp2Connection.maxInFlightBytesPerConnection;
  }

  /** Admission before HPACK encoding; rejected responses never mutate encoder state. */
  private canAdmitResponse(bytes: number): boolean {
    const used =
      this.queuedResponseBytes +
      this.readyResponseBytes +
      this.inFlightBytes +
      this.activeProducerCount * NodeHttp2Connection.reservedPerProducer;
    return (
      used + bytes <= NodeHttp2Connection.responseBudgetLimit &&
      this.queuedResponseBytes + this.readyResponseBytes + bytes <=
        NodeHttp2Connection.queuedResponseLimit
    );
  }

  private finishDrainIfIdle(): void {
    if (
      !this.endRequested &&
      !this.closed &&
      !this.socket.destroyed &&
      this.protocolState.isDraining &&
      this.activeProducerCount === 0 &&
      this.protocolState.activeStreamCount === 0 &&
      this.pendingControlFrames.length === 0 &&
      !this.protocolState.hasPendingOutboundHeaderBlock &&
      !this.headerBlocks.isPending
    ) {
      this.endRequested = true;
      if (typeof this.socket.end === "function") this.socket.end();
    }
  }

  private reportError(error: Error): void {
    try {
      this.options.onError?.(error, this);
    } catch {
      // User error handlers must not crash the protocol connection.
    }
    if (this.listenerCount("error") > 0) {
      try {
        this.emit("error", error);
      } catch {
        // User error handlers must not crash the protocol connection.
      }
    }
  }
}

function settingsObject(map: Map<number, number>): Http2SessionSettings {
  const out: Record<number, number> = {};
  for (const [id, value] of map) out[id] = value;
  return out;
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}
