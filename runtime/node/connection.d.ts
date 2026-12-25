import { EventEmitter } from "node:events";
import type { Socket } from "node:net";
import { Buffer } from "node:buffer";
import { Http2ErrorCode } from "../../errors.js";
import type { DecodedHeaderBlock } from "../../connection/header-block.js";
import type { Http2RequestHeaders } from "../../connection/request-headers.js";
import type { HpackHeaderField } from "../../hpack/types.js";
import type { Http2ConnectionLifecycle } from "../../connection/state.js";
import type { Http2Frame } from "../../frame/types.js";
import type { Http2Setting } from "../../frame/control.js";
/** @internal Enables zero-copy DATA enqueue for the Node-compatible adapter. */
export declare function enableZeroCopyRequestBody(connection: NodeHttp2Connection): void;
/** Shared empty async iterable for opening HEADERS that already carry END_STREAM. */
export declare const EMPTY_BODY: AsyncIterableIterator<Uint8Array>;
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
    readonly onRequestStream?: (request: NodeHttp2Request, body: AsyncIterable<Uint8Array>, connection: NodeHttp2Connection) => void;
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
    readonly onCompatStreamClose?: (streamId: number, reason: "reset" | "end-stream" | "connection") => void;
    /** @internal Compat activity hook; not a public server option. */
    readonly onCompatStreamActivity?: (streamId: number) => void;
    /** @ru Хук нулевого копирования для тела запроса; очередь становится владельцем фрагмента. @en Zero-copy request body hook; must enqueue the borrowed chunk. */
    readonly onRequestBodyChunk?: (streamId: number, chunk: Uint8Array, creditBytes: number) => boolean;
}
/**
 * A minimal Node TCP binding for the h2engine protocol primitives.
 * It performs the HTTP/2 prior-knowledge preface, connection-level control-frame
 * handling, stream lifecycle validation, flow-control accounting, and bounded
 * connection-scoped HPACK decoding, request field validation, and body-length
 * accounting, and completed-request dispatch.
 */
export declare class NodeHttp2Connection extends EventEmitter<NodeHttp2ConnectionEventMap> {
    private readonly socket;
    private readonly options;
    private readonly encoder;
    private encoderPendingTableSizeUpdate;
    private readonly responses;
    /** Unencoded responses in strict enqueue order; HEADERS are encoded only in pump(). */
    private readonly readyResponses;
    private readyResponseBytes;
    private pumping;
    private readonly requestBodies;
    /** Response producers that may still emit frames after drain begins. */
    private activeProducerCount;
    private readonly progressWaiters;
    private queuedResponseBytes;
    private writeBlocked;
    /** Bytes submitted to socket.write() whose completion callback has not fired. */
    private inFlightBytes;
    /** Set when teardown takes over inFlightBytes accounting; late callbacks must not subtract again. */
    private writeAccountingCleared;
    private tlsCorked;
    private flushingResponses;
    private readonly decoder;
    private readonly hpackDecoder;
    private readonly headerBlocks;
    private readonly requests;
    private readonly pendingLocalSettings;
    private nextSettingsWaiter;
    private acknowledgedTableSize;
    private readonly expectedPreface;
    private prefaceOffset;
    private prefaceComplete;
    private readonly protocolState;
    private closed;
    private endRequested;
    private readonly pendingControlFrames;
    private static readonly maxPendingControlFrames;
    private static readonly defaultMaxRequestBodyBufferBytes;
    private static readonly maxWriteSlots;
    private static readonly ringThreshold;
    /** Design parameter (WP6.1 V2): cap on TLS + kernel bytes not yet acked by write callbacks. */
    private static readonly maxInFlightBytesPerConnection;
    /** Design parameter (WP6.1 V2): per-connection response memory budget. */
    private static readonly responseBudgetLimit;
    private static readonly queuedResponseLimit;
    private static readonly reservedPerProducer;
    /** Bounded pool of coalesced-write buffers; a slot is free only after its write callback. */
    private readonly writeSlots;
    /** Connection-level receive credit accumulated in the current batch, not yet emitted. */
    private pendingConnectionCredit;
    /** Per-stream receive credit accumulated in the current batch, not yet emitted. */
    private readonly pendingStreamCredits;
    /** HEADERS frame that opened the most recent inbound request stream. */
    private lastHeadersFrameValue;
    /** Latest peer-advertised SETTINGS values, keyed by setting ID. */
    private readonly remoteSettingsMap;
    /** Latest acknowledged local SETTINGS values, keyed by setting ID. */
    private readonly localSettingsMap;
    private readonly pendingPings;
    /** True inside the synchronous per-chunk frame loop; defers credit writes to its end. */
    private inDataBatch;
    /** Bound on distinct streams tracked in one pending-credit batch. */
    private static readonly maxPendingCreditStreams;
    constructor(socket: Socket, options: NodeHttp2ConnectionOptions);
    get isClosed(): boolean;
    get isPrefaceComplete(): boolean;
    get isDraining(): boolean;
    get activeStreamCount(): number;
    get lastAcceptedStreamId(): number;
    /** Opening HEADERS frame for the latest request stream (compat adapter). */
    get lastHeadersFrame(): Http2Frame;
    /**
     * @ru Передаёт заимствованный фрагмент тела в очередь потока без копирования.
     * @en Hands a borrowed body chunk to the stream's queue without copying.
     * Used by the zero-copy compat adapter; the queue takes ownership of `chunk`.
     */
    tryPushRequestBodyChunk(streamId: number, chunk: Uint8Array, creditBytes: number): boolean;
    /** Underlying TCP socket (compat adapter). */
    get tcpSocket(): Socket;
    get remoteAddress(): string | undefined;
    get remotePort(): number | undefined;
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
    sendResponse(streamId: number, status?: number, body?: Uint8Array, options?: NodeHttp2ResponseOptions): void;
    /** Guards required before HPACK encoding; remaining checks live in trySendCoalescedResponse. */
    private canBypassTlsQueue;
    private hasFreeWriteSlot;
    /** Single serialization point for response HEADERS encoding and outbound writes. */
    private pump;
    /**
     * @ru Возвращает байты HPACK-поля `:status` для финального ответа.
     * @en Returns the HPACK bytes for a final `:status` field. Static-table
     * statuses reuse a cached single indexed byte; other statuses use literal
     * incremental indexing, which mutates the encoder's dynamic table, so they
     * must be encoded on every use. A pending table-size update is emitted once,
     * keeping the peer's decoder table synchronized with ours.
     */
    private statusPayload;
    /**
     * @ru Кодирует блок `:status` и дополнительных полей ответа.
     * @en Encodes the `:status` field together with optional response headers.
     * The cached single-byte `:status` fast path is preserved when no custom
     * headers are supplied.
     */
    private responsePayload;
    /** Encodes an outbound HEADERS payload with a pre-check against maxOutboundFrameSize. */
    private encodeHeaderBlock;
    /**
     * @ru Выводит отложенное обновление размера таблицы HPACK, если оно есть.
     * @en Emits a pending HPACK dynamic table-size update once, if any, and
     * returns its bytes. It must lead the next header block so the peer shrinks
     * or grows its table in lockstep with the encoder.
     */
    private flushHpackTableSizeUpdate;
    /**
     * @ru Объединяет HEADERS и все DATA-кадры, влезающие в текущие окна, в одну запись в сокет, когда безопасно.
     * @en Writes response HEADERS together with every DATA frame that fits the
     * current flow-control windows in one socket write when TCP backpressure and
     * frame state allow it. Only an unsent remainder is copied for later flushes.
     * Returns false without side effects when the queued path is required instead.
     */
    private trySendCoalescedResponse;
    /** @ru Продвигает очередь с учётом обоих окон и TCP. @en Advances queued bodies within both flow-control windows and TCP backpressure. */
    private flushResponses;
    /** @ru Освобождает тело завершённого или сброшенного ответа. @en Releases a completed or reset response body. */
    private discardResponse;
    /** Wakes async response producers waiting for flow-control credit or TCP writability. */
    private notifyProgress;
    /** Resolves when credit, TCP writability, or connection termination changes. */
    private waitForProgress;
    private abortError;
    /**
     * Accumulates receive credit for consumed request-body bytes. Credit is
     * emitted once per inbound data event; a consumer reading outside such an
     * event (a streaming body) is flushed immediately so the peer cannot stall.
     */
    private creditRequestBody;
    /**
     * Emits accumulated request-body receive credit once per inbound batch. One
     * connection-level WINDOW_UPDATE carries the batch total and one stream-level
     * WINDOW_UPDATE is emitted per still-open stream; all frames share a single
     * socket write unless an outbound field block is pending, in which case the
     * bounded control queue preserves wire ordering. Closed or evicted streams
     * contribute only to the connection-level credit.
     */
    private flushPendingCredits;
    /** Restores connection-level receive credit for discarded request body bytes. */
    private creditDiscardedRequestBody;
    /** Fails and removes all active streaming request bodies. */
    private abortRequestBodies;
    /** Fails and removes one streaming request body. */
    private abortStreamRequestBody;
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
    sendResponseStream(streamId: number, status: number, body: AsyncIterable<Uint8Array>, options?: {
        headers?: readonly HpackHeaderField[];
        trailers?: readonly HpackHeaderField[];
        signal?: AbortSignal;
    }): Promise<void>;
    /** Drives one registered response producer to completion. */
    private runResponseStream;
    /** Enqueues a streaming DATA frame in the unified FIFO scheduler. */
    private sendStreamData;
    private waitForResponseCapacity;
    /** Sends a frame using the peer's advertised maximum frame size. */
    send(frame: Http2Frame): void;
    /**
     * @ru Начинает graceful shutdown немедленно; GOAWAY ждёт завершения исходящего блока заголовков.
     * @en Starts draining immediately; GOAWAY waits for any outbound field block.
     * TCP is half-closed after queued control frames are written and all active
     * streams, outbound field blocks, and in-flight response producers complete.
     * Repeated calls are no-ops. Queue overflow aborts TCP and reports an error
     * through onError.
     */
    close(): void;
    /** Aborts the underlying TCP connection without a protocol-level shutdown. */
    destroy(error?: Error): void;
    /** Latest peer-advertised SETTINGS. */
    get remoteSettings(): Http2SessionSettings;
    /** Latest acknowledged local SETTINGS. */
    get localSettings(): Http2SessionSettings;
    /** Connection state and flow-control snapshot. */
    get state(): Http2SessionState;
    /**
     * @ru Отправляет SETTINGS и ожидает подтверждения ACK.
     * @en Sends SETTINGS and resolves when the peer acknowledges them.
     * @throws {RangeError|Http2ProtocolError} Invalid SETTINGS values.
     * @throws {Error} Connection closed before the acknowledgment.
     */
    settings(values: readonly Http2Setting[]): Promise<void>;
    /**
     * @ru Отправляет PING и ожидает ACK с заданным таймаутом.
     * @en Sends a PING and resolves with its eight-byte opaque data on ACK.
     * @param opaqueData Optional eight-byte payload; random bytes are generated when omitted.
     * @param timeoutMs Acknowledgment timeout in milliseconds; defaults to 5000.
     * @throws {RangeError} Invalid opaque data or timeout.
     * @throws {Error} Connection closed or PING timed out.
     */
    ping(opaqueData?: Uint8Array, timeoutMs?: number): Promise<Buffer>;
    /**
     * @ru Отправляет GOAWAY с явным lastStreamID и кодом ошибки.
     * @en Sends GOAWAY with an explicit last accepted stream ID and error code.
     * @throws {RangeError} Invalid lastStreamID, errorCode, or debugData size.
     * @throws {Error} Connection closed or control queue overflow.
     */
    goaway(lastStreamID?: number, errorCode?: Http2ErrorCode, debugData?: Uint8Array): void;
    private rejectPendingSessionOperations;
    private safeEmit;
    private handleData;
    private handleFrame;
    /**
     * @ru Откладывает служебные кадры до конца исходящего блока заголовков; переполнение закрывает TCP.
     * @en Defers adapter-generated control frames until the outbound field block ends.
     * @param frame Automatic ACK, stream-error reset, or graceful GOAWAY.
     * @throws {Http2ProtocolError} If the bounded control-frame queue is full.
     */
    private sendControlFrame;
    private handleProtocolFailure;
    private writeFrame;
    /** Acquires a free buffer of at least `required` bytes, or undefined when all slots are busy. */
    private acquireWriteSlot;
    /** Frees every slot on socket teardown; per-write release callbacks are idempotent. */
    private releaseWriteSlots;
    private writeEncodedFrame;
    /** Composite TLS/kernel backpressure: highWaterMark latch plus unacked write bytes. */
    private hasInFlightCapacity;
    private canSubmitResponse;
    /** Admission before HPACK encoding; rejected responses never mutate encoder state. */
    private canAdmitResponse;
    private finishDrainIfIdle;
    private reportError;
}
//# sourceMappingURL=connection.d.ts.map