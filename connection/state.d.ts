import type { Http2Frame } from "../frame/types.js";
import type { Http2Setting } from "../frame/control.js";
export type Http2StreamLifecycle = "open" | "half-closed-remote" | "half-closed-local" | "closed";
export type Http2ConnectionLifecycle = "open" | "draining" | "closed";
export interface Http2StreamSnapshot {
    readonly id: number;
    readonly state: Http2StreamLifecycle;
    readonly receivedHeaders: boolean;
    readonly sentHeaders: boolean;
    readonly receiveWindow: number;
    readonly sendWindow: number;
    readonly receivedDataBytes: number;
}
export interface Http2ConnectionStateOptions {
    /** SETTINGS values sent by this endpoint in its connection preface. */
    readonly localSettings?: readonly Http2Setting[];
    /** Whether the initial local SETTINGS frame has already been sent. */
    readonly localSettingsOutstanding?: boolean;
    /** Maximum number of client-initiated streams accepted concurrently. */
    readonly maxConcurrentStreams?: number;
    /**
     * @ru Максимум закрытых потоков, историю которых хранит соединение.
     * @en Maximum number of closed streams whose records the connection retains.
     * Older closed streams are evicted first; this bounds per-connection memory
     * on long-lived connections with many streams. Frames arriving very late on
     * an evicted stream can then be treated as idle-stream protocol errors, which
     * is permitted by RFC 9113 Section 5.1.
     */
    readonly maxClosedStreams?: number;
    /** @internal Final stream-state transition notification. */
    readonly onStreamClose?: (streamId: number, reason: "reset" | "end-stream" | "connection") => void;
    /** @internal Validated inbound DATA / outbound HEADERS or DATA activity. */
    readonly onStreamActivity?: (streamId: number) => void;
}
/**
 * Runtime-independent HTTP/2 connection and stream state.
 *
 * This class validates inbound frame sequencing and tracks the stream and
 * flow-control state. It deliberately does not perform I/O or HPACK decoding.
 */
export declare class Http2ConnectionState {
    private readonly options;
    private readonly streams;
    /** Closed stream IDs in closure order; oldest entries are evicted first. */
    private closedStreamQueue;
    /** Index of the oldest live entry in closedStreamQueue. */
    private closedStreamQueueHead;
    private readonly maxClosedStreams;
    private localInitialWindowSize;
    private localMaxConcurrentStreams;
    private localMaxFrameSize;
    private peerInitialWindowSize;
    private peerMaxFrameSize;
    private receiveConnectionWindow;
    private sendConnectionWindow;
    private activeStreamCountValue;
    private lastPeerStreamId;
    private lastAcceptedPeerStreamIdValue;
    private continuationStreamId;
    private sentContinuationStreamId;
    private firstFrameReceived;
    private outstandingLocalSettings;
    private pendingPeerSettingsAcks;
    private peerGoawayLastStreamId;
    private draining;
    private closed;
    constructor(options?: Http2ConnectionStateOptions);
    get lastAcceptedPeerStreamId(): number;
    get lastSeenPeerStreamId(): number;
    get maxOutboundFrameSize(): number;
    get maxInboundFrameSize(): number;
    get isDraining(): boolean;
    get lifecycle(): Http2ConnectionLifecycle;
    get peerLastStreamIdOnGoaway(): number | undefined;
    /** Whether an outbound field block still requires CONTINUATION frames. */
    get hasPendingOutboundHeaderBlock(): boolean;
    get activeStreamCount(): number;
    get activeStreams(): readonly Http2StreamSnapshot[];
    get connectionReceiveWindow(): number;
    get connectionSendWindow(): number;
    get pendingSettingsAcknowledgements(): number;
    getStream(streamId: number): Http2StreamSnapshot | undefined;
    /**
     * Validates and applies one inbound frame. Throws an RFC-scoped error.
     * Returns the validated compressed field-block fragment for HEADERS frames so
     * the header assembler can reuse it instead of validating the payload twice;
     * every other frame type yields undefined.
     */
    receive(frame: Http2Frame): Uint8Array | undefined;
    /** Applies a server-originated frame to local stream and send-window state. */
    sent(frame: Http2Frame): void;
    /**
     * @ru Закрывает локальное состояние потока при планировании адаптером RST_STREAM.
     * @en Closes local stream state when the adapter schedules RST_STREAM.
     * @param streamId Stream identifier; unknown streams are left unchanged.
     */
    closeStream(streamId: number): void;
    /** Starts local graceful draining; no new peer-initiated streams are accepted. */
    beginDrain(): void;
    /** Marks the connection terminal after its underlying transport has closed. */
    markClosed(): void;
    private assertNotClosed;
    private enforceSentContinuationSequence;
    private enforceContinuationSequence;
    private receiveSettings;
    private receiveGoaway;
    /**
     * @ru Проверяет кадр RST_STREAM без выделения объекта с кодом ошибки.
     * @en Validates an RST_STREAM frame without allocating a decoded-error result.
     * The payload error code is ignored by state tracking, but validation must
     * still match decodeRstStream exactly.
     * @param frame RST_STREAM frame to validate.
     * @throws {Http2ProtocolError} On a zero stream identifier or invalid payload length.
     */
    private validateRstStream;
    /**
     * @ru Читает приращение WINDOW_UPDATE напрямую из полезной нагрузки.
     * @en Reads a WINDOW_UPDATE increment directly from the payload, preserving
     * decodeWindowUpdate validation and error semantics while avoiding a DataView
     * and a result-object allocation on this hot path.
     * @param frame WINDOW_UPDATE frame whose increment is read.
     * @returns The validated positive increment.
     * @throws {Http2ProtocolError} On invalid payload length or a zero increment.
     */
    private readWindowUpdateIncrement;
    private receiveRstStream;
    private receiveWindowUpdate;
    private receiveHeaders;
    private addClosedStreamTombstone;
    private receiveData;
    private markStreamClosed;
    private closeRemoteSide;
    private closeLocalSide;
    /** Retains a bounded closure history so old closed-stream records can be reclaimed. */
    private trackClosedStream;
    private receiveContinuation;
}
/**
 * @ru Проверяет HEADERS и возвращает фрагмент без padding и priority.
 * @en Validates HEADERS payload structure and returns its compressed field-block fragment.
 * Priority dependency semantics are validated separately by the state machine.
 * @param frame HEADERS frame with a nonzero stream identifier.
 * @returns A borrowed view excluding padding and priority metadata.
 * @throws {Http2ProtocolError} On invalid padding or priority metadata.
 */
export declare function validateHeadersPayload(frame: Http2Frame): Uint8Array;
//# sourceMappingURL=state.d.ts.map