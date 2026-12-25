import { DEFAULT_MAX_FRAME_SIZE, MAX_STREAM_ID, MAX_WINDOW_SIZE } from "../constants.js";
import { Http2ErrorCode, Http2ProtocolError } from "../errors.js";
import {
  decodeGoaway,
  decodePing,
  decodePriority,
  decodeSettings,
  Http2SettingId,
} from "../frame/control.js";
import { Http2FrameFlag, Http2FrameType } from "../frame/types.js";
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
  readonly onStreamClose?: (
    streamId: number,
    reason: "reset" | "end-stream" | "connection",
  ) => void;
  /** @internal Validated inbound DATA / outbound HEADERS or DATA activity. */
  readonly onStreamActivity?: (streamId: number) => void;
}

interface MutableStream {
  readonly id: number;
  state: Http2StreamLifecycle;
  receivedHeaders: boolean;
  sentHeaders: boolean;
  /** True when the stream was closed by RST_STREAM rather than END_STREAM. */
  closedByReset: boolean;
  receiveWindow: number;
  sendWindow: number;
  receivedDataBytes: number;
}

const ACK_FLAG = 0x1;
const END_STREAM_FLAG = Http2FrameFlag.END_STREAM;
const END_HEADERS_FLAG = Http2FrameFlag.END_HEADERS;
const PADDED_FLAG = Http2FrameFlag.PADDED;
const PRIORITY_FLAG = Http2FrameFlag.PRIORITY;

/**
 * Runtime-independent HTTP/2 connection and stream state.
 *
 * This class validates inbound frame sequencing and tracks the stream and
 * flow-control state. It deliberately does not perform I/O or HPACK decoding.
 */
export class Http2ConnectionState {
  private readonly streams = new Map<number, MutableStream>();
  /** Closed stream IDs in closure order; oldest entries are evicted first. */
  private closedStreamQueue: number[] = [];
  /** Index of the oldest live entry in closedStreamQueue. */
  private closedStreamQueueHead = 0;
  private readonly maxClosedStreams: number;
  private localInitialWindowSize: number;
  private localMaxConcurrentStreams: number;
  private localMaxFrameSize: number;
  private peerInitialWindowSize = 65_535;
  private peerMaxFrameSize = DEFAULT_MAX_FRAME_SIZE;
  private receiveConnectionWindow = 65_535;
  private sendConnectionWindow = 65_535;
  private activeStreamCountValue = 0;
  private lastPeerStreamId = 0;
  private lastAcceptedPeerStreamIdValue = 0;
  private continuationStreamId: number | undefined;
  private sentContinuationStreamId: number | undefined;
  private firstFrameReceived = false;
  private outstandingLocalSettings: number;
  private pendingPeerSettingsAcks = 0;
  private peerGoawayLastStreamId: number | undefined;
  private draining = false;
  private closed = false;

  constructor(private readonly options: Http2ConnectionStateOptions = {}) {
    if (
      options.maxClosedStreams !== undefined &&
      (!Number.isSafeInteger(options.maxClosedStreams) || options.maxClosedStreams < 0)
    ) {
      throw new RangeError("maxClosedStreams must be a non-negative safe integer");
    }
    this.maxClosedStreams = options.maxClosedStreams ?? 128;
    const localSettings = options.localSettings ?? [];
    this.localInitialWindowSize = lastSettingValue(
      localSettings,
      Http2SettingId.INITIAL_WINDOW_SIZE,
      65_535,
    );
    this.localMaxConcurrentStreams =
      options.maxConcurrentStreams ??
      lastSettingValue(
        localSettings,
        Http2SettingId.MAX_CONCURRENT_STREAMS,
        Number.POSITIVE_INFINITY,
      );
    this.localMaxFrameSize = lastSettingValue(
      localSettings,
      Http2SettingId.MAX_FRAME_SIZE,
      DEFAULT_MAX_FRAME_SIZE,
    );
    this.outstandingLocalSettings = options.localSettingsOutstanding ? 1 : 0;
  }

  get lastAcceptedPeerStreamId(): number {
    return this.lastAcceptedPeerStreamIdValue;
  }

  get lastSeenPeerStreamId(): number {
    return this.lastPeerStreamId;
  }

  get maxOutboundFrameSize(): number {
    return this.peerMaxFrameSize;
  }

  get maxInboundFrameSize(): number {
    return this.localMaxFrameSize;
  }

  get isDraining(): boolean {
    return this.draining;
  }

  get lifecycle(): Http2ConnectionLifecycle {
    if (this.closed) return "closed";
    return this.draining ? "draining" : "open";
  }

  get peerLastStreamIdOnGoaway(): number | undefined {
    return this.peerGoawayLastStreamId;
  }

  /** Whether an outbound field block still requires CONTINUATION frames. */
  get hasPendingOutboundHeaderBlock(): boolean {
    return this.sentContinuationStreamId !== undefined;
  }

  get activeStreamCount(): number {
    return this.activeStreamCountValue;
  }

  get activeStreams(): readonly Http2StreamSnapshot[] {
    const result: Http2StreamSnapshot[] = [];
    for (const stream of this.streams.values()) {
      if (stream.state !== "closed") result.push(snapshot(stream));
    }
    return result;
  }

  get connectionReceiveWindow(): number {
    return this.receiveConnectionWindow;
  }

  get connectionSendWindow(): number {
    return this.sendConnectionWindow;
  }

  get pendingSettingsAcknowledgements(): number {
    return this.pendingPeerSettingsAcks;
  }

  getStream(streamId: number): Http2StreamSnapshot | undefined {
    // Return the live record directly: MutableStream is structurally an
    // Http2StreamSnapshot and all callers read fields immediately, so this
    // avoids a per-call snapshot allocation without widening the return type.
    return this.streams.get(streamId);
  }

  /**
   * Validates and applies one inbound frame. Throws an RFC-scoped error.
   * Returns the validated compressed field-block fragment for HEADERS frames so
   * the header assembler can reuse it instead of validating the payload twice;
   * every other frame type yields undefined.
   */
  receive(frame: Http2Frame): Uint8Array | undefined {
    this.assertNotClosed("receive");

    if (!this.firstFrameReceived) {
      this.firstFrameReceived = true;
      if (frame.type !== Http2FrameType.SETTINGS || (frame.flags & ACK_FLAG) !== 0) {
        throw connectionError(
          "The first frame after the client connection preface must be a non-ACK SETTINGS frame",
          Http2ErrorCode.PROTOCOL_ERROR,
        );
      }
    }

    this.enforceContinuationSequence(frame);

    switch (frame.type) {
      case Http2FrameType.SETTINGS:
        this.receiveSettings(frame);
        return;
      case Http2FrameType.PING:
        decodePing(frame);
        return;
      case Http2FrameType.GOAWAY:
        this.receiveGoaway(frame);
        return;
      case Http2FrameType.PRIORITY:
        // RFC 9113 permits PRIORITY on idle and closed streams. It is advisory
        // and must not create a stream or advance the peer stream identifier.
        decodePriority(frame);
        return;
      case Http2FrameType.RST_STREAM:
        this.receiveRstStream(frame);
        return;
      case Http2FrameType.WINDOW_UPDATE:
        this.receiveWindowUpdate(frame);
        return;
      case Http2FrameType.HEADERS:
        return this.receiveHeaders(frame);
      case Http2FrameType.DATA:
        this.receiveData(frame);
        return;
      case Http2FrameType.CONTINUATION:
        this.receiveContinuation(frame);
        return;
      case Http2FrameType.PUSH_PROMISE:
        throw connectionError(
          "A client endpoint must not send PUSH_PROMISE to an HTTP/2 server",
          Http2ErrorCode.PROTOCOL_ERROR,
        );
      default:
        // Unknown extension frames are ignored unless a header block is open;
        // the continuation-sequence guard above handles that case.
        return;
    }
  }

  /** Applies a server-originated frame to local stream and send-window state. */
  sent(frame: Http2Frame): void {
    this.assertNotClosed("send");
    this.enforceSentContinuationSequence(frame);

    switch (frame.type) {
      case Http2FrameType.SETTINGS: {
        const decoded = decodeSettings(frame);
        if (decoded.ack) {
          if (this.pendingPeerSettingsAcks === 0) {
            throw connectionError(
              "Cannot send a SETTINGS acknowledgment without a peer SETTINGS frame",
              Http2ErrorCode.PROTOCOL_ERROR,
            );
          }
          this.pendingPeerSettingsAcks -= 1;
          return;
        }

        const nextInitial = lastSettingValue(
          decoded.settings,
          Http2SettingId.INITIAL_WINDOW_SIZE,
          this.localInitialWindowSize,
        );
        const delta = nextInitial - this.localInitialWindowSize;
        if (delta !== 0) {
          // Validate every affected window before mutating any of them so an
          // overflow leaves connection state untouched (all-or-nothing).
          for (const stream of this.streams.values()) {
            if (stream.state === "closed") continue;
            if (stream.receiveWindow + delta > MAX_WINDOW_SIZE) {
              throw connectionError(
                "Local SETTINGS_INITIAL_WINDOW_SIZE overflows a stream receive window",
                Http2ErrorCode.FLOW_CONTROL_ERROR,
              );
            }
          }
          for (const stream of this.streams.values()) {
            if (stream.state === "closed") continue;
            stream.receiveWindow += delta;
          }
          this.localInitialWindowSize = nextInitial;
        }
        this.localMaxConcurrentStreams = lastSettingValue(
          decoded.settings,
          Http2SettingId.MAX_CONCURRENT_STREAMS,
          this.localMaxConcurrentStreams,
        );
        this.localMaxFrameSize = lastSettingValue(
          decoded.settings,
          Http2SettingId.MAX_FRAME_SIZE,
          this.localMaxFrameSize,
        );
        this.outstandingLocalSettings += 1;
        return;
      }
      case Http2FrameType.HEADERS: {
        const stream = this.streams.get(frame.streamId);
        if (!stream || stream.state === "closed" || stream.state === "half-closed-local") {
          throw streamError(
            "Cannot send HEADERS on an idle or locally closed stream",
            Http2ErrorCode.STREAM_CLOSED,
            frame.streamId,
          );
        }
        validateHeadersPayload(frame);
        stream.sentHeaders = true;
        if ((frame.flags & END_HEADERS_FLAG) === 0) {
          this.sentContinuationStreamId = frame.streamId;
        }
        this.options.onStreamActivity?.(frame.streamId);
        if ((frame.flags & END_STREAM_FLAG) !== 0) this.closeLocalSide(stream);
        return;
      }
      case Http2FrameType.DATA: {
        const stream = this.streams.get(frame.streamId);
        if (!stream || stream.state === "closed" || stream.state === "half-closed-local") {
          throw streamError(
            "Cannot send DATA on an idle or locally closed stream",
            Http2ErrorCode.STREAM_CLOSED,
            frame.streamId,
          );
        }
        if (!stream.sentHeaders) {
          throw streamError(
            "Cannot send DATA before response HEADERS",
            Http2ErrorCode.PROTOCOL_ERROR,
            frame.streamId,
          );
        }
        if (frame.payload.byteLength > this.sendConnectionWindow) {
          throw connectionError(
            "Outbound DATA exceeds the connection flow-control window",
            Http2ErrorCode.FLOW_CONTROL_ERROR,
          );
        }
        if (frame.payload.byteLength > stream.sendWindow) {
          throw streamError(
            "Outbound DATA exceeds the stream flow-control window",
            Http2ErrorCode.FLOW_CONTROL_ERROR,
            frame.streamId,
          );
        }
        this.sendConnectionWindow -= frame.payload.byteLength;
        stream.sendWindow -= frame.payload.byteLength;
        this.options.onStreamActivity?.(frame.streamId);
        if ((frame.flags & END_STREAM_FLAG) !== 0) this.closeLocalSide(stream);
        return;
      }
      case Http2FrameType.PING:
        decodePing(frame);
        return;
      case Http2FrameType.PRIORITY:
        decodePriority(frame);
        return;
      case Http2FrameType.RST_STREAM: {
        this.validateRstStream(frame);
        const stream = this.streams.get(frame.streamId);
        if (!stream) {
          throw connectionError(
            "Cannot send RST_STREAM on an idle stream",
            Http2ErrorCode.PROTOCOL_ERROR,
          );
        }
        this.markStreamClosed(stream);
        return;
      }
      case Http2FrameType.WINDOW_UPDATE: {
        const increment = this.readWindowUpdateIncrement(frame);
        if (frame.streamId === 0) {
          this.receiveConnectionWindow = addWindow(
            this.receiveConnectionWindow,
            increment,
            "connection receive window",
          );
          return;
        }
        const stream = this.streams.get(frame.streamId);
        if (!stream) {
          throw connectionError(
            "Cannot send WINDOW_UPDATE on an idle stream",
            Http2ErrorCode.PROTOCOL_ERROR,
          );
        }
        if (stream.state !== "closed") {
          stream.receiveWindow = addWindow(
            stream.receiveWindow,
            increment,
            "stream receive window",
            frame.streamId,
          );
        }
        return;
      }
      case Http2FrameType.GOAWAY:
        decodeGoaway(frame);
        this.beginDrain();
        return;
      case Http2FrameType.CONTINUATION:
        if ((frame.flags & END_HEADERS_FLAG) !== 0) {
          this.sentContinuationStreamId = undefined;
        }
        return;
      default:
        return;
    }
  }

  /**
   * @ru Закрывает локальное состояние потока при планировании адаптером RST_STREAM.
   * @en Closes local stream state when the adapter schedules RST_STREAM.
   * @param streamId Stream identifier; unknown streams are left unchanged.
   */
  closeStream(streamId: number): void {
    const stream = this.streams.get(streamId);
    if (stream) this.markStreamClosed(stream);
  }

  /** Starts local graceful draining; no new peer-initiated streams are accepted. */
  beginDrain(): void {
    this.draining = true;
  }

  /** Marks the connection terminal after its underlying transport has closed. */
  markClosed(): void {
    this.closed = true;
    this.draining = true;
    for (const stream of this.streams.values()) {
      if (stream.state === "closed") continue;
      stream.state = "closed";
      this.options.onStreamClose?.(stream.id, "connection");
    }
    this.activeStreamCountValue = 0;
  }

  private assertNotClosed(action: "receive" | "send"): void {
    if (this.closed) {
      throw connectionError(
        `Cannot ${action} an HTTP/2 frame after the connection is closed`,
        Http2ErrorCode.PROTOCOL_ERROR,
      );
    }
  }

  private enforceSentContinuationSequence(frame: Http2Frame): void {
    if (this.sentContinuationStreamId !== undefined) {
      if (
        frame.type !== Http2FrameType.CONTINUATION ||
        frame.streamId !== this.sentContinuationStreamId
      ) {
        throw connectionError(
          "An outbound header block must be followed only by CONTINUATION " +
            "frames on the same stream",
          Http2ErrorCode.PROTOCOL_ERROR,
        );
      }
      return;
    }

    if (frame.type === Http2FrameType.CONTINUATION) {
      throw connectionError(
        "Outbound CONTINUATION sent without a preceding HEADERS frame",
        Http2ErrorCode.PROTOCOL_ERROR,
      );
    }
  }

  private enforceContinuationSequence(frame: Http2Frame): void {
    if (this.continuationStreamId !== undefined) {
      if (
        frame.type !== Http2FrameType.CONTINUATION ||
        frame.streamId !== this.continuationStreamId
      ) {
        throw connectionError(
          "A header block must be followed only by CONTINUATION frames on the same stream",
          Http2ErrorCode.PROTOCOL_ERROR,
        );
      }
      return;
    }

    if (frame.type === Http2FrameType.CONTINUATION) {
      throw connectionError(
        "CONTINUATION received without a preceding HEADERS frame",
        Http2ErrorCode.PROTOCOL_ERROR,
      );
    }
  }

  private receiveSettings(frame: Http2Frame): void {
    const decoded = decodeSettings(frame);
    if (decoded.ack) {
      if (this.outstandingLocalSettings === 0) {
        throw connectionError(
          "Received an unsolicited SETTINGS acknowledgment",
          Http2ErrorCode.PROTOCOL_ERROR,
        );
      }
      this.outstandingLocalSettings -= 1;
      return;
    }

    // When an identifier is repeated, the final value in the frame wins.
    const nextInitialWindow = lastSettingValue(
      decoded.settings,
      Http2SettingId.INITIAL_WINDOW_SIZE,
      this.peerInitialWindowSize,
    );
    const delta = nextInitialWindow - this.peerInitialWindowSize;
    if (delta !== 0) {
      // Validate before mutating: a rejected setting must not leave partially
      // adjusted send windows. A reduction may make a window negative; RFC
      // 9113 permits that and it is not an error.
      for (const stream of this.streams.values()) {
        if (stream.state === "closed") continue;
        if (stream.sendWindow + delta > MAX_WINDOW_SIZE) {
          throw connectionError(
            "SETTINGS_INITIAL_WINDOW_SIZE causes a stream send-window overflow",
            Http2ErrorCode.FLOW_CONTROL_ERROR,
          );
        }
      }
      for (const stream of this.streams.values()) {
        if (stream.state === "closed") continue;
        stream.sendWindow += delta;
      }
      this.peerInitialWindowSize = nextInitialWindow;
    }

    this.peerMaxFrameSize = lastSettingValue(
      decoded.settings,
      Http2SettingId.MAX_FRAME_SIZE,
      this.peerMaxFrameSize,
    );
    this.pendingPeerSettingsAcks += 1;
  }

  private receiveGoaway(frame: Http2Frame): void {
    const goaway = decodeGoaway(frame);
    // A peer GOAWAY constrains streams that this endpoint initiated; it does
    // not by itself mean that a server must stop accepting client streams.
    this.peerGoawayLastStreamId = goaway.lastStreamId;
  }

  /**
   * @ru Проверяет кадр RST_STREAM без выделения объекта с кодом ошибки.
   * @en Validates an RST_STREAM frame without allocating a decoded-error result.
   * The payload error code is ignored by state tracking, but validation must
   * still match decodeRstStream exactly.
   * @param frame RST_STREAM frame to validate.
   * @throws {Http2ProtocolError} On a zero stream identifier or invalid payload length.
   */
  private validateRstStream(frame: Http2Frame): void {
    if (frame.streamId === 0) {
      throw connectionError(
        "RST_STREAM requires a non-zero stream identifier",
        Http2ErrorCode.PROTOCOL_ERROR,
      );
    }
    if (frame.payload.byteLength !== 4) {
      throw connectionError(
        "RST_STREAM payload must contain exactly four octets",
        Http2ErrorCode.FRAME_SIZE_ERROR,
      );
    }
  }

  /**
   * @ru Читает приращение WINDOW_UPDATE напрямую из полезной нагрузки.
   * @en Reads a WINDOW_UPDATE increment directly from the payload, preserving
   * decodeWindowUpdate validation and error semantics while avoiding a DataView
   * and a result-object allocation on this hot path.
   * @param frame WINDOW_UPDATE frame whose increment is read.
   * @returns The validated positive increment.
   * @throws {Http2ProtocolError} On invalid payload length or a zero increment.
   */
  private readWindowUpdateIncrement(frame: Http2Frame): number {
    const payload = frame.payload;
    if (payload.byteLength !== 4) {
      throw connectionError(
        "WINDOW_UPDATE payload must contain exactly four octets",
        Http2ErrorCode.FRAME_SIZE_ERROR,
      );
    }
    const increment =
      (((payload[0]! << 24) | (payload[1]! << 16) | (payload[2]! << 8) | payload[3]!) >>> 0) &
      MAX_STREAM_ID;
    if (increment === 0) {
      throw new Http2ProtocolError(
        "WINDOW_UPDATE increment must not be zero",
        Http2ErrorCode.PROTOCOL_ERROR,
        frame.streamId === 0 ? undefined : frame.streamId,
      );
    }
    return increment;
  }

  private receiveRstStream(frame: Http2Frame): void {
    this.validateRstStream(frame);
    const stream = this.streams.get(frame.streamId);
    if (!stream) {
      throw connectionError("RST_STREAM received on an idle stream", Http2ErrorCode.PROTOCOL_ERROR);
    }
    this.markStreamClosed(stream);
    if (this.continuationStreamId === frame.streamId) this.continuationStreamId = undefined;
  }

  private receiveWindowUpdate(frame: Http2Frame): void {
    const increment = this.readWindowUpdateIncrement(frame);
    if (frame.streamId === 0) {
      this.sendConnectionWindow = addWindow(
        this.sendConnectionWindow,
        increment,
        "connection send window",
      );
      return;
    }

    const stream = this.streams.get(frame.streamId);
    if (!stream) {
      throw connectionError(
        "WINDOW_UPDATE received on an idle stream",
        Http2ErrorCode.PROTOCOL_ERROR,
      );
    }
    // WINDOW_UPDATE on a closed stream is ignored; an idle stream is an error.
    if (stream.state === "closed") return;
    stream.sendWindow = addWindow(
      stream.sendWindow,
      increment,
      "stream send window",
      frame.streamId,
    );
  }

  private receiveHeaders(frame: Http2Frame): Uint8Array {
    if (frame.streamId === 0) {
      throw connectionError(
        "HEADERS requires a non-zero stream identifier",
        Http2ErrorCode.PROTOCOL_ERROR,
      );
    }
    let stream = this.streams.get(frame.streamId);

    if (!stream) {
      if (frame.streamId % 2 === 0) {
        throw connectionError(
          "A client-initiated stream identifier must be odd",
          Http2ErrorCode.PROTOCOL_ERROR,
        );
      }
      if (frame.streamId <= this.lastPeerStreamId) {
        throw connectionError(
          "Client-initiated stream identifiers must increase monotonically",
          Http2ErrorCode.PROTOCOL_ERROR,
        );
      }
    }

    const fragment = validateHeadersPayload(frame);
    this.continuationStreamId = (frame.flags & END_HEADERS_FLAG) === 0 ? frame.streamId : undefined;
    if ((frame.flags & PRIORITY_FLAG) !== 0) {
      const offset = (frame.flags & PADDED_FLAG) !== 0 ? 1 : 0;
      try {
        decodePriority({
          type: Http2FrameType.PRIORITY,
          flags: 0,
          streamId: frame.streamId,
          payload: frame.payload.subarray(offset, offset + 5),
        });
      } catch (error) {
        if (!stream) {
          this.lastPeerStreamId = frame.streamId;
          this.addClosedStreamTombstone(frame.streamId);
        }
        throw error;
      }
    }

    if (!stream) {
      this.lastPeerStreamId = frame.streamId;
      if (this.draining) {
        this.addClosedStreamTombstone(frame.streamId);
        throw streamError(
          "The connection is draining and cannot accept new streams",
          Http2ErrorCode.REFUSED_STREAM,
          frame.streamId,
        );
      }
      if (this.activeStreamCount >= this.localMaxConcurrentStreams) {
        this.addClosedStreamTombstone(frame.streamId);
        throw streamError(
          "Maximum concurrent streams exceeded",
          Http2ErrorCode.REFUSED_STREAM,
          frame.streamId,
        );
      }
      stream = {
        id: frame.streamId,
        state: "open",
        receivedHeaders: false,
        sentHeaders: false,
        closedByReset: false,
        receiveWindow: this.localInitialWindowSize,
        sendWindow: this.peerInitialWindowSize,
        receivedDataBytes: 0,
      };
      this.streams.set(frame.streamId, stream);
      this.activeStreamCountValue += 1;
      this.lastAcceptedPeerStreamIdValue = frame.streamId;
    } else if (stream.state === "closed") {
      if (stream.closedByReset) {
        // RFC 9113 §5.1: frames received after RST_STREAM are minimally
        // processed and discarded; report a stream error, not a connection error.
        throw streamError(
          "HEADERS received on a stream closed by RST_STREAM",
          Http2ErrorCode.STREAM_CLOSED,
          frame.streamId,
        );
      }
      // A stream closed by END_STREAM must not receive new HEADERS. RFC 9113
      // §5.1 permits a connection error of STREAM_CLOSED here; this is also the
      // behavior required by RFC 7540 and expected by conformance suites.
      throw connectionError(
        "HEADERS received on a stream closed after END_STREAM",
        Http2ErrorCode.STREAM_CLOSED,
      );
    } else if (stream.state === "half-closed-remote") {
      throw streamError(
        "HEADERS received on a stream whose remote side is closed",
        Http2ErrorCode.STREAM_CLOSED,
        frame.streamId,
      );
    }

    if (stream.receivedHeaders && (frame.flags & END_STREAM_FLAG) === 0) {
      throw streamError(
        "Trailing HEADERS must carry END_STREAM",
        Http2ErrorCode.PROTOCOL_ERROR,
        frame.streamId,
      );
    }
    stream.receivedHeaders = true;

    if ((frame.flags & END_STREAM_FLAG) !== 0) this.closeRemoteSide(stream);
    return fragment;
  }

  private addClosedStreamTombstone(streamId: number): void {
    const stream: MutableStream = {
      id: streamId,
      state: "closed",
      receivedHeaders: false,
      sentHeaders: false,
      // Refused/reset streams are closed by RST_STREAM.
      closedByReset: true,
      receiveWindow: this.localInitialWindowSize,
      sendWindow: this.peerInitialWindowSize,
      receivedDataBytes: 0,
    };
    this.streams.set(streamId, stream);
    this.trackClosedStream(stream);
  }

  private receiveData(frame: Http2Frame): void {
    if (frame.streamId === 0) {
      throw connectionError(
        "DATA requires a non-zero stream identifier",
        Http2ErrorCode.PROTOCOL_ERROR,
      );
    }
    const dataLength = validateDataPayload(frame);
    const stream = this.streams.get(frame.streamId);
    if (!stream) {
      throw connectionError("DATA received on an idle stream", Http2ErrorCode.PROTOCOL_ERROR);
    }
    if (stream.state === "closed" || stream.state === "half-closed-remote") {
      throw streamError(
        "DATA received after the remote side closed the stream",
        Http2ErrorCode.STREAM_CLOSED,
        frame.streamId,
      );
    }

    this.receiveConnectionWindow -= frame.payload.byteLength;
    if (this.receiveConnectionWindow < 0) {
      throw connectionError(
        "Connection receive flow-control window exceeded",
        Http2ErrorCode.FLOW_CONTROL_ERROR,
      );
    }
    stream.receiveWindow -= frame.payload.byteLength;
    if (stream.receiveWindow < 0) {
      throw streamError(
        "Stream receive flow-control window exceeded",
        Http2ErrorCode.FLOW_CONTROL_ERROR,
        frame.streamId,
      );
    }

    stream.receivedDataBytes += dataLength;
    this.options.onStreamActivity?.(frame.streamId);
    if ((frame.flags & END_STREAM_FLAG) !== 0) this.closeRemoteSide(stream);
  }

  private markStreamClosed(stream: MutableStream): void {
    if (stream.state === "closed") return;
    stream.state = "closed";
    stream.closedByReset = true;
    this.activeStreamCountValue -= 1;
    this.trackClosedStream(stream);
    this.options.onStreamClose?.(stream.id, "reset");
  }

  private closeRemoteSide(stream: MutableStream): void {
    if (stream.state === "closed") return;
    const closesStream = stream.state === "half-closed-local";
    closeRemote(stream);
    if (closesStream) {
      this.activeStreamCountValue -= 1;
      this.trackClosedStream(stream);
      this.options.onStreamClose?.(stream.id, "end-stream");
    }
  }

  private closeLocalSide(stream: MutableStream): void {
    if (stream.state === "closed") return;
    const closesStream = stream.state === "half-closed-remote";
    closeLocal(stream);
    if (closesStream) {
      this.activeStreamCountValue -= 1;
      this.trackClosedStream(stream);
      this.options.onStreamClose?.(stream.id, "end-stream");
    }
  }

  /** Retains a bounded closure history so old closed-stream records can be reclaimed. */
  private trackClosedStream(stream: MutableStream): void {
    if (this.maxClosedStreams === 0) {
      this.streams.delete(stream.id);
      return;
    }

    const queue = this.closedStreamQueue;
    queue.push(stream.id);
    while (queue.length - this.closedStreamQueueHead > this.maxClosedStreams) {
      const evicted = queue[this.closedStreamQueueHead];
      this.closedStreamQueueHead += 1;
      if (evicted !== undefined) this.streams.delete(evicted);
    }

    // Keep the consumed prefix bounded without shifting on every eviction.
    // Since compaction happens only after at least half the array is stale,
    // each queued ID is copied at most once per O(queue length) evictions.
    if (this.closedStreamQueueHead > 0 && this.closedStreamQueueHead * 2 >= queue.length) {
      this.closedStreamQueue = queue.slice(this.closedStreamQueueHead);
      this.closedStreamQueueHead = 0;
    }
  }

  private receiveContinuation(frame: Http2Frame): void {
    if (frame.streamId === 0 || frame.streamId !== this.continuationStreamId) {
      throw connectionError(
        "CONTINUATION stream identifier does not match the open header block",
        Http2ErrorCode.PROTOCOL_ERROR,
      );
    }
    if ((frame.flags & END_HEADERS_FLAG) !== 0) this.continuationStreamId = undefined;
  }
}

/**
 * @ru Проверяет HEADERS и возвращает фрагмент без padding и priority.
 * @en Validates HEADERS payload structure and returns its compressed field-block fragment.
 * Priority dependency semantics are validated separately by the state machine.
 * @param frame HEADERS frame with a nonzero stream identifier.
 * @returns A borrowed view excluding padding and priority metadata.
 * @throws {Http2ProtocolError} On invalid padding or priority metadata.
 */
export function validateHeadersPayload(frame: Http2Frame): Uint8Array {
  const payload = frame.payload;
  let offset = 0;
  let padding = 0;

  if ((frame.flags & PADDED_FLAG) !== 0) {
    if (payload.byteLength < 1) {
      throw connectionError(
        "Padded HEADERS frame is missing the pad length",
        Http2ErrorCode.FRAME_SIZE_ERROR,
      );
    }
    padding = payload[offset]!;
    offset += 1;
  }

  if ((frame.flags & PRIORITY_FLAG) !== 0) {
    if (payload.byteLength - offset < 5) {
      throw connectionError(
        "HEADERS priority section must contain five octets",
        Http2ErrorCode.FRAME_SIZE_ERROR,
      );
    }
    offset += 5;
  }

  if (padding > payload.byteLength - offset) {
    throw connectionError(
      "HEADERS padding exceeds the remaining payload",
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  }

  return payload.subarray(offset, payload.byteLength - padding);
}

function validateDataPayload(frame: Http2Frame): number {
  if ((frame.flags & PADDED_FLAG) === 0) return frame.payload.byteLength;
  if (frame.payload.byteLength < 1) {
    throw connectionError(
      "Padded DATA frame is missing the pad length",
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  }
  const padding = frame.payload[0]!;
  if (padding > frame.payload.byteLength - 1) {
    throw connectionError(
      "DATA padding exceeds the remaining payload",
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  }
  return frame.payload.byteLength - 1 - padding;
}

function lastSettingValue(settings: readonly Http2Setting[], id: number, fallback: number): number {
  for (let index = settings.length - 1; index >= 0; index -= 1) {
    if (settings[index]!.id === id) return settings[index]!.value;
  }
  return fallback;
}

function addWindow(current: number, increment: number, name: string, streamId?: number): number {
  const next = current + increment;
  if (next > MAX_WINDOW_SIZE) {
    throw new Http2ProtocolError(
      `${name} exceeds ${MAX_WINDOW_SIZE}`,
      Http2ErrorCode.FLOW_CONTROL_ERROR,
      streamId,
    );
  }
  return next;
}

function closeRemote(stream: MutableStream): void {
  stream.state = stream.state === "half-closed-local" ? "closed" : "half-closed-remote";
}

function closeLocal(stream: MutableStream): void {
  stream.state = stream.state === "half-closed-remote" ? "closed" : "half-closed-local";
}

function snapshot(stream: MutableStream): Http2StreamSnapshot {
  return {
    id: stream.id,
    state: stream.state,
    receivedHeaders: stream.receivedHeaders,
    sentHeaders: stream.sentHeaders,
    receiveWindow: stream.receiveWindow,
    sendWindow: stream.sendWindow,
    receivedDataBytes: stream.receivedDataBytes,
  };
}

function connectionError(message: string, code: Http2ErrorCode): Http2ProtocolError {
  return new Http2ProtocolError(message, code);
}

function streamError(message: string, code: Http2ErrorCode, streamId: number): Http2ProtocolError {
  return new Http2ProtocolError(message, code, streamId);
}
