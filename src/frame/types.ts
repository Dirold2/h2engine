/** Standard HTTP/2 frame type identifiers (RFC 9113, section 6). */
export enum Http2FrameType {
  DATA = 0x0,
  HEADERS = 0x1,
  PRIORITY = 0x2,
  RST_STREAM = 0x3,
  SETTINGS = 0x4,
  PUSH_PROMISE = 0x5,
  PING = 0x6,
  GOAWAY = 0x7,
  WINDOW_UPDATE = 0x8,
  CONTINUATION = 0x9,
}

export enum Http2FrameFlag {
  // END_STREAM and ACK intentionally share bit 0x1; meaning depends on frame type.
  // oxlint-disable-next-line typescript/no-duplicate-enum-values
  END_STREAM = 0x1,
  ACK = 0x1,
  END_HEADERS = 0x4,
  PADDED = 0x8,
  PRIORITY = 0x20,
}

/** A decoded HTTP/2 frame. Unknown frame types are intentionally preserved. */
export interface Http2Frame {
  readonly type: number;
  readonly flags: number;
  readonly streamId: number;
  readonly payload: Uint8Array;
}

export interface FrameHeader {
  readonly length: number;
  readonly type: number;
  readonly flags: number;
  readonly streamId: number;
}

export interface FrameDecoderOptions {
  /** Maximum accepted payload length. Defaults to the HTTP/2 default of 16 KiB. */
  readonly maxFrameSize?: number;
}

export interface EncodeFrameOptions {
  /** Maximum payload length to emit. Defaults to the HTTP/2 default of 16 KiB. */
  readonly maxFrameSize?: number;
}
