/** Error codes defined by the HTTP/2 specification. */
export enum Http2ErrorCode {
  NO_ERROR = 0x0,
  PROTOCOL_ERROR = 0x1,
  INTERNAL_ERROR = 0x2,
  FLOW_CONTROL_ERROR = 0x3,
  SETTINGS_TIMEOUT = 0x4,
  STREAM_CLOSED = 0x5,
  FRAME_SIZE_ERROR = 0x6,
  REFUSED_STREAM = 0x7,
  CANCEL = 0x8,
  COMPRESSION_ERROR = 0x9,
  CONNECT_ERROR = 0xa,
  ENHANCE_YOUR_CALM = 0xb,
  INADEQUATE_SECURITY = 0xc,
  HTTP_1_1_REQUIRED = 0xd,
}

/** An error that can be mapped to an HTTP/2 connection or stream error. */
export class Http2ProtocolError extends Error {
  readonly code: Http2ErrorCode;
  readonly streamId: number | undefined;

  constructor(
    message: string,
    code: Http2ErrorCode = Http2ErrorCode.PROTOCOL_ERROR,
    streamId?: number,
  ) {
    super(message);
    this.name = "Http2ProtocolError";
    this.code = code;
    this.streamId = streamId;
  }
}
