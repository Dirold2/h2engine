/** The 24-byte client connection preface defined by RFC 9113. */
export const HTTP2_CONNECTION_PREFACE = new Uint8Array([
  0x50, 0x52, 0x49, 0x20, 0x2a, 0x20, 0x48, 0x54, 0x54, 0x50, 0x2f, 0x32, 0x2e, 0x30, 0x0d, 0x0a,
  0x0d, 0x0a, 0x53, 0x4d, 0x0d, 0x0a, 0x0d, 0x0a,
]);

/** The maximum frame payload size before peer settings are applied. */
export const DEFAULT_MAX_FRAME_SIZE = 16_384;

/** The maximum frame payload size allowed by HTTP/2. */
export const MAX_ALLOWED_FRAME_SIZE = 16_777_215;

/** The HTTP/2 frame header is always nine octets long. */
export const FRAME_HEADER_SIZE = 9;

/** The maximum valid HTTP/2 stream identifier. */
export const MAX_STREAM_ID = 0x7fff_ffff;

/** The maximum valid HTTP/2 flow-control window. */
export const MAX_WINDOW_SIZE = 0x7fff_ffff;
