/** The 24-byte client connection preface defined by RFC 9113. */
export declare const HTTP2_CONNECTION_PREFACE: Uint8Array<ArrayBuffer>;
/** The maximum frame payload size before peer settings are applied. */
export declare const DEFAULT_MAX_FRAME_SIZE = 16384;
/** The maximum frame payload size allowed by HTTP/2. */
export declare const MAX_ALLOWED_FRAME_SIZE = 16777215;
/** The HTTP/2 frame header is always nine octets long. */
export declare const FRAME_HEADER_SIZE = 9;
/** The maximum valid HTTP/2 stream identifier. */
export declare const MAX_STREAM_ID = 2147483647;
/** The maximum valid HTTP/2 flow-control window. */
export declare const MAX_WINDOW_SIZE = 2147483647;
//# sourceMappingURL=constants.d.ts.map