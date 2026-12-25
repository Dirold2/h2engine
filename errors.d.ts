/** Error codes defined by the HTTP/2 specification. */
export declare enum Http2ErrorCode {
    NO_ERROR = 0,
    PROTOCOL_ERROR = 1,
    INTERNAL_ERROR = 2,
    FLOW_CONTROL_ERROR = 3,
    SETTINGS_TIMEOUT = 4,
    STREAM_CLOSED = 5,
    FRAME_SIZE_ERROR = 6,
    REFUSED_STREAM = 7,
    CANCEL = 8,
    COMPRESSION_ERROR = 9,
    CONNECT_ERROR = 10,
    ENHANCE_YOUR_CALM = 11,
    INADEQUATE_SECURITY = 12,
    HTTP_1_1_REQUIRED = 13
}
/** An error that can be mapped to an HTTP/2 connection or stream error. */
export declare class Http2ProtocolError extends Error {
    readonly code: Http2ErrorCode;
    readonly streamId: number | undefined;
    constructor(message: string, code?: Http2ErrorCode, streamId?: number);
}
//# sourceMappingURL=errors.d.ts.map