/** Standard HTTP/2 frame type identifiers (RFC 9113, section 6). */
export declare enum Http2FrameType {
    DATA = 0,
    HEADERS = 1,
    PRIORITY = 2,
    RST_STREAM = 3,
    SETTINGS = 4,
    PUSH_PROMISE = 5,
    PING = 6,
    GOAWAY = 7,
    WINDOW_UPDATE = 8,
    CONTINUATION = 9
}
export declare enum Http2FrameFlag {
    END_STREAM = 1,
    ACK = 1,
    END_HEADERS = 4,
    PADDED = 8,
    PRIORITY = 32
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
//# sourceMappingURL=types.d.ts.map