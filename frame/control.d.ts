import type { Http2Frame } from "./types.js";
export declare enum Http2SettingId {
    HEADER_TABLE_SIZE = 1,
    ENABLE_PUSH = 2,
    MAX_CONCURRENT_STREAMS = 3,
    INITIAL_WINDOW_SIZE = 4,
    MAX_FRAME_SIZE = 5,
    MAX_HEADER_LIST_SIZE = 6,
    ENABLE_CONNECT_PROTOCOL = 8
}
export interface Http2Setting {
    readonly id: number;
    readonly value: number;
}
export interface DecodedSettings {
    readonly ack: boolean;
    readonly settings: readonly Http2Setting[];
}
export interface DecodedPing {
    readonly ack: boolean;
    readonly opaqueData: Uint8Array;
}
export interface DecodedGoaway {
    readonly lastStreamId: number;
    readonly errorCode: number;
    readonly debugData: Uint8Array;
}
export interface DecodedPriority {
    readonly streamDependency: number;
    readonly exclusive: boolean;
    /** HTTP/2 stores weight minus one; this API exposes the RFC range 1–256. */
    readonly weight: number;
}
/** Encodes a SETTINGS frame payload. Unknown setting identifiers are preserved. */
export declare function encodeSettings(settings?: readonly Http2Setting[], ack?: boolean): Http2Frame;
/** Decodes a SETTINGS frame and validates its framing and known value constraints. */
export declare function decodeSettings(frame: Http2Frame): DecodedSettings;
/** Encodes a PING or PING-ACK frame. */
export declare function encodePing(opaqueData: Uint8Array, ack?: boolean): Http2Frame;
export declare function decodePing(frame: Http2Frame): DecodedPing;
/** Encodes RST_STREAM. A stream-level identifier is mandatory. */
export declare function encodeRstStream(streamId: number, errorCode: number): Http2Frame;
export declare function decodeRstStream(frame: Http2Frame): {
    readonly errorCode: number;
};
/** Encodes WINDOW_UPDATE. Increment must be in the inclusive range 1–2^31-1. */
export declare function encodeWindowUpdate(streamId: number, increment: number): Http2Frame;
export declare function decodeWindowUpdate(frame: Http2Frame): {
    readonly increment: number;
};
/** Encodes GOAWAY, including optional opaque debug data. */
export declare function encodeGoaway(lastStreamId: number, errorCode: number, debugData?: Uint8Array): Http2Frame;
export declare function decodeGoaway(frame: Http2Frame): DecodedGoaway;
/** Encodes the legacy PRIORITY frame (accepted for wire compatibility). */
export declare function encodePriority(streamId: number, streamDependency: number, weight: number, exclusive?: boolean): Http2Frame;
export declare function decodePriority(frame: Http2Frame): DecodedPriority;
//# sourceMappingURL=control.d.ts.map