import type { EncodeFrameOptions, FrameDecoderOptions, FrameHeader, Http2Frame } from "./types.js";
/**
 * Reads an HTTP/2 frame header from the first nine octets of `bytes`.
 * The reserved stream-id bit is ignored as required by RFC 9113.
 */
export declare function decodeFrameHeader(bytes: Uint8Array): FrameHeader;
/**
 * @ru Записывает полный кадр HTTP/2 в `target`, начиная с `offset`, и возвращает новый offset.
 * @en Writes a complete HTTP/2 frame into `target` at `offset` and returns the
 * offset immediately after the written frame. Applies the same validation as
 * `encodeFrame`, so a bad frame never leaves partially written bytes.
 * @param target Buffer that must have room for the nine-octet header and payload.
 * @param offset Zero-based position at which the frame starts.
 * @param frame Frame to write; its payload is copied once into `target`.
 * @param options Encoding limits; `maxFrameSize` defaults to the HTTP/2 default.
 * @returns The offset immediately following the encoded frame.
 * @throws {RangeError} If `offset` is not a valid position or `target` is too small.
 */
export declare function encodeFrameInto(target: Uint8Array, offset: number, frame: Http2Frame, options?: EncodeFrameOptions): number;
/** Encodes a complete HTTP/2 frame into a new byte array. */
export declare function encodeFrame(frame: Http2Frame, options?: EncodeFrameOptions): Uint8Array;
/**
 * Incrementally decodes HTTP/2 frames from arbitrary network chunks.
 * It accepts split headers/payloads and multiple frames in a single chunk.
 */
export declare class FrameDecoder {
    private pending;
    private maxFrameSize;
    constructor(options?: FrameDecoderOptions);
    /** The currently configured maximum payload size. */
    getMaxFrameSize(): number;
    /** Applies a peer-advertised maximum frame size. */
    setMaxFrameSize(maxFrameSize: number): void;
    /** Bytes currently buffered for an incomplete frame. */
    getBufferedByteLength(): number;
    /** Adds a network chunk and returns every complete frame found in it. */
    push(chunk: Uint8Array): Http2Frame[];
    /**
     * Marks the input as complete. A partial frame at EOF is a protocol error.
     */
    finish(): void;
    /** Drops any buffered partial frame and returns the decoder to its initial state. */
    reset(): void;
}
//# sourceMappingURL=codec.d.ts.map