import {
  DEFAULT_MAX_FRAME_SIZE,
  FRAME_HEADER_SIZE,
  MAX_ALLOWED_FRAME_SIZE,
  MAX_STREAM_ID,
} from "../constants.js";
import { Http2ErrorCode, Http2ProtocolError } from "../errors.js";
import type { EncodeFrameOptions, FrameDecoderOptions, FrameHeader, Http2Frame } from "./types.js";

// Shared idle buffer; `pending` is only ever reassigned, never mutated in place.
const EMPTY_BYTES = new Uint8Array(0);

function assertIntegerInRange(value: number, min: number, max: number, name: string): void {
  if (!Number.isInteger(value) || value < min || value > max) {
    throw new RangeError(`${name} must be an integer between ${min} and ${max}`);
  }
}

function validateMaxFrameSize(maxFrameSize: number): void {
  assertIntegerInRange(
    maxFrameSize,
    DEFAULT_MAX_FRAME_SIZE,
    MAX_ALLOWED_FRAME_SIZE,
    "maxFrameSize",
  );
}

/**
 * Reads an HTTP/2 frame header from the first nine octets of `bytes`.
 * The reserved stream-id bit is ignored as required by RFC 9113.
 */
export function decodeFrameHeader(bytes: Uint8Array): FrameHeader {
  if (bytes.byteLength < FRAME_HEADER_SIZE) {
    throw new Http2ProtocolError(
      `A frame header must contain ${FRAME_HEADER_SIZE} octets`,
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }
  return decodeFrameHeaderAt(bytes, 0);
}

/** Reads a nine-octet frame header at `offset` without a DataView or subarray. */
function decodeFrameHeaderAt(bytes: Uint8Array, offset: number): FrameHeader {
  return {
    length: (bytes[offset]! << 16) | (bytes[offset + 1]! << 8) | bytes[offset + 2]!,
    type: bytes[offset + 3]!,
    flags: bytes[offset + 4]!,
    streamId:
      (((bytes[offset + 5]! << 24) |
        (bytes[offset + 6]! << 16) |
        (bytes[offset + 7]! << 8) |
        bytes[offset + 8]!) >>>
        0) &
      MAX_STREAM_ID,
  };
}

function validateFrameForEncoding(frame: Http2Frame, options: EncodeFrameOptions): Uint8Array {
  const maxFrameSize = options.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE;
  validateMaxFrameSize(maxFrameSize);
  assertIntegerInRange(frame.type, 0, 0xff, "frame.type");
  assertIntegerInRange(frame.flags, 0, 0xff, "frame.flags");
  assertIntegerInRange(frame.streamId, 0, MAX_STREAM_ID, "frame.streamId");

  const payload = frame.payload;
  if (!(payload instanceof Uint8Array)) {
    throw new TypeError("frame.payload must be a Uint8Array");
  }
  if (payload.byteLength > maxFrameSize) {
    throw new Http2ProtocolError(
      `Frame payload length ${payload.byteLength} exceeds maxFrameSize ${maxFrameSize}`,
      Http2ErrorCode.FRAME_SIZE_ERROR,
      frame.streamId,
    );
  }
  return payload;
}

function writeFrameInto(
  target: Uint8Array,
  offset: number,
  frame: Http2Frame,
  payload: Uint8Array,
): number {
  const length = payload.byteLength;
  target[offset] = (length >>> 16) & 0xff;
  target[offset + 1] = (length >>> 8) & 0xff;
  target[offset + 2] = length & 0xff;
  target[offset + 3] = frame.type;
  target[offset + 4] = frame.flags;
  target[offset + 5] = (frame.streamId >>> 24) & 0xff;
  target[offset + 6] = (frame.streamId >>> 16) & 0xff;
  target[offset + 7] = (frame.streamId >>> 8) & 0xff;
  target[offset + 8] = frame.streamId & 0xff;
  target.set(payload, offset + FRAME_HEADER_SIZE);
  return offset + FRAME_HEADER_SIZE + length;
}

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
export function encodeFrameInto(
  target: Uint8Array,
  offset: number,
  frame: Http2Frame,
  options: EncodeFrameOptions = {},
): number {
  const payload = validateFrameForEncoding(frame, options);
  if (!(target instanceof Uint8Array)) {
    throw new TypeError("target must be a Uint8Array");
  }
  if (
    !Number.isInteger(offset) ||
    offset < 0 ||
    target.byteLength - offset < FRAME_HEADER_SIZE + payload.byteLength
  ) {
    throw new RangeError("offset is outside target or leaves too little space for the frame");
  }
  return writeFrameInto(target, offset, frame, payload);
}

/** Encodes a complete HTTP/2 frame into a new byte array. */
export function encodeFrame(frame: Http2Frame, options: EncodeFrameOptions = {}): Uint8Array {
  const payload = validateFrameForEncoding(frame, options);
  const output = new Uint8Array(FRAME_HEADER_SIZE + payload.byteLength);
  writeFrameInto(output, 0, frame, payload);
  return output;
}

function concatBytes(left: Uint8Array, right: Uint8Array): Uint8Array {
  const result = new Uint8Array(left.byteLength + right.byteLength);
  result.set(left, 0);
  result.set(right, left.byteLength);
  return result;
}

/**
 * Incrementally decodes HTTP/2 frames from arbitrary network chunks.
 * It accepts split headers/payloads and multiple frames in a single chunk.
 */
export class FrameDecoder {
  private pending: Uint8Array = EMPTY_BYTES;
  private maxFrameSize: number;

  constructor(options: FrameDecoderOptions = {}) {
    this.maxFrameSize = options.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE;
    validateMaxFrameSize(this.maxFrameSize);
  }

  /** The currently configured maximum payload size. */
  getMaxFrameSize(): number {
    return this.maxFrameSize;
  }

  /** Applies a peer-advertised maximum frame size. */
  setMaxFrameSize(maxFrameSize: number): void {
    validateMaxFrameSize(maxFrameSize);
    this.maxFrameSize = maxFrameSize;
  }

  /** Bytes currently buffered for an incomplete frame. */
  getBufferedByteLength(): number {
    return this.pending.byteLength;
  }

  /** Adds a network chunk and returns every complete frame found in it. */
  push(chunk: Uint8Array): Http2Frame[] {
    if (!(chunk instanceof Uint8Array)) {
      throw new TypeError("chunk must be a Uint8Array");
    }
    if (chunk.byteLength === 0) return [];

    const bytes = this.pending.byteLength === 0 ? chunk : concatBytes(this.pending, chunk);
    const frames: Http2Frame[] = [];
    let offset = 0;

    while (bytes.byteLength - offset >= FRAME_HEADER_SIZE) {
      const header = decodeFrameHeaderAt(bytes, offset);
      if (header.length > this.maxFrameSize) {
        throw new Http2ProtocolError(
          `Received frame payload length ${header.length} exceeds maxFrameSize ${this.maxFrameSize}`,
          Http2ErrorCode.FRAME_SIZE_ERROR,
        );
      }

      const frameLength = FRAME_HEADER_SIZE + header.length;
      if (bytes.byteLength - offset < frameLength) break;

      const payloadStart = offset + FRAME_HEADER_SIZE;
      const payload = new Uint8Array(header.length);
      payload.set(bytes.subarray(payloadStart, offset + frameLength));
      frames.push({
        type: header.type,
        flags: header.flags,
        streamId: header.streamId,
        payload,
      });
      offset += frameLength;
    }

    if (offset === bytes.byteLength) {
      this.pending = EMPTY_BYTES;
    } else if (bytes === chunk) {
      // `chunk` is caller-owned (e.g. a pooled socket Buffer); copy the tail.
      this.pending = bytes.slice(offset);
    } else {
      // `bytes` is our own concatenation, so a view keeps the tail owned without another copy.
      this.pending = bytes.subarray(offset);
    }
    return frames;
  }

  /**
   * Marks the input as complete. A partial frame at EOF is a protocol error.
   */
  finish(): void {
    if (this.pending.byteLength === 0) return;

    const buffered = this.pending.byteLength;
    this.pending = EMPTY_BYTES;
    throw new Http2ProtocolError(
      `Input ended with ${buffered} buffered byte(s) of an incomplete frame`,
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }

  /** Drops any buffered partial frame and returns the decoder to its initial state. */
  reset(): void {
    this.pending = EMPTY_BYTES;
  }
}
