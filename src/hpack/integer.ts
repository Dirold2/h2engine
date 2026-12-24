import { Http2ErrorCode, Http2ProtocolError } from "../errors.js";

function compressionError(message: string): Http2ProtocolError {
  return new Http2ProtocolError(message, Http2ErrorCode.COMPRESSION_ERROR);
}

function assertPrefixBits(prefixBits: number): void {
  if (!Number.isInteger(prefixBits) || prefixBits < 1 || prefixBits > 8) {
    throw new RangeError("HPACK integer prefix must be between 1 and 8 bits");
  }
}

export interface HpackIntegerScratch {
  value: number;
  offset: number;
}

/** Decodes an HPACK prefixed integer and returns the next unread offset. */
export function decodeHpackInteger(
  input: Uint8Array,
  offset: number,
  prefixBits: number,
): { readonly value: number; readonly offset: number } {
  const result: HpackIntegerScratch = { value: 0, offset: 0 };
  decodeHpackIntegerInto(input, offset, prefixBits, result);
  return result;
}

// Writes into a caller-owned scratch object so decode loops avoid per-call allocations.
export function decodeHpackIntegerInto(
  input: Uint8Array,
  offset: number,
  prefixBits: number,
  result: HpackIntegerScratch,
): void {
  assertPrefixBits(prefixBits);
  if (!Number.isInteger(offset) || offset < 0 || offset >= input.byteLength) {
    throw compressionError("Truncated HPACK integer");
  }

  const prefixMax = (1 << prefixBits) - 1;
  const first = input[offset];
  if (first === undefined) throw compressionError("Truncated HPACK integer");

  let value = first & prefixMax;
  let cursor = offset + 1;
  if (value < prefixMax) {
    result.value = value;
    result.offset = cursor;
    return;
  }

  // Reachable shifts are multiples of seven up to 49, so multiplying by 128
  // keeps the multiplier an exact safe integer below 2^53.
  let multiplier = 1;
  while (cursor < input.byteLength) {
    const byte = input[cursor];
    if (byte === undefined) throw compressionError("Truncated HPACK integer");
    cursor += 1;

    const part = byte & 0x7f;
    if (part * multiplier > Number.MAX_SAFE_INTEGER - value) {
      throw compressionError("HPACK integer exceeds the safe integer range");
    }
    value += part * multiplier;

    if ((byte & 0x80) === 0) {
      result.value = value;
      result.offset = cursor;
      return;
    }
    if (multiplier >= 562949953421312) throw compressionError("HPACK integer is too large");
    multiplier *= 128;
  }

  throw compressionError("Truncated HPACK integer continuation");
}

/** Encodes an HPACK prefixed integer. */
export function encodeHpackInteger(
  value: number,
  prefixBits: number,
  prefix: number = 0,
): Uint8Array {
  assertPrefixBits(prefixBits);
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError("HPACK integer must be a non-negative safe integer");
  }
  if (!Number.isInteger(prefix) || prefix < 0 || prefix > 255) {
    throw new RangeError("HPACK integer prefix byte must be between 0 and 255");
  }

  const prefixMax = (1 << prefixBits) - 1;
  const prefixMask = 0xff ^ prefixMax;
  if (value < prefixMax) return Uint8Array.of((prefix & prefixMask) | value);

  const output: number[] = [(prefix & prefixMask) | prefixMax];
  value -= prefixMax;
  while (value >= 128) {
    output.push((value % 128) | 0x80);
    value = Math.floor(value / 128);
  }
  output.push(value);
  return Uint8Array.from(output);
}
