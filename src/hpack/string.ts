import { Http2ErrorCode, Http2ProtocolError } from "../errors.js";
import { decodeHpackIntegerInto, encodeHpackInteger } from "./integer.js";
import { decodeHpackHuffman, encodeHpackHuffman } from "./huffman.js";

const encoder = new TextEncoder();
const decoder = new TextDecoder("utf-8", { ignoreBOM: true });

function compressionError(message: string): Http2ProtocolError {
  return new Http2ProtocolError(message, Http2ErrorCode.COMPRESSION_ERROR);
}

export function encodeHpackString(value: string, useHuffman = true): Uint8Array {
  const raw = encoder.encode(value);
  if (!useHuffman || raw.byteLength === 0) {
    return concat(encodeHpackInteger(raw.byteLength, 7), raw);
  }

  const huffman = encodeHpackHuffman(raw);
  if (huffman.byteLength >= raw.byteLength) {
    return concat(encodeHpackInteger(raw.byteLength, 7), raw);
  }

  return concat(encodeHpackInteger(huffman.byteLength, 7, 0x80), huffman);
}

export interface HpackStringScratch {
  value: string;
  offset: number;
}

// Only used synchronously inside decodeHpackStringInto, which never re-enters.
const lengthScratch = { value: 0, offset: 0 };

export function decodeHpackString(
  input: Uint8Array,
  offset: number,
  maxLength = 65_536,
): { readonly value: string; readonly offset: number } {
  const result: HpackStringScratch = { value: "", offset: 0 };
  decodeHpackStringInto(input, offset, maxLength, result);
  return result;
}

// Writes into a caller-owned scratch object so decode loops avoid per-call allocations.
export function decodeHpackStringInto(
  input: Uint8Array,
  offset: number,
  maxLength: number,
  result: HpackStringScratch,
): void {
  const first = input[offset];
  if (first === undefined) throw compressionError("Truncated HPACK string literal");
  const huffman = (first & 0x80) !== 0;
  decodeHpackIntegerInto(input, offset, 7, lengthScratch);
  const decodedLength = lengthScratch.value;
  const end = lengthScratch.offset + decodedLength;
  if (end > input.byteLength) throw compressionError("Truncated HPACK string payload");
  if (decodedLength > maxLength) {
    throw compressionError("HPACK string exceeds its configured size limit");
  }

  const bytes = input.subarray(lengthScratch.offset, end);
  const valueBytes = huffman ? decodeHpackHuffman(bytes, maxLength) : bytes;
  result.value = decoder.decode(valueBytes);
  result.offset = end;
}

export function utf8Length(value: string): number {
  let length = 0;
  for (let index = 0; index < value.length; index += 1) {
    const code = value.charCodeAt(index);
    if (code < 0x80) {
      length += 1;
    } else if (code < 0x800) {
      length += 2;
    } else if (code >= 0xd800 && code <= 0xdbff) {
      const next = value.charCodeAt(index + 1);
      if (next >= 0xdc00 && next <= 0xdfff) {
        length += 4;
        index += 1;
      } else {
        // Unpaired surrogate is replaced by U+FFFD when encoded as UTF-8.
        length += 3;
      }
    } else {
      length += 3;
    }
  }
  return length;
}

function concat(left: Uint8Array, right: Uint8Array): Uint8Array {
  const output = new Uint8Array(left.byteLength + right.byteLength);
  output.set(left, 0);
  output.set(right, left.byteLength);
  return output;
}
