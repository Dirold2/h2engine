import { Http2ErrorCode, Http2ProtocolError } from "../errors.js";
import { HUFFMAN_CODES, HUFFMAN_CODE_LENGTHS } from "./huffman-tables.js";

interface HuffmanNode {
  zero?: HuffmanNode;
  one?: HuffmanNode;
  symbol?: number;
}

const ROOT: HuffmanNode = buildTree();

function buildTree(): HuffmanNode {
  const root: HuffmanNode = {};
  for (let symbol = 0; symbol < HUFFMAN_CODES.length; symbol += 1) {
    const code = HUFFMAN_CODES[symbol];
    const length = HUFFMAN_CODE_LENGTHS[symbol];
    if (code === undefined || length === undefined) {
      throw new Error("Invalid built-in HPACK Huffman table");
    }

    let node = root;
    for (let bitIndex = length - 1; bitIndex >= 0; bitIndex -= 1) {
      const bit = (code >>> bitIndex) & 1;
      if (bit === 0) node = node.zero ??= {};
      else node = node.one ??= {};
    }
    if (node.symbol !== undefined) throw new Error("Duplicate HPACK Huffman code");
    node.symbol = symbol;
  }
  return root;
}

function compressionError(message: string): Http2ProtocolError {
  return new Http2ProtocolError(message, Http2ErrorCode.COMPRESSION_ERROR);
}

/** Decodes an HPACK Huffman string, rejecting EOS symbols and invalid padding. */
export function decodeHpackHuffman(input: Uint8Array, maxOutputLength = 65_536): Uint8Array {
  if (!Number.isSafeInteger(maxOutputLength) || maxOutputLength < 0) {
    throw new RangeError("maxOutputLength must be a non-negative safe integer");
  }

  // Every HPACK Huffman code is at least 5 bits long, so the decoded output
  // cannot exceed ceil(inputBytes * 8 / 5) symbols. Cap by the configured limit.
  const capacity = Math.min(Math.ceil((input.byteLength * 8) / 5), maxOutputLength);
  const output = new Uint8Array(capacity);
  let length = 0;
  let node = ROOT;
  let trailingBitCount = 0;
  let trailingBits = 0;

  for (let index = 0; index < input.byteLength; index += 1) {
    const byte = input[index];
    if (byte === undefined) break;
    for (let shift = 7; shift >= 0; shift -= 1) {
      const bit = (byte >>> shift) & 1;
      const next = bit === 0 ? node.zero : node.one;
      if (next === undefined) throw compressionError("Invalid HPACK Huffman code");
      node = next;
      trailingBitCount += 1;
      trailingBits = (trailingBits << 1) | bit;

      if (node.symbol !== undefined) {
        if (node.symbol === 256) {
          throw compressionError("HPACK Huffman EOS symbol is forbidden in a string");
        }
        if (length >= maxOutputLength) {
          throw compressionError("Decoded HPACK Huffman string exceeds its size limit");
        }
        output[length] = node.symbol;
        length += 1;
        node = ROOT;
        trailingBitCount = 0;
        trailingBits = 0;
      }
    }
  }

  if (node !== ROOT) {
    if (trailingBitCount > 7 || trailingBits !== (1 << trailingBitCount) - 1) {
      throw compressionError("Invalid HPACK Huffman padding");
    }
  }

  return output.subarray(0, length);
}

/** Encodes bytes using the HPACK Huffman code table, padding with EOS-prefix bits. */
export function encodeHpackHuffman(input: Uint8Array): Uint8Array {
  const output: number[] = [];
  let pending = 0;
  let pendingBits = 0;

  for (const symbol of input) {
    const code = HUFFMAN_CODES[symbol];
    const length = HUFFMAN_CODE_LENGTHS[symbol];
    if (code === undefined || length === undefined) {
      throw new RangeError(`No HPACK Huffman code for byte ${symbol}`);
    }

    // pendingBits is kept below 8 after each symbol, so this remains an exact
    // integer even for the longest 30-bit Huffman symbols.
    pending = pending * 2 ** length + code;
    pendingBits += length;
    while (pendingBits >= 8) {
      const shift = pendingBits - 8;
      output.push(Math.floor(pending / 2 ** shift) & 0xff);
      pendingBits -= 8;
      pending %= 2 ** pendingBits;
    }
  }

  if (pendingBits > 0) {
    const paddingBits = 8 - pendingBits;
    output.push(pending * 2 ** paddingBits + (2 ** paddingBits - 1));
  }

  return Uint8Array.from(output);
}
