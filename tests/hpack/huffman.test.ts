import { describe, expect, it } from "vitest";
import { decodeHpackHuffman, encodeHpackHuffman } from "../../src/hpack/huffman.js";

const encoder = new TextEncoder();
const decoder = new TextDecoder();

describe("HPACK Huffman coding", () => {
  it("decodes RFC 7541 Appendix C.4 authority string", () => {
    const bytes = Uint8Array.from([
      0xf1, 0xe3, 0xc2, 0xe5, 0xf2, 0x3a, 0x6b, 0xa0, 0xab, 0x90, 0xf4, 0xff,
    ]);
    expect(decoder.decode(decodeHpackHuffman(bytes))).toBe("www.example.com");
  });

  it("round-trips every byte value", () => {
    const input = Uint8Array.from({ length: 256 }, (_, index) => index);
    expect(decodeHpackHuffman(encodeHpackHuffman(input))).toEqual(input);
  });

  it("round-trips UTF-8 text bytes", () => {
    const input = encoder.encode("hyperttp — HTTP/2 🚀");
    expect(decodeHpackHuffman(encodeHpackHuffman(input))).toEqual(input);
  });

  it("rejects EOS symbols, invalid padding and output overflow", () => {
    expect(() => decodeHpackHuffman(Uint8Array.of(0xff, 0xff, 0xff, 0xfc))).toThrow();
    expect(() => decodeHpackHuffman(Uint8Array.of(0x00))).toThrow();
    expect(() => decodeHpackHuffman(Uint8Array.of(0xff), 0)).toThrow();
  });
});
