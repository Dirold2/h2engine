import { describe, expect, it } from "vitest";
import { decodeHpackString, encodeHpackString } from "../../src/hpack/string.js";

describe("HPACK string literals", () => {
  it("round-trips plain strings", () => {
    for (const value of ["", "hello", "www.example.com", "héllo — 🚀"]) {
      const encoded = encodeHpackString(value, false);
      expect(decodeHpackString(encoded, 0).value).toBe(value);
    }
  });

  it("round-trips Huffman strings", () => {
    for (const value of ["hello", "www.example.com", "no-cache", "custom-value"]) {
      const encoded = encodeHpackString(value, true);
      expect(decodeHpackString(encoded, 0).value).toBe(value);
    }
  });

  it("rejects truncated literals and strings above the configured limit", () => {
    expect(() => decodeHpackString(new Uint8Array(), 0)).toThrow();
    expect(() => decodeHpackString(Uint8Array.of(0x03, 0x61, 0x62), 0)).toThrow();
    expect(() => decodeHpackString(encodeHpackString("long value", false), 0, 4)).toThrow();
  });
});
