import { describe, expect, it } from "vitest";
import { decodeHpackInteger, encodeHpackInteger } from "../../src/hpack/integer.js";

const CASES = [
  { value: 0, prefixBits: 5, hex: "00" },
  { value: 10, prefixBits: 5, hex: "0a" },
  { value: 31, prefixBits: 5, hex: "1f 00" },
  { value: 1337, prefixBits: 5, hex: "1f 9a 0a" },
  { value: 42, prefixBits: 8, hex: "2a" },
];

describe("HPACK integer coding", () => {
  it.each(CASES)(
    "encodes and decodes $value with a $prefixBits-bit prefix",
    ({ value, prefixBits, hex }: (typeof CASES)[number]) => {
      const encoded = encodeHpackInteger(value, prefixBits);
      expect([...encoded].map((byte) => byte.toString(16).padStart(2, "0")).join(" ")).toBe(hex);
      expect(decodeHpackInteger(encoded, 0, prefixBits)).toEqual({
        value,
        offset: encoded.byteLength,
      });
    },
  );

  it("preserves prefix flags", () => {
    expect(encodeHpackInteger(10, 7, 0x80)).toEqual(Uint8Array.of(0x8a));
    expect(encodeHpackInteger(10, 4, 0x10)).toEqual(Uint8Array.of(0x1a));
  });

  it("decodes valid integers wider than 32 bits", () => {
    // This representation is 2^35 + 30, which is larger than uint32
    // but still exactly representable as a JavaScript safe integer.
    const encoded = Uint8Array.of(0x1f, 0xff, 0xff, 0xff, 0xff, 0x7f);
    expect(decodeHpackInteger(encoded, 0, 5)).toEqual({
      value: 2 ** 35 + 30,
      offset: encoded.byteLength,
    });
  });

  it("round-trips the maximum safe integer", () => {
    const encoded = encodeHpackInteger(Number.MAX_SAFE_INTEGER, 5);
    expect(decodeHpackInteger(encoded, 0, 5)).toEqual({
      value: Number.MAX_SAFE_INTEGER,
      offset: encoded.byteLength,
    });
  });

  it("rejects truncated and unsafe integers", () => {
    expect(() => decodeHpackInteger(Uint8Array.of(0x1f, 0x80), 0, 5)).toThrow();

    // Seven continuation octets are followed by a terminating byte whose
    // contribution makes the decoded value exceed Number.MAX_SAFE_INTEGER.
    expect(() =>
      decodeHpackInteger(Uint8Array.of(0x1f, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x20), 0, 5),
    ).toThrow();

    expect(() => encodeHpackInteger(Number.MAX_SAFE_INTEGER + 1, 5)).toThrow(RangeError);
  });
});
