import { describe, expect, it } from "vitest";
import { HpackDecoder } from "../../src/hpack/decoder.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";

describe("HpackEncoder small-block fast path", () => {
  it("emits one byte for common static :status fields", () => {
    const cases: readonly (readonly [string, number])[] = [
      ["200", 0x88],
      ["204", 0x89],
      ["206", 0x8a],
      ["304", 0x8b],
      ["400", 0x8c],
      ["404", 0x8d],
      ["500", 0x8e],
    ];
    for (const [status, byte] of cases) {
      const encoder = new HpackEncoder();
      expect(encoder.encode([{ name: ":status", value: status }])).toEqual(Uint8Array.of(byte));
      expect(encoder.dynamicTable.length).toBe(0);
    }
  });

  it("emits one byte for other static indexed fields", () => {
    const encoder = new HpackEncoder();
    expect(encoder.encode([{ name: ":method", value: "GET" }])).toEqual(Uint8Array.of(0x82));
    expect(encoder.encode([{ name: ":path", value: "/" }])).toEqual(Uint8Array.of(0x84));
  });

  it("bypasses the fast path while a table-size update is pending", () => {
    const encoder = new HpackEncoder({ maxTableSize: 128 });
    const decoder = new HpackDecoder({ maxTableSize: 128 });
    const block = encoder.encode([{ name: ":status", value: "200" }]);
    expect(block).toEqual(Uint8Array.of(0x3f, 0x61, 0x88));
    expect(decoder.decode(block)).toEqual([{ name: ":status", value: "200" }]);
  });

  it("uses the literal path for a single static field that is not indexable", () => {
    const encoder = new HpackEncoder();
    const decoder = new HpackDecoder();
    const block = encoder.encode([{ name: ":status", value: "200", indexing: false }]);
    expect(decoder.decode(block)).toEqual([{ name: ":status", value: "200" }]);
    expect(encoder.dynamicTable.length).toBe(0);
  });

  it("returns stable, owned buffers across subsequent encodes", () => {
    const encoder = new HpackEncoder();
    const first = encoder.encode([{ name: ":path", value: "/catalog" }]);
    const snapshot = Uint8Array.from(first);
    encoder.encode([{ name: ":path", value: "/other" }]);
    encoder.encode([{ name: "x-long-header", value: "a".repeat(200) }]);
    encoder.encode([{ name: ":status", value: "200" }]);
    expect(first).toEqual(snapshot);
  });
});
