import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import { HpackDecoder } from "../../src/hpack/decoder.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import { HPACK_STATIC_TABLE } from "../../src/hpack/static-table.js";
import { Http2ErrorCode, Http2ProtocolError } from "../../src/errors.js";
import type { HpackHeaderField } from "../../src/hpack/types.js";

interface RfcVector {
  readonly name: string;
  readonly headerBlockHex: string;
  readonly headers: readonly (readonly [string, string])[];
  readonly dynamicTableSize: number;
}
interface RfcFixture {
  readonly vectors: readonly RfcVector[];
}

const fixture = JSON.parse(
  readFileSync(new URL("../fixtures/hpack-rfc7541.json", import.meta.url), "utf8"),
) as RfcFixture;
const plainFixture = JSON.parse(
  readFileSync(new URL("../fixtures/hpack-rfc7541-c3.json", import.meta.url), "utf8"),
) as RfcFixture;
function hexBytes(value: string): Uint8Array {
  const clean = value.replace(/\s+/g, "");
  const result = new Uint8Array(clean.length / 2);
  for (let index = 0; index < result.length; index += 1)
    result[index] = Number.parseInt(clean.slice(index * 2, index * 2 + 2), 16);
  return result;
}
function expectCompressionError(callback: () => void): void {
  try {
    callback();
    throw new Error("Expected a compression error");
  } catch (error) {
    expect(error).toBeInstanceOf(Http2ProtocolError);
    expect((error as Http2ProtocolError).code).toBe(Http2ErrorCode.COMPRESSION_ERROR);
    expect((error as Http2ProtocolError).streamId).toBeUndefined();
  }
}

describe("HPACK codec", () => {
  it("exposes the complete 61-entry RFC static table", () => {
    expect(HPACK_STATIC_TABLE).toHaveLength(61);
    expect(HPACK_STATIC_TABLE[0]).toEqual({ name: ":authority", value: "" });
    expect(HPACK_STATIC_TABLE[60]).toEqual({ name: "www-authenticate", value: "" });
  });

  it("decodes all RFC 7541 Appendix C.4 Huffman request vectors using a persistent table", () => {
    const decoder = new HpackDecoder();
    for (const vector of fixture.vectors) {
      const decoded = decoder.decode(hexBytes(vector.headerBlockHex));
      expect(decoded.map(({ name, value }) => [name, value])).toEqual(vector.headers);
      expect(decoder.dynamicTable.size).toBe(vector.dynamicTableSize);
    }
  });

  it("decodes and exactly re-encodes the RFC 7541 Appendix C.3 plain request vectors", () => {
    const decoder = new HpackDecoder();
    const encoder = new HpackEncoder({ useHuffman: false });
    for (const vector of plainFixture.vectors) {
      const fields = vector.headers.map(([name, value]) => ({ name, value }));
      const input = hexBytes(vector.headerBlockHex);
      expect(decoder.decode(input).map(({ name, value }) => [name, value])).toEqual(vector.headers);
      expect(encoder.encode(fields)).toEqual(input);
      expect(decoder.dynamicTable.size).toBe(vector.dynamicTableSize);
    }
  });

  it("exactly re-encodes the RFC 7541 Appendix C.4 Huffman request vectors", () => {
    const encoder = new HpackEncoder();
    for (const vector of fixture.vectors) {
      const fields = vector.headers.map(([name, value]) => ({ name, value }));
      expect(encoder.encode(fields)).toEqual(hexBytes(vector.headerBlockHex));
    }
  });

  it("round-trips headers using a persistent encoder and decoder context", () => {
    const encoder = new HpackEncoder();
    const decoder = new HpackDecoder();
    const blocks: HpackHeaderField[][] = [
      [
        { name: ":method", value: "GET" },
        { name: ":scheme", value: "https" },
        { name: ":path", value: "/catalog" },
        { name: ":authority", value: "example.test" },
        { name: "cache-control", value: "no-cache" },
      ],
      [
        { name: ":method", value: "GET" },
        { name: ":scheme", value: "https" },
        { name: ":path", value: "/catalog" },
        { name: ":authority", value: "example.test" },
        { name: "cache-control", value: "no-cache" },
      ],
    ];
    for (const fields of blocks) {
      const decoded = decoder.decode(encoder.encode(fields));
      expect(decoded.map(({ name, value }) => [name, value])).toEqual(
        fields.map(({ name, value }) => [name, value]),
      );
    }
  });

  it("never indexes sensitive fields", () => {
    const encoder = new HpackEncoder();
    const decoder = new HpackDecoder();
    const block = encoder.encode([
      { name: "authorization", value: "Bearer secret", sensitive: true },
    ]);
    expect(decoder.decode(block)).toEqual([
      { name: "authorization", value: "Bearer secret", neverIndexed: true },
    ]);
    expect(encoder.dynamicTable.length).toBe(0);
  });

  it("supports non-indexed fields without modifying the dynamic table", () => {
    const encoder = new HpackEncoder();
    const decoder = new HpackDecoder();
    const block = encoder.encode([{ name: "x-trace-id", value: "abc", indexing: false }]);
    expect(decoder.decode(block)).toEqual([{ name: "x-trace-id", value: "abc" }]);
    expect(encoder.dynamicTable.length).toBe(0);
    expect(decoder.dynamicTable.length).toBe(0);
  });

  it("announces a non-default initial encoder table size in the first block", () => {
    const encoder = new HpackEncoder({ maxTableSize: 128 });
    const decoder = new HpackDecoder({ maxTableSize: 128 });
    expect(decoder.decode(encoder.encode([{ name: ":method", value: "GET" }]))).toEqual([
      { name: ":method", value: "GET" },
    ]);
    expect(decoder.dynamicTable.maxSize).toBe(128);
  });

  it("emits a shrink and final table-size update when resized more than once", () => {
    const encoder = new HpackEncoder();
    const decoder = new HpackDecoder();
    encoder.setMaxTableSize(0);
    encoder.setMaxTableSize(1024);
    decoder.setAllowedMaxTableSize(1024);
    const decoded = decoder.decode(encoder.encode([{ name: ":method", value: "GET" }]));
    expect(decoded).toEqual([{ name: ":method", value: "GET" }]);
    expect(decoder.dynamicTable.maxSize).toBe(1024);
    expect(encoder.dynamicTable.maxSize).toBe(1024);
  });

  it("rejects index zero, out-of-range indexes and late table size updates", () => {
    expectCompressionError(() => new HpackDecoder().decode(Uint8Array.of(0x80)));
    expectCompressionError(() => new HpackDecoder().decode(Uint8Array.of(0xff, 0xff, 0x7f)));
    expectCompressionError(() => new HpackDecoder().decode(Uint8Array.of(0x82, 0x20)));
  });

  it("requires the next header block to acknowledge a reduced table-size limit", () => {
    const decoder = new HpackDecoder();
    decoder.setAllowedMaxTableSize(128);
    expectCompressionError(() => decoder.decode(Uint8Array.of(0x82)));
    expectCompressionError(() => decoder.decode(Uint8Array.of(0x3f, 0x62, 0x82)));
    expect(decoder.decode(Uint8Array.of(0x3f, 0x61, 0x82))).toEqual([
      { name: ":method", value: "GET" },
    ]);
  });

  it("evicts shared dynamic entries only when the synchronized size update arrives", () => {
    const encoder = new HpackEncoder();
    const decoder = new HpackDecoder();
    decoder.decode(encoder.encode([{ name: "x-cache-key", value: "cached" }]));
    expect(decoder.dynamicTable.length).toBe(1);

    encoder.setMaxTableSize(0);
    decoder.setAllowedMaxTableSize(0);
    // SETTINGS changes the allowed limit; the next HPACK block carries the update.
    expect(decoder.dynamicTable.length).toBe(1);
    decoder.decode(encoder.encode([{ name: ":method", value: "GET" }]));
    expect(decoder.dynamicTable.length).toBe(0);
    expect(decoder.dynamicTable.maxSize).toBe(0);
  });

  it("rejects a descending sequence of table-size updates", () => {
    const decoder = new HpackDecoder();
    // 512 followed by 128 violates the rule that the first update is the minimum.
    expectCompressionError(() => decoder.decode(Uint8Array.of(0x3f, 0xe1, 0x03, 0x3f, 0x61)));
  });

  it("rejects table-size updates above the configured limit", () => {
    expectCompressionError(() =>
      new HpackDecoder({ maxTableSize: 128 }).decode(Uint8Array.of(0x3f, 0x62)),
    );
  });

  it("enforces the decoded header-list limit", () => {
    const block = new HpackEncoder().encode([{ name: "x", value: "too large" }]);
    expectCompressionError(() => new HpackDecoder({ maxHeaderListSize: 40 }).decode(block));
  });
});
