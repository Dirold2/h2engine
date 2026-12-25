import { describe, expect, it } from "vitest";
import { HeaderBlockDecoder } from "../../src/connection/header-block.js";
import { Http2ConnectionState } from "../../src/connection/state.js";
import { HpackDecoder } from "../../src/hpack/decoder.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import { Http2ErrorCode } from "../../src/errors.js";
import { Http2FrameType } from "../../src/frame/types.js";
import type { Http2Frame } from "../../src/frame/types.js";

function frame(
  type: number,
  flags: number,
  payload: Http2Frame["payload"] = new Uint8Array(),
  streamId = 1,
): Http2Frame {
  return { type, flags, streamId, payload };
}

function readyState(): Http2ConnectionState {
  const state = new Http2ConnectionState();
  state.receive(frame(Http2FrameType.SETTINGS, 0, new Uint8Array(), 0));
  return state;
}

describe("bounded field-block decoding", () => {
  it.each([0, 8, 32, 40])("removes HEADERS metadata with flags %i", (flags) => {
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    const prefix = [...(flags & 8 ? [2] : []), ...(flags & 32 ? [0, 0, 0, 0, 15] : [])];
    const payload = Uint8Array.of(...prefix, 0x82, ...(flags & 8 ? [0, 0] : []));
    expect(decoder.receive(frame(1, flags | 5, payload))).toEqual({
      streamId: 1,
      endStream: true,
      headers: [{ name: ":method", value: "GET" }],
    });
    expect(decoder.isPending).toBe(false);
  });

  it("assembles many fragments and owns their bytes", () => {
    const encoder = new HpackEncoder();
    const headers = [{ name: "x-example", value: "fragmented" }];
    const block = encoder.encode(headers);
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    const first = block.slice(0, 1);
    expect(decoder.receive(frame(1, 1, first))).toBeUndefined();
    first[0] = 0xff;
    for (let i = 1; i < block.length - 1; i++) {
      expect(decoder.receive(frame(9, 0, block.slice(i, i + 1)))).toBeUndefined();
    }
    expect(decoder.receive(frame(9, 4, block.slice(-1)))?.headers).toEqual(headers);
  });

  it("decodes discarded blocks to synchronize dynamic references on sibling streams", () => {
    const encoder = new HpackEncoder();
    const headers = [{ name: "x-shared", value: "dynamic" }];
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    expect(decoder.receive(frame(1, 4, encoder.encode(headers)), true)).toBeUndefined();
    expect(decoder.receive(frame(1, 4, encoder.encode(headers), 3))?.headers).toEqual(headers);
  });

  it("suppresses a block reset while incomplete but keeps its table updates", () => {
    const encoder = new HpackEncoder();
    const headers = [{ name: "x-shared", value: "dynamic" }];
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    decoder.receive(frame(1, 0, encoder.encode(headers)));
    decoder.discard(1);
    expect(decoder.receive(frame(9, 4))).toBeUndefined();
    expect(decoder.receive(frame(1, 4, encoder.encode(headers), 3))?.headers).toEqual(headers);
  });

  it("limits compressed bytes and releases the pending block", () => {
    const decoder = new HeaderBlockDecoder(new HpackDecoder(), 1);
    decoder.receive(frame(1, 0, Uint8Array.of(0x82)));
    expect(() => decoder.receive(frame(9, 4, Uint8Array.of(0x82)))).toThrowError(
      expect.objectContaining({ code: Http2ErrorCode.ENHANCE_YOUR_CALM, streamId: undefined }),
    );
    expect(decoder.isPending).toBe(false);
  });

  it("bounds empty fragment floods", () => {
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    decoder.receive(frame(1, 0));
    for (let i = 1; i < 1024; i++) decoder.receive(frame(9, 0));
    expect(() => decoder.receive(frame(9, 4))).toThrowError(
      expect.objectContaining({ code: Http2ErrorCode.ENHANCE_YOUR_CALM }),
    );
  });

  it("preserves connection-level compression failures for discarded blocks", () => {
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    expect(() => decoder.receive(frame(1, 4, Uint8Array.of(0x80)), true)).toThrowError(
      expect.objectContaining({ code: Http2ErrorCode.COMPRESSION_ERROR, streamId: undefined }),
    );
  });

  it("works after stream refusal without bypassing state sequencing", () => {
    const state = new Http2ConnectionState({ localSettings: [{ id: 3, value: 0 }] });
    state.receive(frame(Http2FrameType.SETTINGS, 0, new Uint8Array(), 0));
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    const opening = frame(1, 0, Uint8Array.of(0x82));
    expect(() => state.receive(opening)).toThrowError(expect.objectContaining({ code: 7 }));
    decoder.receive(opening, true);
    const continuation = frame(9, 4);
    state.receive(continuation);
    expect(decoder.receive(continuation)).toBeUndefined();
  });

  it("reuses the state-validated fragment for plain, padded and priority HEADERS", () => {
    for (const flags of [0, 8, 32, 40]) {
      const state = readyState();
      const prefix = [...(flags & 8 ? [2] : []), ...(flags & 32 ? [0, 0, 0, 0, 15] : [])];
      const payload = Uint8Array.of(...prefix, 0x82, ...(flags & 8 ? [0, 0] : []));
      const opening = frame(Http2FrameType.HEADERS, flags | 4, payload);
      const validated = state.receive(opening);
      expect(validated).toEqual(Uint8Array.of(0x82));
      const decoder = new HeaderBlockDecoder(new HpackDecoder());
      expect(decoder.receive(opening, false, validated)?.headers).toEqual([
        { name: ":method", value: "GET" },
      ]);
      expect(decoder.isPending).toBe(false);
    }
  });

  it("uses the validated fragment when a HEADERS block continues", () => {
    const state = readyState();
    const block = new Uint8Array(
      new HpackEncoder().encode([{ name: "x-multi", value: "continued" }]),
    );
    const split = Math.max(1, block.length >> 1);
    const opening = frame(Http2FrameType.HEADERS, 0, block.subarray(0, split));
    const validated = state.receive(opening);
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    expect(decoder.receive(opening, false, validated)).toBeUndefined();
    const continuation = frame(Http2FrameType.CONTINUATION, 4, block.subarray(split));
    state.receive(continuation);
    expect(decoder.receive(continuation)?.headers).toEqual([
      { name: "x-multi", value: "continued" },
    ]);
  });

  it("decodes a discarded block from the state-validated fragment to keep HPACK sync", () => {
    const encoder = new HpackEncoder();
    const headers = [{ name: "x-discard", value: "sync" }];
    const block = new Uint8Array(encoder.encode(headers));
    const state = readyState();
    const opening = frame(Http2FrameType.HEADERS, 4, block);
    const validated = state.receive(opening);
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    expect(decoder.receive(opening, true, validated)).toBeUndefined();
    // A later block can still resolve the dynamic entry installed by the discarded block.
    expect(
      decoder.receive(frame(Http2FrameType.HEADERS, 4, new Uint8Array(encoder.encode(headers)), 3))
        ?.headers,
    ).toEqual(headers);
  });

  it("still rejects malformed HPACK and invalid padding on the fast path", () => {
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    expect(() =>
      decoder.receive(frame(Http2FrameType.HEADERS, 4, Uint8Array.of(0x80))),
    ).toThrowError(
      expect.objectContaining({ code: Http2ErrorCode.COMPRESSION_ERROR, streamId: undefined }),
    );
    const state = readyState();
    // PADDED with pad length larger than the remaining payload.
    expect(() =>
      state.receive(frame(Http2FrameType.HEADERS, 8, Uint8Array.of(5, 0x82))),
    ).toThrowError(expect.objectContaining({ code: Http2ErrorCode.PROTOCOL_ERROR }));
  });

  it("does not retain the inbound payload after a single-frame decode", () => {
    const decoder = new HeaderBlockDecoder(new HpackDecoder());
    const payload = Uint8Array.of(0x82);
    const block = decoder.receive(frame(Http2FrameType.HEADERS, 4, payload), false, payload);
    expect(block?.headers).toEqual([{ name: ":method", value: "GET" }]);
    payload[0] = 0xff; // Mutating the caller's buffer must not affect decoded headers.
    expect(block?.headers).toEqual([{ name: ":method", value: "GET" }]);
  });
});
