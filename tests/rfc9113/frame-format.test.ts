import {
  DEFAULT_MAX_FRAME_SIZE,
  FRAME_HEADER_SIZE,
  HTTP2_CONNECTION_PREFACE,
  FrameDecoder,
  Http2FrameType,
  decodeFrameHeader,
  encodeFrame,
} from "../../src/index.js";

function hex(bytes: Uint8Array): string {
  return [...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join(" ");
}

describe("RFC 9113: connection preface and frame format", () => {
  it("exposes the exact 24-octet client connection preface", () => {
    expect(HTTP2_CONNECTION_PREFACE.byteLength).toBe(24);
    expect(new TextDecoder().decode(HTTP2_CONNECTION_PREFACE)).toBe(
      "PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n",
    );
  });

  it("matches the RFC nine-octet frame-header layout", () => {
    const frame = encodeFrame({
      type: Http2FrameType.DATA,
      flags: 0x1,
      streamId: 1,
      payload: new Uint8Array([0x61, 0x62, 0x63]),
    });

    expect(hex(frame)).toBe("00 00 03 00 01 00 00 00 01 61 62 63");
    expect(decodeFrameHeader(frame)).toEqual({
      length: 3,
      type: Http2FrameType.DATA,
      flags: 1,
      streamId: 1,
    });
  });

  it("does not count the nine-octet header in the payload length", () => {
    const payload = new Uint8Array(DEFAULT_MAX_FRAME_SIZE);
    const encoded = encodeFrame({
      type: Http2FrameType.DATA,
      flags: 0,
      streamId: 3,
      payload,
    });

    expect(encoded.byteLength).toBe(FRAME_HEADER_SIZE + DEFAULT_MAX_FRAME_SIZE);
    expect(decodeFrameHeader(encoded).length).toBe(DEFAULT_MAX_FRAME_SIZE);
  });

  it("decodes every possible two-chunk split of one complete frame", () => {
    const encoded = encodeFrame({
      type: Http2FrameType.HEADERS,
      flags: 0x4,
      streamId: 7,
      payload: new Uint8Array([0x82, 0x86, 0x84]),
    });

    for (let split = 0; split <= encoded.byteLength; split += 1) {
      const decoder = new FrameDecoder();
      const first = decoder.push(encoded.subarray(0, split));
      const second = decoder.push(encoded.subarray(split));
      const decoded = [...first, ...second];

      expect(decoded, `split at octet ${split}`).toHaveLength(1);
      expect(decoded[0]?.type).toBe(Http2FrameType.HEADERS);
      expect(decoded[0]?.streamId).toBe(7);
      expect([...decoded[0]!.payload]).toEqual([0x82, 0x86, 0x84]);
      expect(decoder.getBufferedByteLength()).toBe(0);
      decoder.finish();
    }
  });

  it("decodes multiple complete frames followed by a partial frame", () => {
    const frames = [
      encodeFrame({ type: Http2FrameType.PING, flags: 0, streamId: 0, payload: new Uint8Array(8) }),
      encodeFrame({
        type: Http2FrameType.DATA,
        flags: 1,
        streamId: 1,
        payload: new Uint8Array([1, 2, 3]),
      }),
      encodeFrame({ type: 0xf0, flags: 0xa5, streamId: 0, payload: new Uint8Array([9, 8, 7, 6]) }),
    ];
    const combined = new Uint8Array(frames.reduce((size, frame) => size + frame.byteLength, 0));
    let offset = 0;
    for (const frame of frames) {
      combined.set(frame, offset);
      offset += frame.byteLength;
    }

    const decoder = new FrameDecoder();
    const decoded = decoder.push(combined.subarray(0, combined.byteLength - 2));
    expect(decoded).toHaveLength(2);
    expect(decoded.map((frame) => frame.type)).toEqual([
      Http2FrameType.PING,
      Http2FrameType.DATA,
    ]);
    expect(decoder.getBufferedByteLength()).toBe(frames[2]!.byteLength - 2);

    const tail = decoder.push(combined.subarray(combined.byteLength - 2));
    expect(tail).toHaveLength(1);
    expect(tail[0]?.type).toBe(0xf0);
    expect([...tail[0]!.payload]).toEqual([9, 8, 7, 6]);
  });

  it("masks the reserved stream-id bit without changing the 31-bit identifier", () => {
    const encoded = encodeFrame({
      type: Http2FrameType.DATA,
      flags: 0,
      streamId: 0x0102_0304,
      payload: new Uint8Array(),
    });
    encoded[5] = encoded[5]! | 0x80;

    expect(decodeFrameHeader(encoded).streamId).toBe(0x0102_0304);
  });
});
