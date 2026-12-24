import {
  DEFAULT_MAX_FRAME_SIZE,
  FRAME_HEADER_SIZE,
  FrameDecoder,
  Http2ErrorCode,
  Http2FrameType,
  Http2ProtocolError,
  decodeFrameHeader,
  encodeFrame,
} from "../../src/index.js";
import { expectHttp2Error } from "../helpers/expectHttp2Error.js";

function frame(
  type: number,
  streamId: number,
  payload: Uint8Array,
  flags = 0,
) {
  return { type, streamId, payload, flags };
}

describe("HTTP/2 frame codec", () => {
  it("encodes and decodes the nine-octet frame header", () => {
    const bytes = encodeFrame(frame(Http2FrameType.DATA, 17, new Uint8Array([1, 2, 3]), 1));
    const header = decodeFrameHeader(bytes);

    expect(bytes.byteLength).toBe(FRAME_HEADER_SIZE + 3);
    expect(header).toEqual({ length: 3, type: Http2FrameType.DATA, flags: 1, streamId: 17 });
  });

  it("decodes a frame whose header and payload arrive in separate chunks", () => {
    const encoded = encodeFrame(frame(Http2FrameType.DATA, 3, new Uint8Array([4, 5, 6])));
    const decoder = new FrameDecoder();

    expect(decoder.push(encoded.subarray(0, 4))).toEqual([]);
    expect(decoder.getBufferedByteLength()).toBe(4);
    expect(decoder.push(encoded.subarray(4, 10))).toEqual([]);
    const decoded = decoder.push(encoded.subarray(10));

    expect(decoded).toHaveLength(1);
    expect(decoded[0]).toMatchObject({ type: Http2FrameType.DATA, streamId: 3 });
    expect([...decoded[0]!.payload]).toEqual([4, 5, 6]);
    expect(decoder.getBufferedByteLength()).toBe(0);
  });

  it("decodes several frames from one network chunk", () => {
    const first = encodeFrame(frame(Http2FrameType.PING, 0, new Uint8Array(8)));
    const second = encodeFrame(frame(Http2FrameType.DATA, 1, new Uint8Array([9])));
    const combined = new Uint8Array(first.byteLength + second.byteLength);
    combined.set(first);
    combined.set(second, first.byteLength);

    const decoded = new FrameDecoder().push(combined);
    expect(decoded.map(({ type }) => type)).toEqual([
      Http2FrameType.PING,
      Http2FrameType.DATA,
    ]);
  });

  it("masks the reserved stream-id bit when decoding", () => {
    const bytes = encodeFrame(frame(Http2FrameType.DATA, 9, new Uint8Array(0)));
    bytes[5] = bytes[5]! | 0x80;
    expect(decodeFrameHeader(bytes).streamId).toBe(9);
  });

  it("preserves unknown frame types", () => {
    const decoder = new FrameDecoder();
    const decoded = decoder.push(encodeFrame(frame(0xf0, 0, new Uint8Array([1]))));
    expect(decoded[0]?.type).toBe(0xf0);
  });

  it("rejects frames larger than the configured maximum", () => {
    const decoder = new FrameDecoder({ maxFrameSize: DEFAULT_MAX_FRAME_SIZE });
    const header = new Uint8Array(FRAME_HEADER_SIZE);
    header[0] = 0;
    header[1] = 0x40;
    header[2] = 1;

    expectHttp2Error(() => decoder.push(header), Http2ErrorCode.FRAME_SIZE_ERROR);
  });

  it("rejects an incomplete frame at end of input", () => {
    const decoder = new FrameDecoder();
    decoder.push(encodeFrame(frame(Http2FrameType.DATA, 1, new Uint8Array([1, 2]))).subarray(0, 10));

    expect(() => decoder.finish()).toThrow(Http2ProtocolError);
  });

  it("allows the peer frame-size limit to be updated", () => {
    const decoder = new FrameDecoder();
    decoder.setMaxFrameSize(32_768);
    expect(decoder.getMaxFrameSize()).toBe(32_768);
    expect(() => decoder.setMaxFrameSize(16_383)).toThrow(RangeError);
  });

  it("rejects invalid stream identifiers during encoding", () => {
    expect(() =>
      encodeFrame(frame(Http2FrameType.DATA, 0x8000_0000, new Uint8Array(0))),
    ).toThrow(RangeError);
  });
});
