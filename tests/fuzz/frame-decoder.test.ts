import { FrameDecoder, encodeFrame } from "../../src/index.js";

function makeFrames(): Uint8Array[] {
  return Array.from({ length: 64 }, (_, index) => {
    const payload = new Uint8Array((index * 37) % 97);
    for (let byte = 0; byte < payload.byteLength; byte += 1) {
      payload[byte] = (index * 31 + byte * 17) & 0xff;
    }
    return encodeFrame({
      type: index % 2 === 0 ? 0 : 0xf0,
      flags: index & 0xff,
      streamId: index % 2 === 0 ? index + 1 : 0,
      payload,
    });
  });
}

function join(chunks: readonly Uint8Array[]): Uint8Array {
  const result = new Uint8Array(chunks.reduce((size, chunk) => size + chunk.byteLength, 0));
  let offset = 0;
  for (const chunk of chunks) {
    result.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return result;
}

describe("frame decoder deterministic chunk-boundary stress", () => {
  const encodedFrames = makeFrames();
  const wire = join(encodedFrames);

  it.each([1, 2, 3, 5, 7, 8, 9, 10, 13, 16, 31, 64, 127, 255])(
    "decodes a concatenated sequence when input chunks are %i octets",
    (chunkSize) => {
      const decoder = new FrameDecoder();
      const decoded = [];
      for (let offset = 0; offset < wire.byteLength; offset += chunkSize) {
        decoded.push(...decoder.push(wire.subarray(offset, offset + chunkSize)));
      }
      decoder.finish();

      expect(decoded).toHaveLength(encodedFrames.length);
      expect(decoded.map((frame) => frame.type)).toEqual(
        encodedFrames.map((encoded) => encoded[3]),
      );
      expect(decoded.map((frame) => frame.streamId)).toEqual(
        encodedFrames.map(
          (encoded) =>
            (((encoded[5]! & 0x7f) << 24) |
              (encoded[6]! << 16) |
              (encoded[7]! << 8) |
              encoded[8]!) >>>
            0,
        ),
      );
    },
  );

  it("can be reset after buffering a partial frame", () => {
    const decoder = new FrameDecoder();
    decoder.push(wire.subarray(0, 5));
    expect(decoder.getBufferedByteLength()).toBe(5);
    decoder.reset();
    expect(decoder.getBufferedByteLength()).toBe(0);
    expect(decoder.push(encodedFrames[0]!)).toHaveLength(1);
    decoder.finish();
  });
});
