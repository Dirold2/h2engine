import {
  Http2ErrorCode,
  Http2FrameType,
  Http2SettingId,
  decodeGoaway,
  decodePing,
  decodeRstStream,
  decodeSettings,
  decodeWindowUpdate,
  encodeFrame,
  encodeGoaway,
  encodePing,
  encodeRstStream,
  encodeSettings,
} from "../../src/index.js";

function hex(bytes: Uint8Array): string {
  return [...bytes].map((byte) => byte.toString(16).padStart(2, "0")).join(" ");
}

describe("RFC 9113: control-frame wire vectors", () => {
  it("encodes a SETTINGS_MAX_CONCURRENT_STREAMS value in network byte order", () => {
    const encoded = encodeFrame(
      encodeSettings([{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 100 }]),
    );

    expect(hex(encoded)).toBe("00 00 06 04 00 00 00 00 00 00 03 00 00 00 64");
    expect(
      decodeSettings({
        type: Http2FrameType.SETTINGS,
        flags: 0,
        streamId: 0,
        payload: encoded.subarray(9),
      }),
    ).toEqual({
      ack: false,
      settings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 100 }],
    });
  });

  it("preserves duplicate SETTINGS entries and their wire order", () => {
    const frame = encodeSettings([
      { id: Http2SettingId.HEADER_TABLE_SIZE, value: 1024 },
      { id: Http2SettingId.HEADER_TABLE_SIZE, value: 2048 },
    ]);

    expect(decodeSettings(frame).settings).toEqual([
      { id: Http2SettingId.HEADER_TABLE_SIZE, value: 1024 },
      { id: Http2SettingId.HEADER_TABLE_SIZE, value: 2048 },
    ]);
  });

  it("encodes a SETTINGS acknowledgment as an empty stream-zero frame", () => {
    const encoded = encodeFrame(encodeSettings([], true));
    expect(hex(encoded)).toBe("00 00 00 04 01 00 00 00 00");
  });

  it("encodes PING with exactly eight opaque octets on stream zero", () => {
    const opaque = new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7]);
    const encoded = encodeFrame(encodePing(opaque));
    expect(hex(encoded)).toBe("00 00 08 06 00 00 00 00 00 00 01 02 03 04 05 06 07");
    expect(
      decodePing({
        type: Http2FrameType.PING,
        flags: 0,
        streamId: 0,
        payload: encoded.subarray(9),
      }).opaqueData,
    ).toEqual(opaque);
  });

  it("encodes RST_STREAM with a four-octet error code and non-zero stream id", () => {
    const encoded = encodeFrame(encodeRstStream(1, Http2ErrorCode.CANCEL));
    expect(hex(encoded)).toBe("00 00 04 03 00 00 00 00 01 00 00 00 08");
  });

  it("masks the reserved bit in WINDOW_UPDATE increments", () => {
    expect(
      decodeWindowUpdate({
        type: Http2FrameType.WINDOW_UPDATE,
        flags: 0,
        streamId: 0,
        payload: new Uint8Array([0x80, 0x00, 0x00, 0x01]),
      }),
    ).toEqual({ increment: 1 });
  });

  it("masks the reserved bit in GOAWAY last-stream identifiers", () => {
    expect(
      decodeGoaway({
        type: Http2FrameType.GOAWAY,
        flags: 0,
        streamId: 0,
        payload: new Uint8Array([0x80, 0, 0, 3, 0, 0, 0, 0]),
      }),
    ).toMatchObject({ lastStreamId: 3, errorCode: Http2ErrorCode.NO_ERROR });
  });

  it("encodes GOAWAY with last-stream id, error code, and debug data", () => {
    const encoded = encodeFrame(
      encodeGoaway(3, Http2ErrorCode.NO_ERROR, new Uint8Array([0x6f, 0x6b])),
    );
    expect(hex(encoded)).toBe("00 00 0a 07 00 00 00 00 00 00 00 00 03 00 00 00 00 6f 6b");
  });
});
