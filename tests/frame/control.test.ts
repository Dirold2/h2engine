import {
  Http2ErrorCode,
  Http2FrameType,
  Http2ProtocolError,
  Http2SettingId,
  decodeGoaway,
  decodePing,
  decodePriority,
  decodeRstStream,
  decodeSettings,
  decodeWindowUpdate,
  encodeGoaway,
  encodePing,
  encodePriority,
  encodeRstStream,
  encodeSettings,
  encodeWindowUpdate,
} from "../../src/index.js";
import { expectHttp2Error } from "../helpers/expectHttp2Error.js";

describe("HTTP/2 control frame codecs", () => {
  it("round-trips known and unknown SETTINGS identifiers", () => {
    const frame = encodeSettings([
      { id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 100 },
      { id: 0xf0, value: 42 },
    ]);

    expect(decodeSettings(frame)).toEqual({
      ack: false,
      settings: [
        { id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 100 },
        { id: 0xf0, value: 42 },
      ],
    });
  });

  it("encodes SETTINGS acknowledgments with an empty payload", () => {
    const frame = encodeSettings([], true);
    expect(frame.type).toBe(Http2FrameType.SETTINGS);
    expect(decodeSettings(frame)).toEqual({ ack: true, settings: [] });
  });

  it("rejects malformed SETTINGS payload lengths", () => {
    expectHttp2Error(
      () =>
        decodeSettings({
          type: Http2FrameType.SETTINGS,
          flags: 0,
          streamId: 0,
          payload: new Uint8Array(5),
        }),
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  });

  it("rejects non-empty SETTINGS acknowledgments", () => {
    expect(() => encodeSettings([{ id: 1, value: 1 }], true)).toThrow(Http2ProtocolError);
  });

  it("validates protocol constraints on known settings", () => {
    expect(() => encodeSettings([{ id: Http2SettingId.ENABLE_PUSH, value: 2 }])).toThrow(
      Http2ProtocolError,
    );
    expectHttp2Error(
      () => encodeSettings([{ id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 0x8000_0000 }]),
      Http2ErrorCode.FLOW_CONTROL_ERROR,
    );
  });

  it("round-trips PING opaque data and ACK flag", () => {
    const opaque = new Uint8Array([0, 1, 2, 3, 4, 5, 6, 7]);
    expect(decodePing(encodePing(opaque, true))).toEqual({ ack: true, opaqueData: opaque });
  });

  it("round-trips RST_STREAM error codes", () => {
    expect(decodeRstStream(encodeRstStream(11, Http2ErrorCode.CANCEL))).toEqual({
      errorCode: Http2ErrorCode.CANCEL,
    });
  });

  it("round-trips WINDOW_UPDATE increments", () => {
    expect(decodeWindowUpdate(encodeWindowUpdate(0, 65_535))).toEqual({ increment: 65_535 });
    expect(decodeWindowUpdate(encodeWindowUpdate(5, 1))).toEqual({ increment: 1 });
  });

  it("rejects zero WINDOW_UPDATE increments", () => {
    expect(() =>
      decodeWindowUpdate({
        type: Http2FrameType.WINDOW_UPDATE,
        flags: 0,
        streamId: 0,
        payload: new Uint8Array(4),
      }),
    ).toThrow(Http2ProtocolError);
  });

  it("classifies invalid connection-scoped frame stream IDs as connection errors", () => {
    const invalidFrames = [
      {
        type: Http2FrameType.SETTINGS,
        flags: 0,
        streamId: 1,
        payload: new Uint8Array(0),
      },
      {
        type: Http2FrameType.PING,
        flags: 0,
        streamId: 1,
        payload: new Uint8Array(8),
      },
      {
        type: Http2FrameType.GOAWAY,
        flags: 0,
        streamId: 1,
        payload: new Uint8Array(8),
      },
    ];

    const decoders = [decodeSettings, decodePing, decodeGoaway];
    invalidFrames.forEach((frame, index) => {
      let thrown: unknown;
      try {
        decoders[index]!(frame);
      } catch (error) {
        thrown = error;
      }
      expect(thrown).toBeInstanceOf(Http2ProtocolError);
      expect((thrown as Http2ProtocolError).code).toBe(Http2ErrorCode.PROTOCOL_ERROR);
      expect((thrown as Http2ProtocolError).streamId).toBeUndefined();
    });
  });

  it("uses connection or stream scope for zero WINDOW_UPDATE increments", () => {
    for (const streamId of [0, 3]) {
      let thrown: unknown;
      try {
        decodeWindowUpdate({
          type: Http2FrameType.WINDOW_UPDATE,
          flags: 0,
          streamId,
          payload: new Uint8Array(4),
        });
      } catch (error) {
        thrown = error;
      }
      expect(thrown).toBeInstanceOf(Http2ProtocolError);
      expect((thrown as Http2ProtocolError).code).toBe(Http2ErrorCode.PROTOCOL_ERROR);
      expect((thrown as Http2ProtocolError).streamId).toBe(streamId === 0 ? undefined : streamId);
    }
  });

  it("round-trips GOAWAY last stream, error code, and debug bytes", () => {
    const debugData = new Uint8Array([0x68, 0x32]);
    expect(decodeGoaway(encodeGoaway(17, Http2ErrorCode.NO_ERROR, debugData))).toEqual({
      lastStreamId: 17,
      errorCode: Http2ErrorCode.NO_ERROR,
      debugData,
    });
  });

  it("round-trips PRIORITY dependency, exclusivity, and weight", () => {
    expect(decodePriority(encodePriority(3, 1, 256, true))).toEqual({
      streamDependency: 1,
      exclusive: true,
      weight: 256,
    });
  });

  it("rejects self-dependent PRIORITY frames", () => {
    expect(() => encodePriority(4, 4, 16)).toThrow(Http2ProtocolError);
  });

  it("round-trips unsigned 32-bit boundary values across control codecs", () => {
    for (const value of [0, 1, 0x7fff_ffff, 0x8000_0000, 0xffff_ffff]) {
      const settings = encodeSettings([{ id: 0xf0, value }]);
      expect(decodeSettings(settings).settings[0]!.value).toBe(value);
      expect(decodeGoaway(encodeGoaway(0, value)).errorCode).toBe(value);
      expect(Array.from(encodeRstStream(1, value).payload)).toEqual([
        (value >>> 24) & 0xff,
        (value >>> 16) & 0xff,
        (value >>> 8) & 0xff,
        value & 0xff,
      ]);
      expect(decodeRstStream(encodeRstStream(1, value)).errorCode).toBe(value);
    }
    for (const increment of [1, 0x7fff_ffff]) {
      expect(decodeWindowUpdate(encodeWindowUpdate(1, increment)).increment).toBe(increment);
    }
    expect(() => encodeWindowUpdate(1, 0)).toThrow(RangeError);
    expect(() => encodeWindowUpdate(1, 0x8000_0000)).toThrow(RangeError);
  });

  it("decodes uint32 payloads at a non-zero byteOffset", () => {
    const backing = new Uint8Array([0xff, 0x80, 0x00, 0x00, 0x01, 0xff]);
    const slice = backing.subarray(1, 5);
    expect(
      decodeRstStream({
        type: Http2FrameType.RST_STREAM,
        flags: 0,
        streamId: 1,
        payload: slice,
      }).errorCode,
    ).toBe(0x8000_0001);
  });
});
