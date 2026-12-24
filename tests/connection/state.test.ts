import { describe, expect, it } from "vitest";
import { Http2ConnectionState } from "../../src/connection/state.js";
import { Http2ErrorCode, Http2ProtocolError } from "../../src/errors.js";
import {
  encodeSettings,
  encodeWindowUpdate,
  Http2SettingId,
} from "../../src/frame/control.js";
import { Http2FrameType } from "../../src/frame/types.js";
import type { Http2Frame } from "../../src/frame/types.js";

const SETTINGS = encodeSettings();

function frame(
  type: Http2FrameType,
  streamId: number,
  flags = 0,
  payload: Uint8Array = new Uint8Array(),
): Http2Frame {
  return { type, streamId, flags, payload };
}

function ready(options: ConstructorParameters<typeof Http2ConnectionState>[0] = {}) {
  const state = new Http2ConnectionState({
    localSettingsOutstanding: true,
    ...options,
  });
  state.receive(SETTINGS);
  return state;
}

function openStream(state: Http2ConnectionState, streamId = 1, flags = 0): void {
  state.receive(frame(Http2FrameType.HEADERS, streamId, 0x4 | flags));
}

function expectProtocolError(
  callback: () => void,
  code: Http2ErrorCode,
  streamId?: number,
): void {
  try {
    callback();
    throw new Error("Expected Http2ProtocolError");
  } catch (error) {
    expect(error).toBeInstanceOf(Http2ProtocolError);
    expect((error as Http2ProtocolError).code).toBe(code);
    expect((error as Http2ProtocolError).streamId).toBe(streamId);
  }
}

describe("Http2ConnectionState", () => {
  it("returns the validated field fragment for HEADERS and undefined for other frames", () => {
    const state = ready();
    const fragment = state.receive(
      frame(Http2FrameType.HEADERS, 1, 0x4, Uint8Array.of(0x88)),
    );
    expect(fragment).toEqual(Uint8Array.of(0x88));
    expect(state.receive(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8)))).toBeUndefined();
  });

  it("returns a fragment excluding padding and priority for HEADERS", () => {
    const state = ready();
    // PADDED (0x8) with pad length 2, PRIORITY (0x20) with a 5-byte dependency.
    const payload = Uint8Array.of(2, 0, 0, 0, 0, 15, 0x88, 0, 0);
    expect(state.receive(frame(Http2FrameType.HEADERS, 1, 0x4 | 0x8 | 0x20, payload))).toEqual(
      Uint8Array.of(0x88),
    );
  });

  it("requires a non-ACK SETTINGS frame as the first frame", () => {
    const state = new Http2ConnectionState();
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8))),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("tracks connection lifecycle independently from peer GOAWAY", () => {
    const state = ready();
    expect(state.lifecycle).toBe("open");
    state.beginDrain();
    expect(state.lifecycle).toBe("draining");
    state.markClosed();
    expect(state.lifecycle).toBe("closed");
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8))),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("requires one outbound SETTINGS ACK for each non-ACK peer SETTINGS", () => {
    const state = ready();
    expect(state.pendingSettingsAcknowledgements).toBe(1);
    state.sent(encodeSettings([], true));
    expect(state.pendingSettingsAcknowledgements).toBe(0);
    expectProtocolError(
      () => state.sent(encodeSettings([], true)),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("treats absent streams as idle even when their IDs are below the latest peer ID", () => {
    const state = ready();
    openStream(state, 5);
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.DATA, 4, 0, Uint8Array.of(1))),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.RST_STREAM, 4, 0, new Uint8Array(4))),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
    expectProtocolError(
      () => state.receive(encodeWindowUpdate(4, 1)),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("opens only monotonically increasing odd client stream identifiers", () => {
    const state = ready();
    openStream(state, 1);
    openStream(state, 5);
    expect(state.lastAcceptedPeerStreamId).toBe(5);
    expectProtocolError(
      () => openStream(state, 3),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
    expectProtocolError(
      () => openStream(state, 6),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("tracks the remote half-close on END_STREAM", () => {
    const state = ready();
    openStream(state, 1, 0x1);
    expect(state.getStream(1)?.state).toBe("half-closed-remote");
    expect(state.activeStreamCount).toBe(1);
  });

  it("maintains O(1) active-stream accounting across resets and two-sided closes", () => {
    const state = ready();
    openStream(state, 1);
    openStream(state, 3, 0x1);
    expect(state.activeStreamCount).toBe(2);

    state.receive(frame(Http2FrameType.RST_STREAM, 1, 0, new Uint8Array(4)));
    expect(state.activeStreamCount).toBe(1);

    state.sent(frame(Http2FrameType.HEADERS, 3, 0x5, Uint8Array.of(0x88)));
    expect(state.getStream(3)?.state).toBe("closed");
    expect(state.activeStreamCount).toBe(0);
  });

  it("rejects DATA on an idle stream as a connection error", () => {
    const state = ready();
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(1))),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("rejects DATA after END_STREAM as a stream error", () => {
    const state = ready();
    openStream(state, 1, 0x1);
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(1))),
      Http2ErrorCode.STREAM_CLOSED,
      1,
    );
  });

  it("closes a stream on RST_STREAM and treats later DATA as STREAM_CLOSED", () => {
    const state = ready();
    openStream(state);
    state.receive(frame(Http2FrameType.RST_STREAM, 1, 0, Uint8Array.of(0, 0, 0, 8)));
    expect(state.getStream(1)?.state).toBe("closed");
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(1))),
      Http2ErrorCode.STREAM_CLOSED,
      1,
    );
  });

  it("treats HEADERS on an END_STREAM-closed stream as a connection error", () => {
    const state = ready();
    // Receiving END_STREAM closes the remote side; sending it closes the local
    // side, producing a normally closed stream.
    openStream(state, 1, 0x1);
    state.sent(frame(Http2FrameType.HEADERS, 1, 0x5));
    expect(state.getStream(1)?.state).toBe("closed");
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.HEADERS, 1, 0x5)),
      Http2ErrorCode.STREAM_CLOSED,
    );
  });

  it("treats HEADERS on an RST_STREAM-closed stream as a stream error", () => {
    const state = ready();
    openStream(state);
    state.receive(frame(Http2FrameType.RST_STREAM, 1, 0, Uint8Array.of(0, 0, 0, 8)));
    expect(state.getStream(1)?.state).toBe("closed");
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.HEADERS, 1, 0x5)),
      Http2ErrorCode.STREAM_CLOSED,
      1,
    );
  });

  it("evicts the oldest closed-stream record when the bound is exceeded", () => {
    const state = ready({ maxClosedStreams: 1 });
    openStream(state, 1, 0x1);
    state.sent(frame(Http2FrameType.HEADERS, 1, 0x5));
    openStream(state, 3, 0x1);
    state.sent(frame(Http2FrameType.HEADERS, 3, 0x5));
    expect(state.getStream(1)).toBeUndefined();
    expect(state.getStream(3)?.state).toBe("closed");
  });

  it("preserves FIFO eviction across repeated queue compactions", () => {
    const state = ready({ maxClosedStreams: 2 });
    for (let streamId = 1; streamId <= 601; streamId += 2) {
      openStream(state, streamId, 0x1);
      state.sent(frame(Http2FrameType.HEADERS, streamId, 0x5));
    }

    expect(state.getStream(1)).toBeUndefined();
    expect(state.getStream(597)).toBeUndefined();
    expect(state.getStream(599)?.state).toBe("closed");
    expect(state.getStream(601)?.state).toBe("closed");
  });

  it("never evicts active streams when the closed-stream bound is zero", () => {
    const state = ready({ maxClosedStreams: 0 });
    openStream(state);
    openStream(state, 3, 0x1);
    state.sent(frame(Http2FrameType.HEADERS, 3, 0x5));
    expect(state.getStream(1)?.state).toBe("open");
    expect(state.getStream(3)).toBeUndefined();
  });

  it("rejects a reused stream ID as non-monotonic after eviction", () => {
    const state = ready({ maxClosedStreams: 0 });
    openStream(state, 1, 0x1);
    state.sent(frame(Http2FrameType.HEADERS, 1, 0x5));
    expect(state.getStream(1)).toBeUndefined();
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.HEADERS, 1, 0x5)),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("validates maxClosedStreams", () => {
    expect(() => new Http2ConnectionState({ maxClosedStreams: -1 })).toThrow(RangeError);
    expect(() => new Http2ConnectionState({ maxClosedStreams: 1.5 })).toThrow(RangeError);
    expect(() => new Http2ConnectionState({ maxClosedStreams: 0 })).not.toThrow();
  });

  it("rejects RST_STREAM on an idle stream as a connection error", () => {
    const state = ready();
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.RST_STREAM, 3, 0, new Uint8Array(4))),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("allows PRIORITY on idle and closed streams without creating streams", () => {
    const state = ready();
    state.receive(frame(Http2FrameType.PRIORITY, 7, 0, Uint8Array.of(0, 0, 0, 0, 15)));
    openStream(state, 1);
    state.receive(frame(Http2FrameType.RST_STREAM, 1, 0, new Uint8Array(4)));
    state.receive(frame(Http2FrameType.PRIORITY, 1, 0, Uint8Array.of(0, 0, 0, 0, 15)));
    expect(state.activeStreamCount).toBe(0);
  });

  it("enforces CONTINUATION sequencing on exactly one stream", () => {
    const state = ready();
    state.receive(frame(Http2FrameType.HEADERS, 1, 0));
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8))),
      Http2ErrorCode.PROTOCOL_ERROR,
    );

    const next = ready();
    next.receive(frame(Http2FrameType.HEADERS, 1, 0));
    next.receive(frame(Http2FrameType.CONTINUATION, 1, 0x4));
    next.receive(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8)));
  });

  it("rejects a CONTINUATION without an open header block", () => {
    const state = ready();
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.CONTINUATION, 1, 0x4)),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("requires trailing HEADERS to end the stream", () => {
    const state = ready();
    openStream(state);
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.HEADERS, 1, 0x4)),
      Http2ErrorCode.PROTOCOL_ERROR,
      1,
    );
  });

  it("refuses streams above the configured concurrency limit", () => {
    const state = ready({
      localSettings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 1 }],
      maxConcurrentStreams: 1,
    });
    openStream(state, 1);
    expectProtocolError(
      () => openStream(state, 3),
      Http2ErrorCode.REFUSED_STREAM,
      3,
    );
    expect(state.lastAcceptedPeerStreamId).toBe(1);
    expect(state.lastSeenPeerStreamId).toBe(3);
    expectProtocolError(
      () => openStream(state, 3),
      Http2ErrorCode.STREAM_CLOSED,
      3,
    );
  });

  it.each(["concurrency", "draining"] as const)(
    "consumes the complete header block of a stream refused during %s",
    (reason) => {
      const state = ready({ maxConcurrentStreams: 1 });
      openStream(state, 1);
      if (reason === "draining") state.beginDrain();
      expectProtocolError(
        () => state.receive(frame(Http2FrameType.HEADERS, 3, 0x1)),
        Http2ErrorCode.REFUSED_STREAM,
        3,
      );
      state.closeStream(3);
      expect(() => state.receive(frame(Http2FrameType.CONTINUATION, 3))).not.toThrow();
      expect(() => state.receive(frame(Http2FrameType.CONTINUATION, 3, 0x4))).not.toThrow();
      expect(() => state.receive(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8)))).not.toThrow();
      expect(state.getStream(3)?.state).toBe("closed");
      expect(state.activeStreamCount).toBe(1);
      expect(state.lastAcceptedPeerStreamId).toBe(1);
      expect(state.lastSeenPeerStreamId).toBe(3);
    },
  );

  it.each([Http2FrameType.PING, Http2FrameType.CONTINUATION, 0xff])(
    "rejects frame type %i interrupting a refused stream's header block",
    (type) => {
      const state = ready({ maxConcurrentStreams: 0 });
      expectProtocolError(
        () => state.receive(frame(Http2FrameType.HEADERS, 1)),
        Http2ErrorCode.REFUSED_STREAM,
        1,
      );
      expectProtocolError(
        () => state.receive(frame(type, type === Http2FrameType.CONTINUATION ? 3 : 0, 0, new Uint8Array(8))),
        Http2ErrorCode.PROTOCOL_ERROR,
      );
    },
  );

  it("does not expect CONTINUATION after refusing a complete header block", () => {
    const state = ready({ maxConcurrentStreams: 0 });
    expectProtocolError(
      () => openStream(state, 1),
      Http2ErrorCode.REFUSED_STREAM,
      1,
    );
    expect(() => state.receive(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8)))).not.toThrow();
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.CONTINUATION, 1, 0x4)),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it.each([
    ["missing pad length", 0x8, new Uint8Array(), Http2ErrorCode.FRAME_SIZE_ERROR],
    ["short priority", 0x20, new Uint8Array(4), Http2ErrorCode.FRAME_SIZE_ERROR],
    ["excess padding", 0x8, Uint8Array.of(1), Http2ErrorCode.PROTOCOL_ERROR],
  ] as const)("validates refused HEADERS framing: %s", (_name, flags, payload, code) => {
    const state = ready({ maxConcurrentStreams: 0 });
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.HEADERS, 1, flags, payload)),
      code,
    );
    expect(state.getStream(1)).toBeUndefined();
    expect(state.lastSeenPeerStreamId).toBe(0);
  });

  it("applies the last duplicate INITIAL_WINDOW_SIZE setting to active streams", () => {
    const state = ready();
    openStream(state);
    state.receive(
      encodeSettings([
        { id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 12_000 },
        { id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 8_000 },
      ]),
    );
    expect(state.getStream(1)?.sendWindow).toBe(8_000);
  });

  it("applies dynamic local and peer frame/concurrency SETTINGS", () => {
    const state = ready({
      localSettings: [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 1 }],
      maxConcurrentStreams: 1,
    });
    state.sent(encodeSettings([
      { id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 2 },
      { id: Http2SettingId.MAX_FRAME_SIZE, value: 32_768 },
    ]));
    state.receive(encodeSettings([
      { id: Http2SettingId.MAX_FRAME_SIZE, value: 65_536 },
    ]));

    expect(state.maxInboundFrameSize).toBe(32_768);
    expect(state.maxOutboundFrameSize).toBe(65_536);
    openStream(state, 1);
    openStream(state, 3);
    expect(state.activeStreamCount).toBe(2);
  });

  it("does not partially apply local SETTINGS when a receive window would overflow", () => {
    const state = ready();
    openStream(state);
    state.sent(encodeWindowUpdate(1, 0x7fff_ffff - 65_535));
    expect(state.getStream(1)?.receiveWindow).toBe(0x7fff_ffff);

    expectProtocolError(
      () => state.sent(encodeSettings([
        { id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 65_536 },
      ])),
      Http2ErrorCode.FLOW_CONTROL_ERROR,
    );
    expect(state.getStream(1)?.receiveWindow).toBe(0x7fff_ffff);

    // A failed SETTINGS send must not create an outstanding SETTINGS ACK.
    state.receive(encodeSettings([], true));
    expectProtocolError(
      () => state.receive(encodeSettings([], true)),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("does not partially apply peer SETTINGS when a send window would overflow", () => {
    const state = ready();
    openStream(state);
    state.receive(encodeWindowUpdate(1, 0x7fff_ffff - 65_535));
    expect(state.getStream(1)?.sendWindow).toBe(0x7fff_ffff);

    expectProtocolError(
      () => state.receive(encodeSettings([
        { id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 65_536 },
      ])),
      Http2ErrorCode.FLOW_CONTROL_ERROR,
    );
    expect(state.getStream(1)?.sendWindow).toBe(0x7fff_ffff);
    expect(state.pendingSettingsAcknowledgements).toBe(1);
  });

  it("validates outbound HEADERS, DATA and flow-control state", () => {
    const state = ready();
    openStream(state, 1, 0x1);
    expectProtocolError(
      () => state.sent(frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(1))),
      Http2ErrorCode.PROTOCOL_ERROR,
      1,
    );

    state.sent(frame(Http2FrameType.HEADERS, 1, 0x4, Uint8Array.of(0x88)));
    state.sent(frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(1, 2, 3)));
    expect(state.connectionSendWindow).toBe(65_532);
    expect(state.getStream(1)?.sendWindow).toBe(65_532);
    state.sent(frame(Http2FrameType.DATA, 1, 0x1, Uint8Array.of(4)));
    expect(state.getStream(1)?.state).toBe("closed");
  });

  it("enforces outbound CONTINUATION sequencing", () => {
    const state = ready();
    openStream(state);
    state.sent(frame(Http2FrameType.HEADERS, 1, 0));
    expectProtocolError(
      () => state.sent(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8))),
      Http2ErrorCode.PROTOCOL_ERROR,
    );

    const next = ready();
    openStream(next);
    next.sent(frame(Http2FrameType.HEADERS, 1, 0));
    next.sent(frame(Http2FrameType.CONTINUATION, 1, 0x4));
    next.sent(frame(Http2FrameType.PING, 0, 0, new Uint8Array(8)));
  });

  it("allows SETTINGS reductions to make an existing send window negative", () => {
    const state = ready();
    openStream(state);
    state.sent(frame(Http2FrameType.HEADERS, 1, 0x4, Uint8Array.of(0x88)));
    state.sent(frame(Http2FrameType.DATA, 1, 0, new Uint8Array(16_384)));
    state.sent(frame(Http2FrameType.DATA, 1, 0, new Uint8Array(16_384)));
    state.sent(frame(Http2FrameType.DATA, 1, 0, new Uint8Array(16_384)));
    state.sent(frame(Http2FrameType.DATA, 1, 0, new Uint8Array(16_383)));
    state.receive(encodeSettings([
      { id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 1 },
    ]));
    expect(state.getStream(1)?.sendWindow).toBe(-65_534);
  });

  it("tracks outbound WINDOW_UPDATE credit and rejects updates on idle streams", () => {
    const state = ready();
    openStream(state);

    state.sent(encodeWindowUpdate(0, 1_024));
    state.sent(encodeWindowUpdate(1, 2_048));

    expect(state.connectionReceiveWindow).toBe(65_535 + 1_024);
    expect(state.getStream(1)?.receiveWindow).toBe(65_535 + 2_048);
    expectProtocolError(
      () => state.sent(encodeWindowUpdate(3, 1)),
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  });

  it("detects connection send-window overflow", () => {
    const state = ready();
    expectProtocolError(
      () => state.receive(
        frame(
          Http2FrameType.WINDOW_UPDATE,
          0,
          0,
          Uint8Array.of(0x7f, 0xff, 0xff, 0xff),
        ),
      ),
      Http2ErrorCode.FLOW_CONTROL_ERROR,
    );
  });

  it("detects stream send-window overflow", () => {
    const state = ready();
    openStream(state);
    expectProtocolError(
      () => state.receive(
        frame(
          Http2FrameType.WINDOW_UPDATE,
          1,
          0,
          Uint8Array.of(0x7f, 0xff, 0xff, 0xff),
        ),
      ),
      Http2ErrorCode.FLOW_CONTROL_ERROR,
      1,
    );
  });

  it("counts DATA padding against flow control but not delivered data bytes", () => {
    const state = ready({
      localSettings: [{ id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 5 }],
    });
    openStream(state);
    state.receive(frame(Http2FrameType.DATA, 1, 0x8, Uint8Array.of(2, 65, 66, 0, 0)));
    expect(state.getStream(1)?.receiveWindow).toBe(0);
    expect(state.getStream(1)?.receivedDataBytes).toBe(2);
  });

  it("raises stream FLOW_CONTROL_ERROR when the inbound stream window is exceeded", () => {
    const state = ready({
      localSettings: [{ id: Http2SettingId.INITIAL_WINDOW_SIZE, value: 2 }],
    });
    openStream(state);
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.DATA, 1, 0, Uint8Array.of(1, 2, 3))),
      Http2ErrorCode.FLOW_CONTROL_ERROR,
      1,
    );
  });

  it("raises connection FLOW_CONTROL_ERROR when the connection window is exceeded", () => {
    const state = ready();
    openStream(state);
    const payload = new Uint8Array(16_384);
    for (let index = 0; index < 3; index += 1) {
      state.receive(frame(Http2FrameType.DATA, 1, 0, payload));
    }
    expectProtocolError(
      () => state.receive(frame(Http2FrameType.DATA, 1, 0, payload)),
      Http2ErrorCode.FLOW_CONTROL_ERROR,
    );
  });

  it("records peer GOAWAY without confusing it with local draining", () => {
    const state = ready();
    const goawayPayload = Uint8Array.of(0, 0, 0, 0, 0, 0, 0, 0);
    state.receive(frame(Http2FrameType.GOAWAY, 0, 0, goawayPayload));
    expect(state.isDraining).toBe(false);
    expect(state.peerLastStreamIdOnGoaway).toBe(0);
    openStream(state, 1);
    expect(state.activeStreamCount).toBe(1);
  });

  it("refuses new streams after local draining begins", () => {
    const state = ready();
    state.beginDrain();
    expectProtocolError(
      () => openStream(state, 1),
      Http2ErrorCode.REFUSED_STREAM,
      1,
    );
    expect(state.lastAcceptedPeerStreamId).toBe(0);
    expect(state.lastSeenPeerStreamId).toBe(1);
  });
});
