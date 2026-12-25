import { describe, expect, it } from "vitest";
import { Http2FrameType } from "../../src/frame/types.js";
import { FrameDecoder } from "../../src/frame/codec.js";
import { TlsLikeFakeSocket, openConnection, readState } from "./helpers/tls-fake-socket.js";

describe("TLS HPACK fallback — encoded HEADERS reuse", () => {
  it("reuses pre-encoded HEADERS in pump() without re-encoding HPACK", () => {
    const socket = new TlsLikeFakeSocket();
    const connection = openConnection(socket);
    const state = readState(connection);
    const internals = connection as unknown as {
      responsePayload(
        status: number,
        headers?: readonly { name: string; value: string }[],
      ): Uint8Array;
      pump(): void;
    };

    // Encode once, as the Option A fast path will do before attempting coalesced send.
    const payload = internals.responsePayload(201, [{ name: "x-hpack-check", value: "once" }]);
    const tableLengthAfterEncoding = state.encoder.dynamicTable.length;
    expect(tableLengthAfterEncoding).toBeGreaterThan(0);

    const body = new Uint8Array(1024).fill(0x5a);
    state.readyResponses.push({
      streamId: 1,
      status: 201,
      options: { headers: [{ name: "x-hpack-check", value: "once" }] },
      body,
      headers: {
        type: Http2FrameType.HEADERS,
        streamId: 1,
        flags: 4,
        payload,
      },
    });
    state.readyResponseBytes += body.byteLength;

    internals.pump();

    expect(state.encoder.dynamicTable.length).toBe(tableLengthAfterEncoding);
    expect(state.readyResponses).toEqual([]);
    expect(state.readyResponseBytes).toBe(0);

    const decoder = new FrameDecoder();
    const frames = socket.written.flatMap((chunk) => decoder.push(chunk));
    const headers = frames.find((frame) => frame.type === Http2FrameType.HEADERS);
    expect(headers?.payload).toEqual(payload);
    const data = frames.filter((frame) => frame.type === Http2FrameType.DATA);
    expect(data.reduce((sum, frame) => sum + frame.payload.byteLength, 0)).toBe(body.byteLength);
  });
});
