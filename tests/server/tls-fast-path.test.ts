import { describe, expect, it } from "vitest";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import { encodeSettings, encodeWindowUpdate, Http2SettingId } from "../../src/frame/control.js";
import { Http2FrameType } from "../../src/frame/types.js";
import { HpackDecoder } from "../../src/hpack/decoder.js";
import {
  TlsLikeFakeSocket,
  openConnection,
  pushData,
  readState,
} from "./helpers/tls-fake-socket.js";

type Connection = ReturnType<typeof openConnection>;

function decodeWritten(socket: TlsLikeFakeSocket) {
  const decoder = new FrameDecoder();
  return socket.written.flatMap((chunk) => decoder.push(chunk));
}

function dataBytes(socket: TlsLikeFakeSocket, streamId: number): Uint8Array {
  const parts = decodeWritten(socket).filter(
    (frame) => frame.type === Http2FrameType.DATA && frame.streamId === streamId,
  );
  const total = parts.reduce((sum, frame) => sum + frame.payload.byteLength, 0);
  const out = new Uint8Array(total);
  let cursor = 0;
  for (const frame of parts) {
    out.set(frame.payload, cursor);
    cursor += frame.payload.byteLength;
  }
  return out;
}

function setSendConnectionWindow(connection: Connection, value: number): void {
  (
    connection as unknown as { protocolState: { sendConnectionWindow: number } }
  ).protocolState.sendConnectionWindow = value;
}

describe("Option A — TLS fast-path bypass into WriteSlot", () => {
  it("copies caller Buffer directly into WriteSlot and survives caller mutation", () => {
    const socket = new TlsLikeFakeSocket();
    const connection = openConnection(socket);
    const body = Buffer.alloc(64 * 1024, 0x78);
    connection.sendResponse(1, 200, body);
    body.fill(0);

    const state = readState(connection);
    expect(state.readyResponses).toEqual([]);
    // Initial connection window is 65 535 B; the 1 B remainder must be engine-owned.
    expect(state.queuedResponseBytes).toBe(1);
    expect(state.responses.get(1)?.body[0]).toBe(0x78);
    expect(state.inFlightBytes).toBeGreaterThan(0);

    pushData(
      connection,
      Buffer.concat([encodeFrame(encodeWindowUpdate(0, 1)), encodeFrame(encodeWindowUpdate(1, 1))]),
    );
    expect(state.queuedResponseBytes).toBe(0);
    expect(state.responses.size).toBe(0);
    const wire = dataBytes(socket, 1);
    expect(wire.byteLength).toBe(body.byteLength);
    expect(wire.every((b) => b === 0x78)).toBe(true);
    socket.invokeAllCallbacks();
    expect(state.inFlightBytes).toBe(0);
  });

  it("write() === false → drain preserves data and HPACK order with caller Buffer mutation", () => {
    const socket = new TlsLikeFakeSocket();
    const connection = openConnection(socket);
    socket.blocked = true;
    const body = Buffer.alloc(64 * 1024, 0x5a);
    connection.sendResponse(1, 200, body);
    body.fill(0);

    const state = readState(connection);
    expect(state.writeBlocked).toBe(true);
    expect(state.readyResponses).toEqual([]);

    socket.drain();
    pushData(
      connection,
      Buffer.concat([encodeFrame(encodeWindowUpdate(0, 1)), encodeFrame(encodeWindowUpdate(1, 1))]),
    );
    expect(state.writeBlocked).toBe(false);
    socket.invokeAllCallbacks();
    expect(state.inFlightBytes).toBe(0);

    const wire = dataBytes(socket, 1);
    expect(wire.byteLength).toBe(body.byteLength);
    expect(wire.every((b) => b === 0x5a)).toBe(true);
    const decoder = new HpackDecoder({ maxTableSize: 4096, maxHeaderListSize: 64 * 1024 });
    const frames = decodeWritten(socket);
    expect(frames.filter((f) => f.type === Http2FrameType.HEADERS).length).toBe(1);
    const headers = decoder.decode(frames.find((f) => f.type === Http2FrameType.HEADERS)!.payload);
    expect(headers.find((f) => f.name === ":status")?.value).toBe("200");
  });

  it("copies full body on fast path with custom headers and non-200 status (single HPACK encoding)", () => {
    const socket = new TlsLikeFakeSocket();
    const connection = openConnection(socket);
    const state = readState(connection);
    const body = Buffer.alloc(16 * 1024, 0x33);
    connection.sendResponse(1, 201, body, { headers: [{ name: "x-opt-a", value: "v" }] });
    body.fill(0);

    const frames = decodeWritten(socket);
    const headersFrame = frames.find((f) => f.type === Http2FrameType.HEADERS)!;
    const decoder = new HpackDecoder({ maxTableSize: 4096, maxHeaderListSize: 64 * 1024 });
    const fields = decoder.decode(headersFrame.payload);
    expect(fields.find((f) => f.name === ":status")?.value).toBe("201");
    expect(fields.find((f) => f.name === "x-opt-a")?.value).toBe("v");
    expect(state.encoder.dynamicTable.length).toBe(2);
    expect(dataBytes(socket, 1).every((b) => b === 0x33)).toBe(true);
  });

  it("handles partial send remainder as engine-owned bytes", () => {
    const socket = new TlsLikeFakeSocket();
    const connection = openConnection(socket);
    const state = readState(connection);
    setSendConnectionWindow(connection, 65_535);
    const body = Buffer.alloc(65_536, 0x44);
    connection.sendResponse(1, 200, body);
    body.fill(0);

    expect(state.queuedResponseBytes).toBe(1);
    expect(state.responses.get(1)?.body[0]).toBe(0x44);
    expect(dataBytes(socket, 1).byteLength).toBe(65_535);

    pushData(
      connection,
      Buffer.concat([encodeFrame(encodeWindowUpdate(0, 1)), encodeFrame(encodeWindowUpdate(1, 1))]),
    );
    expect(state.queuedResponseBytes).toBe(0);
    expect(dataBytes(socket, 1).byteLength).toBe(65_536);
    expect(dataBytes(socket, 1).every((b) => b === 0x44)).toBe(true);
    socket.invokeAllCallbacks();
    expect(state.inFlightBytes).toBe(0);
  });

  it("denies bypass and preserves HPACK order under every precondition violation", () => {
    const cases: {
      name: string;
      setup: (socket: TlsLikeFakeSocket, connection: Connection) => void;
      expectBypassDenied: boolean;
      cleanup?: (connection: Connection) => void;
    }[] = [
      {
        name: "non-empty readyResponses",
        expectBypassDenied: true,
        setup: (_socket, connection) => {
          const state = readState(connection);
          state.inFlightBytes = 256 * 1024;
          const first = Buffer.alloc(64, 0x11);
          connection.sendResponse(1, 200, first);
          first.fill(0);
          expect(state.readyResponses.length).toBe(1);
          state.inFlightBytes = 0;
        },
      },
      {
        name: "pending control frame",
        expectBypassDenied: true,
        setup: (_socket, connection) => {
          const state = connection as unknown as { pendingControlFrames: unknown[] };
          state.pendingControlFrames.push(encodeFrame(encodeSettings([])));
        },
        cleanup: (connection) => {
          (
            connection as unknown as { pendingControlFrames: unknown[] }
          ).pendingControlFrames.length = 0;
        },
      },
      {
        name: "writeBlocked latch",
        expectBypassDenied: true,
        setup: (socket, connection) => {
          socket.blocked = true;
          const first = Buffer.alloc(64, 0x22);
          connection.sendResponse(1, 200, first);
          first.fill(0);
          expect(readState(connection).writeBlocked).toBe(true);
        },
      },
      {
        name: "flushingResponses guard (defensive fallback)",
        expectBypassDenied: false,
        setup: (_socket, connection) => {
          readState(connection).flushingResponses = true;
        },
        cleanup: (connection) => {
          readState(connection).flushingResponses = false;
        },
      },
      {
        name: "zero send window",
        expectBypassDenied: true,
        setup: (_socket, connection) => {
          setSendConnectionWindow(connection, 0);
        },
        cleanup: (connection) => {
          setSendConnectionWindow(connection, 65_535);
        },
      },
      {
        name: "all WriteSlots busy",
        expectBypassDenied: true,
        setup: (_socket, connection) => {
          const slots = (connection as unknown as { writeSlots: { busy: boolean }[] }).writeSlots;
          while (slots.length < 16) slots.push({ busy: true });
          for (const slot of slots) slot.busy = true;
        },
        cleanup: (connection) => {
          for (const slot of (connection as unknown as { writeSlots: { busy: boolean }[] })
            .writeSlots) {
            slot.busy = false;
          }
        },
      },
    ];

    for (const testCase of cases) {
      const socket = new TlsLikeFakeSocket();
      const connection = openConnection(socket, [], [1, 3]);
      const state = readState(connection);
      const internals = connection as unknown as {
        canBypassTlsQueue(streamId: number, body: Uint8Array): boolean;
        pump(): void;
      };
      testCase.setup(socket, connection);

      const body = Buffer.alloc(testCase.name === "all WriteSlots busy" ? 8192 : 1024, 0x77);
      expect(internals.canBypassTlsQueue(body), testCase.name).toBe(
        testCase.expectBypassDenied ? false : true,
      );
      connection.sendResponse(3, 200, body, {
        headers: [{ name: "x-case", value: testCase.name }],
      });
      body.fill(0);

      testCase.cleanup?.(connection);
      state.writeBlocked = false;
      socket.drain();
      internals.pump();

      const frames = decodeWritten(socket);
      const headers = frames.filter((f) => f.type === Http2FrameType.HEADERS && f.streamId === 3);
      expect(headers.length, testCase.name).toBe(1);
      const decoder = new HpackDecoder({ maxTableSize: 4096, maxHeaderListSize: 64 * 1024 });
      const fields = decoder.decode(headers[0]!.payload);
      expect(fields.find((f) => f.name === "x-case")?.value, testCase.name).toBe(testCase.name);
      expect(
        dataBytes(socket, 3).every((b) => b === 0x77),
        testCase.name,
      ).toBe(true);
    }
  });
});
