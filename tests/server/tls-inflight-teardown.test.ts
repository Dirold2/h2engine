import { describe, expect, it } from "vitest";
import { TlsLikeFakeSocket, openConnection, readState } from "./helpers/tls-fake-socket.js";

describe("WP7 teardown accounting — inFlightBytes exact-once release", () => {
  it("does not double-release inFlightBytes when destroy() precedes late write callbacks", () => {
    const socket = new TlsLikeFakeSocket();
    const connection = openConnection(socket);
    connection.sendResponse(1, 200, new Uint8Array(64 * 1024).fill(0x78));

    const state = readState(connection);
    expect(state.inFlightBytes).toBeGreaterThan(0);
    expect(socket.callbacks.length).toBeGreaterThan(0);
    const inFlightBeforeDestroy = state.inFlightBytes;

    connection.destroy();
    expect(state.inFlightBytes).toBe(0);

    socket.invokeAllCallbacks();
    expect(state.inFlightBytes).toBe(0);
    expect(state.inFlightBytes).toBeGreaterThanOrEqual(0);
    expect(state.readyResponseBytes).toBe(0);
    expect(state.queuedResponseBytes).toBe(0);
    expect(state.readyResponses).toEqual([]);
    expect(state.responses.size).toBe(0);
    expect(inFlightBeforeDestroy).toBeGreaterThan(0);
  });

  it("releases inFlightBytes once on normal callback and ignores late callbacks after close", () => {
    const socket = new TlsLikeFakeSocket();
    const connection = openConnection(socket);
    connection.sendResponse(1, 200, new Uint8Array(64 * 1024).fill(0x78));

    const state = readState(connection);
    expect(state.inFlightBytes).toBeGreaterThan(0);

    socket.invokeAllCallbacks(); // normal completion before teardown
    expect(state.inFlightBytes).toBe(0);

    socket.emit("close");
    expect(state.inFlightBytes).toBe(0);

    // Late duplicate callbacks from the destroyed handle.
    socket.invokeAllCallbacks();
    expect(state.inFlightBytes).toBe(0);
  });

  it("does not double-release inFlightBytes when close precedes late write callbacks", () => {
    const socket = new TlsLikeFakeSocket();
    const connection = openConnection(socket);
    connection.sendResponse(1, 200, new Uint8Array(64 * 1024).fill(0x78));

    const state = readState(connection);
    expect(state.inFlightBytes).toBeGreaterThan(0);

    socket.emit("close");
    expect(state.inFlightBytes).toBe(0);

    socket.invokeAllCallbacks();
    expect(state.inFlightBytes).toBe(0);
    expect(state.inFlightBytes).toBeGreaterThanOrEqual(0);
  });
});
