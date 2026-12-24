import { MAX_STREAM_ID, MAX_WINDOW_SIZE } from "../constants.js";
import { Http2ErrorCode, Http2ProtocolError } from "../errors.js";
import { Http2FrameType } from "./types.js";
import type { Http2Frame } from "./types.js";

const ACK_FLAG = 0x1;
const UINT32_MAX = 0xffff_ffff;

export enum Http2SettingId {
  HEADER_TABLE_SIZE = 0x1,
  ENABLE_PUSH = 0x2,
  MAX_CONCURRENT_STREAMS = 0x3,
  INITIAL_WINDOW_SIZE = 0x4,
  MAX_FRAME_SIZE = 0x5,
  MAX_HEADER_LIST_SIZE = 0x6,
  ENABLE_CONNECT_PROTOCOL = 0x8,
}

export interface Http2Setting {
  readonly id: number;
  readonly value: number;
}

export interface DecodedSettings {
  readonly ack: boolean;
  readonly settings: readonly Http2Setting[];
}

export interface DecodedPing {
  readonly ack: boolean;
  readonly opaqueData: Uint8Array;
}

export interface DecodedGoaway {
  readonly lastStreamId: number;
  readonly errorCode: number;
  readonly debugData: Uint8Array;
}

export interface DecodedPriority {
  readonly streamDependency: number;
  readonly exclusive: boolean;
  /** HTTP/2 stores weight minus one; this API exposes the RFC range 1–256. */
  readonly weight: number;
}

function assertUint32(value: number, name: string): void {
  if (!Number.isInteger(value) || value < 0 || value > UINT32_MAX) {
    throw new RangeError(`${name} must be an unsigned 32-bit integer`);
  }
}

function assertStreamId(value: number, name: string): void {
  if (!Number.isInteger(value) || value < 0 || value > MAX_STREAM_ID) {
    throw new RangeError(`${name} must be between 0 and ${MAX_STREAM_ID}`);
  }
}

function assertFrame(frame: Http2Frame, type: Http2FrameType, expectedStreamId?: number): void {
  if (frame.type !== type) {
    throw new TypeError(`Expected frame type ${type}, received ${frame.type}`);
  }
  if (expectedStreamId !== undefined && frame.streamId !== expectedStreamId) {
    // A frame-level stream-id constraint (for example SETTINGS/PING/GOAWAY
    // requiring stream 0) is a connection error. Do not attach the received
    // stream ID, otherwise the connection adapter may incorrectly emit
    // RST_STREAM instead of GOAWAY.
    throw new Http2ProtocolError(
      `Frame type ${type} must use stream ${expectedStreamId}`,
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  }
}

function encodeUint32(value: number): Uint8Array {
  return new Uint8Array([
    (value >>> 24) & 0xff,
    (value >>> 16) & 0xff,
    (value >>> 8) & 0xff,
    value & 0xff,
  ]);
}

function decodeUint32(bytes: Uint8Array, offset = 0): number {
  return (
    ((bytes[offset]! << 24) |
      (bytes[offset + 1]! << 16) |
      (bytes[offset + 2]! << 8) |
      bytes[offset + 3]!) >>>
    0
  );
}

function validateSetting(setting: Http2Setting): void {
  if (!Number.isInteger(setting.id) || setting.id < 0 || setting.id > 0xffff) {
    throw new RangeError("setting.id must be an unsigned 16-bit integer");
  }
  assertUint32(setting.value, "setting.value");

  if (
    (setting.id === Http2SettingId.ENABLE_PUSH ||
      setting.id === Http2SettingId.ENABLE_CONNECT_PROTOCOL) &&
    setting.value !== 0 &&
    setting.value !== 1
  ) {
    throw new Http2ProtocolError(
      "Boolean SETTINGS values must be 0 or 1",
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  }
  if (setting.id === Http2SettingId.INITIAL_WINDOW_SIZE && setting.value > MAX_WINDOW_SIZE) {
    throw new Http2ProtocolError(
      "SETTINGS_INITIAL_WINDOW_SIZE exceeds 2^31 - 1",
      Http2ErrorCode.FLOW_CONTROL_ERROR,
    );
  }
  if (
    setting.id === Http2SettingId.MAX_FRAME_SIZE &&
    (setting.value < 16_384 || setting.value > 16_777_215)
  ) {
    throw new Http2ProtocolError(
      "SETTINGS_MAX_FRAME_SIZE must be between 16384 and 16777215",
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  }
}

/** Encodes a SETTINGS frame payload. Unknown setting identifiers are preserved. */
export function encodeSettings(settings: readonly Http2Setting[] = [], ack = false): Http2Frame {
  if (ack && settings.length > 0) {
    throw new Http2ProtocolError(
      "A SETTINGS acknowledgment must not contain settings",
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }

  const payload = new Uint8Array(settings.length * 6);
  const view = new DataView(payload.buffer);
  settings.forEach((setting, index) => {
    validateSetting(setting);
    const offset = index * 6;
    view.setUint16(offset, setting.id, false);
    view.setUint32(offset + 2, setting.value, false);
  });

  return {
    type: Http2FrameType.SETTINGS,
    flags: ack ? ACK_FLAG : 0,
    streamId: 0,
    payload,
  };
}

/** Decodes a SETTINGS frame and validates its framing and known value constraints. */
export function decodeSettings(frame: Http2Frame): DecodedSettings {
  assertFrame(frame, Http2FrameType.SETTINGS, 0);
  const ack = (frame.flags & ACK_FLAG) !== 0;

  if (ack && frame.payload.byteLength !== 0) {
    throw new Http2ProtocolError(
      "A SETTINGS acknowledgment must have an empty payload",
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }
  if (frame.payload.byteLength % 6 !== 0) {
    throw new Http2ProtocolError(
      "SETTINGS payload length must be a multiple of six",
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }

  const settings: Http2Setting[] = [];
  const view = new DataView(
    frame.payload.buffer,
    frame.payload.byteOffset,
    frame.payload.byteLength,
  );
  for (let offset = 0; offset < frame.payload.byteLength; offset += 6) {
    const setting = {
      id: view.getUint16(offset, false),
      value: view.getUint32(offset + 2, false),
    };
    validateSetting(setting);
    settings.push(setting);
  }

  return { ack, settings };
}

/** Encodes a PING or PING-ACK frame. */
export function encodePing(opaqueData: Uint8Array, ack = false): Http2Frame {
  if (opaqueData.byteLength !== 8) {
    throw new Http2ProtocolError(
      "PING payload must contain exactly eight octets",
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }
  return {
    type: Http2FrameType.PING,
    flags: ack ? ACK_FLAG : 0,
    streamId: 0,
    payload: opaqueData.slice(),
  };
}

export function decodePing(frame: Http2Frame): DecodedPing {
  assertFrame(frame, Http2FrameType.PING, 0);
  if (frame.payload.byteLength !== 8) {
    throw new Http2ProtocolError(
      "PING payload must contain exactly eight octets",
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }
  return { ack: (frame.flags & ACK_FLAG) !== 0, opaqueData: frame.payload.slice() };
}

/** Encodes RST_STREAM. A stream-level identifier is mandatory. */
export function encodeRstStream(streamId: number, errorCode: number): Http2Frame {
  assertStreamId(streamId, "streamId");
  if (streamId === 0) throw new RangeError("RST_STREAM requires a non-zero streamId");
  assertUint32(errorCode, "errorCode");
  return {
    type: Http2FrameType.RST_STREAM,
    flags: 0,
    streamId,
    payload: encodeUint32(errorCode),
  };
}

export function decodeRstStream(frame: Http2Frame): { readonly errorCode: number } {
  assertFrame(frame, Http2FrameType.RST_STREAM);
  if (frame.streamId === 0) {
    throw new Http2ProtocolError(
      "RST_STREAM requires a non-zero stream identifier",
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  }
  if (frame.payload.byteLength !== 4) {
    throw new Http2ProtocolError(
      "RST_STREAM payload must contain exactly four octets",
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }
  return { errorCode: decodeUint32(frame.payload) };
}

/** Encodes WINDOW_UPDATE. Increment must be in the inclusive range 1–2^31-1. */
export function encodeWindowUpdate(streamId: number, increment: number): Http2Frame {
  assertStreamId(streamId, "streamId");
  if (!Number.isInteger(increment) || increment < 1 || increment > MAX_WINDOW_SIZE) {
    throw new RangeError(`increment must be between 1 and ${MAX_WINDOW_SIZE}`);
  }
  return {
    type: Http2FrameType.WINDOW_UPDATE,
    flags: 0,
    streamId,
    payload: encodeUint32(increment),
  };
}

export function decodeWindowUpdate(frame: Http2Frame): { readonly increment: number } {
  assertFrame(frame, Http2FrameType.WINDOW_UPDATE);
  if (frame.payload.byteLength !== 4) {
    throw new Http2ProtocolError(
      "WINDOW_UPDATE payload must contain exactly four octets",
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }
  const increment = decodeUint32(frame.payload) & MAX_STREAM_ID;
  if (increment === 0) {
    throw new Http2ProtocolError(
      "WINDOW_UPDATE increment must not be zero",
      Http2ErrorCode.PROTOCOL_ERROR,
      frame.streamId === 0 ? undefined : frame.streamId,
    );
  }
  return { increment };
}

/** Encodes GOAWAY, including optional opaque debug data. */
export function encodeGoaway(
  lastStreamId: number,
  errorCode: number,
  debugData: Uint8Array = new Uint8Array(0),
): Http2Frame {
  assertStreamId(lastStreamId, "lastStreamId");
  assertUint32(errorCode, "errorCode");
  const payload = new Uint8Array(8 + debugData.byteLength);
  const view = new DataView(payload.buffer);
  view.setUint32(0, lastStreamId, false);
  view.setUint32(4, errorCode, false);
  payload.set(debugData, 8);
  return {
    type: Http2FrameType.GOAWAY,
    flags: 0,
    streamId: 0,
    payload,
  };
}

export function decodeGoaway(frame: Http2Frame): DecodedGoaway {
  assertFrame(frame, Http2FrameType.GOAWAY, 0);
  if (frame.payload.byteLength < 8) {
    throw new Http2ProtocolError(
      "GOAWAY payload must contain at least eight octets",
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }
  return {
    lastStreamId: decodeUint32(frame.payload, 0) & MAX_STREAM_ID,
    errorCode: decodeUint32(frame.payload, 4),
    debugData: frame.payload.slice(8),
  };
}

/** Encodes the legacy PRIORITY frame (accepted for wire compatibility). */
export function encodePriority(
  streamId: number,
  streamDependency: number,
  weight: number,
  exclusive = false,
): Http2Frame {
  assertStreamId(streamId, "streamId");
  assertStreamId(streamDependency, "streamDependency");
  if (streamId === 0) throw new RangeError("PRIORITY requires a non-zero streamId");
  if (streamDependency === streamId) {
    throw new Http2ProtocolError(
      "A stream cannot depend on itself",
      Http2ErrorCode.PROTOCOL_ERROR,
      streamId,
    );
  }
  if (!Number.isInteger(weight) || weight < 1 || weight > 256) {
    throw new RangeError("weight must be between 1 and 256");
  }

  const payload = new Uint8Array(5);
  const view = new DataView(payload.buffer);
  view.setUint32(0, streamDependency | (exclusive ? 0x8000_0000 : 0), false);
  view.setUint8(4, weight - 1);
  return { type: Http2FrameType.PRIORITY, flags: 0, streamId, payload };
}

export function decodePriority(frame: Http2Frame): DecodedPriority {
  assertFrame(frame, Http2FrameType.PRIORITY);
  if (frame.streamId === 0) {
    throw new Http2ProtocolError(
      "PRIORITY requires a non-zero stream identifier",
      Http2ErrorCode.PROTOCOL_ERROR,
    );
  }
  if (frame.payload.byteLength !== 5) {
    throw new Http2ProtocolError(
      "PRIORITY payload must contain exactly five octets",
      Http2ErrorCode.FRAME_SIZE_ERROR,
    );
  }

  const dependency = decodeUint32(frame.payload, 0);
  const streamDependency = dependency & MAX_STREAM_ID;
  if (streamDependency === frame.streamId) {
    throw new Http2ProtocolError(
      "A stream cannot depend on itself",
      Http2ErrorCode.PROTOCOL_ERROR,
      frame.streamId,
    );
  }
  return {
    streamDependency,
    exclusive: (dependency & 0x8000_0000) !== 0,
    weight: frame.payload[4]! + 1,
  };
}
