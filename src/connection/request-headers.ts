import { Http2ErrorCode, Http2ProtocolError } from "../errors.js";
import type { HpackHeaderField } from "../hpack/types.js";
import type { DecodedHeaderBlock } from "./header-block.js";

const connectionFields = new Set([
  "connection",
  "proxy-connection",
  "keep-alive",
  "transfer-encoding",
  "upgrade",
]);

/**
 * @ru Проверенные управляющие поля запроса; обычные поля сохраняют порядок и повторы.
 * @en Validated request control data; regular fields retain wire order and duplicates.
 * This is field-section validation, not complete URI, Host/authority, or body validation.
 */
export interface Http2RequestHeaders {
  /** @ru Метод с сохранением регистра. @en Case-sensitive HTTP method. */
  readonly method: string;
  /** @ru Схема URI; отсутствует для CONNECT. @en URI scheme; absent for CONNECT. */
  readonly scheme: string | undefined;
  /** @ru Путь и query; отсутствует для CONNECT. @en Path and query; absent for CONNECT. */
  readonly path: string | undefined;
  /** @ru Значение :authority без подстановки Host. @en :authority without Host fallback. */
  readonly authority: string | undefined;
  /** @ru Обычные поля без объединения Cookie. @en Regular fields without Cookie coalescing. */
  readonly headers: readonly HpackHeaderField[];
}

interface MutableRequestHeaders {
  method: string;
  scheme: string | undefined;
  path: string | undefined;
  authority: string | undefined;
  headers: HpackHeaderField[];
}

/**
 * @ru Проверяет начальный блок запроса после полного HPACK-декодирования.
 * @en Validates an initial request field section after complete HPACK decoding.
 * Does not mutate input or maintain stream state. The caller must distinguish initial
 * headers from trailers and keep decoding discarded blocks to preserve HPACK state.
 * Extended CONNECT is not negotiated or supported here. Host/authority equivalence,
 * full URI grammar, field-specific semantics and Content-Length accounting are separate.
 * @param block Completed, state-validated inbound field block.
 * @returns Control data and regular fields in wire order.
 * @throws {Http2ProtocolError} Stream-scoped PROTOCOL_ERROR for malformed fields.
 */
export function validateRequestHeaders(block: DecodedHeaderBlock): Http2RequestHeaders {
  // Build the public result directly; validateFields writes into its final storage.
  const result: MutableRequestHeaders = {
    method: "",
    scheme: undefined,
    path: undefined,
    authority: undefined,
    headers: [],
  };
  validateFields(block, false, result);

  const { method, scheme, path, authority } = result;
  if (!method || !isToken(method)) fail(block, "Missing or invalid :method");
  if (method === "CONNECT") {
    if (scheme !== undefined || path !== undefined || !authority) {
      fail(block, "CONNECT requires :authority and forbids :scheme and :path");
    }
    // Require an explicit decimal port, including for bracketed IP literals.
    if (!isValidConnectAuthority(authority)) {
      fail(block, "CONNECT requires a host and explicit port");
    }
  } else {
    if (scheme === undefined || !isValidScheme(scheme)) {
      fail(block, "Missing or invalid :scheme");
    }
    if (path === undefined) fail(block, "Missing :path");
    if (path === "*" ? method !== "OPTIONS" : path !== "" && !path.startsWith("/")) {
      fail(block, "Invalid :path request-target form");
    }
    const http = isHttpScheme(scheme);
    if (path === "" && http) fail(block, "Empty HTTP :path");
    if (!isValidPath(path)) fail(block, "Invalid character in :path");
    if (http && authority?.includes("@")) fail(block, "HTTP :authority must not contain userinfo");
  }
  return result;
}

/**
 * @ru Проверяет завершающий блок трейлеров запроса без изменения входа.
 * @en Validates a terminal request trailer section without mutating input.
 * Requires END_STREAM and forbids all pseudo-headers. Stream lifecycle, trailer
 * field-specific restrictions, and body length accounting remain the caller's responsibility.
 * @param block Completed trailer field block after HPACK decoding.
 * @returns Regular fields in wire order, preserving duplicates.
 * @throws {Http2ProtocolError} Stream-scoped PROTOCOL_ERROR for malformed fields.
 */
export function validateRequestTrailers(block: DecodedHeaderBlock): readonly HpackHeaderField[] {
  if (!block.endStream) fail(block, "Request trailers require END_STREAM");
  return validateFields(block, true);
}

/**
 * @ru Общая проверка синтаксиса и порядка полей по RFC 9113 §8.2–8.3.
 * @en Shared field syntax and ordering checks from RFC 9113 Sections 8.2–8.3.
 */
function validateFields(
  block: DecodedHeaderBlock,
  trailers: boolean,
  result?: MutableRequestHeaders,
): HpackHeaderField[] {
  const headers = result?.headers ?? [];
  let hasMethod = false;
  let regular = false;
  for (const field of block.headers) {
    const { name, value } = field;
    if (!isValidFieldName(name)) fail(block, "Invalid field name");
    if (!isValidFieldValue(value)) fail(block, "Invalid field value");
    if (name.startsWith(":")) {
      if (trailers || regular || result === undefined) {
        fail(block, "Invalid, repeated, or out-of-order request pseudo-header");
      }
      switch (name) {
        case ":method":
          if (hasMethod) fail(block, "Invalid, repeated, or out-of-order request pseudo-header");
          result.method = value;
          hasMethod = true;
          break;
        case ":scheme":
          if (result.scheme !== undefined)
            fail(block, "Invalid, repeated, or out-of-order request pseudo-header");
          result.scheme = value;
          break;
        case ":path":
          if (result.path !== undefined)
            fail(block, "Invalid, repeated, or out-of-order request pseudo-header");
          result.path = value;
          break;
        case ":authority":
          if (result.authority !== undefined)
            fail(block, "Invalid, repeated, or out-of-order request pseudo-header");
          result.authority = value;
          break;
        default:
          fail(block, "Invalid, repeated, or out-of-order request pseudo-header");
      }
    } else {
      regular = true;
      if (connectionFields.has(name)) fail(block, "Forbidden connection-specific field");
      if (name === "te" && value.toLowerCase() !== "trailers") {
        fail(block, "TE may only contain trailers");
      }
      headers.push(field);
    }
  }
  return headers;
}

/** RFC 9110 tchar predicate, used for both field names and `:method`. */
function isTchar(code: number): boolean {
  return (
    (code >= 0x61 && code <= 0x7a) ||
    (code >= 0x41 && code <= 0x5a) ||
    (code >= 0x30 && code <= 0x39) ||
    code === 0x21 || // !
    code === 0x23 || // #
    code === 0x24 || // $
    code === 0x25 || // %
    code === 0x26 || // &
    code === 0x27 || // '
    code === 0x2a || // *
    code === 0x2b || // +
    code === 0x2d || // -
    code === 0x2e || // .
    code === 0x5e || // ^
    code === 0x5f || // _
    code === 0x60 || // `
    code === 0x7c || // |
    code === 0x7e // ~
  );
}

function isToken(value: string): boolean {
  if (value.length === 0) return false;
  for (let i = 0; i < value.length; i += 1) {
    if (!isTchar(value.charCodeAt(i))) return false;
  }
  return true;
}

/** RFC 9110 field-name = token; HTTP/2 additionally requires lowercase ASCII. */
function isValidFieldName(name: string): boolean {
  let index = name.charCodeAt(0) === 0x3a ? 1 : 0;
  if (index === name.length) return false;
  for (; index < name.length; index += 1) {
    const code = name.charCodeAt(index);
    if (!((code >= 0x61 && code <= 0x7a) || (isTchar(code) && (code < 0x41 || code > 0x5a)))) {
      return false;
    }
  }
  return true;
}

/** `/^[a-z][a-z0-9+.-]*$/i` without RegExp. */
function isValidScheme(scheme: string): boolean {
  if (scheme.length === 0) return false;
  const first = scheme.charCodeAt(0);
  if (!((first >= 0x61 && first <= 0x7a) || (first >= 0x41 && first <= 0x5a))) return false;
  for (let i = 1; i < scheme.length; i += 1) {
    const code = scheme.charCodeAt(i);
    if (
      !(
        (code >= 0x61 && code <= 0x7a) ||
        (code >= 0x41 && code <= 0x5a) ||
        (code >= 0x30 && code <= 0x39) ||
        code === 0x2b ||
        code === 0x2d ||
        code === 0x2e
      )
    ) {
      return false;
    }
  }
  return true;
}

/** `/^(http|https)$/i` without RegExp. */
function isHttpScheme(scheme: string): boolean {
  return scheme.toLowerCase() === "http" || scheme.toLowerCase() === "https";
}

/** `/[\x00-\x20\x7f#]/` without RegExp. */
function isValidPath(path: string): boolean {
  for (let i = 0; i < path.length; i += 1) {
    const code = path.charCodeAt(i);
    if (code <= 0x20 || code === 0x7f || code === 0x23) return false;
  }
  return true;
}

/** `/^(?:\[[^\[\]]+\]|[^:[\]]+):[0-9]+$/` plus `/[\s/?#@\\]/` without RegExp. */
function isValidConnectAuthority(authority: string): boolean {
  const colon = authority.lastIndexOf(":");
  if (colon < 0 || colon === authority.length - 1) return false;
  for (let i = colon + 1; i < authority.length; i += 1) {
    const code = authority.charCodeAt(i);
    if (code < 0x30 || code > 0x39) return false;
  }
  const host = authority.slice(0, colon);
  if (host.length === 0) return false;
  const bracketed = host.charCodeAt(0) === 0x5b;
  let hostStart = 0;
  let hostEnd = host.length;
  if (bracketed) {
    if (host.charCodeAt(host.length - 1) !== 0x5d) return false;
    hostStart = 1;
    hostEnd = host.length - 1;
    if (hostEnd === hostStart) return false;
  }
  for (let i = hostStart; i < hostEnd; i += 1) {
    const code = host.charCodeAt(i);
    if (bracketed) {
      if (code === 0x5b || code === 0x5d) return false;
    } else if (code === 0x3a || code === 0x5b || code === 0x5d) {
      return false;
    }
    // authorityInvalid: [\s/?#@\\]
    if (
      isWhitespace(code) ||
      code === 0x2f ||
      code === 0x3f ||
      code === 0x23 ||
      code === 0x40 ||
      code === 0x5c
    ) {
      return false;
    }
  }
  return true;
}

/** Matches JavaScript RegExp `\s` in non-Unicode mode. */
function isWhitespace(code: number): boolean {
  return (
    (code >= 0x09 && code <= 0x0d) ||
    code === 0x20 ||
    code === 0xa0 ||
    code === 0x1680 ||
    (code >= 0x2000 && code <= 0x200a) ||
    code === 0x2028 ||
    code === 0x2029 ||
    code === 0x202f ||
    code === 0x205f ||
    code === 0x3000 ||
    code === 0xfeff
  );
}

/** Rejects field-value controls and surrounding SP/HTAB in one pass. */
function isValidFieldValue(value: string): boolean {
  const length = value.length;
  if (length > 0) {
    const first = value.charCodeAt(0);
    const last = value.charCodeAt(length - 1);
    if (first === 0x20 || first === 0x09 || last === 0x20 || last === 0x09) return false;
  }
  for (let index = 0; index < length; index += 1) {
    const code = value.charCodeAt(index);
    if (code <= 0x08 || (code >= 0x0a && code <= 0x1f) || code === 0x7f) return false;
  }
  return true;
}

/** @ru Ошибка только текущего потока. @en Fails only the current stream. */
function fail(block: DecodedHeaderBlock, message: string): never {
  throw new Http2ProtocolError(message, Http2ErrorCode.PROTOCOL_ERROR, block.streamId);
}
