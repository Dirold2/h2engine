import { describe, expect, it } from "vitest";
import {
  validateRequestHeaders,
  validateRequestTrailers,
} from "../../src/connection/request-headers.js";
import type { DecodedHeaderBlock } from "../../src/connection/header-block.js";
import type { HpackHeaderField } from "../../src/hpack/types.js";
import { Http2ErrorCode, Http2ProtocolError } from "../../src/errors.js";

const field = (name: string, value: string): HpackHeaderField => ({ name, value });
const initial = [field(":method", "GET"), field(":scheme", "https"), field(":path", "/")];
const block = (headers = initial, endStream = false): DecodedHeaderBlock => ({
  streamId: 3,
  endStream,
  headers,
});
function malformed(run: () => unknown) {
  expect(run).toThrowError(
    expect.objectContaining({
      code: Http2ErrorCode.PROTOCOL_ERROR,
      streamId: 3,
      name: "Http2ProtocolError",
    }),
  );
}

describe("request field-section validation", () => {
  it("returns control data and preserves regular field order without mutation", () => {
    const headers = [field("cookie", "a=b"), field("cookie", "c=d"), field("x-test", "Привет")];
    const input = block([...initial, ...headers]);
    Object.freeze(input.headers);
    const result = validateRequestHeaders(input);
    expect(result).toEqual({
      method: "GET",
      scheme: "https",
      path: "/",
      authority: undefined,
      headers,
    });
    expect(result.headers[0]).toBe(headers[0]);
    expect(input.headers).toHaveLength(6);
  });

  it.each([":method", ":scheme", ":path"])("requires %s", (name) => {
    malformed(() => validateRequestHeaders(block(initial.filter((f) => f.name !== name))));
  });
  it.each([":status", ":protocol", ":unknown"])("rejects request pseudo-header %s", (name) => {
    malformed(() => validateRequestHeaders(block([...initial, field(name, "200")])));
  });
  it.each([":method", ":scheme", ":path", ":authority"])("rejects duplicate %s", (name) => {
    const fields = name === ":authority" ? [...initial, field(name, "example.com")] : initial;
    malformed(() => validateRequestHeaders(block([...fields, field(name, "duplicate")])));
  });
  it("rejects pseudo-headers after regular fields", () => {
    malformed(() => validateRequestHeaders(block([field("accept", "*/*"), ...initial])));
  });
  it.each(["", "X-Test", "x y", "x:y", "x\t", "x\n", "x\r", "x\x7f", "é", "x/field", "::method"])(
    "rejects field name %j",
    (name) => {
      malformed(() => validateRequestHeaders(block([...initial, field(name, "value")])));
    },
  );
  it("accepts every lowercase ASCII tchar in a field name", () => {
    const name = "!#$%&'*+-.^_`|~0123456789abcdefghijklmnopqrstuvwxyz";
    expect(() => validateRequestHeaders(block([...initial, field(name, "value")]))).not.toThrow();
  });
  it.each(["a\0b", "a\rb", "a\nb", "a\x01b", "a\x7fb", " value", "value ", "\tvalue", "value\t"])(
    "rejects field value %j",
    (value) => {
      malformed(() => validateRequestHeaders(block([...initial, field("x-test", value)])));
    },
  );
  it("accepts empty values and internal HTAB", () => {
    expect(() =>
      validateRequestHeaders(block([...initial, field("x-empty", ""), field("x-tab", "a\tb")])),
    ).not.toThrow();
  });
  it.each(["connection", "proxy-connection", "keep-alive", "transfer-encoding", "upgrade"])(
    "rejects %s",
    (name) => {
      malformed(() => validateRequestHeaders(block([...initial, field(name, "value")])));
    },
  );
  it.each(["trailers", "Trailers", "TRAILERS"])("accepts TE %s", (value) => {
    expect(() => validateRequestHeaders(block([...initial, field("te", value)]))).not.toThrow();
  });
  it.each(["", "gzip", "trailers, gzip", "trailers, trailers", "trailers;q=1"])(
    "rejects TE %j",
    (value) => {
      malformed(() => validateRequestHeaders(block([...initial, field("te", value)])));
    },
  );
  it.each(["", "bad method", "méthod"])("rejects method %j", (value) => {
    malformed(() => validateRequestHeaders(block([field(":method", value), ...initial.slice(1)])));
  });
  it("preserves method case and supports custom schemes", () => {
    expect(
      validateRequestHeaders(
        block([field(":method", "custom"), field(":scheme", "web+custom"), field(":path", "")]),
      ).method,
    ).toBe("custom");
  });
  it.each(["", "1http", "https:", "ht tp"])("rejects scheme %j", (value) => {
    malformed(() =>
      validateRequestHeaders(block([initial[0]!, field(":scheme", value), initial[2]!])),
    );
  });
  it.each(["", "*", "https://example.com/", "/a#b", "/a b", "/a\tb"])(
    "rejects GET path %j",
    (value) => {
      malformed(() =>
        validateRequestHeaders(block([...initial.slice(0, 2), field(":path", value)])),
      );
    },
  );
  it("accepts OPTIONS asterisk form and path/query without decoding", () => {
    expect(
      validateRequestHeaders(block([field(":method", "OPTIONS"), initial[1]!, field(":path", "*")]))
        .path,
    ).toBe("*");
    expect(
      validateRequestHeaders(block([...initial.slice(0, 2), field(":path", "/a%20b?q=1")])).path,
    ).toBe("/a%20b?q=1");
  });
  it("rejects HTTP authority userinfo", () => {
    malformed(() =>
      validateRequestHeaders(block([...initial, field(":authority", "user@example.com")])),
    );
  });
  it.each(["example.com:443", "[::1]:443"])("accepts CONNECT %s", (authority) => {
    expect(
      validateRequestHeaders(block([field(":method", "CONNECT"), field(":authority", authority)])),
    ).toEqual({
      method: "CONNECT",
      scheme: undefined,
      path: undefined,
      authority,
      headers: [],
    });
  });
  it.each(["", "example.com", "example.com:", "example.com:abc", "::1:443"])(
    "rejects CONNECT authority %j",
    (authority) => {
      malformed(() =>
        validateRequestHeaders(
          block([field(":method", "CONNECT"), field(":authority", authority)]),
        ),
      );
    },
  );
  it.each([":scheme", ":path"])("forbids CONNECT %s even when empty", (name) => {
    malformed(() =>
      validateRequestHeaders(
        block([
          field(":method", "CONNECT"),
          field(":authority", "example.com:443"),
          field(name, ""),
        ]),
      ),
    );
  });
});

describe("request trailers", () => {
  it("accepts empty or regular terminal field sections", () => {
    expect(validateRequestTrailers(block([], true))).toEqual([]);
    const headers = [field("x-checksum", "abc"), field("x-checksum", "def")];
    expect(validateRequestTrailers(block(headers, true))).toEqual(headers);
  });
  it("requires END_STREAM", () => malformed(() => validateRequestTrailers(block([]))));
  it.each([":method", ":scheme", ":path", ":authority", ":status"])("forbids %s", (name) => {
    malformed(() => validateRequestTrailers(block([field(name, "value")], true)));
  });
  it("applies ordinary field validation with stream scope", () => {
    malformed(() => validateRequestTrailers(block([field("connection", "close")], true)));
    malformed(() => validateRequestTrailers(block([field("X-Test", "value")], true)));
    try {
      validateRequestTrailers(block([field("x-test", "\r")], true));
    } catch (error) {
      expect(error).toBeInstanceOf(Http2ProtocolError);
    }
  });
});
