import { describe, expect, it } from "vitest";
import { Http2RequestLifecycle } from "../../src/connection/request-lifecycle.js";
import { Http2ErrorCode } from "../../src/errors.js";
import type { DecodedHeaderBlock } from "../../src/connection/header-block.js";

const initial = [
  { name: ":method", value: "POST" },
  { name: ":scheme", value: "https" },
  { name: ":path", value: "/" },
];
const block = (length?: string, endStream = false, streamId = 1): DecodedHeaderBlock => ({
  streamId,
  endStream,
  headers: [
    ...initial,
    ...(length === undefined ? [] : [{ name: "content-length", value: length }]),
  ],
});
const trailer = (
  headers = [{ name: "x-checksum", value: "ok" }],
  endStream = true,
): DecodedHeaderBlock => ({
  streamId: 1,
  endStream,
  headers,
});
function malformed(run: () => unknown) {
  expect(run).toThrowError(
    expect.objectContaining({ code: Http2ErrorCode.PROTOCOL_ERROR, streamId: 1 }),
  );
}

describe("request lifecycle", () => {
  it("accepts requests without Content-Length, including empty requests", () => {
    const state = new Http2RequestLifecycle();
    state.receiveHeaders(block(undefined, true));
    state.receiveHeaders(block());
    state.receiveData(1, 5, true);
  });
  it("counts multiple DATA frames and releases completed requests", () => {
    const state = new Http2RequestLifecycle();
    state.receiveHeaders(block("5"));
    state.receiveData(1, 2, false);
    state.receiveData(1, 3, true);
    malformed(() => state.receiveData(1, 0, true));
  });
  it.each(["", "-1", "+1", "1, 1", "1.0", "0x10", "1e3", " 1", "1\n"])(
    "rejects invalid length %j",
    (length) => {
      malformed(() => new Http2RequestLifecycle().receiveHeaders(block(length)));
    },
  );
  it("rejects duplicate identical Content-Length fields", () => {
    const input = block("1");
    malformed(() =>
      new Http2RequestLifecycle().receiveHeaders({
        ...input,
        headers: [...input.headers, { name: "content-length", value: "1" }],
      }),
    );
  });
  it("preserves precision above Number.MAX_SAFE_INTEGER", () => {
    const state = new Http2RequestLifecycle();
    state.receiveHeaders(block("9007199254740993"));
    state.receiveData(1, Number.MAX_SAFE_INTEGER, false);
    state.receiveData(1, 2, true);
  });
  it("accepts leading zeroes and zero-length terminal headers", () => {
    new Http2RequestLifecycle().receiveHeaders(block("000", true));
  });
  it("rejects nonzero length with terminal initial headers", () => {
    malformed(() => new Http2RequestLifecycle().receiveHeaders(block("1", true)));
  });
  it("rejects overrun immediately, not only at END_STREAM", () => {
    const state = new Http2RequestLifecycle();
    state.receiveHeaders(block("1"));
    malformed(() => state.receiveData(1, 2, false));
  });
  it("rejects underrun at terminal DATA", () => {
    const state = new Http2RequestLifecycle();
    state.receiveHeaders(block("2"));
    malformed(() => state.receiveData(1, 1, true));
  });
  it("validates trailers and finishes exact-length content", () => {
    const state = new Http2RequestLifecycle();
    state.receiveHeaders(block("2"));
    state.receiveData(1, 2, false);
    state.receiveHeaders(trailer());
    malformed(() => state.receiveData(1, 0, true));
  });
  it("rejects underrun at trailers", () => {
    const state = new Http2RequestLifecycle();
    state.receiveHeaders(block("2"));
    malformed(() => state.receiveHeaders(trailer()));
  });
  it.each([
    trailer(initial),
    trailer([], false),
    trailer([{ name: "content-length", value: "0" }]),
  ])("rejects malformed trailers %j", (input) => {
    const state = new Http2RequestLifecycle();
    state.receiveHeaders(block());
    malformed(() => state.receiveHeaders(input));
  });
  it("rejects malformed initial headers", () => {
    malformed(() => new Http2RequestLifecycle().receiveHeaders(trailer()));
  });
  it.each(["discard", "clear"] as const)(
    "releases state with %s without affecting siblings",
    (method) => {
      const state = new Http2RequestLifecycle();
      state.receiveHeaders(block("2"));
      state.receiveHeaders(block("1", false, 3));
      if (method === "discard") {
        state.discard(1);
        state.receiveData(3, 1, true);
      } else state.clear();
      malformed(() => state.receiveData(1, 0, true));
    },
  );
});
