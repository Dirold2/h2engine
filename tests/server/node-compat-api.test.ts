import { connect } from "node:net";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import { encodeSettings } from "../../src/frame/control.js";
import type { Http2Frame } from "../../src/frame/types.js";
import { HpackDecoder } from "../../src/hpack/decoder.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";
import type { Http2ServerRequest, Http2ServerResponse } from "../../src/runtime/node/compat.js";

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

async function wait(predicate: () => boolean, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("Timed out waiting for frames");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

async function compatClient(setup: (server: NodeHttp2Server) => void) {
  const server = new NodeHttp2Server({ port: 0, host: "127.0.0.1" });
  setup(server);
  const address = await server.listen();
  const socket = connect(address.port, address.address);
  const frames: Http2Frame[] = [];
  const decoder = new FrameDecoder();
  socket.on("data", (chunk: Buffer) => frames.push(...decoder.push(chunk)));
  await new Promise<void>((resolve, reject) => {
    socket.once("connect", resolve);
    socket.once("error", reject);
  });
  cleanups.push(async () => {
    socket.destroy();
    await server.close();
  });
  socket.write(HTTP2_CONNECTION_PREFACE);
  socket.write(encodeFrame(encodeSettings([])));
  await wait(() => frames.filter((f) => f.type === 4).length === 2);
  return { socket, frames };
}

function encodeHeaders(
  streamId: number,
  encoder: HpackEncoder,
  flags: number,
  fields: [string, string][],
) {
  return encodeFrame({
    type: 1,
    streamId,
    flags,
    payload: encoder.encode(fields.map(([name, value]) => ({ name, value }))),
  });
}

describe("F-02A+B — Node compat properties and header helpers", () => {
  it("exposes authority, scheme, httpVersion major/minor and socket connection aliases", async () => {
    let captured: {
      authority?: string;
      scheme?: string;
      versionMajor?: number;
      versionMinor?: number;
      reqConnectionIsSocket?: boolean;
      resConnectionIsSocket?: boolean;
      finishedBefore?: boolean;
      finishedAfter?: boolean;
    } = {};
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (req: Http2ServerRequest, res: Http2ServerResponse) => {
        captured = {
          authority: req.authority,
          scheme: req.scheme,
          versionMajor: req.httpVersionMajor,
          versionMinor: req.httpVersionMinor,
          reqConnectionIsSocket: req.connection === req.socket,
          resConnectionIsSocket: res.connection === res.socket,
          finishedBefore: res.finished,
        };
        res.end("ok");
        captured.finishedAfter = res.finished;
      });
    });
    socket.write(
      encodeHeaders(1, new HpackEncoder(), 0x5, [
        [":method", "GET"],
        [":scheme", "https"],
        [":path", "/api"],
        [":authority", "example.com:8443"],
      ]),
    );
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));

    expect(captured.authority).toBe("example.com:8443");
    expect(captured.scheme).toBe("https");
    expect(captured.versionMajor).toBe(2);
    expect(captured.versionMinor).toBe(0);
    expect(captured.reqConnectionIsSocket).toBe(true);
    expect(captured.resConnectionIsSocket).toBe(true);
    expect(captured.finishedBefore).toBe(false);
    expect(captured.finishedAfter).toBe(true);
  });

  it("exposes rawTrailers as a flat [name, value, ...] list after trailers arrive", async () => {
    let rawTrailers: string[] = [];
    let trailers: Record<string, string | string[]> = {};
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (req: Http2ServerRequest, res: Http2ServerResponse) => {
        req.resume();
        req.on("end", () => {
          rawTrailers = req.rawTrailers;
          trailers = req.trailers;
          res.end("ok");
        });
      });
    });
    const encoder = new HpackEncoder();
    const payload = Buffer.concat([
      encodeHeaders(1, encoder, 0x4, [
        [":method", "POST"],
        [":scheme", "http"],
        [":path", "/upload"],
        [":authority", "example.com"],
        ["te", "trailers"],
      ]),
      encodeFrame({ type: 0, streamId: 1, flags: 0, payload: Buffer.from("hello") }),
      encodeHeaders(1, encoder, 0x5, [
        ["x-t1", "v1"],
        ["x-t2", "v2"],
      ]),
    ]);
    socket.write(payload);
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1 && (f.flags & 1) !== 0));

    expect(trailers).toEqual({ "x-t1": "v1", "x-t2": "v2" });
    expect(rawTrailers).toEqual(["x-t1", "v1", "x-t2", "v2"]);
  });

  it("supports getHeaderNames and appendHeader with Node semantics", async () => {
    let observed: {
      names?: string[];
      headers?: Record<string, string | string[]>;
      single?: string | string[];
      errorAfterHead?: string;
      arrayValue?: string | number | string[];
    } = {};
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req: Http2ServerRequest, res: Http2ServerResponse) => {
        expect(res.getHeaderNames()).toEqual([]);
        res.setHeader("x-a", "1");
        res.appendHeader("x-a", "2");
        res.appendHeader("x-b", "3");
        res.appendHeader("x-c", ["4"]);
        observed.names = res.getHeaderNames();
        observed.headers = res.getHeaders();
        observed.single = res.getHeader("x-a");
        observed.arrayValue = res.getHeader("x-c");
        res.flushHeaders();
        try {
          res.appendHeader("x-late", "v");
        } catch (error) {
          observed.errorAfterHead = error instanceof Error ? error.message : String(error);
        }
        res.end("ok");
      });
    });
    socket.write(
      encodeHeaders(1, new HpackEncoder(), 0x5, [
        [":method", "GET"],
        [":scheme", "http"],
        [":path", "/"],
        [":authority", "example.com"],
      ]),
    );
    await wait(() => frames.some((f) => f.type === 0 && f.streamId === 1));

    expect(observed.names).toEqual(["x-a", "x-b", "x-c"]);
    expect(observed.headers).toEqual({ "x-a": ["1", "2"], "x-b": "3", "x-c": ["4"] });
    expect(observed.single).toEqual(["1", "2"]);
    expect(observed.arrayValue).toEqual(["4"]);
    expect(observed.errorAfterHead).toBe("Cannot append headers after they are sent");
  });

  it("supports setTrailer including overwrite and no-op after end", async () => {
    let afterEnd: string | undefined;
    const { socket, frames } = await compatClient((server) => {
      server.on("request", (_req: Http2ServerRequest, res: Http2ServerResponse) => {
        res.setTrailer("x-rt", "first");
        res.setTrailer("x-rt", "second");
        res.end("ok");
        res.setTrailer("x-late", "ignored");
        afterEnd = "ok";
      });
    });
    socket.write(
      encodeHeaders(1, new HpackEncoder(), 0x5, [
        [":method", "GET"],
        [":scheme", "http"],
        [":path", "/"],
        [":authority", "example.com"],
      ]),
    );
    await wait(() => frames.some((f) => f.type === 1 && f.streamId === 1 && (f.flags & 0x4) !== 0));

    expect(afterEnd).toBe("ok");
    const hpack = new HpackDecoder({ maxTableSize: 4096, maxHeaderListSize: 64 * 1024 });
    const fields = frames
      .filter((f) => f.type === 1 && f.streamId === 1)
      .flatMap((f) => hpack.decode(f.payload));
    expect(fields.filter((f) => f.name === "x-rt").map((f) => f.value)).toEqual(["second"]);
    expect(fields.some((f) => f.name === "x-late")).toBe(false);
  });
});
