import { readFileSync } from "node:fs";
import { connect as connectTcp } from "node:net";
import { connect as connectTls } from "node:tls";
import type { ConnectionOptions, TLSSocket } from "node:tls";
import { afterEach, describe, expect, it } from "vitest";
import { HTTP2_CONNECTION_PREFACE } from "../../src/constants.js";
import { FrameDecoder, encodeFrame } from "../../src/frame/codec.js";
import { encodeSettings } from "../../src/frame/control.js";
import type { Http2Frame } from "../../src/frame/types.js";
import { HpackEncoder } from "../../src/hpack/encoder.js";
import { NodeHttp2Server } from "../../src/runtime/node/index.js";

const fixture = (name: string): Buffer =>
  readFileSync(new URL(`../fixtures/tls/${name}`, import.meta.url));

const SERVER_KEY = fixture("server.key");
const SERVER_CERT = fixture("server.crt");
const CA_CERT = fixture("ca.crt");
const CLIENT_KEY = fixture("client.key");
const CLIENT_CERT = fixture("client.crt");

const cleanups: (() => Promise<void>)[] = [];
afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

function headersFrame(streamId: number, method = "GET") {
  return encodeFrame({
    type: 1,
    streamId,
    flags: 5,
    payload: new HpackEncoder().encode([
      { name: ":method", value: method },
      { name: ":scheme", value: "https" },
      { name: ":path", value: "/secure" },
      { name: ":authority", value: "localhost" },
    ]),
  });
}

async function wait(predicate: () => boolean, timeoutMs = 2000) {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("Timed out waiting for condition");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

interface TlsClientResult {
  readonly socket: TLSSocket;
  readonly frames: Http2Frame[];
  readonly errors: Error[];
  readonly closed: Promise<void>;
}

async function tlsClient(port: number, options: ConnectionOptions = {}): Promise<TlsClientResult> {
  const socket = connectTls({
    host: "127.0.0.1",
    port,
    servername: "localhost",
    ca: CA_CERT,
    ALPNProtocols: ["h2"],
    ...options,
  });
  const decoder = new FrameDecoder();
  const frames: Http2Frame[] = [];
  const errors: Error[] = [];
  socket.on("data", (chunk: Buffer) => frames.push(...decoder.push(chunk)));
  socket.on("error", (error: Error) => errors.push(error));
  let resolveClosed: () => void = () => {};
  const closed = new Promise<void>((resolve) => {
    resolveClosed = resolve;
  });
  socket.on("close", () => resolveClosed());
  await new Promise<void>((resolve, reject) => {
    socket.once("secureConnect", resolve);
    socket.once("error", reject);
  });
  cleanups.push(async () => {
    socket.destroy();
  });
  return { socket, frames, errors, closed };
}

function baseTlsOptions(extra: Record<string, unknown> = {}) {
  return {
    key: SERVER_KEY,
    cert: SERVER_CERT,
    ...extra,
  };
}

describe("Node HTTP/2 server TLS + ALPN", () => {
  it("serves HTTP/2 over TLS 1.3 and TLS 1.2 with ALPN h2", async () => {
    for (const version of ["TLSv1.3", "TLSv1.2"] as const) {
      let seenUrl = "";
      let seenEncrypted = false;
      const server = new NodeHttp2Server({
        port: 0,
        host: "127.0.0.1",
        tls: baseTlsOptions({ minVersion: version, maxVersion: version }),
      });
      server.on("request", (req, res) => {
        seenUrl = req.url;
        seenEncrypted = (req.socket as TLSSocket).encrypted === true;
        res.setHeader("content-type", "text/plain");
        res.end("secure");
      });
      const address = await server.listen();
      cleanups.push(async () => {
        await server.close();
      });
      const { socket, frames } = await tlsClient(address.port);
      expect(socket.alpnProtocol).toBe("h2");
      expect(socket.getProtocol()).toBe(version);
      socket.write(HTTP2_CONNECTION_PREFACE);
      socket.write(encodeFrame(encodeSettings([])));
      socket.write(headersFrame(1));
      await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
      expect(seenUrl).toBe("/secure");
      expect(seenEncrypted).toBe(true);
      expect(new TextDecoder().decode(frames.find((f) => f.type === 0)!.payload)).toBe("secure");
    }
  });

  it("advertises h2 first even when additional ALPN protocols are configured", async () => {
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      tls: baseTlsOptions({ ALPNProtocols: ["http/1.1", "h2"] }),
    });
    server.on("request", (_req, res) => res.end("ok"));
    const address = await server.listen();
    cleanups.push(async () => {
      await server.close();
    });
    const h2 = await tlsClient(address.port, { ALPNProtocols: ["http/1.1", "h2"] });
    expect(h2.socket.alpnProtocol).toBe("h2");
    h2.socket.write(HTTP2_CONNECTION_PREFACE);
    h2.socket.write(encodeFrame(encodeSettings([])));
    h2.socket.write(headersFrame(1));
    await wait(() => h2.frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(new TextDecoder().decode(h2.frames.find((f) => f.type === 0)!.payload)).toBe("ok");
  });

  it("rejects http/1.1 ALPN without writing HTTP/2 bytes", async () => {
    const errors: Error[] = [];
    let connections = 0;
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      tls: baseTlsOptions({ ALPNProtocols: ["h2", "http/1.1"] }),
      onError(error) {
        errors.push(error);
      },
      onConnection() {
        connections += 1;
      },
    });
    const address = await server.listen();
    cleanups.push(async () => {
      await server.close();
    });
    const { socket, frames, closed } = await tlsClient(address.port, {
      ALPNProtocols: ["http/1.1"],
    });
    expect(socket.alpnProtocol).toBe("http/1.1");
    await closed;
    expect(frames).toHaveLength(0);
    expect(connections).toBe(0);
    expect(errors.some((e) => e.message.includes("ALPN"))).toBe(true);
  });

  it("rejects connections without ALPN", async () => {
    const errors: Error[] = [];
    let connections = 0;
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      tls: baseTlsOptions(),
      onError(error) {
        errors.push(error);
      },
      onConnection() {
        connections += 1;
      },
    });
    const address = await server.listen();
    cleanups.push(async () => {
      await server.close();
    });
    const { socket, frames, closed } = await tlsClient(address.port, {
      ALPNProtocols: [],
    });
    expect(socket.alpnProtocol).toBe(false);
    await closed;
    expect(frames).toHaveLength(0);
    expect(connections).toBe(0);
    expect(errors.some((e) => e.message.includes("ALPN"))).toBe(true);
  });

  it("fails the TLS handshake for an untrusted server certificate", async () => {
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      tls: { key: fixture("untrusted.key"), cert: fixture("untrusted.crt") },
    });
    const address = await server.listen();
    cleanups.push(async () => {
      await server.close();
    });
    const socket = connectTls({
      host: "127.0.0.1",
      port: address.port,
      servername: "localhost",
      ca: CA_CERT,
      ALPNProtocols: ["h2"],
    });
    socket.on("error", () => {});
    cleanups.push(async () => {
      socket.destroy();
    });
    const error = await new Promise<Error>((resolve) => {
      socket.once("error", resolve);
    });
    expect(error.message).toMatch(/certificate|CA|self-signed/i);
  });

  it("supports mTLS with a valid client certificate and rejects an invalid one", async () => {
    let connections = 0;
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      tls: baseTlsOptions({
        ca: CA_CERT,
        requestCert: true,
        rejectUnauthorized: true,
      }),
      onError() {},
      onConnection() {
        connections += 1;
      },
    });
    server.on("request", (req, res) => {
      const peer = (req.socket as TLSSocket).getPeerCertificate();
      const cn = peer.subject?.CN;
      res.end(Array.isArray(cn) ? (cn[0] ?? "none") : (cn ?? "none"));
    });
    const address = await server.listen();
    cleanups.push(async () => {
      await server.close();
    });

    const good = await tlsClient(address.port, { key: CLIENT_KEY, cert: CLIENT_CERT });
    good.socket.write(HTTP2_CONNECTION_PREFACE);
    good.socket.write(encodeFrame(encodeSettings([])));
    good.socket.write(headersFrame(1));
    await wait(() => good.frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(new TextDecoder().decode(good.frames.find((f) => f.type === 0)!.payload)).toBe(
      "h2engine-test-client",
    );
    expect(connections).toBe(1);

    const bad = connectTls({
      host: "127.0.0.1",
      port: address.port,
      servername: "localhost",
      ca: CA_CERT,
      key: fixture("untrusted.key"),
      cert: fixture("untrusted.crt"),
      ALPNProtocols: ["h2"],
    });
    const badFrames: Http2Frame[] = [];
    bad.on("data", (chunk: Buffer) => badFrames.push(...new FrameDecoder().push(chunk)));
    bad.on("error", () => {});
    cleanups.push(async () => {
      bad.destroy();
    });
    await new Promise<void>((resolve) => {
      bad.once("close", resolve);
    });
    expect(badFrames).toHaveLength(0);
    expect(connections).toBe(1);
  });

  it("preserves the plain TCP prior-knowledge mode unchanged", async () => {
    const server = new NodeHttp2Server({
      port: 0,
      host: "127.0.0.1",
      onRequest(request, connection) {
        connection.sendResponse(request.streamId, 200, new TextEncoder().encode("plain"));
      },
    });
    const address = await server.listen();
    cleanups.push(async () => {
      await server.close();
    });
    const socket = connectTcp(address.port, address.address);
    const frames: Http2Frame[] = [];
    socket.on("data", (chunk: Buffer) => frames.push(...new FrameDecoder().push(chunk)));
    socket.on("error", () => {});
    cleanups.push(async () => {
      socket.destroy();
    });
    await new Promise<void>((resolve) => {
      socket.once("connect", resolve);
    });
    socket.write(HTTP2_CONNECTION_PREFACE);
    socket.write(encodeFrame(encodeSettings([])));
    socket.write(headersFrame(1));
    await wait(() => frames.some((f) => f.type === 0 && (f.flags & 1) !== 0));
    expect(new TextDecoder().decode(frames.find((f) => f.type === 0)!.payload)).toBe("plain");
  });
});
