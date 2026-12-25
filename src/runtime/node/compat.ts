import { Readable, Writable } from "node:stream";
import type { Socket } from "node:net";
import type { HpackHeaderField } from "../../hpack/types.js";
import type { Http2Frame } from "../../frame/types.js";
import type { Http2BodyQueue } from "../../stream/body.js";
import type { NodeHttp2Connection } from "./connection.js";
import type { NodeHttp2Request } from "./connection.js";
import { isValidResponseFieldName, isValidResponseFieldValue } from "./response-fields.js";

/** @internal Marks that a compat stream's initial header block has already been dispatched. */
export const COMPAT_TRAILERS_OPENED: unique symbol = Symbol("h2engine:compat:trailers-opened");

/** Node-compatible facade for an inbound HTTP/2 request stream. */
export class Http2ServerRequest extends Readable {
  readonly httpVersion = "2.0";
  readonly httpVersionMajor = 2;
  readonly httpVersionMinor = 0;
  readonly method: string;
  readonly url: string;
  readonly authority: string | undefined;
  readonly scheme: string | undefined;
  readonly trailers: Record<string, string | string[]> = {};
  /** @internal Set when the initial headers block has been delivered, so later fields are trailers. */
  [COMPAT_TRAILERS_OPENED] = false;
  readonly stream: Http2ServerRequest;
  readonly session: NodeHttp2Connection;
  readonly socket: Socket;
  complete = false;
  aborted = false;

  private readonly body: Http2BodyQueue | undefined;
  private readonly headerFields: readonly HpackHeaderField[];
  private readonly frame: Http2Frame;
  private responseValue: Http2ServerResponse | undefined;
  private wakeRead: (() => void) | undefined;

  private headersValue: Record<string, string | string[]> | undefined;

  /** Node-style lowercase header map, built on first access. */
  get headers(): Record<string, string | string[]> {
    return (this.headersValue ??= fieldsToObject(this.headerFields));
  }

  /** Flat [name, value, ...] list of request header fields, built on demand. */
  get rawHeaders(): string[] {
    const out: string[] = [];
    for (const field of this.headerFields) {
      out.push(field.name, field.value);
    }
    return out;
  }

  /** Node HTTP/2 compatibility alias: `req.connection` refers to the bound socket. */
  get connection(): Socket {
    return this.socket;
  }

  /** Flat `[name, value, ...]` list of received trailers, matching Node's `rawTrailers`. */
  get rawTrailers(): string[] {
    const out: string[] = [];
    for (const [name, value] of Object.entries(this.trailers)) {
      if (Array.isArray(value)) {
        for (const item of value) out.push(name, item);
      } else {
        out.push(name, value);
      }
    }
    return out;
  }

  /** Response associated with this stream (Node `Http2Stream.res` compatibility). */
  get res(): Http2ServerResponse {
    if (!this.responseValue) throw new Error("Response is not attached to this stream");
    return this.responseValue;
  }

  set res(value: Http2ServerResponse) {
    this.responseValue = value;
  }

  constructor(
    request: NodeHttp2Request,
    body: Http2BodyQueue | undefined,
    connection: NodeHttp2Connection,
    frame: Http2Frame,
  ) {
    super();
    this.stream = this;
    this.session = connection;
    this.socket = connection.tcpSocket;
    this.method = request.method;
    this.url = request.path ?? "";
    this.authority = request.authority;
    this.scheme = request.scheme;
    this.headerFields = request.headers;
    this.body = body;
    this.frame = frame;
    if (body === undefined) {
      this.complete = true;
    } else {
      body.onPush = () => this.wakeRead?.();
      // Credit is emitted by Http2BodyQueue.tryShift via onConsume; do not emit WU here.
      if (body.settled) {
        if (!body.failed) this.complete = true;
      } else {
        body.onFinish = () => {
          this.complete = true;
          this.wakeRead?.();
        };
      }
      body.onAbort = (error: Error): void => {
        this.aborted = true;
        this.emit("aborted");
        // Avoid an unhandled 'error' event when application code has no error listener.
        if (this.listenerCount("error") > 0) this.destroy(error);
        else this.destroy();
        this.wakeRead?.();
      };
    }
  }

  _read(): void {
    if (this.body === undefined) {
      this.push(null);
      return;
    }
    for (;;) {
      let chunk: Uint8Array | null | undefined;
      try {
        chunk = this.body.tryShift();
      } catch (error) {
        this.destroy(error instanceof Error ? error : new Error(String(error)));
        return;
      }
      if (chunk === null) {
        this.complete = true;
        this.push(null);
        return;
      }
      if (chunk !== undefined) {
        if (!this.push(chunk)) return; // Respect Readable highWaterMark backpressure.
        continue;
      }
      this.wakeRead = () => {
        this.wakeRead = undefined;
        this._read();
      };
      return;
    }
  }

  /** Discards unread body bytes while restoring connection flow-control credit. */
  discardBody(): void {
    this.body?.discard();
  }

  /** Inbound HEADERS frame that opened this stream (for compat `stream` listeners). */
  get headersFrame(): Http2Frame {
    return this.frame;
  }
}

interface QueuedChunk {
  readonly chunk: Buffer | Uint8Array;
  readonly callback: (error?: Error | null) => void;
}

interface ResponseHeaderEntry {
  readonly name: string;
  value: string | string[];
}

interface ResponseStreamOptions {
  headers?: readonly HpackHeaderField[];
  trailers?: readonly HpackHeaderField[];
}

const EMPTY_BODY = new Uint8Array();

/** @internal Server-owned registry key for compat request/response pair cleanup. */
export const COMPAT_PAIR_REGISTRY: unique symbol = Symbol("h2engine:compat:pairs");

/** Node-compatible facade for an outbound HTTP/2 response stream. */
export class Http2ServerResponse extends Writable {
  readonly stream: Http2ServerRequest;
  readonly session: NodeHttp2Connection;
  readonly socket: Socket;
  statusCode = 200;
  statusMessage = "";
  headersSent = false;

  /** Node HTTP/2 compatibility alias: `res.connection` refers to the bound socket. */
  get connection(): Socket {
    return this.socket;
  }

  /** Node compatibility alias: `true` once `end()` has been called. */
  get finished(): boolean {
    return this.writableEnded;
  }

  private headerEntries: ResponseHeaderEntry[] | undefined;
  private producerOptions: ResponseStreamOptions | undefined;
  private producerStarted = false;
  private producerDone: Promise<void> | undefined;
  private pending: QueuedChunk[] | undefined;
  private wakeProducer: (() => void) | undefined;
  private producerError: Error | undefined;
  private streamClosed = false;
  /** @internal Set by the server adapter; deleted once on terminal destroy. */
  [COMPAT_PAIR_REGISTRY]: { delete(streamId: number): boolean } | undefined;

  constructor(request: Http2ServerRequest, connection: NodeHttp2Connection) {
    super();
    this.stream = request;
    this.session = connection;
    this.socket = request.socket;
  }

  setHeader(name: string, value: string | number | readonly string[]): this {
    if (this.headersSent) throw new Error("Cannot set headers after they are sent");
    const key = name.toLowerCase();
    if (!isValidResponseFieldName(key)) {
      throw new RangeError("Invalid response header name");
    }
    const text = Array.isArray(value) ? value.map(String) : String(value);
    for (const item of Array.isArray(text) ? text : [text]) {
      if (!isValidResponseFieldValue(item)) {
        throw new RangeError("Invalid response header value");
      }
    }
    const entries = (this.headerEntries ??= []);
    for (const entry of entries) {
      if (entry.name === key) {
        entry.value = text;
        return this;
      }
    }
    entries.push({ name: key, value: text });
    return this;
  }

  getHeader(name: string): string | number | string[] | undefined {
    const key = name.toLowerCase();
    if (this.headerEntries) {
      for (const entry of this.headerEntries) {
        if (entry.name === key) return entry.value;
      }
    }
    return undefined;
  }

  getHeaders(): Record<string, string | string[]> {
    const out: Record<string, string | string[]> = {};
    if (this.headerEntries) {
      for (const entry of this.headerEntries) out[entry.name] = entry.value;
    }
    return out;
  }

  getHeaderNames(): string[] {
    return this.headerEntries ? this.headerEntries.map((entry) => entry.name) : [];
  }

  appendHeader(name: string, value: string | number | readonly string[]): this {
    if (this.headersSent) throw new Error("Cannot append headers after they are sent");
    const key = name.toLowerCase();
    if (!isValidResponseFieldName(key)) {
      throw new RangeError("Invalid response header name");
    }
    const text = Array.isArray(value) ? value.map(String) : String(value);
    const items = Array.isArray(text) ? text : [text];
    for (const item of items) {
      if (!isValidResponseFieldValue(item)) {
        throw new RangeError("Invalid response header value");
      }
    }
    const entries = (this.headerEntries ??= []);
    const existing = entries.find((entry) => entry.name === key);
    if (!existing) {
      entries.push({ name: key, value: text });
      return this;
    }
    const merged = Array.isArray(existing.value) ? [...existing.value] : [existing.value];
    merged.push(...items);
    existing.value = merged;
    return this;
  }

  hasHeader(name: string): boolean {
    const key = name.toLowerCase();
    if (this.headerEntries) {
      for (const entry of this.headerEntries) {
        if (entry.name === key) return true;
      }
    }
    return false;
  }

  removeHeader(name: string): this {
    if (this.headersSent) throw new Error("Cannot remove headers after they are sent");
    const entries = this.headerEntries;
    if (entries) {
      const key = name.toLowerCase();
      for (let i = 0; i < entries.length; i += 1) {
        if (entries[i]!.name === key) {
          entries.splice(i, 1);
          break;
        }
      }
    }
    return this;
  }

  writeHead(
    statusCode: number,
    headers?: Record<string, string | number | readonly string[]>,
  ): this {
    if (this.headersSent) throw new Error("Cannot write headers after they are sent");
    if (!Number.isInteger(statusCode) || statusCode < 100 || statusCode > 599) {
      throw new RangeError("Invalid status code");
    }
    this.statusCode = statusCode;
    if (headers) {
      for (const [name, value] of Object.entries(headers)) this.setHeader(name, value);
    }
    return this;
  }

  /** Node-compatible single-trailer setter; a no-op after `end()`, matching node:http2. */
  setTrailer(name: string, value: string | number | readonly string[]): void {
    if (this.writableEnded) return;
    const key = name.toLowerCase();
    if (!isValidResponseFieldName(key)) throw new RangeError("Invalid trailer name");
    const items = Array.isArray(value) ? value.map(String) : [String(value)];
    for (const item of items) {
      if (!isValidResponseFieldValue(item)) throw new RangeError("Invalid trailer value");
    }
    const options = (this.producerOptions ??= {});
    const trailers = (options.trailers ??= []).filter((field) => field.name !== key);
    for (const item of items) trailers.push({ name: key, value: item });
    options.trailers = trailers;
  }

  addTrailers(headers: Record<string, string | number | readonly string[]>): void {
    if (this.writableEnded) throw new Error("Cannot add trailers after response end");
    const flat: HpackHeaderField[] = [];
    for (const [name, value] of Object.entries(headers)) {
      const key = name.toLowerCase();
      if (!isValidResponseFieldName(key)) throw new RangeError("Invalid trailer name");
      const items = Array.isArray(value) ? value.map(String) : [String(value)];
      for (const item of items) {
        if (!isValidResponseFieldValue(item)) throw new RangeError("Invalid trailer value");
        flat.push({ name: key, value: item });
      }
    }
    const options = (this.producerOptions ??= {});
    const trailers = options.trailers ?? [];
    options.trailers = [...trailers, ...flat];
  }

  flushHeaders(): void {
    if (this.headersSent) return;
    this.startProducer();
  }

  end(): this;
  end(callback: () => void): this;
  end(chunk: string | Uint8Array, callback?: () => void): this;
  end(chunk: string | Uint8Array, encoding: BufferEncoding, callback?: () => void): this;
  end(
    chunkOrCallback?: string | Uint8Array | (() => void),
    encodingOrCallback?: BufferEncoding | (() => void),
    callback?: () => void,
  ): this {
    const chunk =
      typeof chunkOrCallback === "string" || chunkOrCallback instanceof Uint8Array
        ? chunkOrCallback
        : undefined;
    const encoding = typeof encodingOrCallback === "string" ? encodingOrCallback : undefined;
    const done =
      typeof callback === "function"
        ? callback
        : typeof encodingOrCallback === "function"
          ? encodingOrCallback
          : typeof chunkOrCallback === "function"
            ? chunkOrCallback
            : undefined;

    // Simple `res.end(body)` / `res.end()` uses the single-write coalesced path
    // of sendResponse() without constructing the streaming producer or its
    // async generator. All Node semantics (headersSent, HEAD/204/304, copy
    // contract) are preserved; streaming calls keep the Writable pipeline.
    if (
      !this.producerStarted &&
      (this.pending === undefined || this.pending.length === 0) &&
      this.producerOptions?.trailers === undefined &&
      !this.writableEnded &&
      !this.destroyed
    ) {
      const body =
        chunk === undefined
          ? EMPTY_BODY
          : typeof chunk === "string"
            ? Buffer.from(chunk, encoding)
            : chunk;
      const fields = this.headerEntries?.length ? this.responseFields() : undefined;
      this.headersSent = true;
      this.producerStarted = true;
      try {
        this.session.sendResponse(
          this.stream.headersFrame.streamId,
          this.statusCode,
          this.noBody ? EMPTY_BODY : body,
          fields === undefined ? undefined : { headers: fields },
        );
        super.end(done);
      } catch (error) {
        const failure = error instanceof Error ? error : new Error(String(error));
        this.producerError = failure;
        super.end();
        this.destroy(failure);
        done?.();
      }
      return this;
    }
    if (chunk === undefined) return super.end(done);
    if (encoding !== undefined) return super.end(chunk, encoding, done);
    return super.end(chunk, done);
  }

  _write(
    chunk: Buffer | Uint8Array,
    _encoding: BufferEncoding,
    callback: (error?: Error | null) => void,
  ): void {
    if (this.streamClosed) {
      callback(new Error("Response stream closed"));
      return;
    }
    this.startProducer();
    if (this.noBody) {
      callback();
      return;
    }
    (this.pending ??= []).push({ chunk, callback });
    this.wakeProducer?.();
  }

  _destroy(error: Error | null, callback: (error?: Error | null) => void): void {
    this[COMPAT_PAIR_REGISTRY]?.delete(this.stream.headersFrame.streamId);
    this[COMPAT_PAIR_REGISTRY] = undefined;
    callback(error);
  }

  _final(callback: (error?: Error | null) => void): void {
    if (this.producerStarted) {
      callback();
      return;
    }
    this.startProducer();
    this.wakeProducer?.();
    if (this.producerDone) {
      this.producerDone.then(
        () => callback(),
        (error: unknown) => callback(error instanceof Error ? error : new Error(String(error))),
      );
    } else {
      callback();
    }
  }

  private get noBody(): boolean {
    return this.stream.method === "HEAD" || this.statusCode === 204 || this.statusCode === 304;
  }

  private startProducer(): void {
    if (this.producerStarted) return;
    this.producerStarted = true;
    this.headersSent = true;
    this.once("close", () => {
      this.streamClosed = true;
      this.wakeProducer?.();
    });
    const options = (this.producerOptions ??= {});
    options.headers = this.responseFields();
    const connection = this.session;
    const streamId = this.stream.headersFrame.streamId;
    try {
      if (this.noBody) {
        // HEAD, 204 and 304 terminate the stream inside HEADERS without a DATA frame.
        connection.sendResponse(streamId, this.statusCode, EMPTY_BODY, options);
        this.producerDone = Promise.resolve();
        return;
      }
      this.producerDone = connection.sendResponseStream(
        streamId,
        this.statusCode,
        this.chunkGenerator(),
        options,
      );
      this.producerDone.catch((error: unknown) => {
        this.producerError = error instanceof Error ? error : new Error(String(error));
        this.destroy(this.producerError);
      });
    } catch (error) {
      this.producerError = error instanceof Error ? error : new Error(String(error));
      this.destroy(this.producerError);
    }
  }

  private async *chunkGenerator(): AsyncIterableIterator<Uint8Array> {
    for (;;) {
      const item = this.pending?.shift();
      if (item) {
        try {
          if (this.producerError) throw this.producerError;
          yield item.chunk;
          item.callback();
        } catch (error) {
          item.callback(error instanceof Error ? error : new Error(String(error)));
          throw error;
        }
        continue;
      }
      if (this.writableEnded) return;
      await new Promise<void>((resolve) => {
        this.wakeProducer = resolve;
      });
    }
  }

  private responseFields(): readonly HpackHeaderField[] {
    const fields: HpackHeaderField[] = [];
    if (!this.headerEntries) return fields;
    for (const entry of this.headerEntries) {
      if (Array.isArray(entry.value)) {
        for (const value of entry.value) fields.push({ name: entry.name, value });
      } else {
        fields.push({ name: entry.name, value: entry.value });
      }
    }
    return fields;
  }
}

/** Folds header fields into a Node-style object, optionally into an existing target. */
export function fieldsToObject(
  fields: readonly HpackHeaderField[],
  out: Record<string, string | string[]> = {},
): Record<string, string | string[]> {
  for (const field of fields) {
    const prev = out[field.name];
    if (prev === undefined) out[field.name] = field.value;
    else if (Array.isArray(prev)) prev.push(field.value);
    else out[field.name] = [prev, field.value];
  }
  return out;
}
