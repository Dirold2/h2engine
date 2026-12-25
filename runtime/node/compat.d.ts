import { Readable, Writable } from "node:stream";
import type { Socket } from "node:net";
import type { HpackHeaderField } from "../../hpack/types.js";
import type { Http2Frame } from "../../frame/types.js";
import type { Http2BodyQueue } from "../../stream/body.js";
import type { NodeHttp2Connection } from "./connection.js";
import type { NodeHttp2Request } from "./connection.js";
/** @internal Marks that a compat stream's initial header block has already been dispatched. */
export declare const COMPAT_TRAILERS_OPENED: unique symbol;
/** Node-compatible facade for an inbound HTTP/2 request stream. */
export declare class Http2ServerRequest extends Readable {
    readonly httpVersion = "2.0";
    readonly httpVersionMajor = 2;
    readonly httpVersionMinor = 0;
    readonly method: string;
    readonly url: string;
    readonly authority: string | undefined;
    readonly scheme: string | undefined;
    readonly trailers: Record<string, string | string[]>;
    /** @internal Set when the initial headers block has been delivered, so later fields are trailers. */
    [COMPAT_TRAILERS_OPENED]: boolean;
    readonly stream: Http2ServerRequest;
    readonly session: NodeHttp2Connection;
    readonly socket: Socket;
    complete: boolean;
    aborted: boolean;
    private readonly body;
    private readonly headerFields;
    private readonly frame;
    private responseValue;
    private wakeRead;
    private headersValue;
    /** Node-style lowercase header map, built on first access. */
    get headers(): Record<string, string | string[]>;
    /** Flat [name, value, ...] list of request header fields, built on demand. */
    get rawHeaders(): string[];
    /** Node HTTP/2 compatibility alias: `req.connection` refers to the bound socket. */
    get connection(): Socket;
    /** Flat `[name, value, ...]` list of received trailers, matching Node's `rawTrailers`. */
    get rawTrailers(): string[];
    /** Response associated with this stream (Node `Http2Stream.res` compatibility). */
    get res(): Http2ServerResponse;
    set res(value: Http2ServerResponse);
    /** Node-compatible stream timeout; returns the request facade. */
    setTimeout(msecs: number, callback?: () => void): this;
    /** Explicit request destruction releases the shared stream timeout. */
    destroy(error?: Error | null): this;
    constructor(request: NodeHttp2Request, body: Http2BodyQueue | undefined, connection: NodeHttp2Connection, frame: Http2Frame);
    _read(): void;
    /** Discards unread body bytes while restoring connection flow-control credit. */
    discardBody(): void;
    /** Inbound HEADERS frame that opened this stream (for compat `stream` listeners). */
    get headersFrame(): Http2Frame;
}
/** @internal Server-owned registry key for compat request/response pair cleanup. */
export declare const COMPAT_PAIR_REGISTRY: unique symbol;
/** Node-compatible facade for an outbound HTTP/2 response stream. */
export declare class Http2ServerResponse extends Writable {
    readonly stream: Http2ServerRequest;
    readonly session: NodeHttp2Connection;
    readonly socket: Socket;
    statusCode: number;
    statusMessage: string;
    headersSent: boolean;
    /** Node HTTP/2 compatibility alias: `res.connection` refers to the bound socket. */
    get connection(): Socket;
    /** Node compatibility alias: `true` once `end()` has been called. */
    get finished(): boolean;
    private headerEntries;
    private producerOptions;
    private producerStarted;
    private producerDone;
    private pending;
    private wakeProducer;
    private producerError;
    private streamClosed;
    private timeoutArm;
    private timeoutGeneration;
    private timeoutDuration;
    private timeoutCallback;
    private timeoutReporter;
    /** @internal Set by the server adapter; deleted once on terminal destroy. */
    [COMPAT_PAIR_REGISTRY]: {
        delete(streamId: number): boolean;
    } | undefined;
    constructor(request: Http2ServerRequest, connection: NodeHttp2Connection);
    /** Node-compatible response timeout. The response method intentionally returns void. */
    setTimeout(msecs: number, callback?: () => void): void;
    /**
     * Emits Node's TimeoutOverflowWarning without letting a throwing `warning`
     * listener escape as an uncaughtException. `process.emitWarning` schedules
     * `process.emit('warning')` on nextTick, where a listener throw cannot be
     * caught synchronously; emitting on nextTick directly keeps the same nextTick
     * delivery timing and the default printer (which is installed first).
     * Like `EventEmitter.emit()`, listener traversal stops at the first throwing
     * listener, so warnings are not guaranteed to reach listeners registered after
     * one that throws; the throw is routed to the guarded timeout error reporter.
     */
    private emitOverflowWarning;
    /** @internal Handles a normal HTTP/2 terminal transition without aborting Writable finish. */
    onHttp2StreamClosed(): void;
    /** @internal Refreshes the shared timeout after qualifying stream activity. */
    refreshStreamTimeout(): void;
    /** @internal Idempotently releases timeout state and its server reference. */
    clearStreamTimeout(): void;
    /** @internal Drops the server reporter reference during terminal teardown. */
    clearTimeoutErrorReporter(): void;
    /** @internal Binds the server's non-throwing error reporter. */
    setTimeoutErrorReporter(reporter: (error: Error) => void): void;
    private armStreamTimeout;
    private reportTimeoutError;
    setHeader(name: string, value: string | number | readonly string[]): this;
    getHeader(name: string): string | number | string[] | undefined;
    getHeaders(): Record<string, string | string[]>;
    getHeaderNames(): string[];
    appendHeader(name: string, value: string | number | readonly string[]): this;
    hasHeader(name: string): boolean;
    removeHeader(name: string): this;
    writeHead(statusCode: number, headers?: Record<string, string | number | readonly string[]>): this;
    /** Node-compatible single-trailer setter; a no-op after `end()`, matching node:http2. */
    setTrailer(name: string, value: string | number | readonly string[]): void;
    addTrailers(headers: Record<string, string | number | readonly string[]>): void;
    flushHeaders(): void;
    end(): this;
    end(callback: () => void): this;
    end(chunk: string | Uint8Array, callback?: () => void): this;
    end(chunk: string | Uint8Array, encoding: BufferEncoding, callback?: () => void): this;
    _write(chunk: Buffer | Uint8Array, _encoding: BufferEncoding, callback: (error?: Error | null) => void): void;
    _destroy(error: Error | null, callback: (error?: Error | null) => void): void;
    _final(callback: (error?: Error | null) => void): void;
    private get noBody();
    private startProducer;
    private chunkGenerator;
    private responseFields;
}
/** Folds header fields into a Node-style object, optionally into an existing target. */
export declare function fieldsToObject(fields: readonly HpackHeaderField[], out?: Record<string, string | string[]>): Record<string, string | string[]>;
//# sourceMappingURL=compat.d.ts.map