import { EventEmitter } from "node:events";
import type { TlsOptions } from "node:tls";
import type { Http2Frame } from "../../frame/types.js";
import type { Http2Setting } from "../../frame/control.js";
import type { DecodedHeaderBlock } from "../../connection/header-block.js";
import type { NodeHttp2Request } from "./connection.js";
import { NodeHttp2Connection } from "./connection.js";
import { Http2ServerRequest, Http2ServerResponse } from "./compat.js";
export interface NodeHttp2ServerOptions {
    /** @ru Завершённый валидный запрос без сохранения тела. @en Complete validated request; body bytes are not retained. */
    readonly onRequest?: (request: NodeHttp2Request, connection: NodeHttp2Connection) => void;
    /**
     * @ru Потоковый запрос: тело читается по частям по мере поступления DATA.
     * @en Called after the opening headers; the body is delivered incrementally.
     */
    readonly onRequestStream?: (request: NodeHttp2Request, body: AsyncIterable<Uint8Array>, connection: NodeHttp2Connection) => void;
    /** @ru Лимит буфера тела запроса на поток, 64 KiB по умолчанию. @en Per-stream request body buffer cap; defaults to 64 KiB. */
    readonly maxRequestBodyBufferBytes?: number;
    /** Bind address. Defaults to 127.0.0.1 to avoid accidental public exposure. */
    readonly host?: string;
    /** TCP port. Use 0 to let the operating system select an available port. */
    readonly port: number;
    readonly backlog?: number;
    /** Settings sent in the server connection preface. */
    readonly settings?: readonly Http2Setting[];
    /** Maximum inbound frame payload accepted from the peer. */
    readonly maxFrameSize?: number;
    /**
     * Maximum time graceful shutdown waits for active streams before destroying
     * remaining sockets. Set to 0 to disable the force-close deadline.
     * Defaults to 30 seconds.
     */
    readonly shutdownTimeoutMs?: number;
    readonly onConnection?: (connection: NodeHttp2Connection) => void;
    /** @ru Лимит сжатого блока, по умолчанию 64 KiB; максимум 1024 фрагмента. @en Compressed block byte limit; defaults to 64 KiB, with at most 1024 fragments. */
    readonly maxHeaderBlockSize?: number;
    /** @ru Максимум закрытых потоков в истории соединения. @en Maximum retained closed-stream records; defaults to 128. */
    readonly maxClosedStreams?: number;
    /** @ru Блок полей после проверки HTTP-семантики; исключает отклонённые потоки. @en Decoded fields after HTTP semantic validation; excludes refused/discarded streams. */
    readonly onHeaders?: (block: DecodedHeaderBlock, connection: NodeHttp2Connection) => void;
    readonly onFrame?: (frame: Http2Frame, connection: NodeHttp2Connection) => void;
    readonly onError?: (error: Error, connection?: NodeHttp2Connection) => void;
    /** @ru Настройки TLS; при указании включается HTTPS с ALPN `h2`. @en TLS options; when set, enables HTTPS with ALPN `h2`. */
    readonly tls?: NodeHttp2TlsOptions;
    /**
     * @ru Число worker-процессов через `node:cluster` (SCHED_NONE); 1 или без значения — один процесс.
     * @en Number of `node:cluster` workers (SCHED_NONE); 1 or omitted keeps the single-process mode.
     * User entry-script code must be safe to execute in every worker process.
     */
    readonly workers?: number;
}
export interface NodeHttp2TlsOptions extends Omit<TlsOptions, "ALPNProtocols"> {
    /** @ru Дополнительные ALPN-протоколы; `h2` всегда объявляется первым. @en Additional ALPN protocols; `h2` is always advertised first. */
    readonly ALPNProtocols?: readonly string[];
}
export interface NodeHttp2Address {
    readonly address: string;
    readonly family: string;
    readonly port: number;
}
/** Server lifecycle state. */
export type NodeHttp2ServerStatus = "idle" | "listening" | "closing" | "closed";
/** Node-compatible listen options accepted by `NodeHttp2Server.listen()`. */
export interface NodeHttp2ListenOptions {
    readonly port?: number;
    readonly host?: string;
    readonly backlog?: number;
}
/** Typed events emitted by `NodeHttp2Server`. */
export interface NodeHttp2ServerEventMap {
    listening: [];
    close: [];
    error: [error: Error];
    request: [request: Http2ServerRequest, response: Http2ServerResponse];
    stream: [
        stream: Http2ServerRequest,
        headers: Record<string, string | string[]>,
        flags: number,
        session: NodeHttp2Connection
    ];
}
/**
 * Minimal HTTP/2 server over Node's TCP or TLS sockets.
 * It deliberately does not use node:http2. When `tls` is configured, TLS
 * termination happens before the connection reaches the HTTP/2 layer and
 * only connections negotiating ALPN `h2` are accepted.
 * Installing "request" or "stream" listeners before accepting connections
 * enables the Node-compatible request/response facade; otherwise the
 * low-level `onRequest` / `onRequestStream` options are used.
 */
export declare class NodeHttp2Server extends EventEmitter<NodeHttp2ServerEventMap> {
    private readonly options;
    private readonly server;
    private readonly supervisor;
    private readonly connections;
    private readonly serverSettings;
    private readonly maxInboundFrameSize;
    private statusValue;
    private closePromise;
    private shutdownRequested;
    private listenCallback;
    constructor(options: NodeHttp2ServerOptions);
    /** Current lifecycle status: `idle`, `listening`, `closing`, or `closed`. */
    get status(): NodeHttp2ServerStatus;
    get listening(): boolean;
    get closing(): boolean;
    get closed(): boolean;
    get connectionCount(): number;
    /** Number of active cluster workers; 1 in single-process mode. */
    get workerCount(): number;
    /** Node-compatible `address()` method; returns null when not listening. */
    address(): NodeHttp2Address | null;
    listen(): Promise<NodeHttp2Address>;
    listen(port: number, host?: string, callback?: () => void): this;
    listen(port: number, callback?: () => void): this;
    listen(options: NodeHttp2ListenOptions, callback?: () => void): this;
    /**
     * Stops accepting new TCP connections, sends GOAWAY(NO_ERROR) to current
     * connections, and resolves after Node closes the listener and sockets.
     */
    close(): Promise<void>;
    close(callback: (error?: Error) => void): this;
    private beginClose;
    private safeEmit;
    private reportError;
    /** Rejects TLS connections that did not negotiate ALPN `h2` before any HTTP/2 bytes are written. */
    private acceptSecure;
    private accept;
}
//# sourceMappingURL=server.d.ts.map