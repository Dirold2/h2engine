import { EventEmitter } from "node:events";
import cluster from "node:cluster";
import { createServer } from "node:net";
import type { Server, Socket } from "node:net";
import { createServer as createTlsServer } from "node:tls";
import type { TlsOptions, TLSSocket } from "node:tls";
import { DEFAULT_MAX_FRAME_SIZE } from "../../constants.js";
import type { Http2Frame } from "../../frame/types.js";
import type { Http2Setting } from "../../frame/control.js";
import { encodeSettings, Http2SettingId } from "../../frame/control.js";
import type { DecodedHeaderBlock } from "../../connection/header-block.js";
import type { NodeHttp2Request } from "./connection.js";
import { EMPTY_BODY, enableZeroCopyRequestBody, NodeHttp2Connection } from "./connection.js";
import {
  COMPAT_PAIR_REGISTRY,
  COMPAT_TRAILERS_OPENED,
  fieldsToObject,
  Http2ServerRequest,
  Http2ServerResponse,
} from "./compat.js";
import {
  installWorkerShutdownHandler,
  isWorkerProcess,
  NodeHttp2ClusterSupervisor,
} from "./cluster.js";

export interface NodeHttp2ServerOptions {
  /** @ru Завершённый валидный запрос без сохранения тела. @en Complete validated request; body bytes are not retained. */
  readonly onRequest?: (request: NodeHttp2Request, connection: NodeHttp2Connection) => void;
  /**
   * @ru Потоковый запрос: тело читается по частям по мере поступления DATA.
   * @en Called after the opening headers; the body is delivered incrementally.
   */
  readonly onRequestStream?: (
    request: NodeHttp2Request,
    body: AsyncIterable<Uint8Array>,
    connection: NodeHttp2Connection,
  ) => void;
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
    session: NodeHttp2Connection,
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
export class NodeHttp2Server extends EventEmitter<NodeHttp2ServerEventMap> {
  private readonly server: Server | undefined;
  private readonly supervisor: NodeHttp2ClusterSupervisor | undefined;
  private readonly connections = new Set<NodeHttp2Connection>();
  private readonly serverSettings: readonly Http2Setting[];
  private readonly maxInboundFrameSize: number;
  private statusValue: NodeHttp2ServerStatus = "idle";
  private closePromise: Promise<void> | undefined;
  private shutdownRequested = false;
  private listenCallback: (() => void) | undefined;

  constructor(private readonly options: NodeHttp2ServerOptions) {
    super();
    validateOptions(options);
    const configuredFrameSize = options.settings
      ?.filter((setting) => setting.id === Http2SettingId.MAX_FRAME_SIZE)
      .at(-1)?.value;
    if (
      options.maxFrameSize !== undefined &&
      configuredFrameSize !== undefined &&
      options.maxFrameSize !== configuredFrameSize
    ) {
      throw new RangeError(
        "maxFrameSize must match SETTINGS_MAX_FRAME_SIZE when both are provided",
      );
    }
    this.maxInboundFrameSize =
      configuredFrameSize ?? options.maxFrameSize ?? DEFAULT_MAX_FRAME_SIZE;
    const settings = [
      ...(options.settings ?? [{ id: Http2SettingId.MAX_CONCURRENT_STREAMS, value: 100 }]),
    ];
    if (options.maxFrameSize !== undefined && configuredFrameSize === undefined) {
      settings.push({ id: Http2SettingId.MAX_FRAME_SIZE, value: options.maxFrameSize });
    }
    this.serverSettings = settings;
    const supervisorMode =
      options.workers !== undefined &&
      options.workers > 1 &&
      cluster.isPrimary &&
      !isWorkerProcess();
    if (supervisorMode) {
      this.supervisor = new NodeHttp2ClusterSupervisor(
        options.workers!,
        options.shutdownTimeoutMs ?? 30_000,
        {
          getStatus: () => this.statusValue,
          setStatus: (status) => {
            this.statusValue = status;
          },
          onError: (error) => this.reportError(error),
          onListening: () => {
            this.statusValue = "listening";
            this.safeEmit("listening");
            this.listenCallback?.();
          },
          onClose: () => {
            this.statusValue = "closed";
            this.closePromise = undefined;
            this.safeEmit("close");
          },
        },
      );
      return;
    }
    this.server = options.tls
      ? createTlsServer(buildTlsOptions(options.tls), (socket: TLSSocket) =>
          this.acceptSecure(socket),
        )
      : createServer((socket: Socket) => this.accept(socket));
    this.server.on("error", (error: Error) => {
      this.reportError(error);
      if (isWorkerProcess() && process.send) {
        process.send({
          cmd: "h2engine:error",
          message: error.message,
          code: (error as NodeJS.ErrnoException).code,
        });
      }
    });
    if (options.tls) {
      this.server.on("tlsClientError", (error: Error) => this.reportError(error));
    }
    if (isWorkerProcess()) {
      installWorkerShutdownHandler(() => {
        this.shutdownRequested = true;
        return this.close();
      });
    }
  }

  /** Current lifecycle status: `idle`, `listening`, `closing`, or `closed`. */
  get status(): NodeHttp2ServerStatus {
    return this.statusValue;
  }

  get listening(): boolean {
    return this.statusValue === "listening";
  }

  get closing(): boolean {
    return this.statusValue === "closing";
  }

  get closed(): boolean {
    return this.statusValue === "closed";
  }

  get connectionCount(): number {
    return this.connections.size;
  }

  /** Number of active cluster workers; 1 in single-process mode. */
  get workerCount(): number {
    return this.supervisor?.activeWorkerCount ?? 1;
  }

  /** Node-compatible `address()` method; returns null when not listening. */
  address(): NodeHttp2Address | null {
    if (this.supervisor) return this.supervisor.boundAddress;
    const address = this.server?.address();
    if (address === undefined || address === null || typeof address === "string") return null;
    return {
      address: address.address,
      family: address.family,
      port: address.port,
    };
  }

  listen(): Promise<NodeHttp2Address>;
  listen(port: number, host?: string, callback?: () => void): this;
  listen(port: number, callback?: () => void): this;
  listen(options: NodeHttp2ListenOptions, callback?: () => void): this;
  listen(
    portOrOptions?: number | NodeHttp2ListenOptions,
    hostOrCallback?: string | (() => void),
    callback?: () => void,
  ): Promise<NodeHttp2Address> | this {
    const promiseStyle = portOrOptions === undefined;
    let port = this.options.port;
    let host = this.options.host ?? "127.0.0.1";
    let backlog = this.options.backlog;
    let nodeCallback: (() => void) | undefined;

    if (typeof portOrOptions === "number") {
      port = portOrOptions;
      if (typeof hostOrCallback === "string") {
        host = hostOrCallback;
        nodeCallback = callback;
      } else {
        nodeCallback = hostOrCallback;
      }
    } else if (portOrOptions !== undefined) {
      port = portOrOptions.port ?? port;
      host = portOrOptions.host ?? host;
      backlog = portOrOptions.backlog ?? backlog;
      nodeCallback = hostOrCallback as (() => void) | undefined;
    }

    const rejectAlreadyListening = (): Error => {
      const error = new Error(
        "Listen method has been called more than once without closing",
      ) as Error & {
        code?: string;
      };
      error.code = "ERR_SERVER_ALREADY_LISTEN";
      return error;
    };

    if (this.statusValue === "listening" || this.statusValue === "closing") {
      if (promiseStyle) return Promise.reject(rejectAlreadyListening());
      throw rejectAlreadyListening();
    }

    if (this.supervisor) {
      this.listenCallback = nodeCallback;
      const promise = this.supervisor.start();
      if (promiseStyle) return promise;
      promise.catch(() => {});
      return this;
    }

    if (this.shutdownRequested || this.server === undefined) {
      const error = new Error("Server is shutting down");
      if (promiseStyle) return Promise.reject(error);
      throw error;
    }

    const server = this.server;
    const promise = new Promise<NodeHttp2Address>((resolve, reject) => {
      const onListenError = (error: Error): void => {
        server.off("listening", onListen);
        reject(error);
      };
      const onListen = (): void => {
        server.off("error", onListenError);
        this.statusValue = "listening";
        const address = this.address();
        if (address === null) {
          reject(new Error("Node did not return a TCP address for the HTTP/2 server"));
          return;
        }
        this.safeEmit("listening");
        nodeCallback?.();
        resolve(address);
      };
      server.once("error", onListenError);
      server.once("listening", onListen);
      server.listen({ host, port, backlog });
    });

    if (promiseStyle) return promise;
    promise.catch(() => {});
    return this;
  }

  /**
   * Stops accepting new TCP connections, sends GOAWAY(NO_ERROR) to current
   * connections, and resolves after Node closes the listener and sockets.
   */
  close(): Promise<void>;
  close(callback: (error?: Error) => void): this;
  close(callback?: (error?: Error) => void): Promise<void> | this {
    if (callback !== undefined) {
      if (this.statusValue !== "listening" && this.statusValue !== "closing") {
        const error = new Error("Server is not running") as Error & { code?: string };
        error.code = "ERR_SERVER_NOT_RUNNING";
        queueMicrotask(() => {
          this.safeEmit("close");
          callback(error);
        });
        return this;
      }
      void this.beginClose().then(
        () => callback(),
        (error: unknown) => callback(error instanceof Error ? error : new Error(String(error))),
      );
      return this;
    }
    if (this.statusValue !== "listening" && this.statusValue !== "closing") {
      return Promise.resolve();
    }
    return this.beginClose();
  }

  private beginClose(): Promise<void> {
    if (this.closePromise) return this.closePromise;
    this.statusValue = "closing";
    if (this.supervisor) {
      this.closePromise = this.supervisor.shutdown().then(() => {
        this.closePromise = undefined;
      });
      return this.closePromise;
    }
    const server = this.server;
    if (server === undefined) return Promise.resolve();
    for (const connection of this.connections) connection.close();

    this.closePromise = new Promise<void>((resolve, reject) => {
      const timeoutMs = this.options.shutdownTimeoutMs ?? 30_000;
      const shutdownTimer =
        timeoutMs > 0
          ? setTimeout(() => {
              const error = new Error(`HTTP/2 graceful shutdown exceeded ${timeoutMs}ms`);
              for (const connection of this.connections) connection.destroy(error);
            }, timeoutMs)
          : undefined;
      shutdownTimer?.unref();

      server.close((error?: Error) => {
        if (shutdownTimer) clearTimeout(shutdownTimer);
        // Half-closed sockets may still await the peer's FIN after the listener
        // is gone; release them so no connection state or handlers are retained.
        for (const connection of this.connections) connection.destroy();
        this.connections.clear();
        this.statusValue = "closed";
        this.closePromise = undefined;
        this.safeEmit("close");
        if (error) reject(error);
        else resolve();
      });
    });
    return this.closePromise;
  }

  private safeEmit<K extends keyof NodeHttp2ServerEventMap>(
    event: K,
    ...args: NodeHttp2ServerEventMap[K]
  ): void {
    if (event === "error" && this.listenerCount("error") === 0) return;
    const emit = this.emit.bind(this) as <T extends keyof NodeHttp2ServerEventMap>(
      name: T,
      ...values: NodeHttp2ServerEventMap[T]
    ) => boolean;
    if (event !== "error") {
      emit(event, ...args);
      return;
    }
    try {
      emit(event, ...args);
    } catch (error) {
      try {
        console.error("h2engine: error listener threw while reporting an error", error);
      } catch {
        // Last-resort reporting is deliberately non-recursive and best-effort.
      }
    }
  }

  private reportError(error: Error): void {
    try {
      this.options.onError?.(error);
    } catch {
      // User error handlers must not crash the server.
    }
    this.safeEmit("error", error);
  }

  /** Rejects TLS connections that did not negotiate ALPN `h2` before any HTTP/2 bytes are written. */
  private acceptSecure(socket: TLSSocket): void {
    if (socket.alpnProtocol !== "h2") {
      this.options.onError?.(
        new Error(`TLS ALPN negotiated '${socket.alpnProtocol || "none"}', expected 'h2'`),
      );
      socket.destroy();
      return;
    }
    this.accept(socket);
  }

  private accept(socket: Socket): void {
    // Nagle coalescing interacts badly with the peer's delayed ACK and can add
    // ~40ms to a request split across HEADERS and DATA writes (RFC 9113 §10.5).
    socket.setNoDelay(true);
    // Compat listeners are installed before listen() (documented contract);
    // snapshot the dispatch mode once per connection instead of per request.
    const hasRequest = this.listenerCount("request") > 0;
    const hasStream = this.listenerCount("stream") > 0;
    const compat = hasRequest || hasStream;
    const compatStreams = compat ? new Map<number, Http2ServerResponse>() : undefined;
    let connection: NodeHttp2Connection;
    connection = new NodeHttp2Connection(socket, {
      settings: this.serverSettings,
      maxInboundFrameSize: this.maxInboundFrameSize,
      maxHeaderBlockSize: this.options.maxHeaderBlockSize,
      maxClosedStreams: this.options.maxClosedStreams,
      maxRequestBodyBufferBytes: this.options.maxRequestBodyBufferBytes,
      onRequest: compat ? undefined : this.options.onRequest,
      onRequestStream: compat
        ? (request, body, current) => {
            const frame = current.lastHeadersFrame;
            const req = new Http2ServerRequest(
              request,
              body === EMPTY_BODY
                ? undefined
                : (body as import("../../stream/body.js").Http2BodyQueue),
              current,
              frame,
            );
            const res = new Http2ServerResponse(req, current);
            res.setTimeoutErrorReporter((error) => this.reportError(error));
            const pairs = compatStreams!;
            req.res = res;
            pairs.set(request.streamId, res);
            if (body !== EMPTY_BODY) res.once("finish", () => req.discardBody());
            res[COMPAT_PAIR_REGISTRY] = pairs;
            if (hasStream) {
              this.emit("stream", req, streamHeadersObject(request), frame.flags, connection);
            }
            this.emit("request", req, res);
          }
        : this.options.onRequestStream,

      onCompatStreamClose: compat
        ? (streamId, reason) => {
            const response = compatStreams!.get(streamId);
            if (!response) return;
            if (reason === "end-stream") response.onHttp2StreamClosed();
            else response.destroy();
            compatStreams!.delete(streamId);
          }
        : undefined,
      onCompatStreamActivity: compat
        ? (streamId) => compatStreams!.get(streamId)?.refreshStreamTimeout()
        : undefined,
      onStreamAbort: compat
        ? (streamId) => {
            const pairs = compatStreams!;
            const response = pairs.get(streamId);
            if (response) {
              response.destroy();
              pairs.delete(streamId);
            }
          }
        : undefined,
      onHeaders: compat
        ? (block, current) => {
            const pairs = compatStreams!;
            const response = pairs.get(block.streamId);
            if (response) {
              const request = response.stream;
              if (request[COMPAT_TRAILERS_OPENED]) {
                for (const [name, value] of Object.entries(fieldsToObject(block.headers))) {
                  request.trailers[name] = value;
                }
              } else {
                request[COMPAT_TRAILERS_OPENED] = true;
              }
            }
            this.options.onHeaders?.(block, current);
          }
        : this.options.onHeaders,
      onFrame: this.options.onFrame,
      onError: this.options.onError,
      onClose: (current) => {
        if (compatStreams) {
          for (const response of compatStreams.values()) response.destroy();
          compatStreams.clear();
        }
        this.connections.delete(current);
      },
    });

    if (compat) enableZeroCopyRequestBody(connection);
    this.connections.add(connection);
    try {
      this.options.onConnection?.(connection);
    } catch (error) {
      this.options.onError?.(asError(error), connection);
      connection.destroy(asError(error));
    }
  }
}

function validateOptions(options: NodeHttp2ServerOptions): void {
  if (
    options.maxHeaderBlockSize !== undefined &&
    (!Number.isSafeInteger(options.maxHeaderBlockSize) || options.maxHeaderBlockSize < 0)
  ) {
    throw new RangeError("maxHeaderBlockSize must be a non-negative safe integer");
  }
  if (
    options.maxClosedStreams !== undefined &&
    (!Number.isSafeInteger(options.maxClosedStreams) || options.maxClosedStreams < 0)
  ) {
    throw new RangeError("maxClosedStreams must be a non-negative safe integer");
  }
  if (
    options.maxRequestBodyBufferBytes !== undefined &&
    (!Number.isSafeInteger(options.maxRequestBodyBufferBytes) ||
      options.maxRequestBodyBufferBytes < 0)
  ) {
    throw new RangeError("maxRequestBodyBufferBytes must be a non-negative safe integer");
  }
  if (!Number.isInteger(options.port) || options.port < 0 || options.port > 65_535) {
    throw new RangeError("port must be an integer between 0 and 65535");
  }
  if (
    options.shutdownTimeoutMs !== undefined &&
    (!Number.isInteger(options.shutdownTimeoutMs) || options.shutdownTimeoutMs < 0)
  ) {
    throw new RangeError("shutdownTimeoutMs must be a non-negative integer");
  }
  if (
    options.maxFrameSize !== undefined &&
    (!Number.isInteger(options.maxFrameSize) ||
      options.maxFrameSize < DEFAULT_MAX_FRAME_SIZE ||
      options.maxFrameSize > 16_777_215)
  ) {
    throw new RangeError("maxFrameSize must be between 16384 and 16777215");
  }
  if (
    options.workers !== undefined &&
    (!Number.isInteger(options.workers) || options.workers < 1 || options.workers > 64)
  ) {
    throw new RangeError("workers must be an integer between 1 and 64");
  }
  if (options.settings) {
    if (options.settings.some((setting) => setting.id === Http2SettingId.ENABLE_PUSH)) {
      throw new TypeError("An HTTP/2 server must not send SETTINGS_ENABLE_PUSH");
    }
    // Reuse the protocol codec as the single source of SETTINGS validation.
    encodeSettings(options.settings);
  }
  if (options.tls?.ALPNProtocols?.some((protocol) => typeof protocol !== "string" || !protocol)) {
    throw new TypeError("ALPNProtocols must contain non-empty strings");
  }
}

function buildTlsOptions(options: NodeHttp2TlsOptions): TlsOptions {
  const { ALPNProtocols, ...rest } = options;
  return {
    ...rest,
    ALPNProtocols: ["h2", ...(ALPNProtocols ?? []).filter((protocol) => protocol !== "h2")],
  };
}

function asError(error: unknown): Error {
  return error instanceof Error ? error : new Error(String(error));
}

function streamHeadersObject(request: NodeHttp2Request): Record<string, string | string[]> {
  const out: Record<string, string | string[]> = { ":method": request.method };
  if (request.scheme !== undefined) out[":scheme"] = request.scheme;
  if (request.authority !== undefined) out[":authority"] = request.authority;
  if (request.path !== undefined) out[":path"] = request.path;
  return fieldsToObject(request.headers, out);
}
