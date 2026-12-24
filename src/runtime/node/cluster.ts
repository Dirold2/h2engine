import cluster from "node:cluster";
import type { Worker } from "node:cluster";
import type { NodeHttp2Address, NodeHttp2ServerStatus } from "./server.js";

/** Internal env marker preventing forked workers from forking again. */
export const WORKER_ENV_MARKER = "H2ENGINE_WORKER";

/** IPC message sent by the supervisor to request graceful worker shutdown. */
export interface WorkerShutdownMessage {
  readonly cmd: "h2engine:shutdown";
}

/** IPC message sent by a worker reporting an error. */
export interface WorkerErrorMessage {
  readonly cmd: "h2engine:error";
  readonly message: string;
  readonly code?: string;
}

/** IPC messages sent by workers to the supervisor. */
export type SupervisorMessage = WorkerErrorMessage | { readonly cmd: "h2engine:shutdown-ack" };

interface WorkerRecord {
  readonly worker: Worker;
  ready: boolean;
  acked: boolean;
  exited: boolean;
}

/** Maximum consecutive unexpected exits before the supervisor stops respawning. */
const MAX_RESTARTS = 5;
const BASE_RESTART_DELAY_MS = 100;
const MAX_RESTART_DELAY_MS = 2000;

/** Supervisor callbacks provided by `NodeHttp2Server`. */
export interface ClusterSupervisorCallbacks {
  readonly getStatus: () => NodeHttp2ServerStatus;
  readonly setStatus: (status: NodeHttp2ServerStatus) => void;
  readonly onError: (error: Error) => void;
  readonly onListening: (address: NodeHttp2Address) => void;
  readonly onClose: () => void;
}

/**
 * @ru Супервизор multi-process режима на базе `node:cluster` (SCHED_NONE).
 * @en Multi-process supervisor built on `node:cluster` (SCHED_NONE).
 * The primary process forks workers of the entry script and does not accept
 * connections itself; workers share one listening fd and run independent
 * HTTP/2 protocol state.
 */
export class NodeHttp2ClusterSupervisor {
  private readonly records = new Map<number, WorkerRecord>();
  private readonly desiredWorkers: number;
  private readonly shutdownTimeoutMs: number;
  private readonly callbacks: ClusterSupervisorCallbacks;
  private address: NodeHttp2Address | null = null;
  private listeningNotified = false;
  private listenPromise: Promise<NodeHttp2Address> | undefined;
  private listenResolve: ((address: NodeHttp2Address) => void) | undefined;
  private listenReject: ((error: Error) => void) | undefined;
  private closePromise: Promise<void> | undefined;
  private closeResolve: (() => void) | undefined;
  private restarts = 0;
  private closing = false;
  private bindError: Error | undefined;

  constructor(workers: number, shutdownTimeoutMs: number, callbacks: ClusterSupervisorCallbacks) {
    this.desiredWorkers = workers;
    this.shutdownTimeoutMs = shutdownTimeoutMs;
    this.callbacks = callbacks;
    cluster.schedulingPolicy = cluster.SCHED_NONE;
  }

  get boundAddress(): NodeHttp2Address | null {
    return this.address;
  }

  get activeWorkerCount(): number {
    let count = 0;
    for (const record of this.records.values()) {
      if (!record.exited) count += 1;
    }
    return count;
  }

  start(): Promise<NodeHttp2Address> {
    if (this.listenPromise) return this.listenPromise;
    if (!process.argv[1]) {
      return Promise.reject(
        new Error(
          "h2engine workers > 1 requires an entry script (process.argv[1]) for cluster.fork()",
        ),
      );
    }
    this.listenPromise = new Promise<NodeHttp2Address>((resolve, reject) => {
      this.listenResolve = resolve;
      this.listenReject = reject;
      for (let i = 0; i < this.desiredWorkers; i += 1) this.forkWorker();
    });
    return this.listenPromise;
  }

  shutdown(): Promise<void> {
    if (this.closePromise) return this.closePromise;
    this.closing = true;
    this.closePromise = new Promise<void>((resolve) => {
      this.closeResolve = resolve;
      const timeoutMs = this.shutdownTimeoutMs;
      const timer =
        timeoutMs > 0
          ? setTimeout(() => {
              for (const record of this.records.values()) {
                if (!record.exited) record.worker.kill("SIGKILL");
              }
              this.finishShutdown();
            }, timeoutMs)
          : undefined;
      timer?.unref();
      // Attach cleanup of the timer to shutdown completion without leaking refs.
      const originalFinish = this.closeResolve;
      this.closeResolve = () => {
        if (timer) clearTimeout(timer);
        originalFinish();
      };

      for (const record of this.records.values()) {
        if (record.exited) continue;
        try {
          record.worker.send({ cmd: "h2engine:shutdown" } satisfies WorkerShutdownMessage);
        } catch {
          record.worker.kill("SIGKILL");
        }
      }
      this.checkShutdownComplete();
    });
    return this.closePromise;
  }

  private forkWorker(): void {
    if (this.closing) return;
    const worker = cluster.fork({
      ...process.env,
      [WORKER_ENV_MARKER]: "1",
    });
    const record: WorkerRecord = { worker, ready: false, acked: false, exited: false };
    this.records.set(worker.id, record);

    worker.on("listening", (address: cluster.Address) => {
      record.ready = true;
      setTimeout(() => {
        if (!record.exited) this.restarts = 0;
      }, 5000).unref();
      if (this.address === null) {
        this.address = {
          address: address.address,
          family: address.addressType === 6 ? "IPv6" : "IPv4",
          port: address.port,
        };
      }
      if (this.closing) {
        // A worker that became ready during closing must not accept new connections.
        worker.send({ cmd: "h2engine:shutdown" } satisfies WorkerShutdownMessage);
        return;
      }
      this.checkAllReady();
    });

    worker.on("message", (message: unknown) => {
      if (typeof message !== "object" || message === null) return;
      const value = message as Partial<SupervisorMessage>;
      if (value.cmd === "h2engine:shutdown-ack") {
        record.acked = true;
        // The IPC channel itself keeps a finished worker alive; disconnect it
        // so graceful shutdown completes instead of hitting the SIGKILL deadline.
        if (record.ready) {
          try {
            worker.disconnect();
          } catch {
            worker.kill("SIGKILL");
          }
        }
      } else if (value.cmd === "h2engine:error") {
        const error = new Error(value.message ?? "Worker error") as Error & { code?: string };
        error.code = value.code;
        this.callbacks.onError(error);
        if (!this.listeningNotified && this.bindError === undefined) {
          this.bindError = error;
          this.listenReject?.(error);
          this.listenReject = undefined;
          this.listenResolve = undefined;
          this.closing = true;
          for (const other of this.records.values()) {
            if (!other.exited) other.worker.kill("SIGKILL");
          }
          this.finishShutdown("idle");
        }
      }
      this.checkShutdownComplete();
    });

    worker.on("error", (error: Error) => {
      this.callbacks.onError(error);
    });

    worker.on("exit", (code: number | null, signal: string | null) => {
      const wasClosing = this.closing;
      record.exited = true;
      this.checkShutdownComplete();
      if (wasClosing) return;
      const error = new Error(
        `h2engine worker ${worker.process.pid ?? worker.id} exited (code=${code}, signal=${signal})`,
      );
      this.callbacks.onError(error);
      if (this.callbacks.getStatus() !== "listening" && !this.listeningNotified) {
        // A worker died before the server ever became ready: fail listen() fast.
        this.listenReject?.(error);
        this.listenReject = undefined;
        this.listenResolve = undefined;
        this.closing = true;
        this.finishShutdown();
        return;
      }
      this.scheduleRestart();
    });
  }

  private checkAllReady(): void {
    if (this.closing || this.listeningNotified || this.address === null) return;
    let ready = 0;
    let live = 0;
    for (const record of this.records.values()) {
      if (record.exited) continue;
      live += 1;
      if (record.ready) ready += 1;
    }
    if (live !== this.desiredWorkers || ready !== this.desiredWorkers) return;
    this.listeningNotified = true;
    this.callbacks.onListening(this.address);
    this.listenResolve?.(this.address);
    this.listenResolve = undefined;
    this.listenReject = undefined;
  }

  private checkShutdownComplete(): void {
    if (!this.closing) return;
    for (const record of this.records.values()) {
      if (!record.exited || (!record.acked && record.ready)) return;
    }
    this.finishShutdown();
  }

  private finishShutdown(finalStatus: NodeHttp2ServerStatus = "closed"): void {
    if (!this.closing) return;
    this.closing = false;
    this.callbacks.setStatus(finalStatus);
    if (finalStatus === "closed") this.callbacks.onClose();
    this.closeResolve?.();
    this.closeResolve = undefined;
  }

  private scheduleRestart(): void {
    if (this.closing) return;
    this.restarts += 1;
    const delay = Math.min(BASE_RESTART_DELAY_MS * 2 ** (this.restarts - 1), MAX_RESTART_DELAY_MS);
    setTimeout(() => {
      if (this.closing) return;
      if (this.restarts > MAX_RESTARTS) {
        const error = new Error(
          `h2engine worker restart limit exceeded (${MAX_RESTARTS} consecutive restarts)`,
        );
        this.callbacks.onError(error);
        this.listenReject?.(error);
        this.listenReject = undefined;
        this.listenResolve = undefined;
        this.closing = true;
        this.callbacks.setStatus("closed");
        this.callbacks.onClose();
        this.closeResolve?.();
        this.closeResolve = undefined;
        return;
      }
      this.forkWorker();
    }, delay).unref();
  }
}

/** True when the current process is a forked h2engine worker. */
export function isWorkerProcess(): boolean {
  return process.env[WORKER_ENV_MARKER] === "1";
}

/** Installs the worker-side IPC shutdown handler. Returns a disposer. */
export function installWorkerShutdownHandler(shutdown: () => Promise<void>): () => void {
  let shuttingDown = false;
  const onMessage = (message: unknown): void => {
    if (typeof message !== "object" || message === null) return;
    if ((message as Partial<WorkerShutdownMessage>).cmd !== "h2engine:shutdown") return;
    if (shuttingDown) return;
    shuttingDown = true;
    void shutdown().then(
      () => process.send?.({ cmd: "h2engine:shutdown-ack" } satisfies SupervisorMessage),
      (error: unknown) => {
        process.send?.({
          cmd: "h2engine:error",
          message: error instanceof Error ? error.message : String(error),
        } satisfies SupervisorMessage);
        process.send?.({ cmd: "h2engine:shutdown-ack" } satisfies SupervisorMessage);
      },
    );
  };
  process.on("message", onMessage);
  return () => process.off("message", onMessage);
}
