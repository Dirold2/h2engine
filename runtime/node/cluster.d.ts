import type { NodeHttp2Address, NodeHttp2ServerStatus } from "./server.js";
/** Internal env marker preventing forked workers from forking again. */
export declare const WORKER_ENV_MARKER = "H2ENGINE_WORKER";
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
export type SupervisorMessage = WorkerErrorMessage | {
    readonly cmd: "h2engine:shutdown-ack";
};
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
export declare class NodeHttp2ClusterSupervisor {
    private readonly records;
    private readonly desiredWorkers;
    private readonly shutdownTimeoutMs;
    private readonly callbacks;
    private address;
    private listeningNotified;
    private listenPromise;
    private listenResolve;
    private listenReject;
    private closePromise;
    private closeResolve;
    private restarts;
    private closing;
    private bindError;
    constructor(workers: number, shutdownTimeoutMs: number, callbacks: ClusterSupervisorCallbacks);
    get boundAddress(): NodeHttp2Address | null;
    get activeWorkerCount(): number;
    start(): Promise<NodeHttp2Address>;
    shutdown(): Promise<void>;
    private forkWorker;
    private checkAllReady;
    private checkShutdownComplete;
    private finishShutdown;
    private scheduleRestart;
}
/** True when the current process is a forked h2engine worker. */
export declare function isWorkerProcess(): boolean;
/** Installs the worker-side IPC shutdown handler. Returns a disposer. */
export declare function installWorkerShutdownHandler(shutdown: () => Promise<void>): () => void;
//# sourceMappingURL=cluster.d.ts.map