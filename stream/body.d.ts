/**
 * @ru Опции ограниченной асинхронной очереди тела сообщения.
 * @en Options for a bounded asynchronous message-body queue.
 */
export interface Http2BodyQueueOptions {
    /** @ru Максимум байт в буфере. @en Maximum number of buffered bytes. */
    readonly maxBufferedBytes: number;
    /** @ru Вызывается с числом байт кредита при потреблении фрагмента. @en Called with the credited byte count when a chunk is consumed. */
    readonly onConsume?: (bytes: number) => void;
    /** @ru Вызывается с суммой кредита отброшенных фрагментов при прерывании. @en Called with the summed credit of discarded chunks on abort. */
    readonly onDiscard?: (bytes: number) => void;
    /** @ru Вызывается при добавлении фрагмента. @en Called when a chunk is enqueued. */
    readonly onPush?: () => void;
}
/**
 * @ru Ограниченная FIFO-очередь фрагментов тела с обратным давлением.
 * @en Bounded FIFO queue of body chunks with backpressure.
 * One consumer is supported. Bytes are copied on enqueue so callers may reuse
 * their buffers. `onConsume` fires when a chunk is handed to the consumer; the
 * HTTP/2 adapter uses it to emit WINDOW_UPDATE credit as the application reads.
 */
export declare class Http2BodyQueue implements AsyncIterable<Uint8Array> {
    private readonly options;
    private readonly chunks;
    private readonly credits;
    private buffered;
    private finished;
    private discarded;
    private failure;
    private waiters;
    constructor(options: Http2BodyQueueOptions);
    /** @ru Обратный вызов при добавлении фрагмента. @en Callback invoked when a chunk is enqueued. */
    onPush: (() => void) | undefined;
    /** @ru Обратный вызов при отброшенном кредите. @en Callback invoked with discarded credit bytes. */
    onDiscard: ((bytes: number) => void) | undefined;
    /** @ru Обратный вызов при завершении очереди. @en Callback invoked when the queue finishes. */
    onFinish: (() => void) | undefined;
    /** @ru Обратный вызов при прерывании очереди. @en Callback invoked when the queue aborts. */
    onAbort: ((error: Error) => void) | undefined;
    /** @ru Текущий размер буфера в байтах. @en Current buffered byte count. */
    get bufferedBytes(): number;
    /** @ru Лимит буфера в байтах. @en Buffer capacity in bytes. */
    get capacity(): number;
    /** @ru Завершена ли очередь (закрытием или ошибкой). @en Whether the queue is settled by finish or abort. */
    get settled(): boolean;
    /** @ru Прервана ли очередь ошибкой. @en Whether the queue was settled by an error. */
    get failed(): boolean;
    /**
     * @ru Добавляет копию фрагмента, если хватает места. @en Enqueues a copy of the chunk if capacity allows.
     * @param chunk Body bytes; copied before returning.
     * @param creditBytes Flow-control credit to report on consumption; defaults to chunk length.
     * @returns False when the queue is settled or the buffer cap would be exceeded.
     */
    tryPush(chunk: Uint8Array, creditBytes?: number): boolean;
    /**
     * @ru Добавляет фрагмент без копирования; владельцем становится очередь.
     * @en Enqueues a chunk without copying; ownership transfers to the queue.
     * @param chunk Body bytes owned by the queue from now on.
     * @param creditBytes Flow-control credit to report on consumption.
     * @returns False when the queue is settled or the buffer cap would be exceeded.
     */
    tryPushBorrowed(chunk: Uint8Array, creditBytes?: number): boolean;
    /**
     * @ru Извлекает следующий фрагмент без ожидания, выдавая кредит один раз.
     * @en Shifts the next buffered chunk synchronously, emitting credit exactly once.
     * @returns The chunk, `null` when finished, or `undefined` when more data is pending.
     */
    tryShift(): Uint8Array | null | undefined;
    /** @ru Отбрасывает буфер и вызывает onDiscard, не меняя завершённость. @en Discards buffered chunks and emits onDiscard credit. */
    discard(): void;
    /** @ru Завершает очередь после выдачи всех буферизованных фрагментов. @en Ends the queue after delivering buffered chunks. */
    finish(): void;
    /** @ru Прерывает очередь с ошибкой и отбрасывает буфер. @en Fails the queue and discards buffered chunks. */
    abort(error: Error): void;
    [Symbol.asyncIterator](): AsyncIterableIterator<Uint8Array>;
    private wake;
}
//# sourceMappingURL=body.d.ts.map