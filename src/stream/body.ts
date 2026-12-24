import { MAX_WINDOW_SIZE } from "../constants.js";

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
export class Http2BodyQueue implements AsyncIterable<Uint8Array> {
  private readonly chunks: Uint8Array[] = [];
  private readonly credits: number[] = [];
  private buffered = 0;
  private finished = false;
  private discarded = false;
  private failure: Error | undefined;
  private waiters: (() => void)[] = [];

  constructor(private readonly options: Http2BodyQueueOptions) {
    if (!Number.isSafeInteger(options.maxBufferedBytes) || options.maxBufferedBytes < 0) {
      throw new RangeError("maxBufferedBytes must be a non-negative safe integer");
    }
    this.onPush = options.onPush;
    this.onDiscard = options.onDiscard;
  }

  /** @ru Обратный вызов при добавлении фрагмента. @en Callback invoked when a chunk is enqueued. */
  onPush: (() => void) | undefined;
  /** @ru Обратный вызов при отброшенном кредите. @en Callback invoked with discarded credit bytes. */
  onDiscard: ((bytes: number) => void) | undefined;
  /** @ru Обратный вызов при завершении очереди. @en Callback invoked when the queue finishes. */
  onFinish: (() => void) | undefined;
  /** @ru Обратный вызов при прерывании очереди. @en Callback invoked when the queue aborts. */
  onAbort: ((error: Error) => void) | undefined;

  /** @ru Текущий размер буфера в байтах. @en Current buffered byte count. */
  get bufferedBytes(): number {
    return this.buffered;
  }

  /** @ru Лимит буфера в байтах. @en Buffer capacity in bytes. */
  get capacity(): number {
    return this.options.maxBufferedBytes;
  }

  /** @ru Завершена ли очередь (закрытием или ошибкой). @en Whether the queue is settled by finish or abort. */
  get settled(): boolean {
    return this.finished || this.failure !== undefined;
  }

  /** @ru Прервана ли очередь ошибкой. @en Whether the queue was settled by an error. */
  get failed(): boolean {
    return this.failure !== undefined;
  }

  /**
   * @ru Добавляет копию фрагмента, если хватает места. @en Enqueues a copy of the chunk if capacity allows.
   * @param chunk Body bytes; copied before returning.
   * @param creditBytes Flow-control credit to report on consumption; defaults to chunk length.
   * @returns False when the queue is settled or the buffer cap would be exceeded.
   */
  tryPush(chunk: Uint8Array, creditBytes = chunk.byteLength): boolean {
    if (this.settled) return false;
    if (!Number.isSafeInteger(creditBytes) || creditBytes < 0 || creditBytes > MAX_WINDOW_SIZE) {
      throw new RangeError("creditBytes must be a non-negative safe integer within the window");
    }
    if (chunk.byteLength > this.capacity - this.buffered) return false;
    if (this.discarded) {
      this.onDiscard?.(creditBytes);
      return true;
    }
    this.chunks.push(Uint8Array.from(chunk));
    this.credits.push(creditBytes);
    this.buffered += chunk.byteLength;
    this.wake();
    this.onPush?.();
    return true;
  }

  /**
   * @ru Добавляет фрагмент без копирования; владельцем становится очередь.
   * @en Enqueues a chunk without copying; ownership transfers to the queue.
   * @param chunk Body bytes owned by the queue from now on.
   * @param creditBytes Flow-control credit to report on consumption.
   * @returns False when the queue is settled or the buffer cap would be exceeded.
   */
  tryPushBorrowed(chunk: Uint8Array, creditBytes = chunk.byteLength): boolean {
    if (this.settled) return false;
    if (!Number.isSafeInteger(creditBytes) || creditBytes < 0 || creditBytes > MAX_WINDOW_SIZE) {
      throw new RangeError("creditBytes must be a non-negative safe integer within the window");
    }
    if (chunk.byteLength > this.capacity - this.buffered) return false;
    if (this.discarded) {
      this.onDiscard?.(creditBytes);
      return true;
    }
    this.chunks.push(chunk);
    this.credits.push(creditBytes);
    this.buffered += chunk.byteLength;
    this.wake();
    this.onPush?.();
    return true;
  }

  /**
   * @ru Извлекает следующий фрагмент без ожидания, выдавая кредит один раз.
   * @en Shifts the next buffered chunk synchronously, emitting credit exactly once.
   * @returns The chunk, `null` when finished, or `undefined` when more data is pending.
   */
  tryShift(): Uint8Array | null | undefined {
    if (this.chunks.length > 0) {
      if (this.failure) throw this.failure;
      const chunk = this.chunks.shift()!;
      const credit = this.credits.shift()!;
      this.buffered -= chunk.byteLength;
      this.options.onConsume?.(credit);
      return chunk;
    }
    if (this.failure) throw this.failure;
    if (this.finished) return null;
    return undefined;
  }

  /** @ru Отбрасывает буфер и вызывает onDiscard, не меняя завершённость. @en Discards buffered chunks and emits onDiscard credit. */
  discard(): void {
    this.discarded = true;
    if (this.chunks.length === 0) return;
    let discarded = 0;
    for (const credit of this.credits) discarded += credit;
    this.chunks.length = 0;
    this.credits.length = 0;
    this.buffered = 0;
    if (discarded > 0) this.onDiscard?.(discarded);
    this.wake();
  }

  /** @ru Завершает очередь после выдачи всех буферизованных фрагментов. @en Ends the queue after delivering buffered chunks. */
  finish(): void {
    if (this.settled) return;
    this.finished = true;
    this.wake();
    this.onFinish?.();
  }

  /** @ru Прерывает очередь с ошибкой и отбрасывает буфер. @en Fails the queue and discards buffered chunks. */
  abort(error: Error): void {
    if (this.settled) return;
    this.failure = error;
    let discarded = 0;
    for (const credit of this.credits) discarded += credit;
    this.chunks.length = 0;
    this.credits.length = 0;
    this.buffered = 0;
    if (discarded > 0) this.onDiscard?.(discarded);
    this.wake();
    this.onAbort?.(error);
  }

  async *[Symbol.asyncIterator](): AsyncIterableIterator<Uint8Array> {
    while (true) {
      while (this.chunks.length > 0) {
        if (this.failure) throw this.failure;
        const chunk = this.chunks.shift()!;
        const credit = this.credits.shift()!;
        this.buffered -= chunk.byteLength;
        this.options.onConsume?.(credit);
        yield chunk;
      }
      if (this.failure) throw this.failure;
      if (this.finished) return;
      await new Promise<void>((resolve) => this.waiters.push(resolve));
    }
  }

  private wake(): void {
    const waiters = this.waiters;
    this.waiters = [];
    for (const resolve of waiters) resolve();
  }
}
