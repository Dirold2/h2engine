import { describe, expect, it } from "vitest";
import { Http2BodyQueue } from "../../src/stream/body.js";

describe("Http2BodyQueue", () => {
  it("delivers chunks in FIFO order and copies enqueued bytes", async () => {
    const source = Uint8Array.of(1, 2, 3);
    const queue = new Http2BodyQueue({ maxBufferedBytes: 32 });
    expect(queue.tryPush(source)).toBe(true);
    source[0] = 99;
    expect(queue.tryPush(Uint8Array.of(4, 5))).toBe(true);
    queue.finish();

    const chunks: number[][] = [];
    for await (const chunk of queue) chunks.push([...chunk]);
    expect(chunks).toEqual([
      [1, 2, 3],
      [4, 5],
    ]);
  });

  it("reports consumed credit and updates bufferedBytes on yield", async () => {
    const credits: number[] = [];
    const queue = new Http2BodyQueue({
      maxBufferedBytes: 16,
      onConsume: (bytes) => credits.push(bytes),
    });
    expect(queue.tryPush(Uint8Array.of(1, 2, 3), 7)).toBe(true);
    expect(queue.tryPush(Uint8Array.of(4), 5)).toBe(true);
    expect(queue.bufferedBytes).toBe(4);
    queue.finish();

    const iterator = queue[Symbol.asyncIterator]();
    expect((await iterator.next()).value).toEqual(Uint8Array.of(1, 2, 3));
    expect(credits).toEqual([7]);
    expect(queue.bufferedBytes).toBe(1);
    expect((await iterator.next()).value).toEqual(Uint8Array.of(4));
    expect(credits).toEqual([7, 5]);
    expect(queue.bufferedBytes).toBe(0);
    expect((await iterator.next()).done).toBe(true);
  });

  it("rejects pushes that exceed capacity without changing state", () => {
    const queue = new Http2BodyQueue({ maxBufferedBytes: 4 });
    expect(queue.tryPush(Uint8Array.of(1, 2, 3))).toBe(true);
    expect(queue.tryPush(Uint8Array.of(4, 5))).toBe(false);
    expect(queue.bufferedBytes).toBe(3);
    expect(queue.capacity).toBe(4);
    expect(queue.settled).toBe(false);
  });

  it("wakes a waiting consumer on push, finish, and abort", async () => {
    const queue = new Http2BodyQueue({ maxBufferedBytes: 8 });
    const iterator = queue[Symbol.asyncIterator]();
    const next = iterator.next();
    queue.tryPush(Uint8Array.of(42));
    expect((await next).value).toEqual(Uint8Array.of(42));

    const done = iterator.next();
    queue.finish();
    expect((await done).done).toBe(true);
    expect(queue.settled).toBe(true);
  });

  it("drains queued chunks after finish and rejects on abort", async () => {
    const queue = new Http2BodyQueue({ maxBufferedBytes: 8 });
    queue.tryPush(Uint8Array.of(7, 8));
    queue.finish();
    expect(queue.tryPush(Uint8Array.of(9))).toBe(false);
    const first = await queue[Symbol.asyncIterator]().next();
    expect(first.value).toEqual(Uint8Array.of(7, 8));

    const failing = new Http2BodyQueue({ maxBufferedBytes: 8 });
    const iterator = failing[Symbol.asyncIterator]();
    const pending = iterator.next();
    const error = new Error("reset");
    failing.abort(error);
    await expect(pending).rejects.toBe(error);
    await expect(failing[Symbol.asyncIterator]().next()).rejects.toBe(error);
    expect(failing.bufferedBytes).toBe(0);
    expect(failing.settled).toBe(true);
  });

  it("validates constructor and credit arguments", () => {
    expect(() => new Http2BodyQueue({ maxBufferedBytes: -1 })).toThrow(RangeError);
    expect(() => new Http2BodyQueue({ maxBufferedBytes: 1.2 })).toThrow(RangeError);
    const queue = new Http2BodyQueue({ maxBufferedBytes: 8 });
    expect(() => queue.tryPush(Uint8Array.of(1), -1)).toThrow(RangeError);
  });

  it("reports discarded credit on abort", () => {
    const discarded: number[] = [];
    const queue = new Http2BodyQueue({
      maxBufferedBytes: 16,
      onDiscard: (bytes) => discarded.push(bytes),
    });
    queue.tryPush(Uint8Array.of(1, 2), 7);
    queue.tryPush(Uint8Array.of(3), 5);
    queue.abort(new Error("reset"));
    expect(discarded).toEqual([12]);
    expect(queue.bufferedBytes).toBe(0);
  });
});
