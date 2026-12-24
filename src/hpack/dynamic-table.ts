import type { HpackHeaderField } from "./types.js";
import { utf8Length } from "./string.js";

const ENTRY_OVERHEAD = 32;

/** HPACK dynamic table. Index zero is the newest dynamic entry. */
export class HpackDynamicTable {
  private readonly entriesValue: HpackHeaderField[] = [];
  /** Entry sizes in the same order as entriesValue, computed once at insertion. */
  private readonly entrySizes: number[] = [];
  private currentSize = 0;
  private maximumSize: number;

  constructor(maxSize = 4096) {
    assertTableSize(maxSize);
    this.maximumSize = maxSize;
  }

  get size(): number {
    return this.currentSize;
  }

  get maxSize(): number {
    return this.maximumSize;
  }

  get length(): number {
    return this.entriesValue.length;
  }

  get entries(): readonly HpackHeaderField[] {
    return this.entriesValue.map(({ name, value }) => ({ name, value }));
  }

  /** Returns a dynamic entry using a zero-based, newest-first index. */
  at(index: number): HpackHeaderField | undefined {
    const entry = this.entriesValue[index];
    return entry === undefined ? undefined : { name: entry.name, value: entry.value };
  }

  /** Adds an entry and evicts oldest entries until the table fits. */
  add(field: HpackHeaderField): void {
    const entry = { name: field.name, value: field.value };
    const entrySize = sizeOf(entry);
    if (entrySize > this.maximumSize) {
      this.clear();
      return;
    }

    this.entriesValue.unshift(entry);
    this.entrySizes.unshift(entrySize);
    this.currentSize += entrySize;
    this.evictToLimit();
  }

  /** Sets the current dynamic table size and immediately evicts if needed. */
  setMaxSize(maxSize: number): void {
    assertTableSize(maxSize);
    this.maximumSize = maxSize;
    this.evictToLimit();
  }

  clear(): void {
    this.entriesValue.length = 0;
    this.entrySizes.length = 0;
    this.currentSize = 0;
  }

  findExact(field: HpackHeaderField): number {
    for (let index = 0; index < this.entriesValue.length; index += 1) {
      const entry = this.entriesValue[index];
      if (entry?.name === field.name && entry.value === field.value) return index;
    }
    return -1;
  }

  findName(name: string): number {
    for (let index = 0; index < this.entriesValue.length; index += 1) {
      if (this.entriesValue[index]?.name === name) return index;
    }
    return -1;
  }

  private evictToLimit(): void {
    while (this.currentSize > this.maximumSize) {
      const removed = this.entrySizes.pop();
      this.entriesValue.pop();
      if (removed === undefined) break;
      this.currentSize -= removed;
    }
  }
}

export function hpackEntrySize(field: HpackHeaderField): number {
  return sizeOf(field);
}

function sizeOf(field: HpackHeaderField): number {
  return utf8Length(field.name) + utf8Length(field.value) + ENTRY_OVERHEAD;
}

function assertTableSize(size: number): void {
  if (!Number.isSafeInteger(size) || size < 0) {
    throw new RangeError("HPACK dynamic table size must be a non-negative safe integer");
  }
}
