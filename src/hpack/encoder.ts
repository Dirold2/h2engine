import { HpackDynamicTable } from "./dynamic-table.js";
import { encodeHpackInteger } from "./integer.js";
import { HPACK_STATIC_TABLE } from "./static-table.js";
import { encodeHpackString } from "./string.js";
import type { HpackEncodeHeaderField, HpackEncoderOptions } from "./types.js";

const DEFAULT_TABLE_SIZE = 4096;
const INITIAL_SCRATCH_SIZE = 64;

/** Stateful HPACK encoder; keep one instance per HTTP/2 connection. */
export class HpackEncoder {
  readonly dynamicTable: HpackDynamicTable;
  private readonly useHuffman: boolean;
  private pendingMinimumTableSize: number | undefined;
  private pendingFinalTableSize: number | undefined;
  /** Reusable assembly buffer; callers always receive an owned copy via `slice`. */
  private scratch: Uint8Array = new Uint8Array(0);

  constructor(options: HpackEncoderOptions = {}) {
    this.useHuffman = options.useHuffman ?? true;
    const initialTableSize = options.maxTableSize ?? DEFAULT_TABLE_SIZE;
    this.dynamicTable = new HpackDynamicTable(initialTableSize);
    if (initialTableSize !== DEFAULT_TABLE_SIZE) {
      // The decoder starts with the RFC default capacity. Communicate an
      // explicitly configured initial peer limit before the first header block.
      this.pendingMinimumTableSize = initialTableSize;
      this.pendingFinalTableSize = initialTableSize;
    }
  }

  get maxTableSize(): number {
    return this.dynamicTable.maxSize;
  }

  /** Applies the peer's SETTINGS_HEADER_TABLE_SIZE value. */
  setMaxTableSize(size: number): void {
    if (!Number.isSafeInteger(size) || size < 0) {
      throw new RangeError("HPACK dynamic table size must be a non-negative safe integer");
    }
    this.pendingMinimumTableSize =
      this.pendingMinimumTableSize === undefined
        ? Math.min(this.dynamicTable.maxSize, size)
        : Math.min(this.pendingMinimumTableSize, size);
    this.pendingFinalTableSize = size;
    this.dynamicTable.setMaxSize(size);
  }

  encode(fields: readonly HpackEncodeHeaderField[]): Uint8Array {
    // A single indexable field that exactly matches a static-table entry is a
    // one-byte indexed representation and never touches the dynamic table.
    // This is the dominant short-response case (e.g. `:status: 200` -> 0x88).
    if (fields.length === 1 && this.pendingFinalTableSize === undefined) {
      const field = fields[0];
      if (field !== undefined) {
        assertField(field);
        if (field.indexing !== false && field.sensitive !== true) {
          const staticIndex = findStaticExactIndex(field.name, field.value);
          if (staticIndex !== 0) return Uint8Array.of(0x80 | staticIndex);
        }
      }
    }

    let offset = 0;

    if (this.pendingFinalTableSize !== undefined) {
      if (this.pendingMinimumTableSize !== this.pendingFinalTableSize) {
        const update = encodeHpackInteger(this.pendingMinimumTableSize ?? 0, 5, 0x20);
        offset = this.append(update, offset);
      }
      const update = encodeHpackInteger(this.pendingFinalTableSize, 5, 0x20);
      offset = this.append(update, offset);
      this.pendingMinimumTableSize = undefined;
      this.pendingFinalTableSize = undefined;
    }

    for (const field of fields) {
      assertField(field);
      const sensitive = field.sensitive === true;
      const indexing = field.indexing !== false && !sensitive;

      if (indexing) {
        const exactIndex = this.findExactIndex(field.name, field.value);
        if (exactIndex !== 0) {
          offset = this.append(encodeHpackInteger(exactIndex, 7, 0x80), offset);
          continue;
        }
      }

      const nameIndex = this.findNameIndex(field.name);
      const prefix = sensitive ? 0x10 : indexing ? 0x40 : 0x00;
      const prefixBits = sensitive || !indexing ? 4 : 6;
      const name =
        nameIndex === 0
          ? concat(
              encodeHpackInteger(0, prefixBits, prefix),
              encodeHpackString(field.name, this.useHuffman),
            )
          : encodeHpackInteger(nameIndex, prefixBits, prefix);
      const value = encodeHpackString(field.value, this.useHuffman);
      offset = this.append(concat(name, value), offset);

      if (indexing) this.dynamicTable.add({ name: field.name, value: field.value });
    }

    // Copy only the written bytes so the result is owned and stays stable even
    // after later encodes reuse (or grow) the scratch buffer.
    return this.scratch.slice(0, offset);
  }

  /**
   * @ru Копирует фрагмент в повторно используемый буфер, расширяя его при необходимости.
   * @en Copies a chunk into the reusable scratch buffer, growing it in place when needed.
   * @returns The new write offset after appending the chunk.
   */
  private append(chunk: Uint8Array, offset: number): number {
    const needed = offset + chunk.byteLength;
    if (needed > this.scratch.byteLength) {
      const grown = new Uint8Array(
        Math.max(needed, this.scratch.byteLength * 2, INITIAL_SCRATCH_SIZE),
      );
      grown.set(this.scratch.subarray(0, offset));
      this.scratch = grown;
    }
    this.scratch.set(chunk, offset);
    return needed;
  }

  private findExactIndex(name: string, value: string): number {
    const staticIndex = findStaticExactIndex(name, value);
    if (staticIndex !== 0) return staticIndex;
    const dynamicIndex = this.dynamicTable.findExact({ name, value });
    return dynamicIndex < 0 ? 0 : HPACK_STATIC_TABLE.length + dynamicIndex + 1;
  }

  private findNameIndex(name: string): number {
    for (let index = 0; index < HPACK_STATIC_TABLE.length; index += 1) {
      if (HPACK_STATIC_TABLE[index]?.name === name) return index + 1;
    }
    const dynamicIndex = this.dynamicTable.findName(name);
    return dynamicIndex < 0 ? 0 : HPACK_STATIC_TABLE.length + dynamicIndex + 1;
  }
}

/** Returns the 1-based static-table index for an exact entry match, or 0. */
function findStaticExactIndex(name: string, value: string): number {
  for (let index = 0; index < HPACK_STATIC_TABLE.length; index += 1) {
    const entry = HPACK_STATIC_TABLE[index];
    if (entry?.name === name && entry.value === value) return index + 1;
  }
  return 0;
}

function assertField(field: HpackEncodeHeaderField): void {
  if (typeof field.name !== "string" || typeof field.value !== "string") {
    throw new TypeError("HPACK header name and value must be strings");
  }
}

function concat(left: Uint8Array, right: Uint8Array): Uint8Array {
  const result = new Uint8Array(left.byteLength + right.byteLength);
  result.set(left);
  result.set(right, left.byteLength);
  return result;
}
