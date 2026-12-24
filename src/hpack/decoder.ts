import { Http2ErrorCode, Http2ProtocolError } from "../errors.js";
import { HpackDynamicTable } from "./dynamic-table.js";
import { decodeHpackIntegerInto } from "./integer.js";
import { HPACK_STATIC_TABLE, HPACK_STATIC_TABLE_SIZES } from "./static-table.js";
import { decodeHpackStringInto, utf8Length } from "./string.js";
import type { HpackDecodeResult, HpackDecoderOptions, HpackHeaderField } from "./types.js";

const DEFAULT_TABLE_SIZE = 4096;
const DEFAULT_HEADER_LIST_SIZE = 64 * 1024;

/** Static entries are immutable; cache their sizes once instead of rescanning on every hit. */
const STATIC_ENTRY_SIZES = new Map<HpackHeaderField, number>();
for (let index = 0; index < HPACK_STATIC_TABLE.length; index += 1) {
  STATIC_ENTRY_SIZES.set(HPACK_STATIC_TABLE[index]!, HPACK_STATIC_TABLE_SIZES[index]!);
}

function compressionError(message: string): Http2ProtocolError {
  return new Http2ProtocolError(message, Http2ErrorCode.COMPRESSION_ERROR);
}

/** Stateful HPACK decoder; keep one instance per HTTP/2 connection. */
export class HpackDecoder {
  readonly dynamicTable: HpackDynamicTable;
  private allowedMaxTableSize: number;
  private requiredTableSizeUpdateMinimum: number | undefined;
  private readonly maxHeaderListSize: number;
  private readonly maxStringLength: number;
  // Reused across decode calls; every value is read into locals before the
  // next decode overwrites it.
  private readonly intScratch = { value: 0, offset: 0 };
  private readonly strScratch = { value: "", offset: 0 };
  private decodedOffset = 0;

  constructor(options: HpackDecoderOptions = {}) {
    this.allowedMaxTableSize = options.maxTableSize ?? DEFAULT_TABLE_SIZE;
    if (this.allowedMaxTableSize < DEFAULT_TABLE_SIZE) {
      this.requiredTableSizeUpdateMinimum = this.allowedMaxTableSize;
    }
    this.maxHeaderListSize = options.maxHeaderListSize ?? DEFAULT_HEADER_LIST_SIZE;
    this.maxStringLength = options.maxStringLength ?? this.maxHeaderListSize;
    assertLimit(this.allowedMaxTableSize, "maxTableSize");
    assertLimit(this.maxHeaderListSize, "maxHeaderListSize");
    assertLimit(this.maxStringLength, "maxStringLength");
    // The connection begins with the RFC default table capacity. A smaller
    // SETTINGS_HEADER_TABLE_SIZE must be synchronized by a block-level update.
    this.dynamicTable = new HpackDynamicTable(DEFAULT_TABLE_SIZE);
  }

  get maxTableSize(): number {
    return this.allowedMaxTableSize;
  }

  /** Applies a new local SETTINGS_HEADER_TABLE_SIZE limit. */
  setAllowedMaxTableSize(size: number): void {
    assertLimit(size, "maxTableSize");
    this.allowedMaxTableSize = size;
    if (this.dynamicTable.maxSize > size) {
      this.requiredTableSizeUpdateMinimum =
        this.requiredTableSizeUpdateMinimum === undefined
          ? size
          : Math.min(this.requiredTableSizeUpdateMinimum, size);
    }
  }

  decode(block: Uint8Array): HpackHeaderField[] {
    return this.decodeDetailed(block).headers as HpackHeaderField[];
  }

  decodeDetailed(block: Uint8Array): HpackDecodeResult {
    const headers: HpackHeaderField[] = [];
    let offset = 0;
    let headerListSize = 0;
    let sawHeaderRepresentation = false;
    let firstTableSizeUpdate: number | undefined;
    let sawTableSizeUpdate = false;

    while (offset < block.byteLength) {
      const first = block[offset];
      if (first === undefined) break;

      if ((first & 0x80) !== 0) {
        // Indexed Header Field Representation (RFC 7541 §6.1).
        this.assertRequiredTableSizeUpdate(sawTableSizeUpdate);
        const decoded = this.intScratch;
        decodeHpackIntegerInto(block, offset, 7, decoded);
        offset = decoded.offset;
        const field = this.getByIndex(decoded.value);
        headerListSize += entryListSize(field);
        this.assertHeaderListSize(headerListSize);
        headers.push(field);
        sawHeaderRepresentation = true;
        continue;
      }

      if ((first & 0x40) !== 0) {
        // Literal Header Field with Incremental Indexing (RFC 7541 §6.2.1).
        this.assertRequiredTableSizeUpdate(sawTableSizeUpdate);
        const field = this.decodeLiteral(block, offset, 6, false);
        offset = this.decodedOffset;
        this.dynamicTable.add(field);
        headerListSize += entryListSize(field);
        this.assertHeaderListSize(headerListSize);
        headers.push(field);
        sawHeaderRepresentation = true;
        continue;
      }

      if ((first & 0x20) !== 0) {
        // Dynamic Table Size Update (RFC 7541 §6.3) must precede fields.
        if (sawHeaderRepresentation) {
          throw compressionError("HPACK dynamic table size update appeared after a header field");
        }
        const decoded = this.intScratch;
        decodeHpackIntegerInto(block, offset, 5, decoded);
        const sizeUpdate = decoded.value;
        if (sizeUpdate > this.allowedMaxTableSize) {
          throw compressionError("HPACK dynamic table size update exceeds the allowed maximum");
        }
        if (
          this.requiredTableSizeUpdateMinimum !== undefined &&
          firstTableSizeUpdate === undefined &&
          sizeUpdate > this.requiredTableSizeUpdateMinimum
        ) {
          throw compressionError(
            "HPACK dynamic table size update does not apply the required minimum",
          );
        }
        if (firstTableSizeUpdate !== undefined && sizeUpdate < firstTableSizeUpdate) {
          throw compressionError("The first HPACK dynamic table size update must be the smallest");
        }
        firstTableSizeUpdate ??= sizeUpdate;
        this.dynamicTable.setMaxSize(sizeUpdate);
        sawTableSizeUpdate = true;
        this.requiredTableSizeUpdateMinimum = undefined;
        offset = decoded.offset;
        continue;
      }

      // Literal without indexing (0000) or never indexed (0001).
      this.assertRequiredTableSizeUpdate(sawTableSizeUpdate);
      const neverIndexed = (first & 0x10) !== 0;
      const field = this.decodeLiteral(block, offset, 4, neverIndexed);
      offset = this.decodedOffset;
      headerListSize += entryListSize(field);
      this.assertHeaderListSize(headerListSize);
      headers.push(field);
      sawHeaderRepresentation = true;
    }

    return { headers, headerListSize };
  }

  private decodeLiteral(
    input: Uint8Array,
    offset: number,
    prefixBits: number,
    neverIndexed: boolean,
  ): HpackHeaderField {
    decodeHpackIntegerInto(input, offset, prefixBits, this.intScratch);
    const nameIndex = this.intScratch.value;
    let cursor = this.intScratch.offset;
    let name: string;

    if (nameIndex === 0) {
      decodeHpackStringInto(input, cursor, this.maxStringLength, this.strScratch);
      name = this.strScratch.value;
      cursor = this.strScratch.offset;
    } else {
      name = this.getByIndex(nameIndex).name;
    }

    decodeHpackStringInto(input, cursor, this.maxStringLength, this.strScratch);
    const value = this.strScratch.value;
    cursor = this.strScratch.offset;
    this.decodedOffset = cursor;
    return neverIndexed ? { name, value, neverIndexed: true } : { name, value };
  }

  private getByIndex(index: number): HpackHeaderField {
    if (!Number.isSafeInteger(index) || index <= 0) {
      throw compressionError(`Invalid HPACK table index ${index}`);
    }
    if (index <= HPACK_STATIC_TABLE.length) {
      const field = HPACK_STATIC_TABLE[index - 1];
      if (field !== undefined) return field;
    } else {
      const field = this.dynamicTable.at(index - HPACK_STATIC_TABLE.length - 1);
      if (field !== undefined) return field;
    }
    throw compressionError(`HPACK table index ${index} is out of range`);
  }

  private assertRequiredTableSizeUpdate(sawTableSizeUpdate: boolean): void {
    if (this.requiredTableSizeUpdateMinimum !== undefined && !sawTableSizeUpdate) {
      throw compressionError(
        "HPACK dynamic table size reduction was not acknowledged by an update",
      );
    }
  }

  private assertHeaderListSize(size: number): void {
    if (size > this.maxHeaderListSize) {
      throw compressionError("Decoded HPACK header list exceeds its configured size limit");
    }
  }
}

function entryListSize(field: HpackHeaderField): number {
  const cached = STATIC_ENTRY_SIZES.get(field);
  return cached ?? utf8Length(field.name) + utf8Length(field.value) + 32;
}

function assertLimit(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new RangeError(`${name} must be a non-negative safe integer`);
  }
}
