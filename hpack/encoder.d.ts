import { HpackDynamicTable } from "./dynamic-table.js";
import type { HpackEncodeHeaderField, HpackEncoderOptions } from "./types.js";
/** Stateful HPACK encoder; keep one instance per HTTP/2 connection. */
export declare class HpackEncoder {
    readonly dynamicTable: HpackDynamicTable;
    private readonly useHuffman;
    private pendingMinimumTableSize;
    private pendingFinalTableSize;
    /** Reusable assembly buffer; callers always receive an owned copy via `slice`. */
    private scratch;
    constructor(options?: HpackEncoderOptions);
    get maxTableSize(): number;
    /** Applies the peer's SETTINGS_HEADER_TABLE_SIZE value. */
    setMaxTableSize(size: number): void;
    encode(fields: readonly HpackEncodeHeaderField[]): Uint8Array;
    /**
     * @ru Копирует фрагмент в повторно используемый буфер, расширяя его при необходимости.
     * @en Copies a chunk into the reusable scratch buffer, growing it in place when needed.
     * @returns The new write offset after appending the chunk.
     */
    private append;
    private findExactIndex;
    private findNameIndex;
}
//# sourceMappingURL=encoder.d.ts.map