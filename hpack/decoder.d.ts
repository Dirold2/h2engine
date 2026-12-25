import { HpackDynamicTable } from "./dynamic-table.js";
import type { HpackDecodeResult, HpackDecoderOptions, HpackHeaderField } from "./types.js";
/** Stateful HPACK decoder; keep one instance per HTTP/2 connection. */
export declare class HpackDecoder {
    readonly dynamicTable: HpackDynamicTable;
    private allowedMaxTableSize;
    private requiredTableSizeUpdateMinimum;
    private readonly maxHeaderListSize;
    private readonly maxStringLength;
    private readonly intScratch;
    private readonly strScratch;
    private decodedOffset;
    constructor(options?: HpackDecoderOptions);
    get maxTableSize(): number;
    /** Applies a new local SETTINGS_HEADER_TABLE_SIZE limit. */
    setAllowedMaxTableSize(size: number): void;
    decode(block: Uint8Array): HpackHeaderField[];
    decodeDetailed(block: Uint8Array): HpackDecodeResult;
    private decodeLiteral;
    private getByIndex;
    private assertRequiredTableSizeUpdate;
    private assertHeaderListSize;
}
//# sourceMappingURL=decoder.d.ts.map