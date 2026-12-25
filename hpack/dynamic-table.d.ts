import type { HpackHeaderField } from "./types.js";
/** HPACK dynamic table. Index zero is the newest dynamic entry. */
export declare class HpackDynamicTable {
    private readonly entriesValue;
    /** Entry sizes in the same order as entriesValue, computed once at insertion. */
    private readonly entrySizes;
    private currentSize;
    private maximumSize;
    constructor(maxSize?: number);
    get size(): number;
    get maxSize(): number;
    get length(): number;
    get entries(): readonly HpackHeaderField[];
    /** Returns a dynamic entry using a zero-based, newest-first index. */
    at(index: number): HpackHeaderField | undefined;
    /** Adds an entry and evicts oldest entries until the table fits. */
    add(field: HpackHeaderField): void;
    /** Sets the current dynamic table size and immediately evicts if needed. */
    setMaxSize(maxSize: number): void;
    clear(): void;
    findExact(field: HpackHeaderField): number;
    findName(name: string): number;
    private evictToLimit;
}
export declare function hpackEntrySize(field: HpackHeaderField): number;
//# sourceMappingURL=dynamic-table.d.ts.map