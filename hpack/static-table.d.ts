import type { HpackHeaderField } from "./types.js";
/** The 61-entry HPACK static table from RFC 7541 Appendix A. */
export declare const HPACK_STATIC_TABLE: readonly HpackHeaderField[];
/** Precomputed RFC 7541 entry sizes (UTF-8 name/value bytes + 32-byte overhead). */
export declare const HPACK_STATIC_TABLE_SIZES: readonly number[];
//# sourceMappingURL=static-table.d.ts.map