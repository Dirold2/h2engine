/** A decoded HPACK header field. Names and values are exposed as UTF-8 strings. */
export interface HpackHeaderField {
    readonly name: string;
    readonly value: string;
    /** True when the source representation used the never-indexed form. */
    readonly neverIndexed?: boolean;
}
/** Header field options accepted by the HPACK encoder. */
export interface HpackEncodeHeaderField {
    readonly name: string;
    readonly value: string;
    /** Disable dynamic indexing for this field. Defaults to true. */
    readonly indexing?: boolean;
    /** Use the never-indexed representation, typically for sensitive values. */
    readonly sensitive?: boolean;
}
export interface HpackDecoderOptions {
    /** Maximum decoded header list size, including RFC 7541's 32-byte overhead. */
    readonly maxHeaderListSize?: number;
    /** Maximum length of a single decoded string. Defaults to maxHeaderListSize. */
    readonly maxStringLength?: number;
    /** Initial SETTINGS_HEADER_TABLE_SIZE limit. Defaults to 4096. */
    readonly maxTableSize?: number;
}
export interface HpackEncoderOptions {
    /** Initial peer SETTINGS_HEADER_TABLE_SIZE. Defaults to 4096. */
    readonly maxTableSize?: number;
    /** Enable Huffman coding when it makes the encoded string smaller. Defaults to true. */
    readonly useHuffman?: boolean;
}
export interface HpackDecodeResult {
    readonly headers: readonly HpackHeaderField[];
    readonly headerListSize: number;
}
//# sourceMappingURL=types.d.ts.map