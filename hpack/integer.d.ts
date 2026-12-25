export interface HpackIntegerScratch {
    value: number;
    offset: number;
}
/** Decodes an HPACK prefixed integer and returns the next unread offset. */
export declare function decodeHpackInteger(input: Uint8Array, offset: number, prefixBits: number): {
    readonly value: number;
    readonly offset: number;
};
export declare function decodeHpackIntegerInto(input: Uint8Array, offset: number, prefixBits: number, result: HpackIntegerScratch): void;
/** Encodes an HPACK prefixed integer. */
export declare function encodeHpackInteger(value: number, prefixBits: number, prefix?: number): Uint8Array;
//# sourceMappingURL=integer.d.ts.map