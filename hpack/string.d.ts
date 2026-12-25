export declare function encodeHpackString(value: string, useHuffman?: boolean): Uint8Array;
export interface HpackStringScratch {
    value: string;
    offset: number;
}
export declare function decodeHpackString(input: Uint8Array, offset: number, maxLength?: number): {
    readonly value: string;
    readonly offset: number;
};
export declare function decodeHpackStringInto(input: Uint8Array, offset: number, maxLength: number, result: HpackStringScratch): void;
export declare function utf8Length(value: string): number;
//# sourceMappingURL=string.d.ts.map