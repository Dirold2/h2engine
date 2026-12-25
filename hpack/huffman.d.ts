/** Decodes an HPACK Huffman string, rejecting EOS symbols and invalid padding. */
export declare function decodeHpackHuffman(input: Uint8Array, maxOutputLength?: number): Uint8Array;
/** Encodes bytes using the HPACK Huffman code table, padding with EOS-prefix bits. */
export declare function encodeHpackHuffman(input: Uint8Array): Uint8Array;
//# sourceMappingURL=huffman.d.ts.map