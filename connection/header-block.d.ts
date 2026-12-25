import type { Http2Frame } from "../frame/types.js";
import { HpackDecoder } from "../hpack/decoder.js";
import type { HpackHeaderField } from "../hpack/types.js";
/**
 * @ru Завершённый декодированный блок полей; HTTP-семантика ещё не проверена.
 * @en A decoded field block; HTTP field semantics have not been validated.
 */
export interface DecodedHeaderBlock {
    /** @ru Идентификатор потока. @en Stream identifier. */
    readonly streamId: number;
    /** @ru Флаг END_STREAM исходного HEADERS. @en END_STREAM from the opening HEADERS. */
    readonly endStream: boolean;
    /** @ru Поля в порядке передачи. @en Fields in wire order. */
    readonly headers: readonly HpackHeaderField[];
}
/**
 * @ru Собирает ограниченные блоки полей после проверки кадров state machine.
 * @en Assembles bounded field blocks after connection-state frame validation.
 * One instance and HPACK decoder belong to one connection. Discarded blocks
 * are still decoded to preserve compression state. Resource exhaustion is a
 * connection-level ENHANCE_YOUR_CALM; malformed HPACK remains COMPRESSION_ERROR.
 */
export declare class HeaderBlockDecoder {
    private readonly decoder;
    private readonly maxBlockSize;
    private pending;
    constructor(decoder: HpackDecoder, maxBlockSize?: number);
    /** @ru Ожидается CONTINUATION. @en Whether a field block is incomplete. */
    get isPending(): boolean;
    /** @ru Освобождает накопленные фрагменты. @en Releases buffered fragments. */
    clear(): void;
    /** @ru Подавляет доставку блока сброшенного потока. @en Suppresses delivery for a reset stream. */
    discard(streamId: number): void;
    /**
     * @ru Принимает проверенный кадр и декодирует блок на END_HEADERS.
     * @en Accepts a state-validated frame and decodes at END_HEADERS.
     * @param frame Frame already validated by Http2ConnectionState, including stream-scoped refusals.
     * @param discarded Whether the opening HEADERS was rejected with a stream error.
     * @param validatedFragment Field-block fragment already returned by Http2ConnectionState.receive
     * for this HEADERS frame. When absent (standalone use or a refused stream whose state validation
     * threw), the payload is validated here instead.
     * @returns A completed accepted block, or undefined for incomplete/discarded blocks and other frames.
     * @throws {Http2ProtocolError} On resource exhaustion or malformed compression.
     */
    receive(frame: Http2Frame, discarded?: boolean, validatedFragment?: Uint8Array): DecodedHeaderBlock | undefined;
}
//# sourceMappingURL=header-block.d.ts.map