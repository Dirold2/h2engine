import type { HpackHeaderField } from "../hpack/types.js";
import type { DecodedHeaderBlock } from "./header-block.js";
/**
 * @ru Проверенные управляющие поля запроса; обычные поля сохраняют порядок и повторы.
 * @en Validated request control data; regular fields retain wire order and duplicates.
 * This is field-section validation, not complete URI, Host/authority, or body validation.
 */
export interface Http2RequestHeaders {
    /** @ru Метод с сохранением регистра. @en Case-sensitive HTTP method. */
    readonly method: string;
    /** @ru Схема URI; отсутствует для CONNECT. @en URI scheme; absent for CONNECT. */
    readonly scheme: string | undefined;
    /** @ru Путь и query; отсутствует для CONNECT. @en Path and query; absent for CONNECT. */
    readonly path: string | undefined;
    /** @ru Значение :authority без подстановки Host. @en :authority without Host fallback. */
    readonly authority: string | undefined;
    /** @ru Обычные поля без объединения Cookie. @en Regular fields without Cookie coalescing. */
    readonly headers: readonly HpackHeaderField[];
}
/**
 * @ru Проверяет начальный блок запроса после полного HPACK-декодирования.
 * @en Validates an initial request field section after complete HPACK decoding.
 * Does not mutate input or maintain stream state. The caller must distinguish initial
 * headers from trailers and keep decoding discarded blocks to preserve HPACK state.
 * Extended CONNECT is not negotiated or supported here. Host/authority equivalence,
 * full URI grammar, field-specific semantics and Content-Length accounting are separate.
 * @param block Completed, state-validated inbound field block.
 * @returns Control data and regular fields in wire order.
 * @throws {Http2ProtocolError} Stream-scoped PROTOCOL_ERROR for malformed fields.
 */
export declare function validateRequestHeaders(block: DecodedHeaderBlock): Http2RequestHeaders;
/**
 * @ru Проверяет завершающий блок трейлеров запроса без изменения входа.
 * @en Validates a terminal request trailer section without mutating input.
 * Requires END_STREAM and forbids all pseudo-headers. Stream lifecycle, trailer
 * field-specific restrictions, and body length accounting remain the caller's responsibility.
 * @param block Completed trailer field block after HPACK decoding.
 * @returns Regular fields in wire order, preserving duplicates.
 * @throws {Http2ProtocolError} Stream-scoped PROTOCOL_ERROR for malformed fields.
 */
export declare function validateRequestTrailers(block: DecodedHeaderBlock): readonly HpackHeaderField[];
//# sourceMappingURL=request-headers.d.ts.map