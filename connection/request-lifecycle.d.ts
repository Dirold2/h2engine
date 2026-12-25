import type { DecodedHeaderBlock } from "./header-block.js";
import type { Http2RequestHeaders } from "./request-headers.js";
/**
 * @ru Проверяет входящие запросы и длину тела в рамках одного соединения.
 * @en Validates inbound requests and body lengths for one connection.
 * Call only after frame/stream validation and complete HPACK decoding. Discarded
 * blocks must still be decompressed separately. Completed requests are released;
 * resets and connection teardown require discard() and clear(), respectively.
 */
export declare class Http2RequestLifecycle {
    private readonly requests;
    /** Returns the validated initial fields of a request that is still receiving its body. */
    getPendingHeaders(streamId: number): Http2RequestHeaders | undefined;
    /**
     * @ru Проверяет начальные поля или завершающие трейлеры.
     * @en Validates initial fields or terminal trailers.
     * Content-Length accepts one decimal value only: duplicate fields and lists are
     * rejected, even when identical. BigInt preserves precision without a numeric cap.
     * @param block Completed accepted block after stream-state validation.
     * @throws {Http2ProtocolError} Stream-scoped PROTOCOL_ERROR for malformed requests.
     */
    receiveHeaders(block: DecodedHeaderBlock): Http2RequestHeaders | undefined;
    /**
     * @ru Учитывает DATA без padding после проверки flow control.
     * @en Accounts for unpadded DATA after flow-control validation.
     * @param streamId Accepted request stream identifier.
     * @param byteLength Data bytes excluding the pad-length byte and padding.
     * @param endStream Whether this DATA frame ends the request.
     * @throws {Http2ProtocolError} Stream-scoped PROTOCOL_ERROR for a length mismatch.
     * @throws {RangeError} If byteLength is not a non-negative safe integer.
     */
    receiveData(streamId: number, byteLength: number, endStream: boolean): Http2RequestHeaders | undefined;
    /** @ru Освобождает сброшенный поток. @en Releases a reset stream. */
    discard(streamId: number): void;
    /** @ru Освобождает состояние соединения. @en Releases all connection state. */
    clear(): void;
    /** @ru Проверяет длину в конце запроса. @en Checks length at request completion. */
    private finish;
    /** @ru Ошибка текущего запроса с освобождением состояния. @en Fails and releases the current request. */
    private fail;
}
//# sourceMappingURL=request-lifecycle.d.ts.map