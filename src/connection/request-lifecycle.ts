import { Http2ErrorCode, Http2ProtocolError } from "../errors.js";
import type { DecodedHeaderBlock } from "./header-block.js";
import type { Http2RequestHeaders } from "./request-headers.js";
import { validateRequestHeaders, validateRequestTrailers } from "./request-headers.js";

const contentLengthValue = /^[0-9]+$/;

/**
 * @ru Проверяет входящие запросы и длину тела в рамках одного соединения.
 * @en Validates inbound requests and body lengths for one connection.
 * Call only after frame/stream validation and complete HPACK decoding. Discarded
 * blocks must still be decompressed separately. Completed requests are released;
 * resets and connection teardown require discard() and clear(), respectively.
 */
export class Http2RequestLifecycle {
  private readonly requests = new Map<
    number,
    { length: bigint | undefined; received: bigint; headers: Http2RequestHeaders }
  >();

  /** Returns the validated initial fields of a request that is still receiving its body. */
  getPendingHeaders(streamId: number): Http2RequestHeaders | undefined {
    return this.requests.get(streamId)?.headers;
  }

  /**
   * @ru Проверяет начальные поля или завершающие трейлеры.
   * @en Validates initial fields or terminal trailers.
   * Content-Length accepts one decimal value only: duplicate fields and lists are
   * rejected, even when identical. BigInt preserves precision without a numeric cap.
   * @param block Completed accepted block after stream-state validation.
   * @throws {Http2ProtocolError} Stream-scoped PROTOCOL_ERROR for malformed requests.
   */
  receiveHeaders(block: DecodedHeaderBlock): Http2RequestHeaders | undefined {
    const current = this.requests.get(block.streamId);
    if (current) {
      const trailers = validateRequestTrailers(block);
      for (const field of trailers) {
        if (field.name === "content-length") {
          this.fail(block.streamId, "Content-Length is forbidden in request trailers");
        }
      }
      return this.finish(block.streamId, current);
    }
    const headers = validateRequestHeaders(block);
    let length: bigint | undefined;
    for (const field of headers.headers) {
      if (field.name !== "content-length") continue;
      if (length !== undefined || !contentLengthValue.test(field.value)) {
        this.fail(block.streamId, "Invalid or repeated Content-Length");
      }
      length = BigInt(field.value);
    }
    const request = { length, received: 0n, headers };
    if (block.endStream) return this.finish(block.streamId, request);
    else this.requests.set(block.streamId, request);
  }

  /**
   * @ru Учитывает DATA без padding после проверки flow control.
   * @en Accounts for unpadded DATA after flow-control validation.
   * @param streamId Accepted request stream identifier.
   * @param byteLength Data bytes excluding the pad-length byte and padding.
   * @param endStream Whether this DATA frame ends the request.
   * @throws {Http2ProtocolError} Stream-scoped PROTOCOL_ERROR for a length mismatch.
   * @throws {RangeError} If byteLength is not a non-negative safe integer.
   */
  receiveData(
    streamId: number,
    byteLength: number,
    endStream: boolean,
  ): Http2RequestHeaders | undefined {
    if (!Number.isSafeInteger(byteLength) || byteLength < 0) {
      throw new RangeError("DATA length must be a non-negative safe integer");
    }
    const request = this.requests.get(streamId);
    if (!request) this.fail(streamId, "DATA without initial request headers");
    // Without Content-Length, `received` is never read; skip BigInt allocation
    // and accumulation for the common GET/no-body case.
    if (request.length !== undefined) {
      request.received += BigInt(byteLength);
      if (request.received > request.length) {
        this.fail(streamId, "Request body exceeds Content-Length");
      }
    }
    if (endStream) return this.finish(streamId, request);
  }

  /** @ru Освобождает сброшенный поток. @en Releases a reset stream. */
  discard(streamId: number): void {
    this.requests.delete(streamId);
  }

  /** @ru Освобождает состояние соединения. @en Releases all connection state. */
  clear(): void {
    this.requests.clear();
  }

  /** @ru Проверяет длину в конце запроса. @en Checks length at request completion. */
  private finish(
    streamId: number,
    request: { length: bigint | undefined; received: bigint; headers: Http2RequestHeaders },
  ): Http2RequestHeaders {
    if (request.length !== undefined && request.received !== request.length) {
      this.fail(streamId, "Request body does not match Content-Length");
    }
    this.requests.delete(streamId);
    return request.headers;
  }

  /** @ru Ошибка текущего запроса с освобождением состояния. @en Fails and releases the current request. */
  private fail(streamId: number, message: string): never {
    this.discard(streamId);
    throw new Http2ProtocolError(message, Http2ErrorCode.PROTOCOL_ERROR, streamId);
  }
}
