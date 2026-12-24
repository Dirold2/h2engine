import { Http2ErrorCode, Http2ProtocolError } from "../errors.js";
import { Http2FrameType } from "../frame/types.js";
import type { Http2Frame } from "../frame/types.js";
import { HpackDecoder } from "../hpack/decoder.js";
import type { HpackHeaderField } from "../hpack/types.js";
import { validateHeadersPayload } from "./state.js";

const EMPTY_BLOCK = new Uint8Array(0);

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
export class HeaderBlockDecoder {
  private pending:
    | {
        streamId: number;
        endStream: boolean;
        discarded: boolean;
        block: Uint8Array;
        size: number;
        fragments: number;
      }
    | undefined;

  constructor(
    private readonly decoder: HpackDecoder,
    private readonly maxBlockSize = 64 * 1024,
  ) {
    if (!Number.isSafeInteger(maxBlockSize) || maxBlockSize < 0) {
      throw new RangeError("maxHeaderBlockSize must be a non-negative safe integer");
    }
  }

  /** @ru Ожидается CONTINUATION. @en Whether a field block is incomplete. */
  get isPending(): boolean {
    return this.pending !== undefined;
  }

  /** @ru Освобождает накопленные фрагменты. @en Releases buffered fragments. */
  clear(): void {
    this.pending = undefined;
  }

  /** @ru Подавляет доставку блока сброшенного потока. @en Suppresses delivery for a reset stream. */
  discard(streamId: number): void {
    if (this.pending?.streamId === streamId) this.pending.discarded = true;
  }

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
  receive(
    frame: Http2Frame,
    discarded = false,
    validatedFragment?: Uint8Array,
  ): DecodedHeaderBlock | undefined {
    let fragment: Uint8Array;
    if (frame.type === Http2FrameType.HEADERS) {
      fragment = validatedFragment ?? validateHeadersPayload(frame);
    } else if (frame.type === Http2FrameType.CONTINUATION) {
      fragment = frame.payload;
    } else {
      return;
    }

    // A complete single-frame block can be decoded straight from the borrowed
    // fragment. The HPACK decoder copies every string out of the input and keeps
    // no view into it, so this does not transfer ownership of the inbound payload
    // or extend its lifetime past this synchronous call.
    if (
      frame.type === Http2FrameType.HEADERS &&
      (frame.flags & 4) !== 0 &&
      this.pending === undefined
    ) {
      if (fragment.byteLength > this.maxBlockSize) {
        throw new Http2ProtocolError(
          "Inbound field block exceeds its byte or fragment limit",
          Http2ErrorCode.ENHANCE_YOUR_CALM,
        );
      }
      const headers = this.decoder.decode(fragment);
      if (discarded) return;
      return { streamId: frame.streamId, endStream: (frame.flags & 1) !== 0, headers };
    }

    if (frame.type === Http2FrameType.HEADERS) {
      this.pending = {
        streamId: frame.streamId,
        endStream: (frame.flags & 1) !== 0,
        discarded,
        block: EMPTY_BLOCK,
        size: 0,
        fragments: 0,
      };
    }
    const pending = this.pending!;
    const needed = pending.size + fragment.byteLength;
    pending.fragments += 1;
    if (needed > this.maxBlockSize || pending.fragments > 1024) {
      this.clear();
      throw new Http2ProtocolError(
        "Inbound field block exceeds its byte or fragment limit",
        Http2ErrorCode.ENHANCE_YOUR_CALM,
      );
    }
    if (fragment.byteLength > 0) {
      let block = pending.block;
      if (block.byteLength < needed) {
        // Amortize growth: copy the accumulated prefix only when the buffer
        // must expand. The caller may retain or mutate the source fragment, so
        // compressed bytes are always copied into our own buffer.
        const grown = new Uint8Array(
          Math.min(this.maxBlockSize, Math.max(needed, block.byteLength * 2)),
        );
        grown.set(block.subarray(0, pending.size));
        block = grown;
        pending.block = block;
      }
      block.set(fragment, pending.size);
      pending.size = needed;
    }
    if ((frame.flags & 4) === 0) return;
    this.clear();
    // The decoder only reads the block and copies strings out of it, so a view
    // of our owned buffer avoids a final full-block copy.
    const headers = this.decoder.decode(pending.block.subarray(0, pending.size));
    if (pending.discarded) return;
    return { streamId: pending.streamId, endStream: pending.endStream, headers };
  }
}
