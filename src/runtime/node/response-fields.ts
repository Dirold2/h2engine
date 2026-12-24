import type { HpackHeaderField } from "../../hpack/types.js";

// RFC 9110 field-name token (lowercase HTTP/2) and RFC 9113 §8.2.2 response field checks.
const RESPONSE_FIELD_NAME = /^[!#$%&'*+.^_`|~0-9a-z-]+$/;
// oxlint-disable-next-line no-control-regex -- RFC field values forbid controls except HTAB.
const INVALID_RESPONSE_FIELD_VALUE = /[\x00-\x08\x0a-\x1f\x7f]/;
const PADDED_RESPONSE_FIELD_VALUE = /^[ \t]|[ \t]$/;
const CONNECTION_SPECIFIC_FIELDS = new Set([
  "connection",
  "keep-alive",
  "proxy-connection",
  "transfer-encoding",
  "upgrade",
]);

/** @ru Проверяет имя поля ответа. @en Validates a lowercase HTTP/2 response field name. */
export function isValidResponseFieldName(name: string): boolean {
  return RESPONSE_FIELD_NAME.test(name) && !CONNECTION_SPECIFIC_FIELDS.has(name);
}

/** @ru Проверяет значение поля ответа. @en Validates an RFC 9110 response field value. */
export function isValidResponseFieldValue(value: string): boolean {
  return !INVALID_RESPONSE_FIELD_VALUE.test(value) && !PADDED_RESPONSE_FIELD_VALUE.test(value);
}

/** @ru Проверяет список полей ответа или трейлеров. @en Validates response or trailer fields. */
export function validateResponseFields(headers: readonly HpackHeaderField[]): void {
  for (const field of headers) {
    if (!isValidResponseFieldName(field.name) || !isValidResponseFieldValue(field.value)) {
      throw new RangeError("Invalid response header field");
    }
  }
}
