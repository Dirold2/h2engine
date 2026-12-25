import type { HpackHeaderField } from "../../hpack/types.js";
/** @ru Проверяет имя поля ответа. @en Validates a lowercase HTTP/2 response field name. */
export declare function isValidResponseFieldName(name: string): boolean;
/** @ru Проверяет значение поля ответа. @en Validates an RFC 9110 response field value. */
export declare function isValidResponseFieldValue(value: string): boolean;
/** @ru Проверяет список полей ответа или трейлеров. @en Validates response or trailer fields. */
export declare function validateResponseFields(headers: readonly HpackHeaderField[]): void;
//# sourceMappingURL=response-fields.d.ts.map