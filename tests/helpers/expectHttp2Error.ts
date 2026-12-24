import { Http2ProtocolError } from "../../src/index.js";

export function expectHttp2Error(action: () => void, code: number): void {
  let thrown: unknown;

  try {
    action();
  } catch (error) {
    thrown = error;
  }

  expect(thrown).toBeInstanceOf(Http2ProtocolError);
  expect((thrown as Http2ProtocolError).code).toBe(code);
}
