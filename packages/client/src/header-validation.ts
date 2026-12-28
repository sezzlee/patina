export const scopeName = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
export const idempotencyKey = /^[!-~]{1,255}$/;

export function validate(value: string, pattern: RegExp, name: string) {
  if (!pattern.test(value)) throw new TypeError('Invalid ' + name);
  return value;
}
