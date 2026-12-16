export class UnsafeJsonNumberError extends RangeError {}

/** JSON.parse reviver and JSON.stringify replacer for exact JavaScript integers. */
export function safeJsonNumber(_key: string, value: unknown): unknown {
  if (
    typeof value === 'number' &&
    (!Number.isFinite(value) ||
      (Number.isInteger(value) && !Number.isSafeInteger(value)))
  ) {
    throw new UnsafeJsonNumberError(
      'JSON numbers must be finite and integers must be in the JavaScript safe integer range.',
    );
  }
  return value;
}
