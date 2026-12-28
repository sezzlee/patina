import * as wire from '@sezzlee/patina-contracts/v1';

export const MAX_EVENT_SEQ = 999_999_999;
const knownRunEventTypes: ReadonlySet<string> = new Set(
  wire.zRunEvent.options.flatMap((option) =>
    Array.from<string>(option.shape.type.values),
  ),
);
const knownRunStatuses: ReadonlySet<string> = new Set(wire.zRunStatus.options);

export function parseUnknownEventEnvelope(
  raw: unknown,
): { seq: number } | undefined {
  if (
    typeof raw !== 'object' ||
    raw === null ||
    Array.isArray(raw) ||
    !('seq' in raw) ||
    !('type' in raw)
  ) {
    return undefined;
  }
  const { seq, type } = raw;
  if (
    typeof seq !== 'number' ||
    !Number.isInteger(seq) ||
    seq < 1 ||
    seq > MAX_EVENT_SEQ ||
    typeof type !== 'string' ||
    type.length === 0 ||
    knownRunEventTypes.has(type)
  ) {
    return undefined;
  }
  return { seq };
}

// Allow unknown future run statuses while still validating shared run fields.
export const runResponseValidator = {
  safeParse(input: unknown): { success: boolean } {
    if (wire.zRunResponse.safeParse(input).success) return { success: true };
    if (
      typeof input !== 'object' ||
      input === null ||
      Array.isArray(input) ||
      !('status' in input) ||
      typeof input.status !== 'string' ||
      input.status.length === 0 ||
      knownRunStatuses.has(input.status)
    ) {
      return { success: false };
    }
    return wire.zRunResponse.def.right.safeParse(input);
  },
};
