import {
  serializeSubmissionDigest,
  zSubmitRunRequest,
  type RunLimits,
  type SubmissionDigest,
} from '@sezzlee/patina-contracts/v1';
import type { SubmitRunInput } from './v1.js';

export async function computeSubmissionDigest(
  input: SubmitRunInput,
  profile: Parameters<typeof serializeSubmissionDigest>[1],
  effectiveLimits?: Required<Omit<RunLimits, 'maxSteps'>>,
): Promise<SubmissionDigest> {
  const payload = serializeSubmissionDigest(
    zSubmitRunRequest.parse(input),
    profile,
    effectiveLimits,
  );
  const bytes = await globalThis.crypto.subtle.digest(
    'SHA-256',
    new TextEncoder().encode(payload),
  );
  return {
    version: effectiveLimits === undefined ? 'limit-aware-v1' : 'legacy-v1',
    value: Array.from(new Uint8Array(bytes), (byte) =>
      byte.toString(16).padStart(2, '0'),
    ).join(''),
  };
}
