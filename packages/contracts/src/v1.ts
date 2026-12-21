import type { z } from 'zod';
import type { zRunEvent } from './generated/v1/zod.gen.js';

export { safeJsonNumber, UnsafeJsonNumberError } from './safe-json.js';
export * from './generated/v1/types.gen.js';
export * from './generated/v1/zod.gen.js';
export { isTerminalRunEvent, isTerminalRunStatus } from './terminal.js';
export * from './builtin-tools.js';
export {
  canonicalizeSubmissionDigest,
  serializeSubmissionDigest,
} from './submission-digest.js';

export type RunEvent = z.output<typeof zRunEvent>;

export type {
  ErrorCode as ApiErrorCode,
  ErrorResponse as ApiError,
  Reconciliation as SubmissionReconciliation,
  RunResponse as Run,
  SessionResponse as Session,
} from './generated/v1/types.gen.js';

export {
  zAllocationPolicy as upsertAllocationRequestSchema,
  zCreateSessionRequest as createSessionRequestSchema,
  zErrorResponse as apiErrorSchema,
  zRunAccepted as runAcceptedSchema,
  zRunEvent as runEventSchema,
  zRunId as runIdSchema,
  zRunResponse as runSchema,
  zRunStatus as runStatusSchema,
  zSessionFile as sessionFileSchema,
  zSessionId as sessionIdSchema,
  zSessionResponse as sessionSchema,
  zSubmitRunRequest as submitRunRequestSchema,
} from './generated/v1/zod.gen.js';
