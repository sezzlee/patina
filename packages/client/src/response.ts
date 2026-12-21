import {
  zErrorResponse,
  zRunId,
  UnsafeJsonNumberError,
} from '@sezzlee/patina-contracts/v1';
import {
  PatinaAllowanceExhaustedError,
  PatinaApiError,
  PatinaProtocolError,
} from './errors.js';

export interface RequestOptions {
  signal?: AbortSignal;
}

type Result<T> = { data?: T | undefined; error?: unknown; response?: Response };

export function requestOptions(options?: RequestOptions) {
  return options?.signal === undefined ? {} : { signal: options.signal };
}

export function throwApiError(response: Response, payload: unknown): never {
  const error = zErrorResponse.safeParse(payload);
  if (!error.success) {
    throw new PatinaProtocolError(
      response.status,
      `The server returned ${response.status} without a protocol error body.`,
    );
  }
  const { code, message, requestId, resetsAt } = error.data;
  const retry = response.headers.get('retry-after');
  const retryAfterSeconds =
    retry !== null && /^[0-9]+$/.test(retry) ? Number(retry) : undefined;
  if (code === 'allowance_exhausted' && resetsAt !== undefined) {
    throw new PatinaAllowanceExhaustedError(
      response.status,
      { message, requestId, resetsAt },
      retryAfterSeconds,
    );
  }
  const runId =
    typeof payload === 'object' && payload !== null && 'runId' in payload
      ? zRunId.safeParse(payload.runId).data
      : undefined;
  throw new PatinaApiError(
    response.status,
    { ...error.data, runId },
    retryAfterSeconds,
  );
}

function checkResult<T>(result: Result<T>): Response {
  if (result.error instanceof UnsafeJsonNumberError && result.response?.ok)
    throw new PatinaProtocolError(result.response.status, result.error.message);
  if (result.response === undefined) {
    if (result.error instanceof Error) throw result.error;
    throw new PatinaProtocolError(
      0,
      'The request did not receive an API response.',
    );
  }
  if (!result.response.ok) throwApiError(result.response, result.error);
  return result.response;
}

export async function readResult<T>(
  pending: Promise<Result<T>>,
  schema?: { safeParse(input: unknown): { success: boolean } },
): Promise<T> {
  const result = await pending;
  const response = checkResult(result);
  if (
    result.data === undefined ||
    (schema !== undefined && !schema.safeParse(result.data).success)
  ) {
    throw new PatinaProtocolError(
      response.status,
      'The response does not match the protocol.',
    );
  }
  return result.data;
}

// Operator projections discard unrecognized fields, including nested ones.
export async function readProjection<T>(
  pending: Promise<Result<unknown>>,
  schema: {
    safeParse(input: unknown): { success: true; data: T } | { success: false };
  },
): Promise<T> {
  const result = await pending;
  const response = checkResult(result);
  const parsed = schema.safeParse(result.data);
  if (!parsed.success) {
    throw new PatinaProtocolError(
      response.status,
      'The response does not match the protocol.',
    );
  }
  return parsed.data;
}

export async function discardResult(
  pending: Promise<Result<unknown>>,
): Promise<void> {
  checkResult(await pending);
}
