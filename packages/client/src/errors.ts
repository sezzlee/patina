import type {
  ErrorCode,
  ErrorResponse,
  RunId,
} from '@sezzlee/patina-contracts/v1';

type ApiError = ErrorResponse & { runId?: RunId | undefined };
type AllowanceExhaustedError = Pick<ErrorResponse, 'message' | 'requestId'> & {
  resetsAt: string;
};

export class PatinaApiError extends Error {
  readonly status: number;
  readonly code: ErrorCode;
  readonly details: ErrorResponse['details'];
  readonly requestId: string;
  readonly runId: RunId | undefined;
  readonly retryAfterSeconds: number | undefined;

  constructor(status: number, error: ApiError, retryAfterSeconds?: number) {
    super(error.message);
    this.name = 'PatinaApiError';
    this.status = status;
    this.code = error.code;
    this.details = error.details;
    this.requestId = error.requestId;
    this.runId = error.runId;
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

export class PatinaAllowanceExhaustedError extends Error {
  readonly code = 'allowance_exhausted';
  readonly status: number;
  readonly requestId: string;
  readonly resetsAt: string;
  readonly retryAfterSeconds: number | undefined;

  constructor(
    status: number,
    error: AllowanceExhaustedError,
    retryAfterSeconds?: number,
  ) {
    super(error.message);
    this.name = 'PatinaAllowanceExhaustedError';
    this.status = status;
    this.requestId = error.requestId;
    this.resetsAt = error.resetsAt;
    this.retryAfterSeconds = retryAfterSeconds;
  }
}

export class PatinaProtocolError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = 'PatinaProtocolError';
    this.status = status;
  }
}
