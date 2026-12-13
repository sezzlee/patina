import type { ApiErrorCode } from '@sezzlee/patina-contracts/admin';

export interface AdminRejection {
  kind: 'rejected';
  code: ApiErrorCode;
  message: string;
}

// What a change returns to the browser. A request the admin API refused is an
// answer the operator can act on (a taken name, a setting the database would
// reject), so it comes back as a value; anything else is thrown.
export type AdminOutcome<T> = { kind: 'done'; value: T } | AdminRejection;
