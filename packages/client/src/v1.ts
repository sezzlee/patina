export type { WaitReason } from '@sezzlee/patina-contracts/v1';
import * as wire from '@sezzlee/patina-contracts/v1';
import type {
  AllocationPolicy,
  CreateSessionRequest,
  ReconcileAttemptUsage,
  RunEvent,
  SubmissionDigest,
  SubmitRunRequest,
} from '@sezzlee/patina-contracts/v1';
import { PatinaApiError, PatinaProtocolError } from './errors.js';
import { createClient } from './generated/v1/client/index.js';
import * as sdk from './generated/v1/sdk.gen.js';
import {
  discardResult,
  readResult,
  requestOptions,
  throwApiError,
  type RequestOptions,
} from './response.js';
import { readServerSentData } from './server-sent-events.js';

export interface PatinaClientOptions {
  baseUrl: string;
  apiKey: string;
  fetch?: typeof fetch;
}

export interface ActorScope {
  tenantId: string;
  actorId: string;
}

export interface SubmitRunOptions extends RequestOptions {
  idempotencyKey: string;
  includeReceipt?: boolean;
  includeAccounting?: boolean;
}

export interface SubmitRunWaitOptions extends SubmitRunOptions {
  wait: number;
}

export interface StreamEventsOptions extends RequestOptions {
  after?: number;
}

export interface SettlementReadOptions extends RequestOptions {
  cursor?: string;
  limit?: number;
}

export type CreateSessionInput = CreateSessionRequest;
export type SubmitRunInput = SubmitRunRequest;
export type UpsertAllocationInput = AllocationPolicy;
export type ReconcileAttemptUsageInput = ReconcileAttemptUsage;

const scopeName = /^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$/;
const idempotencyKey = /^[!-~]{1,255}$/;
const MAX_EVENT_SEQ = 999_999_999;
const MAX_STREAM_FAILURES = 5;
const RECONNECT_DELAY_MS = 500;
const knownRunEventTypes: ReadonlySet<string> = new Set(
  wire.zRunEvent.options.flatMap((option) =>
    Array.from<string>(option.shape.type.values),
  ),
);
const knownRunStatuses: ReadonlySet<string> = new Set(wire.zRunStatus.options);

function parseUnknownEventEnvelope(raw: unknown): { seq: number } | undefined {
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
const runResponseValidator = {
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

function validate(value: string, pattern: RegExp, name: string) {
  if (!pattern.test(value)) throw new TypeError('Invalid ' + name);
  return value;
}

function delay(ms: number) {
  return new Promise<void>((resolve) => setTimeout(resolve, ms));
}

export function createPatinaClient({
  baseUrl,
  apiKey,
  fetch: fetchImpl = fetch,
}: PatinaClientOptions) {
  const client = createClient({ baseUrl, auth: apiKey, fetch: fetchImpl });
  const opts = (options?: RequestOptions) => ({
    client,
    ...requestOptions(options),
  });
  const sessionPath = (id: string) => ({
    session_id: wire.zSessionId.parse(id),
  });
  const runPath = (id: string) => ({ run_id: wire.zRunId.parse(id) });
  const settlementQuery = (options?: SettlementReadOptions) => ({
    ...(options?.cursor === undefined ? {} : { cursor: options.cursor }),
    ...(options?.limit === undefined ? {} : { limit: options.limit }),
  });

  return {
    listSettlements(options?: SettlementReadOptions) {
      return readResult(
        sdk.listSettlements({
          ...opts(options),
          query: settlementQuery(options),
        }),
        wire.zSettlementPage,
      );
    },
    snapshotSettlements(options?: SettlementReadOptions) {
      return readResult(
        sdk.getSettlementSnapshot({
          ...opts(options),
          query: settlementQuery(options),
        }),
        wire.zSettlementSnapshotPage,
      );
    },
    async listProfiles(options?: RequestOptions) {
      return (
        await readResult(sdk.listProfiles(opts(options)), wire.zProfileList)
      ).profiles;
    },
    forActor(scope: ActorScope) {
      const headers = {
        'Patina-Tenant': validate(scope.tenantId, scopeName, 'tenant ID'),
        'Patina-Actor': validate(scope.actorId, scopeName, 'actor ID'),
      };
      const scoped = (options?: RequestOptions) => ({
        ...opts(options),
        headers,
      });
      const keyed = (key: string) => ({
        ...headers,
        'Idempotency-Key': validate(key, idempotencyKey, 'idempotency key'),
      });
      function submitRun(
        session: string,
        body: SubmitRunInput,
        options: SubmitRunWaitOptions,
      ): Promise<wire.RunAccepted | wire.RunResponse>;
      function submitRun(
        session: string,
        body: SubmitRunInput,
        options: SubmitRunOptions,
      ): Promise<wire.RunAccepted>;
      function submitRun(
        session: string,
        body: SubmitRunInput,
        options: SubmitRunOptions & { wait?: number },
      ) {
        const query = {
          ...(options.includeReceipt ? { includeReceipt: true } : {}),
          ...(options.includeAccounting ? { includeAccounting: true } : {}),
          ...(options.wait === undefined ? {} : { wait: options.wait }),
        };
        return readResult(
          sdk.submitRun({
            ...opts(options),
            path: sessionPath(session),
            headers: keyed(options.idempotencyKey),
            body,
            query,
          }),
          options.wait === undefined
            ? wire.zRunAccepted
            : {
                safeParse(input: unknown) {
                  return typeof input === 'object' &&
                    input !== null &&
                    'usage' in input
                    ? runResponseValidator.safeParse(input)
                    : wire.zRunAccepted.safeParse(input);
                },
              },
        );
      }
      const getRun = (id: string, options?: RequestOptions) =>
        readResult(
          sdk.getRun({ ...scoped(options), path: runPath(id) }),
          runResponseValidator,
        );

      async function openStream(
        id: string,
        suffix: string,
        options?: RequestOptions,
      ) {
        const base = baseUrl.endsWith('/') ? baseUrl : baseUrl + '/';
        const response = await fetchImpl(
          new URL(`v1/runs/${runPath(id).run_id}/${suffix}`, base),
          {
            headers: {
              ...headers,
              Authorization: 'Bearer ' + apiKey,
              Accept: 'text/event-stream',
            },
            ...requestOptions(options),
          },
        );
        if (!response.ok) {
          const payload: unknown = await response.json().catch(() => undefined);
          throwApiError(response, payload);
        }
        return response;
      }

      async function* streamEvents(
        id: string,
        options: StreamEventsOptions = {},
      ): AsyncGenerator<RunEvent, void, void> {
        const runId = runPath(id).run_id;
        let cursor = options.after ?? 0;
        if (!Number.isInteger(cursor) || cursor < 0 || cursor > MAX_EVENT_SEQ) {
          throw new TypeError('Invalid event sequence');
        }
        let failures = 0;
        let settled = false;

        for (;;) {
          try {
            let delivered = 0;
            const response = await openStream(
              runId,
              'events?after=' + String(cursor),
              options,
            );
            for await (const data of readServerSentData(response)) {
              const raw: unknown = JSON.parse(data);
              const event = wire.zRunEvent.safeParse(raw);
              if (!event.success) {
                const unknownEvent = parseUnknownEventEnvelope(raw);
                if (unknownEvent === undefined) {
                  throw new PatinaProtocolError(
                    response.status,
                    'An event does not match the protocol.',
                  );
                }
                if (unknownEvent.seq <= cursor) continue;
                cursor = unknownEvent.seq;
                delivered += 1;
                failures = 0;
                continue;
              }
              if (event.data.seq <= cursor) continue;
              cursor = event.data.seq;
              delivered += 1;
              failures = 0;
              yield event.data;
              if (wire.isTerminalRunEvent(event.data)) return;
            }
            if (settled && delivered === 0) return;
            const { status } = await getRun(runId, options);
            settled =
              wire.isTerminalRunStatus(status) || status === 'needs_attention';
            if (!settled) await delay(RECONNECT_DELAY_MS);
          } catch (error) {
            failures += 1;
            if (
              options.signal?.aborted ||
              error instanceof PatinaApiError ||
              error instanceof PatinaProtocolError ||
              failures > MAX_STREAM_FAILURES
            )
              throw error;
            await delay(RECONNECT_DELAY_MS * failures);
          }
        }
      }

      return {
        getRun,
        streamEvents,
        openUiStream(id: string, options?: RequestOptions) {
          return openStream(id, 'ui-stream', options);
        },
        createSession(body: CreateSessionInput, options?: RequestOptions) {
          return readResult(
            sdk.createSession({ ...scoped(options), body }),
            wire.zSessionResponse,
          );
        },
        deleteSession(session: string, options?: RequestOptions) {
          return discardResult(
            sdk.deleteSession({
              ...scoped(options),
              path: sessionPath(session),
            }),
          );
        },
        getSessionDeletionReceipt(session: string, options?: RequestOptions) {
          return readResult(
            sdk.getSessionDeletionReceipt({
              ...scoped(options),
              path: sessionPath(session),
            }),
            wire.zSessionDeletionReceipt,
          );
        },
        async listSessionFiles(session: string, options?: RequestOptions) {
          return (
            await readResult(
              sdk.listSessionFiles({
                ...scoped(options),
                path: sessionPath(session),
              }),
              wire.zSessionFileList,
            )
          ).files;
        },
        putSessionFile(
          session: string,
          path: string,
          content: Uint8Array<ArrayBuffer>,
          options?: RequestOptions,
        ) {
          const body = new Blob([content], {
            type: 'application/octet-stream',
          });
          return readResult(
            sdk.putSessionFile({
              ...scoped(options),
              path: sessionPath(session),
              query: { path },
              body,
            }),
            wire.zSessionFile,
          );
        },
        async readSessionFile(
          session: string,
          path: string,
          options?: RequestOptions,
        ) {
          const blob = await readResult(
            sdk.downloadSessionFile({
              ...scoped(options),
              path: sessionPath(session),
              query: { path },
              parseAs: 'blob',
            }),
          );
          return new Uint8Array(await blob.arrayBuffer());
        },
        deleteSessionFile(
          session: string,
          path: string,
          options?: RequestOptions,
        ) {
          return discardResult(
            sdk.deleteSessionFile({
              ...scoped(options),
              path: sessionPath(session),
              query: { path },
            }),
          );
        },
        submitRun,
        getRunInput(run: string, inputId: string, options?: RequestOptions) {
          return readResult(
            sdk.getRunInput({
              ...scoped(options),
              path: wire.zGetRunInputPath.parse({
                ...runPath(run),
                input_id: inputId,
              }),
            }),
            wire.zRunInputDetail,
          );
        },
        answerRunInput(
          run: string,
          inputId: string,
          body: wire.AnswerRunInputRequest,
          options?: RequestOptions,
        ) {
          return readResult(
            sdk.answerRunInput({
              ...scoped(options),
              path: wire.zGetRunInputPath.parse({
                ...runPath(run),
                input_id: inputId,
              }),
              body: wire.zAnswerRunInputRequest.parse(body),
            }),
            wire.zRunInputReceipt,
          );
        },
        findRunByIdempotencyKey(
          session: string,
          key: string,
          options?: RequestOptions,
        ) {
          return readResult(
            sdk.getRunByIdempotencyKey({
              ...opts(options),
              path: sessionPath(session),
              headers: keyed(key),
            }),
            runResponseValidator,
          );
        },
        reconcileSubmission(
          session: string,
          key: string,
          digest: SubmissionDigest,
          options?: RequestOptions,
        ) {
          return readResult(
            sdk.reconcileRunSubmission({
              ...opts(options),
              path: sessionPath(session),
              headers: keyed(key),
              body: { digest },
            }),
            wire.zReconciliation,
          );
        },
        sendRunMessage(
          id: string,
          body: wire.SendRunMessageRequest,
          options: RequestOptions & { idempotencyKey: string },
        ) {
          return readResult(
            sdk.sendRunMessage({
              ...opts(options),
              path: runPath(id),
              headers: keyed(options.idempotencyKey),
              body: wire.zSendRunMessageRequest.parse(body),
            }),
            wire.zRunMessageReceipt,
          );
        },
        cancelRun(id: string, options?: RequestOptions) {
          return readResult(
            sdk.cancelRun({ ...scoped(options), path: runPath(id) }),
            runResponseValidator,
          );
        },
        getRunAccounting(id: string, options?: RequestOptions) {
          return readResult(
            sdk.getRunAccounting({ ...scoped(options), path: runPath(id) }),
            wire.zRunAccounting,
          );
        },
      };
    },
  };
}

export function createWorkspaceAccountingClient({
  baseUrl,
  accountingKey,
  tenantId,
  fetch: fetchImpl = fetch,
}: Omit<PatinaClientOptions, 'apiKey'> & {
  accountingKey: string;
  tenantId: string;
}) {
  const client = createClient({
    baseUrl,
    auth: accountingKey,
    fetch: fetchImpl,
  });
  const tenant_id = validate(tenantId, scopeName, 'tenant ID');
  return {
    upsertAllocation(body: UpsertAllocationInput, options?: RequestOptions) {
      return readResult(
        sdk.publishAllocation({
          client,
          ...requestOptions(options),
          path: { tenant_id },
          body,
        }),
        wire.zWorkspaceAllocation,
      );
    },
    reconcileAttemptUsage(
      id: string,
      body: ReconcileAttemptUsageInput,
      options?: RequestOptions,
    ) {
      return discardResult(
        sdk.reconcileAttemptUsage({
          client,
          ...requestOptions(options),
          path: { tenant_id, run_id: wire.zRunId.parse(id) },
          body,
        }),
      );
    },
  };
}

export type PatinaClient = ReturnType<typeof createPatinaClient>;
export type BoundPatinaClient = PatinaClient;
export type BoundActorClient = ReturnType<PatinaClient['forActor']>;
export type ActorClient = BoundActorClient;
export type WorkspaceAccountingClient = ReturnType<
  typeof createWorkspaceAccountingClient
>;
export {
  PatinaApiError,
  PatinaAllowanceExhaustedError,
  PatinaProtocolError,
} from './errors.js';
export { readServerSentData } from './server-sent-events.js';
export { computeSubmissionDigest } from './submission-digest.js';
export type { RequestOptions } from './response.js';
