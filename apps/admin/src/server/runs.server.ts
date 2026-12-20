import '@tanstack/react-start/server-only';
import { m } from '@/paraglide/messages';
import {
  PatinaApiError,
  PatinaProtocolError,
} from '@sezzlee/patina-client/admin';
import * as sdk from '@sezzlee/patina-client/admin/generated';
import {
  type QuestionAnswer,
  zRunInputDetail,
  zRunInputReceipt,
  zAdminRunDetail,
  zAdminRunEvent,
  zAdminRunEventPage,
  zErrorResponse,
  type RunId,
} from '@sezzlee/patina-contracts/admin';
import { z } from 'zod';
import { changeAdmin, readAdmin } from './admin.server';
import { adminEnvironment } from './environment.server';
import { errorName, logLine } from './log.server';

const serializableRunDetailSchema = zAdminRunDetail.and(
  z.object({
    input: z.json(),
    instructions: z.json().nullable(),
    result: z.json().nullable(),
  }),
);

const serializableRunEventSchema = zAdminRunEvent.extend({
  payload: z.json(),
});

const serializableRunEventPageSchema = zAdminRunEventPage.extend({
  events: z.array(serializableRunEventSchema),
});

export type SerializableRunDetail = z.output<
  typeof serializableRunDetailSchema
>;
export type SerializableRunEventPage = z.output<
  typeof serializableRunEventPageSchema
>;

export type RunEventsLookup =
  | { kind: 'ok'; page: SerializableRunEventPage }
  | { kind: 'cursor_expired'; message: string };

async function readSdkResult<T>(
  pending: Promise<{ response?: Response; data?: unknown; error?: unknown }>,
  schema: z.ZodType<T>,
): Promise<T> {
  const { response, data, error } = await pending;
  if (response === undefined || !response.ok) {
    const parsed = zErrorResponse.safeParse(error);
    if (response !== undefined && parsed.success) {
      throw new PatinaApiError(response.status, parsed.data);
    }
    throw new PatinaProtocolError(
      response?.status ?? 0,
      m.runs_invalid_response(),
    );
  }
  const parsed = schema.safeParse(data);
  if (!parsed.success) {
    throw new PatinaProtocolError(response.status, m.runs_invalid_protocol());
  }
  return parsed.data;
}

function sdkOptions() {
  const { patinaUrl, adminApiKey } = adminEnvironment();
  return { baseUrl: patinaUrl, auth: adminApiKey };
}

export function readRunDetail(runId: RunId): Promise<SerializableRunDetail> {
  return readAdmin(() =>
    readSdkResult(
      sdk.getAdminRun({
        ...sdkOptions(),
        path: { run_id: runId },
      }),
      serializableRunDetailSchema,
    ),
  );
}

export function readRunQuestion(runId: RunId, inputId: string) {
  return readAdmin(async () => {
    const input = await readSdkResult(
      sdk.getAdminRunInput({
        ...sdkOptions(),
        path: { run_id: runId, input_id: inputId },
      }),
      zRunInputDetail,
    );
    if (
      input.runId !== runId ||
      input.inputId !== inputId ||
      input.request.source !== 'agent' ||
      input.state !== 'open'
    )
      return null;
    return input.request.question;
  });
}

export function answerRunQuestion(
  runId: RunId,
  inputId: string,
  value: QuestionAnswer,
) {
  return changeAdmin(() =>
    readSdkResult(
      sdk.answerAdminRunInput({
        ...sdkOptions(),
        path: { run_id: runId, input_id: inputId },
        body: { action: 'answer', value },
      }),
      zRunInputReceipt.refine(
        (receipt) => receipt.runId === runId && receipt.inputId === inputId,
      ),
    ),
  );
}

export function readRunEventsPage({
  runId,
  after,
  limit,
}: {
  runId: RunId;
  after?: number | undefined;
  limit?: number | undefined;
}): Promise<RunEventsLookup> {
  return readAdmin(async () => {
    try {
      const page = await readSdkResult(
        sdk.listAdminRunEvents({
          ...sdkOptions(),
          path: { run_id: runId },
          query: { after, limit },
        }),
        serializableRunEventPageSchema,
      );
      return { kind: 'ok', page };
    } catch (error) {
      if (
        error instanceof PatinaApiError &&
        error.status === 410 &&
        error.code === 'cursor_expired'
      ) {
        return { kind: 'cursor_expired', message: error.message };
      }
      throw error;
    }
  });
}

function safeJsonError(
  status: number,
  code: string,
  message: string,
  extraHeaders?: Record<string, string>,
): Response {
  return Response.json(
    { code, message },
    {
      status,
      headers: {
        'Cache-Control': 'no-store',
        ...extraHeaders,
      },
    },
  );
}

export async function proxyRunEventStream({
  runId,
  after,
  lastEventId,
  signal,
}: {
  runId: RunId;
  after?: number | undefined;
  lastEventId?: number | undefined;
  signal: AbortSignal;
}): Promise<Response> {
  const { patinaUrl, adminApiKey } = adminEnvironment();
  const upstreamUrl = new URL(
    `/admin/v1/runs/${encodeURIComponent(runId)}/events`,
    patinaUrl,
  );
  if (after !== undefined) {
    upstreamUrl.searchParams.set('after', String(after));
  }

  const headers = new Headers({
    Authorization: `Bearer ${adminApiKey}`,
    Accept: 'text/event-stream',
  });
  if (lastEventId !== undefined) {
    headers.set('Last-Event-ID', String(lastEventId));
  }

  let upstream: Response;
  try {
    upstream = await fetch(upstreamUrl, {
      method: 'GET',
      headers,
      signal,
    });
  } catch (error) {
    if (signal.aborted) {
      return new Response(null, { status: 499 });
    }
    logLine('error', 'run event stream unreachable', {
      error: errorName(error),
    });
    return safeJsonError(502, 'unavailable', m.runs_unreachable());
  }

  if (!upstream.ok) {
    let body: unknown;
    try {
      body = await upstream.json();
    } catch {
      body = undefined;
    }
    const parsed = zErrorResponse.safeParse(body);
    const retryAfter = upstream.headers.get('retry-after');
    const extraHeaders =
      retryAfter === null ? undefined : { 'Retry-After': retryAfter };

    if (parsed.success) {
      if (upstream.status >= 500) {
        logLine('error', 'run event stream upstream error', {
          code: parsed.data.code,
          status: upstream.status,
          requestId: parsed.data.requestId,
        });
      }
      return safeJsonError(
        upstream.status,
        parsed.data.code,
        parsed.data.message,
        extraHeaders,
      );
    }

    logLine('error', 'run event stream unexpected status', {
      status: upstream.status,
    });
    return safeJsonError(
      upstream.status >= 500 ? 502 : upstream.status,
      'internal',
      m.runs_stream_failed(),
      extraHeaders,
    );
  }

  if (upstream.body === null) {
    return safeJsonError(502, 'internal', m.runs_empty_body());
  }

  return new Response(upstream.body, {
    status: 200,
    headers: {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-store, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no',
    },
  });
}
