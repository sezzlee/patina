import { m } from '@/paraglide/messages';
import { runIdSchema } from '@sezzlee/patina-contracts/admin';
import { createFileRoute } from '@tanstack/react-router';

const CURSOR_PATTERN = /^[0-9]{1,9}$/;

function parseCursor(raw: string | null): number | undefined | 'invalid' {
  if (raw === null || raw === '') return undefined;
  if (!CURSOR_PATTERN.test(raw)) return 'invalid';
  return Number.parseInt(raw, 10);
}

export const Route = createFileRoute('/api/runs/$runId/events')({
  server: {
    handlers: {
      GET: async ({ request, params }) => {
        const fetchSite = request.headers.get('sec-fetch-site');
        if (fetchSite === 'cross-site') {
          return new Response(m.runs_forbidden(), { status: 403 });
        }

        const { isAccessGranted } = await import('@/server/access.server');
        if (!(await isAccessGranted(request))) {
          return new Response(m.runs_forbidden(), { status: 403 });
        }

        const parsedId = runIdSchema.safeParse(params.runId);
        if (!parsedId.success) {
          return Response.json(
            { code: 'invalid_request', message: m.runs_invalid_id() },
            { status: 400, headers: { 'Cache-Control': 'no-store' } },
          );
        }

        const url = new URL(request.url);
        const after = parseCursor(url.searchParams.get('after'));
        if (after === 'invalid') {
          return Response.json(
            { code: 'invalid_request', message: m.runs_invalid_after() },
            { status: 400, headers: { 'Cache-Control': 'no-store' } },
          );
        }

        const lastEventId = parseCursor(request.headers.get('last-event-id'));
        if (lastEventId === 'invalid') {
          return Response.json(
            {
              code: 'invalid_request',
              message: m.runs_invalid_event(),
            },
            { status: 400, headers: { 'Cache-Control': 'no-store' } },
          );
        }

        const { proxyRunEventStream } = await import('@/server/runs.server');
        return proxyRunEventStream({
          runId: parsedId.data,
          after,
          lastEventId,
          signal: request.signal,
        });
      },
    },
  },
});
