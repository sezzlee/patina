import '@tanstack/react-start/server-only';
import { m } from '@/paraglide/messages';
import { zErrorResponse } from '@sezzlee/patina-contracts/admin';
import { adminEnvironment } from './environment.server';
import { errorName, logLine } from './log.server';

function jsonError(status: number, code: string, message: string): Response {
  return Response.json(
    { code, message },
    { status, headers: { 'Cache-Control': 'no-store' } },
  );
}

export async function proxyLiveStream(signal: AbortSignal): Promise<Response> {
  const { patinaUrl, adminApiKey } = adminEnvironment();
  let upstream: Response;
  try {
    upstream = await fetch(new URL('/admin/v1/live/stream', patinaUrl), {
      headers: {
        Authorization: `Bearer ${adminApiKey}`,
        Accept: 'text/event-stream',
      },
      signal,
    });
  } catch (error) {
    if (signal.aborted) return new Response(null, { status: 499 });
    logLine('error', 'live stream unreachable', { error: errorName(error) });
    return jsonError(502, 'unavailable', m.live_stream_unreachable());
  }

  if (!upstream.ok || upstream.body === null) {
    const parsed = zErrorResponse.safeParse(
      await upstream.json().catch(() => undefined),
    );
    if (upstream.status >= 500) {
      logLine('error', 'live stream upstream error', {
        status: upstream.status,
      });
    }
    return parsed.success
      ? jsonError(upstream.status, parsed.data.code, parsed.data.message)
      : jsonError(
          upstream.status >= 500 ? 502 : upstream.status,
          'internal',
          m.live_stream_unreachable(),
        );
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
