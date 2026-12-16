import { m } from '@/paraglide/messages';
import { createFileRoute } from '@tanstack/react-router';

export const Route = createFileRoute('/api/live/stream')({
  server: {
    handlers: {
      GET: async ({ request }) => {
        if (request.headers.get('sec-fetch-site') === 'cross-site') {
          return new Response(m.runs_forbidden(), { status: 403 });
        }
        const { isAccessGranted } = await import('@/server/access.server');
        if (!(await isAccessGranted(request))) {
          return new Response(m.runs_forbidden(), { status: 403 });
        }
        const { proxyLiveStream } = await import('@/server/live-stream.server');
        return proxyLiveStream(request.signal);
      },
    },
  },
});
