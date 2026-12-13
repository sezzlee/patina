import {
  createCsrfMiddleware,
  createMiddleware,
  createStart,
} from '@tanstack/react-start';
import { login } from './functions/access.functions';
import { nextPath } from './lib/next-path';

// The container's health check runs inside the host without an Access token;
// the route answers "ok" and nothing else.
const HEALTH_PATH = '/health';

const accessMiddleware = createMiddleware().server(
  async ({ request, pathname, handlerType, next }) => {
    if (pathname === HEALTH_PATH) {
      return next();
    }
    const { isAccessGranted } = await import('./server/access.server');
    const { adminEnvironment } = await import('./server/environment.server');
    const password = adminEnvironment().access.kind === 'password';
    if (password && (pathname === '/login' || pathname === login.url)) {
      return next();
    }
    if (!(await isAccessGranted(request))) {
      if (
        password &&
        handlerType === 'router' &&
        pathname !== '/api' &&
        !pathname.startsWith('/api/') &&
        (request.method === 'GET' || request.method === 'HEAD')
      ) {
        const search = new URLSearchParams({
          next: nextPath.parse(pathname + new URL(request.url).search),
        });
        return new Response(null, {
          status: 302,
          headers: {
            Location: `/login?${search}`,
            'Cache-Control': 'no-store',
          },
        });
      }
      return new Response('Forbidden', { status: 403 });
    }
    return next();
  },
);

// Every server function runs with the admin key, so one must never be callable
// from another site's page, whatever cookies the browser attaches.
const csrfMiddleware = createCsrfMiddleware({
  filter: ({ handlerType }) => handlerType === 'serverFn',
});

export const startInstance = createStart(() => ({
  requestMiddleware: [accessMiddleware, csrfMiddleware],
}));
