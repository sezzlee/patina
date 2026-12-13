import handler, { createServerEntry } from '@tanstack/react-start/server-entry';
import { paraglideMiddleware } from './paraglide/server';
import { adminEnvironment } from './server/environment.server';

// Parsed while the module loads, so a missing key or an absent Cloudflare
// Access setting in production stops the process before it serves anything.
adminEnvironment();

export default createServerEntry({
  fetch(request) {
    return paraglideMiddleware(request, () => handler.fetch(request));
  },
});
