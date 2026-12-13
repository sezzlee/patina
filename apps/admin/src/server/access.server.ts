import '@tanstack/react-start/server-only';
import { createRemoteJWKSet, jwtVerify } from 'jose';
import { adminEnvironment } from './environment.server';
import { errorName, logLine } from './log.server';
import { hasSession } from './password.server';

// Cloudflare documents the header rather than the CF_Authorization cookie as
// the token to check: the cookie is not guaranteed to be sent.
const ASSERTION_HEADER = 'cf-access-jwt-assertion';

let keys: ReturnType<typeof createRemoteJWKSet> | undefined;

// Cloudflare Access already stops anyone it has not let in, but only for
// requests that come through Cloudflare. Checking its signed token here also
// stops a request that reaches the server directly.
export async function isAccessGranted(request: Request): Promise<boolean> {
  const { access } = adminEnvironment();
  if (access.kind === 'none') {
    return true;
  }
  if (access.kind === 'password') {
    return hasSession(access.secret);
  }
  const token = request.headers.get(ASSERTION_HEADER);
  if (token === null) {
    return false;
  }
  keys ??= createRemoteJWKSet(
    new URL('/cdn-cgi/access/certs', access.teamDomain),
  );
  try {
    await jwtVerify(token, keys, {
      issuer: access.teamDomain,
      audience: access.audience,
      algorithms: ['RS256'],
    });
    return true;
  } catch (error) {
    logLine('warn', 'access token rejected', { error: errorName(error) });
    return false;
  }
}
