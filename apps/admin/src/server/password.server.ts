import '@tanstack/react-start/server-only';
import { m } from '@/paraglide/messages';
import { createHash, timingSafeEqual } from 'node:crypto';
import {
  deleteCookie,
  getCookie,
  getRequest,
  getRequestIP,
  setCookie,
} from '@tanstack/react-start/server';
import { SignJWT, jwtVerify } from 'jose';
import { z } from 'zod';
import { nextPath } from '../lib/next-path';
import { adminEnvironment } from './environment.server';

const cookie = 'patina_session';
const lifetime = 12 * 60 * 60;
const windowMs = 60_000;
const failures = new Map<string, number[]>();

function cookieOptions() {
  const request = getRequest();
  return {
    httpOnly: true,
    sameSite: 'strict',
    path: '/',
    secure:
      new URL(request.url).protocol === 'https:' ||
      request.headers.get('x-forwarded-proto') === 'https',
  } as const;
}

export async function hasSession(secret: string) {
  const token = getCookie(cookie);
  if (!token) return false;
  try {
    await jwtVerify(token, Buffer.from(secret), {
      algorithms: ['HS256'],
      requiredClaims: ['exp', 'iat'],
      maxTokenAge: lifetime,
    });
    return true;
  } catch {
    return false;
  }
}

function digest(value: string) {
  return createHash('sha256').update(value).digest();
}

function redirectTo(location: string) {
  return new Response(null, {
    status: 303,
    headers: { Location: location, 'Cache-Control': 'no-store' },
  });
}

export async function signIn(form: FormData) {
  const { access } = adminEnvironment();
  if (access.kind !== 'password') return new Response(null, { status: 403 });

  const address = getRequestIP() ?? 'unknown';
  const now = Date.now();
  for (const [client, times] of failures) {
    if ((times.at(-1) ?? 0) <= now - windowMs) failures.delete(client);
  }
  const times = failures.get(address) ?? [];
  if (times.length >= 5) {
    const seconds = Math.ceil(((times.at(-1) ?? now) + windowMs - now) / 1000);
    return new Response(m.login_too_many({ seconds }), {
      status: 429,
      headers: { 'Retry-After': String(seconds) },
    });
  }
  const password = z.string().catch('').parse(form.get('password'));
  if (!timingSafeEqual(digest(password), digest(access.password))) {
    failures.set(address, [
      ...times.filter((time) => time > now - windowMs),
      now,
    ]);
    return new Response(m.login_wrong_password(), { status: 401 });
  }
  failures.delete(address);
  const token = await new SignJWT({})
    .setProtectedHeader({ alg: 'HS256' })
    .setIssuedAt()
    .setExpirationTime(`${lifetime}s`)
    .sign(Buffer.from(access.secret));
  setCookie(cookie, token, { ...cookieOptions(), maxAge: lifetime });
  return redirectTo(nextPath.parse(form.get('next')));
}

export function signOut() {
  deleteCookie(cookie, cookieOptions());
  return redirectTo('/login');
}
