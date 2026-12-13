import { createServerFn } from '@tanstack/react-start';
import { z } from 'zod';

export const login = createServerFn({ method: 'POST' })
  .validator(z.instanceof(FormData))
  .handler(async ({ data }) => {
    const { signIn } = await import('../server/password.server');
    return signIn(data);
  });

export const logout = createServerFn({ method: 'POST' }).handler(async () => {
  const { signOut } = await import('../server/password.server');
  return signOut();
});

export const usesPassword = createServerFn().handler(async () => {
  const { adminEnvironment } = await import('../server/environment.server');
  return adminEnvironment().access.kind === 'password';
});
