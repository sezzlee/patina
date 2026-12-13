import { z } from 'zod';

export const nextPath = z
  .string()
  .refine((value) => {
    if (!/^\/(?!\/)[\x21-\x7E]*$/.test(value) || value.includes('\\'))
      return false;
    const base = 'https://panel.invalid';
    const url = new URL(value, base);
    return url.origin === base && !url.pathname.startsWith('//');
  })
  .catch('/applications');
