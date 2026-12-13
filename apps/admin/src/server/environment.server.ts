import '@tanstack/react-start/server-only';
import { z } from 'zod';

const accessSchema = z.union([
  z.strictObject({
    kind: z.literal('cloudflare'),
    // The token's issuer is the bare origin, so a trailing slash in the
    // variable must not make every token fail.
    teamDomain: z
      .url({ protocol: /^https$/ })
      .transform((url) => new URL(url).origin),
    audience: z.string().regex(/^[0-9a-f]{64}$/),
  }),
  z.strictObject({
    kind: z.literal('password'),
    password: z.string().regex(/^[\x20-\x7E]{16,}$/),
    secret: z.string().refine((value) => Buffer.byteLength(value) >= 32),
  }),
  z.strictObject({ kind: z.literal('none') }),
]);

const environmentSchema = z
  .object({
    NODE_ENV: z.string().optional(),
    PATINA_URL: z.url({ protocol: /^https?$/ }),
    ADMIN_API_KEY: z.string().regex(/^[\x21-\x7E]{32,512}$/),
    CF_ACCESS_TEAM_DOMAIN: z.string().optional(),
    CF_ACCESS_AUD: z.string().optional(),
    ADMIN_PASSWORD: z.string().optional(),
    ADMIN_SESSION_SECRET: z.string().optional(),
  })
  .transform(({ NODE_ENV, PATINA_URL, ADMIN_API_KEY, ...access }, context) => {
    const cloudflare =
      access.CF_ACCESS_TEAM_DOMAIN !== undefined ||
      access.CF_ACCESS_AUD !== undefined;
    const password =
      access.ADMIN_PASSWORD !== undefined ||
      access.ADMIN_SESSION_SECRET !== undefined;
    if (cloudflare && password) {
      context.addIssue({
        code: 'custom',
        message:
          'Do not combine CF_ACCESS_TEAM_DOMAIN / CF_ACCESS_AUD with ADMIN_PASSWORD / ADMIN_SESSION_SECRET.',
      });
      return z.NEVER;
    }
    if (!cloudflare && !password && NODE_ENV !== 'development') {
      context.addIssue({
        code: 'custom',
        message:
          'Set CF_ACCESS_TEAM_DOMAIN and CF_ACCESS_AUD or ADMIN_PASSWORD and ADMIN_SESSION_SECRET unless NODE_ENV is development.',
      });
      return z.NEVER;
    }
    const parsedAccess = accessSchema.safeParse(
      cloudflare
        ? {
            kind: 'cloudflare',
            teamDomain: access.CF_ACCESS_TEAM_DOMAIN,
            audience: access.CF_ACCESS_AUD,
          }
        : password
          ? {
              kind: 'password',
              password: access.ADMIN_PASSWORD,
              secret: access.ADMIN_SESSION_SECRET,
            }
          : { kind: 'none' },
    );
    if (!parsedAccess.success) {
      context.addIssue({
        code: 'custom',
        message: password
          ? 'ADMIN_PASSWORD must have at least 16 printable ASCII characters and ADMIN_SESSION_SECRET at least 32 bytes.'
          : 'CF_ACCESS_TEAM_DOMAIN must be https://<team>.cloudflareaccess.com and CF_ACCESS_AUD the application AUD tag.',
      });
      return z.NEVER;
    }
    return {
      patinaUrl: PATINA_URL,
      adminApiKey: ADMIN_API_KEY,
      access: parsedAccess.data,
    };
  });

export type AdminEnvironment = z.output<typeof environmentSchema>;

let parsed: AdminEnvironment | undefined;

// Only the names of the failing variables are reported: their values include
// the admin key.
export function adminEnvironment(): AdminEnvironment {
  if (parsed !== undefined) {
    return parsed;
  }
  const result = environmentSchema.safeParse(process.env);
  if (!result.success) {
    const problems = result.error.issues.map((issue) =>
      issue.path.length > 0 ? issue.path.join('.') : issue.message,
    );
    throw new Error(`Invalid environment: ${problems.join('; ')}`);
  }
  parsed = result.data;
  return parsed;
}
