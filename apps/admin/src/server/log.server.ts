import '@tanstack/react-start/server-only';

type LogFields = Record<string, string | number | boolean | undefined>;

export function logLine(
  level: 'info' | 'warn' | 'error',
  message: string,
  fields: LogFields = {},
): void {
  const line = JSON.stringify({
    time: new Date().toISOString(),
    level,
    message,
    ...fields,
  });
  if (level === 'info') {
    process.stdout.write(`${line}\n`);
  } else {
    process.stderr.write(`${line}\n`);
  }
}

// An error's message can carry a URL or a response body; its class name
// cannot.
export function errorName(error: unknown): string {
  return error instanceof Error ? error.name : typeof error;
}
