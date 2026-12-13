import { PatinaProtocolError } from './errors.js';

/** Reads completed SSE data frames, ignoring comment heartbeats. */
export async function* readServerSentData(
  response: Response,
): AsyncGenerator<string, void, void> {
  if (!response.body)
    throw new PatinaProtocolError(
      response.status,
      'The event stream has no body.',
    );
  const reader = response.body.getReader();
  const decoder = new TextDecoder();
  const data: string[] = [];
  let buffer = '';
  try {
    for (;;) {
      const chunk = await reader.read();
      buffer += chunk.done
        ? decoder.decode()
        : decoder.decode(chunk.value, { stream: true });
      for (;;) {
        const ending = /\r\n|\r|\n/.exec(buffer);
        if (ending === null) break;
        const next = ending.index + ending[0].length;
        if (!chunk.done && ending[0] === '\r' && next === buffer.length) break;
        const line = buffer.slice(0, ending.index);
        buffer = buffer.slice(next);
        if (line === '') {
          if (data.length > 0) yield data.splice(0).join('\n');
        } else if (line === 'data') {
          data.push('');
        } else if (line.startsWith('data:')) {
          const value = line.slice(5);
          data.push(value.startsWith(' ') ? value.slice(1) : value);
        }
      }
      if (chunk.done) return;
    }
  } finally {
    try {
      await reader.cancel();
    } catch {
      // The stream can already have been aborted by its caller.
    }
    reader.releaseLock();
  }
}
