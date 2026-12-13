// Workers static assets answer a Range request with the whole file and no
// Content-Range, which Safari refuses for video. wrangler.jsonc routes only the
// film through this Worker so it can answer with 206 Partial Content.

interface Env {
  ASSETS: { fetch(request: Request): Promise<Response> };
}

const singleRange = /^bytes=(\d*)-(\d*)$/;

export default {
  async fetch(request: Request, env: Env): Promise<Response> {
    const asset = await env.ASSETS.fetch(request);
    const header = request.headers.get('Range');
    if (asset.status !== 200) return asset;
    if (!header) return withHeaders(asset, asset.status, {});

    const body = await asset.arrayBuffer();
    const range = parseRange(header, body.byteLength);
    if (range === 'whole') {
      return withHeaders(new Response(body, asset), 200, {});
    }
    if (range === 'unsatisfiable') {
      return withHeaders(new Response(null, asset), 416, {
        'Content-Range': `bytes */${body.byteLength}`,
      });
    }
    const [start, end] = range;
    return withHeaders(new Response(body.slice(start, end + 1), asset), 206, {
      'Content-Range': `bytes ${start}-${end}/${body.byteLength}`,
    });
  },
};

function parseRange(
  header: string,
  size: number,
): [number, number] | 'whole' | 'unsatisfiable' {
  const match = singleRange.exec(header.trim());
  if (!match) return 'whole';
  const [, first = '', last = ''] = match;
  if (first === '' && last === '') return 'unsatisfiable';
  if (first === '') {
    const suffix = Number(last);
    if (suffix === 0 || size === 0) return 'unsatisfiable';
    return [Math.max(size - suffix, 0), size - 1];
  }
  const start = Number(first);
  const end = last === '' ? size - 1 : Math.min(Number(last), size - 1);
  if (start >= size || end < start) return 'unsatisfiable';
  return [start, end];
}

function withHeaders(
  response: Response,
  status: number,
  extra: Record<string, string>,
): Response {
  const headers = new Headers(response.headers);
  headers.set('Accept-Ranges', 'bytes');
  headers.delete('Content-Length');
  for (const [name, value] of Object.entries(extra)) headers.set(name, value);
  return new Response(response.body, { status, headers });
}
