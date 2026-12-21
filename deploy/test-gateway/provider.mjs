// In-memory Responses fixture. No request headers or bodies go to stdout.
import http from 'node:http';

const scripts = new Map();
// Minimal, ephemeral path-style object storage for synthetic session files.
const objects = new Map();
function objectRequest(req, res, body) {
  const path = req.url.split('?')[0];
  if (path === '/eval-files' || path === '/eval-files/') {
    res.setHeader('content-type', 'application/xml');
    return res.end(
      '<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>',
    );
  }
  if (req.method === 'PUT') objects.set(path, body);
  if (req.method === 'DELETE') {
    objects.delete(path);
    res.writeHead(204);
    return res.end();
  }
  const data = objects.get(path);
  if (!data) return json(res, 404);
  res.setHeader('etag', '"fixture"');
  res.setHeader('last-modified', new Date().toUTCString());
  res.setHeader('content-length', req.method === 'PUT' ? 0 : data.length);
  res.end(req.method === 'GET' ? data : undefined);
}

function json(res, status, value) {
  res.writeHead(status, { 'content-type': 'application/json' });
  res.end(JSON.stringify(value));
}

function toolArguments(call, input) {
  if (!call.refFrom && !call.groupFrom) return call.arguments;
  // Discovery references are issued by Patina and must be replayed verbatim.
  const result = input.find(
    (item) =>
      item.type === 'function_call_output' &&
      item.call_id === (call.groupFrom ?? call.refFrom),
  );
  const output =
    typeof result.output === 'string' ? result.output : result.output[0].text;
  if (call.groupFrom) return { ...call.arguments, key: JSON.parse(output).key };
  const { tools } = JSON.parse(output);
  const { ref } = tools.find((tool) => tool.name === call.tool);
  return { ref, arguments_json: JSON.stringify(call.arguments) };
}

function respond(res, request, turn, ordinal) {
  if (turn.error) {
    const { status, retryAfter, type, message } = turn.error;
    if (retryAfter !== undefined) res.setHeader('retry-after', retryAfter);
    return json(res, status, { error: { type, message } });
  }
  const chunks = turn.chunks ?? (turn.text ? [turn.text] : []);
  const output = (turn.calls ?? []).map((call) => ({
    type: 'function_call',
    call_id: call.id,
    name: call.name,
    arguments: JSON.stringify(toolArguments(call, request.input)),
    status: call.status ?? 'completed',
  }));
  const response = {
    id: `resp_${ordinal}`,
    object: 'response',
    model: request.model,
    output,
    status: 'completed',
    usage: turn.usage,
  };
  if (turn.finish && turn.finish !== 'completed') {
    response.status = 'incomplete';
    response.incomplete_details = { reason: turn.finish };
  }
  let sequence = 0;
  const event = (data) =>
    res.write(
      `data: ${JSON.stringify({ ...data, sequence_number: ++sequence })}\n\n`,
    );
  res.writeHead(200, { 'content-type': 'text/event-stream' });
  for (const delta of chunks) {
    event({
      type: 'response.output_text.delta',
      item_id: `msg_${ordinal}`,
      output_index: 0,
      content_index: 0,
      delta,
    });
  }
  if (chunks.length)
    output.unshift({
      type: 'message',
      role: 'assistant',
      content: [{ type: 'output_text', text: chunks.join('') }],
    });
  event({ type: `response.${response.status}`, response });
  res.end();
}

async function handle(req, res) {
  if (req.method === 'GET' && req.url === '/health')
    return json(res, 200, { ok: true });
  const id = /^\/scripts\/([a-f0-9]{32})$/.exec(req.url)?.[1];
  const chunks = [];
  for await (const chunk of req) chunks.push(chunk);
  if (/^\/eval-files(?:[/?]|$)/.test(req.url))
    return objectRequest(req, res, Buffer.concat(chunks));
  const raw = Buffer.concat(chunks).toString('utf8');
  if (id && req.method === 'PUT') {
    if (scripts.has(id)) return json(res, 409);
    const turns = JSON.parse(raw);
    if (!Array.isArray(turns) || !turns.length) return json(res, 400);
    scripts.set(id, { turns, requests: [] });
    return json(res, 201);
  }
  if (id && req.method === 'GET' && scripts.has(id))
    return json(res, 200, scripts.get(id).requests);

  const key = /^Bearer sk-eval-([a-f0-9]{32})$/.exec(
    req.headers.authorization,
  )?.[1];
  const script = scripts.get(key);
  if (!script) return json(res, 401);
  if (req.method === 'GET' && req.url === '/v1/models')
    return json(res, 200, { data: [{ id: 'gpt-5.4-mini' }] });
  if (req.method !== 'POST' || req.url !== '/v1/responses')
    return json(res, 404);
  const ordinal = script.requests.push(raw);
  // Matched scripts are replayable across epochs, retries and resumed campaigns.
  const request = JSON.parse(raw);
  const turn = script.turns[0].match
    ? script.turns.find((t) => JSON.stringify(request.input).includes(t.match))
    : script.turns[ordinal - 1];
  if (!turn)
    return json(res, 400, {
      error: { type: 'invalid_request_error', message: 'Script exhausted' },
    });
  respond(res, request, turn, ordinal);
}

http
  .createServer((req, res) =>
    handle(req, res).catch(() => {
      if (!res.headersSent)
        json(res, 400, {
          error: {
            type: 'invalid_request_error',
            message: 'Invalid fixture turn',
          },
        });
      else res.destroy();
    }),
  )
  .listen(
    Number(process.env.PORT ?? 18081),
    process.env.HOST ?? '127.0.0.1',
    () => {
      console.log('Scripted provider listening');
    },
  );
