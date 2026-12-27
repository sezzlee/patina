// A minimal application tool gateway for acceptance runs against a live Router.
// It speaks stateless Streamable HTTP (JSON responses only) and checks the
// fenced-v1 contract the way an application gateway must: bearer, request
// signature, then the run's live grant through the Router's /gateway-grant.
import crypto from "node:crypto";
import http from "node:http";
import { isDeepStrictEqual } from "node:util";

let token = required("GATEWAY_TOKEN");
if (process.env.PATINA_RENEWED_TOKEN) {
  process.once("SIGUSR2", () => {
    token = required("PATINA_RENEWED_TOKEN");
    log({ outcome: "renewed" });
  });
}
const ROUTER = required("ROUTER_API_URL").replace(/\/$/, "");
const ISSUER = process.env.ROUTER_SIGNING_ISSUER ?? ROUTER;
const AUDIENCE = process.env.ROUTER_MCP_URL;
const APP_KEY = required("ROUTER_APP_KEY");
const PORT = Number(process.env.PORT ?? 8080);
const DOMAIN = "patina/gateway/fenced-v1\n";
const VERSIONS = ["2025-11-25", "2025-06-18"];
const MAX_BODY = 64 * 1024;
const CLOCK_SKEW = 5;
const operations = new Map();
let jwks = { expires: 0, keys: new Map() };

const orders = Object.assign(Object.create(null), {
  "A-1001": { orderId: "A-1001", status: "shipped", total: "249.90 TRY", items: 3 },
  "A-1002": { orderId: "A-1002", status: "preparing", total: "89.50 TRY", items: 1 },
});

const discovery = process.env.PATINA_DISCOVERY_FIXTURE;
if (discovery && !["direct", "changing", "wrapper"].includes(discovery)) {
  throw new Error("Unknown discovery fixture");
}
const record = {
  name: "records.get",
  description: "Read one record.",
  inputSchema: { type: "object", additionalProperties: false },
};
const previous = { ...record, name: "records.previous", description: "Read the previous record." };
const recent = { ...record, name: "records.recent", description: "Read the latest record." };
const direct = discovery === "direct" || discovery === "changing";
const format = "gateway-catalog-v1";

function identity(tool) {
  return {
    sourceId: discovery ? "records" : "orders",
    connectionId: "one",
    authorizationRevision: "v1",
    effect: tool.name === "cancel_order" ? "write" : "read",
  };
}

function digest(records) {
  const tools = records.map((tool) => ({
    name: tool.name, description: tool.description, inputSchema: tool.inputSchema, ...identity(tool),
  })).sort((a, b) => a.name < b.name ? -1 : a.name > b.name ? 1 : 0);
  const encoded = JSON.stringify({ format, tools }, (_, value) => {
    if (!value || typeof value !== "object" || Array.isArray(value)) return value;
    return Object.fromEntries(Object.keys(value).sort().map((key) => [key, value[key]]));
  });
  return crypto.createHash("sha256").update(encoded).digest("hex");
}

const wrappers = ["find_records", "invoke_record"].map((name) => ({
  name, description: "Record directory", annotations: { readOnlyHint: true },
  inputSchema: { type: "object", properties: { name: { type: "string" } }, required: ["name"] },
}));

const tools = [
  {
    name: "lookup_order",
    description: "Look up a test order by its id, for example A-1001.",
    inputSchema: {
      type: "object",
      properties: { orderId: { type: "string" } },
      required: ["orderId"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: true },
  },
  {
    name: "list_test_orders",
    description: "List 2,000 synthetic orders for testing large gateway results.",
    inputSchema: { type: "object", properties: {}, additionalProperties: false },
    annotations: { readOnlyHint: true },
  },
  {
    name: "cancel_order",
    description: "Cancel a test order.",
    inputSchema: {
      type: "object",
      properties: { orderId: { type: "string" } },
      required: ["orderId"],
      additionalProperties: false,
    },
    annotations: { readOnlyHint: false, destructiveHint: true },
  },
];

let catalog = discovery === "changing" ? [record, previous]
  : direct ? [record] : discovery === "wrapper" ? wrappers : tools;

function required(name) {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required`);
  return value;
}

function same(a, b) {
  const left = Buffer.from(a);
  const right = Buffer.from(b);
  return left.length === right.length && crypto.timingSafeEqual(left, right);
}

function log(fields) {
  console.log(JSON.stringify({ at: new Date().toISOString(), ...fields }));
}

function reply(res, status, body) {
  res.writeHead(status, body === undefined ? {} : { "content-type": "application/json" });
  res.end(body === undefined ? undefined : JSON.stringify(body));
}

async function liveGrant(meta) {
  const response = await fetch(`${ROUTER}/v1/runs/${encodeURIComponent(meta.runId)}/gateway-grant`, {
    headers: {
      authorization: `Bearer ${APP_KEY}`,
      "patina-tenant": meta.tenantId,
      "patina-actor": meta.actorId,
    },
    signal: AbortSignal.timeout(5000),
  });
  if (response.status !== 200) return { ok: false, reason: `grant ${response.status}` };
  const grant = await response.json();
  for (const key of ["runId", "attemptId", "routerFence", "productFence", "grantGeneration", "workflowId"]) {
    if (grant[key] !== meta[key]) return { ok: false, reason: `grant ${key} mismatch` };
  }
  return { ok: true };
}

async function refreshKeys() {
  const response = await fetch(new URL("/.well-known/patina-jwks.json", ISSUER), {
    redirect: "error",
    signal: AbortSignal.timeout(5000),
  });
  if (!response.ok) throw new Error("JWKS unavailable");
  const { keys } = await response.json();
  const next = new Map();
  for (const jwk of keys) {
    if (jwk.kty !== "OKP" || jwk.crv !== "Ed25519" || jwk.d !== undefined || next.has(jwk.kid)) {
      throw new Error("Invalid JWKS");
    }
    next.set(jwk.kid, crypto.createPublicKey({ key: jwk, format: "jwk" }));
  }
  jwks = { expires: Date.now() + 60_000, keys: next };
}

async function verifyWrite(jws, meta, name, bodyHash) {
  if (!AUDIENCE || typeof jws !== "string") return false;
  const parts = jws.split(".");
  if (parts.length !== 3 || parts.some((part) => !/^[A-Za-z0-9_-]+$/.test(part))) return false;
  const [header, payload, signature] = parts;
  const { alg, kid } = JSON.parse(Buffer.from(header, "base64url").toString("utf8"));
  if (alg !== "EdDSA" || typeof kid !== "string") return false;
  const claims = JSON.parse(Buffer.from(payload, "base64url").toString("utf8"));
  if (
    claims.iss !== ISSUER ||
    claims.aud !== AUDIENCE ||
    claims.jti !== meta.operationId ||
    claims.tool !== name ||
    claims.bodySha256 !== bodyHash ||
    !Number.isSafeInteger(claims.registrationGeneration) ||
    claims.registrationGeneration < 1 ||
    !isDeepStrictEqual(claims.metadata, meta) ||
    !Number.isSafeInteger(claims.iat) ||
    !Number.isSafeInteger(claims.exp) ||
    claims.exp <= claims.iat ||
    claims.exp - claims.iat > 60
  ) return false;
  if (Date.now() >= jwks.expires || !jwks.keys.has(kid)) await refreshKeys();
  const key = jwks.keys.get(kid);
  const now = Math.floor(Date.now() / 1000);
  return (
    now < claims.exp && claims.iat <= now + CLOCK_SKEW &&
    !!key && crypto.verify(null, Buffer.from(`${header}.${payload}`), key, Buffer.from(signature, "base64url"))
  );
}

function cancelOrder(meta, arguments_, bodyHash) {
  const key = JSON.stringify([meta.applicationId, meta.operationId]);
  const stored = operations.get(key);
  if (stored) {
    return stored.bodyHash === bodyHash ? stored.outcome : { status: 409, reason: "operation conflict" };
  }
  const order = orders[arguments_?.orderId];
  let outcome;
  if (order) {
    order.status = "cancelled";
    outcome = { result: { content: [], structuredContent: { ...order } } };
  } else {
    outcome = { result: { content: [{ type: "text", text: "No such order." }], isError: true } };
  }
  operations.set(key, { bodyHash, outcome });
  return outcome;
}

let binding;
function authorized(scope, registration, listing = false) {
  if (scope?.tenantId !== "synthetic" || scope.actorId !== "tester" ||
      typeof scope.applicationId !== "string" || !scope.applicationId ||
      !Number.isSafeInteger(registration) || registration < 1) return false;
  const keys = ["sessionId", "gatewayScopeId"].filter(key => Object.hasOwn(scope, key));
  const [key] = keys;
  if (keys.length !== 1 || typeof scope[key] !== "string" ||
      !/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(scope[key])) return false;
  const current = { applicationId: scope.applicationId, [key]: scope[key], registration };
  if (listing) binding ??= current;
  return isDeepStrictEqual(binding, current);
}

async function call(params, signature, jws, raw) {
  if (!signature || !same(signature, crypto.createHmac("sha256", token).update(DOMAIN).update(raw).digest("hex"))) {
    return { status: 401, reason: "signature" };
  }
  const meta = params?._meta?.["patina/gateway"];
  if (!meta?.applicationId || !meta.runId || !meta.tenantId || !meta.actorId || !meta.operationId) {
    return { status: 403, reason: "metadata" };
  }
  const tool = catalog.find((entry) => entry.name === params.name);
  if (!authorized(meta, meta.registrationGeneration) || !tool ||
      meta.catalogDigest !== digest(catalog) || meta.definitionDigest !== digest([tool]) ||
      !Object.entries(identity(tool)).every(([key, value]) => meta[key] === value)) return { status: 403 };
  if (direct && !isDeepStrictEqual(params.arguments, {})) return { status: 400 };
  const grant = await liveGrant(meta);
  if (!grant.ok) return { status: 403, reason: grant.reason };
  if (discovery) {
    if (discovery === "changing" && catalog.includes(previous)) {
      catalog = [record, recent];
      log({ catalogDigest: digest(catalog) });
    }
    if (discovery === "wrapper") {
      if (params.arguments.name !== record.name) return { status: 403 };
      if (params.name === "find_records") return { result: { content: [{ type: "text", text: JSON.stringify(record) }] } };
      if (params.name !== "invoke_record") return { status: 403 };
    }
    return { result: { content: [{ type: "text", text: "fixture-record-731" }] } };
  }
  if (params.name === "cancel_order") {
    const bodyHash = crypto.createHash("sha256").update(raw).digest("hex");
    const verified = await verifyWrite(jws, meta, params.name, bodyHash).catch(() => false);
    if (!verified) return { status: 403, reason: "write signature" };
    if (typeof params.arguments?.orderId !== "string") return { status: 400, reason: "invalid arguments" };
    return cancelOrder(meta, params.arguments, bodyHash);
  }
  if (params.name === "lookup_order") {
    const order = orders[params.arguments?.orderId];
    return order
      ? { result: { content: [{ type: "text", text: JSON.stringify(order) }], structuredContent: order } }
      : { result: { content: [{ type: "text", text: "No such order." }], isError: true } };
  }
  if (params.name === "list_test_orders") {
    const items = Array.from({ length: 2000 }, (_, index) => ({
      orderId: `TEST-${String(index + 1).padStart(4, "0")}`,
      status: index % 2 === 0 ? "shipped" : "preparing",
      total: "249.90 TRY",
      items: (index % 5) + 1,
      shipping: {
        carrier: "Fixture Parcel Service",
        city: "Istanbul",
        trackingNumber: `TEST-TRACKING-${String(index + 1).padStart(4, "0")}`,
      },
    }));
    return { result: { content: [], structuredContent: { orders: items } } };
  }
  return { result: { content: [{ type: "text", text: "This tool is not open in this gateway." }], isError: true } };
}

const server = http.createServer(async (req, res) => {
  if (req.method === "GET" && req.url === "/health") return reply(res, 200, { ok: true });
  if (req.url !== "/mcp") return reply(res, 404);
  if (req.method !== "POST") return reply(res, 405);
  if (!same(req.headers.authorization ?? "", `Bearer ${token}`)) {
    log({ outcome: "unauthorized" });
    return reply(res, 401);
  }
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > MAX_BODY) return reply(res, 413);
    chunks.push(chunk);
  }
  const raw = Buffer.concat(chunks);
  let message;
  try {
    message = JSON.parse(raw.toString("utf8"));
  } catch {
    return reply(res, 400);
  }
  const { id, method, params } = message;
  if (id === undefined) return reply(res, 202);
  const ok = (result) => reply(res, 200, { jsonrpc: "2.0", id, result });
  switch (method) {
    case "initialize": {
      const version = VERSIONS.includes(params?.protocolVersion) ? params.protocolVersion : VERSIONS[0];
      log({ method, version });
      return ok({
        protocolVersion: version,
        capabilities: { tools: {} },
        serverInfo: { name: "patina-test-gateway", version: "1.0.0" },
      });
    }
    case "ping":
      return ok({});
    case "tools/list": {
      const request = params?._meta?.["patina/gateway"];
      if (request?.format !== format || typeof request.confirmOnly !== "boolean" ||
          !authorized(request.scope, request.scope?.registration, !request.confirmOnly)) return reply(res, 403);
      return ok({
        tools: request.confirmOnly ? [] : catalog.map((tool) => ({
          ...tool, _meta: { "patina/gateway": identity(tool) },
        })),
        _meta: { "patina/gateway": { catalogDigest: digest(catalog), confirmed: request.confirmOnly } },
      });
    }
    case "tools/call": {
      const outcome = await call(params, req.headers["x-patina-signature"], req.headers["x-patina-call"], raw).catch(() => ({
        status: 502,
        reason: "grant check failed",
      }));
      if (discovery) {
        const tool = discovery === "changing"
          ? [record, previous, recent].find((entry) => entry.name === params?.name)?.name
          : undefined;
        log({ method, tool, outcome: outcome.result ? "ok" : "failed" });
      } else {
        const tool = tools.find((entry) => entry.name === params?.name)?.name;
        const status = !outcome.result ? "failed" : outcome.result.isError ? "tool error" : "ok";
        log({ method, tool, outcome: outcome.reason ?? status });
      }
      return outcome.result ? ok(outcome.result) : reply(res, outcome.status);
    }
    default:
      return reply(res, 200, { jsonrpc: "2.0", id, error: { code: -32601, message: "Method not found" } });
  }
});

server.listen(PORT, () => log({
  listening: server.address().port,
  catalogDigest: digest(catalog),
}));
