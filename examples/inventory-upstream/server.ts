// Public inventory API. It authenticates callers, authorizes them for a tenant
// and an item, and maps each route to one fixed method of the private Go service.
// It keeps no state, so any replica can answer any request.
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { setTimeout as sleep } from "node:timers/promises";
import { streamEvents } from "./events.ts";

const PART = /^[a-z0-9][a-z0-9-]{0,62}$/; // contract.json actorId.partPattern
const OPERATION_ID = /^[A-Za-z0-9._-]{1,128}$/;
const ROUTE = /^\/items\/([^/]+)(?:\/(reservations|events))?$/;
const MAX_BODY_BYTES = 1024;
const MAX_QUANTITY = 1_000_000;

/** What a verified credential proves. Take it from your identity provider. */
export interface Identity {
  user: string;
  /** Items the user may access in each tenant. "*" means all. */
  tenants: Record<string, string[]>;
}

export interface Config {
  host: string;
  port: number;
  godoUrl: string;
  /** Development only: fixed bearer tokens. */
  identities: Map<string, Identity>;
  /** Total time for all attempts of one backend call. */
  budgetMs: number;
  attemptMs: number;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): Config {
  const integer = (name: string, value: number, max: number) => {
    const n = env[name] ? Number(env[name]) : value;
    if (!Number.isInteger(n) || n < 0 || n > max) throw new Error(`${name} must be an integer from 0 to ${max}`);
    return n;
  };
  const url = new URL(env.GODO_URL ?? "http://127.0.0.1:8080");
  if (!/^https?:$/.test(url.protocol) || url.username || url.search || url.hash) {
    throw new Error("GODO_URL must be an http(s) URL without credentials, query or fragment");
  }
  if (!env.DEV_IDENTITIES) throw new Error("DEV_IDENTITIES is required; see README.md");
  const identities = new Map<string, Identity>(Object.entries(JSON.parse(env.DEV_IDENTITIES)));
  for (const { user, tenants } of identities.values()) {
    if (!PART.test(user) || !Object.entries(tenants).every(([tenant, items]) => PART.test(tenant) && Array.isArray(items))) {
      throw new Error("DEV_IDENTITIES has an invalid user or tenant");
    }
  }
  return {
    host: env.HOST ?? "127.0.0.1",
    port: integer("PORT", 8081, 65535),
    godoUrl: url.href.replace(/\/+$/, ""),
    identities,
    budgetMs: integer("REQUEST_BUDGET_MS", 10_000, 30_000),
    attemptMs: 3_000,
  };
}

/** Ends the request with a JSON error. */
class HttpError extends Error {
  readonly status: number;
  readonly code: string;
  constructor(status: number, code: string) {
    super(code);
    this.status = status;
    this.code = code;
  }
}

function sendJSON(res: ServerResponse, status: number, body: string) {
  res.writeHead(status, {
    "Content-Type": "application/json; charset=utf-8",
    "Cache-Control": "no-store",
    ...(status === 401 && { "WWW-Authenticate": "Bearer" }),
    ...(status === 503 && { "Retry-After": "1" }),
  });
  res.end(body);
}

export function createUpstreamServer(cfg: Config, stop?: AbortSignal): Server {
  return createServer((req, res) => {
    handle(req, res, cfg, stop).catch((err) => {
      if (!(err instanceof HttpError)) console.error("request failed", err);
      if (res.headersSent) return res.destroy();
      const { status, code } = err instanceof HttpError ? err : { status: 500, code: "internal" };
      sendJSON(res, status, JSON.stringify({ error: code }));
    });
  });
}

async function handle(req: IncomingMessage, res: ServerResponse, cfg: Config, stop?: AbortSignal) {
  const path = (req.url ?? "/").split("?", 1)[0];
  if (path === "/healthz") return sendJSON(res, 200, "{}");
  const identity = authenticate(req, cfg);
  const match = ROUTE.exec(path);
  if (!match) throw new HttpError(404, "not_found");
  const [, item, action] = match;
  if (req.method !== (action === "reservations" ? "POST" : "GET")) throw new HttpError(405, "method_not_allowed");
  const actorId = authorize(req, identity, item);

  switch (action) {
    case "reservations": {
      const operationId = req.headers["idempotency-key"];
      if (typeof operationId !== "string" || !OPERATION_ID.test(operationId)) {
        throw new HttpError(400, "invalid_idempotency_key");
      }
      const payload = await readReservation(req);
      // The actor already scopes keys to one tenant and item.
      const key = `reserve:${identity.user}:${operationId}`;
      return sendJSON(res, 200, await invoke(cfg, actorId, "reserve", payload, key));
    }
    case "events": {
      const cursor = req.headers["last-event-id"] ?? "0";
      if (typeof cursor !== "string" || !/^\d{1,18}$/.test(cursor)) throw new HttpError(400, "invalid_cursor");
      return streamEvents(res, backendURL(cfg, actorId, "ws"), cursor, stop);
    }
    default:
      return sendJSON(res, 200, await invoke(cfg, actorId, "get", ""));
  }
}

function authenticate(req: IncomingMessage, cfg: Config): Identity {
  const token = /^Bearer (\S+)$/i.exec(req.headers.authorization ?? "")?.[1];
  const identity = token === undefined ? undefined : cfg.identities.get(token);
  if (!identity) throw new HttpError(401, "unauthenticated");
  return identity;
}

/** Returns the actor ID once the identity may access the tenant and item. */
function authorize(req: IncomingMessage, identity: Identity, item: string): string {
  const tenant = req.headers["x-tenant"];
  if (typeof tenant !== "string" || !PART.test(tenant)) throw new HttpError(400, "invalid_tenant");
  if (!PART.test(item)) throw new HttpError(400, "invalid_item");
  const items = Object.hasOwn(identity.tenants, tenant) ? identity.tenants[tenant] : [];
  if (!items.includes(item) && !items.includes("*")) throw new HttpError(403, "forbidden");
  return `${tenant}:${item}`;
}

/**
 * Validates the body and serializes it again. A retry must produce the same
 * bytes, also after an upgrade: never change this encoding for "reserve".
 */
async function readReservation(req: IncomingMessage): Promise<string> {
  const chunks: Buffer[] = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size <= MAX_BODY_BYTES) chunks.push(chunk);
  }
  if (size > MAX_BODY_BYTES) throw new HttpError(413, "too_large");
  let quantity: unknown;
  try {
    quantity = JSON.parse(Buffer.concat(chunks).toString()).quantity;
  } catch {
    throw new HttpError(400, "invalid_body");
  }
  if (!Number.isInteger(quantity) || (quantity as number) < 1 || (quantity as number) > MAX_QUANTITY) {
    throw new HttpError(400, "invalid_quantity");
  }
  return JSON.stringify({ quantity });
}

function backendURL(cfg: Config, actorId: string, method: "reserve" | "get" | "ws"): string {
  return `${cfg.godoUrl}/v1/actors/inventory/${encodeURIComponent(actorId)}/${method}`;
}

const RETRIED = new Set([0, 408, 429, 502, 503, 504]); // 0: no response
const NOT_APPLIED = new Set([400, 401, 403, 404, 409, 413, 429, 500, 507]);

/** Calls the backend, retrying the identical request within the budget. */
async function invoke(cfg: Config, actorId: string, method: "reserve" | "get", body: string, key?: string): Promise<string> {
  const url = backendURL(cfg, actorId, method);
  const ends = performance.now() + cfg.budgetMs;
  let unknown = false;
  for (let attempt = 1; ; attempt++) {
    const ms = Math.ceil(Math.max(1, Math.min(cfg.attemptMs, ends - performance.now())));
    let status = 0;
    try {
      const response = await fetch(url, {
        method: "POST",
        headers: { "X-Request-Timeout-Ms": String(Math.ceil(ms * 0.9)), ...(key && { "Idempotency-Key": key }) },
        body,
        redirect: "manual",
        signal: AbortSignal.timeout(ms),
      });
      const result = await response.text();
      status = response.status;
      const provisional = response.headers.get("x-actor-provisional") === "true";
      if (status === 200 && (!key || !provisional)) return result;
      if (status === 200) console.error("reserve returned a provisional result; check the backend configuration");
    } catch {
      status = 0; // lost response or timeout
    }
    if (status === 409) throw new HttpError(409, "idempotency_conflict");
    unknown ||= key !== undefined && !NOT_APPLIED.has(status);
    const wait = Math.random() * Math.min(2_000, 100 * 2 ** attempt);
    if (!RETRIED.has(status) || performance.now() + wait >= ends) {
      // The reservation may exist: the caller must retry under the same key.
      if (unknown) throw new HttpError(504, "outcome_unknown");
      if (RETRIED.has(status)) throw new HttpError(503, "unavailable");
      console.error(`backend refused ${method} with ${status}`);
      throw new HttpError(502, "backend_error");
    }
    await sleep(wait);
  }
}

if (import.meta.main) {
  const cfg = loadConfig();
  const stop = new AbortController();
  const server = createUpstreamServer(cfg, stop.signal);
  server.listen(cfg.port, cfg.host, () => {
    const address = server.address();
    console.log(`listening on http://${cfg.host}:${typeof address === "object" ? address?.port : cfg.port}`);
  });
  for (const signal of ["SIGINT", "SIGTERM"] as const) {
    process.once(signal, () => {
      stop.abort(); // event streams would keep the server open
      server.close();
    });
  }
}
