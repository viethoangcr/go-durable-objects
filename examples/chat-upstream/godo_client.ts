// Minimal, zero-dependency godo HTTP/WebSocket transport client.
// Application code should wrap this in per-actor typed facades (see chatroom.ts)
// so callers get full language-server autocomplete without hand-rolling URLs or
// idempotent retry loops.

const RETRY_STATUSES = new Set([429, 502, 503, 504]);
const UNKNOWN_STATUSES = new Set([502, 503, 504]);
const FATAL_STATUSES = new Set([400, 404, 409, 413]);

export interface GodoClientOptions {
  baseUrl: string;
  retries?: number;
  backoffMs?: number;
  maxBackoffMs?: number;
}

export class GodoError extends Error {
  readonly status: number;
  readonly fatal: boolean;

  constructor(status: number, message: string) {
    super(message);
    this.name = "GodoError";
    this.status = status;
    this.fatal = FATAL_STATUSES.has(status);
  }
}

export class GodoClient {
  private readonly baseUrl: string;
  private readonly retries: number;
  private readonly backoffMs: number;
  private readonly maxBackoffMs: number;

  constructor(opts: GodoClientOptions) {
    this.baseUrl = opts.baseUrl;
    this.retries = opts.retries ?? 5;
    this.backoffMs = opts.backoffMs ?? 100;
    this.maxBackoffMs = opts.maxBackoffMs ?? 2000;
  }

  /** Invokes a read-only JSON actor method. Omit input when the method takes no payload. */
  async query<In, Out>(
    namespace: string,
    actorId: string,
    method: string,
    input?: In,
    signal?: AbortSignal,
  ): Promise<Out> {
    const body = input === undefined ? Buffer.alloc(0) : Buffer.from(JSON.stringify(input));
    const raw = await this.invokeBytes(namespace, actorId, method, body, undefined, signal);
    return (raw.length > 0 ? JSON.parse(raw.toString("utf8")) : undefined) as Out;
  }

  /** Invokes a mutating JSON actor method with a required idempotency key. */
  async mutate<In, Out>(
    namespace: string,
    actorId: string,
    method: string,
    input: In,
    idempotencyKey: string,
    signal?: AbortSignal,
  ): Promise<Out> {
    if (!idempotencyKey) throw new GodoError(400, "idempotency key is required");
    const body = Buffer.from(JSON.stringify(input));
    const raw = await this.invokeBytes(namespace, actorId, method, body, idempotencyKey, signal);
    return (raw.length > 0 ? JSON.parse(raw.toString("utf8")) : undefined) as Out;
  }

  /**
   * Invokes an actor method with opaque bytes, retrying transient failures.
   * After an attempt with an unknown outcome (network error, 502, 503 or 504), a
   * later rejection cannot settle it and is thrown as a GodoError with status 503.
   * Keep the key and body to settle the operation later.
   * A key with control characters or leading or trailing spaces is thrown as a
   * GodoError with status 400 before sending.
   */
  async invokeBytes(
    namespace: string,
    actorId: string,
    method: string,
    body: Buffer,
    idempotencyKey?: string,
    signal?: AbortSignal,
  ): Promise<Buffer> {
    if (idempotencyKey && !validHeaderKey(idempotencyKey)) {
      throw new GodoError(400, "invalid idempotency key: leading or trailing spaces or control characters");
    }
    const path = `/v1/actors/${encodeURIComponent(namespace)}/${encodeURIComponent(actorId)}/${encodeURIComponent(method)}`;
    const url = new URL(path, this.baseUrl);
    const headers: Record<string, string> = {
      "Content-Type": "application/octet-stream",
    };
    // fetch writes each header character as one byte, so spell out the UTF-8 bytes.
    if (idempotencyKey) headers["Idempotency-Key"] = Buffer.from(idempotencyKey, "utf8").toString("latin1");

    let unknownOutcome = false;
    for (let attempt = 0; ; attempt++) {
      try {
        const response = await fetch(url, { method: "POST", headers, body, signal });
        if (response.status === 200) {
          return Buffer.from(await response.arrayBuffer());
        }
        const retryable = RETRY_STATUSES.has(response.status) && attempt < this.retries;
        if (!retryable) {
          const text = (await response.text().catch(() => "")).trim();
          const message = text || `godo rejected the request (${response.status})`;
          if (unknownOutcome && !UNKNOWN_STATUSES.has(response.status)) {
            throw new GodoError(503, `outcome unknown; last attempt (${response.status}): ${message}`);
          }
          throw new GodoError(response.status, message);
        }
        if (UNKNOWN_STATUSES.has(response.status)) unknownOutcome = true;
        await response.arrayBuffer().catch(() => {});
      } catch (err) {
        if (err instanceof GodoError || signal?.aborted || attempt >= this.retries) throw err;
        unknownOutcome = true;
      }
      // Ambiguous failures may have committed; retry with the same key and body.
      const delay = Math.min(this.maxBackoffMs, this.backoffMs * 2 ** attempt);
      await sleep(delay * (0.5 + Math.random() * 0.5), signal);
    }
  }

  /** Returns the WebSocket stream URL for one actor instance. */
  streamURL(namespace: string, actorId: string): URL {
    const path = `/v1/actors/${encodeURIComponent(namespace)}/${encodeURIComponent(actorId)}/ws`;
    const url = new URL(path, this.baseUrl);
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    return url;
  }
}

/** Reports whether key reaches godo unchanged as a header value. */
function validHeaderKey(key: string): boolean {
  for (let i = 0; i < key.length; i++) {
    const code = key.charCodeAt(i);
    if (code < 0x20 || code === 0x7f) return false;
  }
  return !key.startsWith(" ") && !key.endsWith(" ");
}

function sleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const abort = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? new Error("aborted"));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", abort);
      resolve();
    }, ms);
    if (signal?.aborted) abort();
    else signal?.addEventListener("abort", abort, { once: true });
  });
}
