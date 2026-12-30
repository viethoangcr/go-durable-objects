// Reads and changes the JSON state of one actor. Copy it into your service.
import { setTimeout as sleep } from "node:timers/promises";

const RETRIED = new Set([0, 408, 429, 502, 503, 504]); // 0: no reply
const NOT_APPLIED = new Set([400, 401, 403, 404, 409, 413, 429, 500, 507]);

export class GodoError extends Error {
  readonly status: number;
  /**
   * This call may have saved the change: retry later under the same operation ID.
   * An operation once unknown stays so until update returns, whatever a retry throws.
   */
  readonly unknown: boolean;
  constructor(status: number, unknown: boolean) {
    super(`godo: status ${status}${unknown ? ", outcome unknown" : ""}`);
    this.status = status;
    this.unknown = unknown;
  }
}

interface Document<S> {
  revision: number;
  state: S | null; // null until the first change
}

export interface Change<S> {
  state: S;
  event?: unknown;
}

/** Sends one request, repeating the same bytes and key until `ends`. */
async function call(url: string, method: "get" | "commit", ends: number, body = "", key?: string) {
  let unknown = false;
  for (let attempt = 1; ; attempt++) {
    const ms = Math.ceil(Math.max(1, Math.min(5_000, ends - performance.now())));
    let status = 0;
    try {
      const reply = await fetch(`${url}/${method}`, {
        method: "POST",
        headers: { "X-Request-Timeout-Ms": String(Math.ceil(ms * 0.9)), ...(key && { "Idempotency-Key": key }) },
        body,
        redirect: "manual",
        signal: AbortSignal.timeout(ms),
      });
      const text = await reply.text(); // a cut-off result is a lost reply
      status = reply.status;
      if (status === 200) return { status, text };
    } catch {
      status = 0; // lost reply or timeout
    }
    // For a commit, both settle the outcome: see update.
    if (key && (status === 400 || status === 409)) return { status, text: "" };
    unknown ||= key !== undefined && !NOT_APPLIED.has(status);
    const wait = Math.random() * Math.min(2_000, 100 * 2 ** attempt);
    if (!RETRIED.has(status) || performance.now() + wait >= ends) throw new GodoError(status, unknown);
    await sleep(wait);
  }
}

const actorURL = (baseUrl: string, actorId: string) => `${baseUrl}/v1/actors/state/${encodeURIComponent(actorId)}`;

async function get<S>(url: string, ends: number): Promise<Document<S>> {
  return JSON.parse((await call(url, "get", ends)).text);
}

export const read = <S>(baseUrl: string, actorId: string, budgetMs = 10_000) =>
  get<S>(actorURL(baseUrl, actorId), performance.now() + budgetMs);

/**
 * Applies one operation at most once and returns the latest known state.
 *
 * `change` holds the business rule. It runs again when another writer saved
 * first, so it must have no side effects. It returns undefined to leave the state
 * as it is, and throws to refuse. It can also run after its own change was saved,
 * so a rule that can refuse must first look for that change.
 *
 * `operationId` names the operation for good. Reuse it to retry, even from
 * another process, and never for a different operation. It is sent as a header, so
 * it must be visible ASCII. An actor ID must not be "." or "..".
 *
 * Throws GodoError with status 429 if other writers kept saving first until the
 * budget ran out (retry later), and 400 if the actor refused the request (do not).
 */
export async function update<S>(
  baseUrl: string, actorId: string, operationId: string,
  change: (state: S | null) => Change<S> | undefined, budgetMs = 10_000,
): Promise<S | null> {
  if (!/^[!-~]+$/.test(operationId)) throw new TypeError("operationId must be visible ASCII");
  const url = actorURL(baseUrl, actorId);
  const ends = performance.now() + budgetMs;
  let sent: number | undefined;
  for (let attempt = 1; ; attempt++) {
    const { revision, state } = await get<S>(url, ends);
    // Not stale, so the actor refused the request itself.
    if (revision === sent) throw new GodoError(400, false);
    const next = change(state);
    if (!next) return state;
    const { status } = await call(url, "commit", ends, JSON.stringify({ revision, ...next }), operationId);
    if (status === 200) return next.state;
    // The key belongs to an earlier attempt that was saved.
    if (status === 409) {
      return (await get<S>(url, ends).catch((err) => { throw new GodoError(err.status, true); })).state;
    }
    // Another writer was first. Nothing was saved, so the key is still unused.
    sent = revision;
    const wait = Math.random() * Math.min(1_000, 10 * 2 ** attempt);
    if (performance.now() + wait >= ends) throw new GodoError(429, false);
    await sleep(wait);
  }
}
