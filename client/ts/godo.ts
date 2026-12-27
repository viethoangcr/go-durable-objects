// Calls godo actors over HTTP and follows their durable events over WebSocket.
// One file, no dependencies, Node 24 or newer. Payload codecs, actor ID rules
// and user authorization stay in the calling service.

const MAX_PAYLOAD_BYTES = 16 << 10;
const OPEN_TIMEOUT_MS = 45_000; // the server allows 30 seconds
const HEARTBEAT = Buffer.from("godo-heartbeat").toString("base64");

/** Bounds one call. Before retry n the client waits random(0, min(maxDelayMs, baseDelayMs * 2 ** n)). */
export interface RetryOptions {
  /** Covers all attempts and waits. Default 10000. */
  budgetMs?: number;
  /** Bounds one attempt within the budget. Default 5000. */
  attemptTimeoutMs?: number;
  /** Default 100. */
  baseDelayMs?: number;
  /** Default 2000. */
  maxDelayMs?: number;
  /** Default Infinity: only the budget ends the retries. */
  maxAttempts?: number;
}

export interface ClientOptions {
  /** An http or https URL. A path prefix is kept. */
  baseUrl: string;
  /**
   * Returns credentials and trace headers. Runs before every attempt and every
   * stream connection, so tokens can rotate. It must honor the signal.
   */
  headers?: (signal: AbortSignal) => Record<string, string> | Promise<Record<string, string>>;
  /**
   * Sends x-actor-key, a routing hint for a proxy that hashes it to keep each
   * actor on one replica.
   */
  stickyRouting?: boolean;
  /** Replaces the global fetch, such as to add client metrics or a TLS dispatcher. */
  fetch?: typeof fetch;
  /** Extra Node WebSocket options, such as a TLS `dispatcher`. */
  webSocketOptions?: Record<string, unknown>;
  /** Bounds a result. Default 8 MiB. */
  maxResponseBytes?: number;
  retry?: RetryOptions;
}

export interface Target {
  namespace: string;
  /** Raw ID. The client escapes it as one path segment. */
  actorId: string;
}

/**
 * One logical request. Encode the payload once and keep the operation until the
 * outcome is known: a retry with other bytes is a different request.
 */
export type Operation = Target & {
  method: string;
  payload?: Uint8Array | string;
} & (
    | {
        /** Idempotency key, required for a mutation. The client never generates one. */
        key: string;
        readOnly?: false;
      }
    | { readOnly: true; key?: string }
  );

export interface Result {
  payload: Buffer;
  /** The change is not durable yet. Never confirm a business outcome from it. */
  provisional: boolean;
  attempts: number;
}

export type ErrorCode =
  | "invalid"
  | "unauthenticated"
  | "forbidden"
  | "not_found"
  | "conflict"
  | "too_large"
  | "overloaded"
  | "handler_failed"
  | "unavailable"
  | "timeout"
  | "canceled"
  | "headers_failed"
  | "generation_changed"
  | "gap"
  | "buffer_full";

export class GodoError extends Error {
  readonly code: ErrorCode;
  /** Last HTTP status, if a response arrived. */
  readonly status?: number;
  readonly attempts: number;
  /**
   * An attempt may have committed the mutation, even if a later one was
   * refused. Report it as unknown, not failed, and settle it with the same
   * operation.
   */
  readonly unknown: boolean;

  constructor(
    code: ErrorCode,
    options: { message?: string; status?: number; attempts?: number; unknown?: boolean; cause?: unknown } = {},
  ) {
    const { message, status, attempts = 0, unknown = false, cause } = options;
    super(
      `godo: ${message ?? code}${status ? ` (HTTP ${status})` : ""}${unknown ? ", outcome unknown" : ""}`,
      cause === undefined ? undefined : { cause },
    );
    this.name = "GodoError";
    this.code = code;
    this.status = status;
    this.attempts = attempts;
    this.unknown = unknown;
  }
}

interface Failure {
  code: ErrorCode;
  status?: number;
  unknown?: boolean;
  retry?: boolean;
  cause?: unknown;
}

const FAILURES: Record<number, Failure> = {
  400: { code: "invalid" },
  401: { code: "unauthenticated" },
  403: { code: "forbidden" },
  404: { code: "not_found" },
  408: { code: "timeout", unknown: true, retry: true },
  409: { code: "conflict" },
  413: { code: "too_large" },
  429: { code: "overloaded", retry: true },
  500: { code: "handler_failed" },
  502: { code: "unavailable", unknown: true, retry: true },
  503: { code: "unavailable", unknown: true, retry: true },
  504: { code: "timeout", unknown: true, retry: true },
};

function invalid(message: string): GodoError {
  return new GodoError("invalid", { message });
}

function positive(name: string, value: number): number {
  if (!(value > 0)) throw invalid(`${name} must be positive`);
  return value;
}

function escapeSegment(segment: string): string {
  // URL parsers collapse dot segments, escaped or not.
  if (typeof segment !== "string" || segment === "" || segment === "." || segment === ".." || !segment.isWellFormed()) {
    throw invalid(`${JSON.stringify(segment)} cannot be a namespace, actor ID or method`);
  }
  // Encode all but RFC 3986 unreserved characters. The Go client must encode the
  // same way, because proxies hash the result for sticky routing.
  return encodeURIComponent(segment).replace(/[!'()*]/g, (c) => `%${c.charCodeAt(0).toString(16).toUpperCase()}`);
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve) => {
    if (signal.aborted) return resolve();
    const done = () => {
      clearTimeout(timer);
      signal.removeEventListener("abort", done);
      resolve();
    };
    const timer = setTimeout(done, ms);
    signal.addEventListener("abort", done);
  });
}

/** Aborts with the parent or after ms. Call dispose to release both. */
function deadline(ms: number, parent?: AbortSignal) {
  const controller = new AbortController();
  const abort = () => controller.abort(parent?.reason);
  const timer = setTimeout(() => controller.abort(new DOMException("deadline exceeded", "TimeoutError")), Math.min(ms, 2 ** 31 - 1));
  if (parent?.aborted) abort();
  parent?.addEventListener("abort", abort);
  return {
    signal: controller.signal,
    dispose() {
      clearTimeout(timer);
      parent?.removeEventListener("abort", abort);
    },
  };
}

/** Rejects when the signal aborts, even if the promise ignores it. */
function abortable<T>(promise: T | Promise<T>, signal: AbortSignal): Promise<T> {
  return new Promise((resolve, reject) => {
    const abort = () => reject(signal.reason);
    if (signal.aborted) abort();
    signal.addEventListener("abort", abort);
    Promise.resolve(promise)
      .then(resolve, reject)
      .finally(() => signal.removeEventListener("abort", abort));
  });
}

/** Safe for concurrent use. Reuse one per service to reuse connections. */
export class Client {
  readonly #base: URL;
  readonly #options: ClientOptions;
  readonly #fetch: typeof fetch;
  readonly #maxResponseBytes: number;
  readonly #retry: Required<RetryOptions>;

  constructor(options: ClientOptions) {
    let base: URL;
    try {
      base = new URL(options.baseUrl);
    } catch {
      throw invalid("baseUrl is not a valid URL");
    }
    if (!/^https?:$/.test(base.protocol) || base.username || base.password || base.search || base.hash) {
      throw invalid("baseUrl must be an http(s) URL without credentials, query or fragment");
    }
    this.#base = base;
    this.#options = options;
    this.#fetch = options.fetch ?? ((input, init) => fetch(input, init));
    this.#maxResponseBytes = positive("maxResponseBytes", options.maxResponseBytes ?? 8 << 20);
    const retry = options.retry ?? {};
    this.#retry = {
      budgetMs: positive("budgetMs", retry.budgetMs ?? 10_000),
      attemptTimeoutMs: positive("attemptTimeoutMs", retry.attemptTimeoutMs ?? 5_000),
      baseDelayMs: positive("baseDelayMs", retry.baseDelayMs ?? 100),
      maxDelayMs: positive("maxDelayMs", retry.maxDelayMs ?? 2_000),
      maxAttempts: positive("maxAttempts", retry.maxAttempts ?? Infinity),
    };
  }

  /**
   * Runs an operation, retrying with the same key and bytes until it settles or
   * the budget ends. Every failure is a GodoError; when its `unknown` field is
   * set, keep the operation and call it again later.
   */
  async call(operation: Operation, options: { signal?: AbortSignal } = {}): Promise<Result> {
    const { key, readOnly = false } = operation;
    const url = this.url(operation, operation.method);
    if (!key && !readOnly) throw invalid("a mutation requires an idempotency key");
    // HTTP would change or refuse any other key.
    if (key && (!/^[ -~]+$/.test(key) || key.trim() !== key)) {
      throw invalid("the idempotency key must be printable ASCII without surrounding spaces");
    }
    const payload = operation.payload ?? "";
    const body = typeof payload === "string" ? Buffer.from(payload) : Buffer.from(payload); // always a copy
    const budget = deadline(this.#retry.budgetMs, options.signal);
    const ends = performance.now() + this.#retry.budgetMs;
    let unknown = false;
    try {
      for (let attempt = 1; ; attempt++) {
        if (budget.signal.aborted) {
          const code = options.signal?.aborted ? "canceled" : "timeout";
          throw new GodoError(code, { attempts: attempt - 1, unknown, cause: budget.signal.reason });
        }
        const outcome = await this.#attempt(operation, url, key, body, budget.signal, ends);
        if ("payload" in outcome) return { ...outcome, attempts: attempt };
        const canceled = options.signal?.aborted && outcome.code === "timeout" && !outcome.status;
        unknown ||= !readOnly && outcome.unknown === true;
        const error = new GodoError(canceled ? "canceled" : outcome.code, {
          status: outcome.status,
          attempts: attempt,
          unknown,
          cause: outcome.cause,
        });
        const wait = this.backoff(attempt);
        if (!outcome.retry || budget.signal.aborted || attempt >= this.#retry.maxAttempts || performance.now() + wait >= ends) {
          throw error;
        }
        await sleep(wait, budget.signal);
      }
    } finally {
      budget.dispose();
    }
  }

  async #attempt(
    target: Target,
    url: URL,
    key: string | undefined,
    body: Buffer,
    parent: AbortSignal,
    ends: number,
  ): Promise<Omit<Result, "attempts"> | Failure> {
    const ms = Math.max(1, Math.min(this.#retry.attemptTimeoutMs, ends - performance.now()));
    const { signal, dispose } = deadline(ms, parent);
    try {
      let headers: Headers;
      try {
        headers = new Headers(await this.headers(target, signal));
      } catch (cause) {
        return { code: signal.aborted ? "timeout" : "headers_failed", cause };
      }
      headers.set("Content-Type", "application/octet-stream");
      headers.delete("Idempotency-Key");
      if (key) headers.set("Idempotency-Key", key);
      // The server gets slightly less time so its answer can arrive before the
      // local deadline.
      headers.set("X-Request-Timeout-Ms", String(Math.min(2 ** 32 - 1, Math.max(1, Math.floor(ms * 0.9)))));
      try {
        // Following a redirect could turn the POST into a GET.
        const response = await this.#fetch(url, { method: "POST", headers, body: body as BodyInit, redirect: "manual", signal });
        if (response.status !== 200) {
          await readBody(response, 4 << 10); // let the connection be reused
          return { status: response.status, ...(FAILURES[response.status] ?? { code: "unavailable", unknown: true }) };
        }
        const payload = await readBody(response, this.#maxResponseBytes);
        if (!payload) return { code: "too_large", status: 200, unknown: true };
        return { payload, provisional: response.headers.get("X-Actor-Provisional") === "true" };
      } catch (cause) {
        return { code: signal.aborted ? "timeout" : "unavailable", unknown: true, retry: true, cause };
      }
    } finally {
      dispose();
    }
  }

  /** Follows one timeline. Use a SubscriptionManager to follow many. */
  subscribe(options: SubscribeOptions): Subscription {
    return new Subscription(this, options);
  }

  /**
   * Opens a raw WebSocket to one actor with the configured headers, for proxies
   * that relay frames. Most callers want subscribe.
   */
  async openSocket(target: Target, signal: AbortSignal = AbortSignal.timeout(OPEN_TIMEOUT_MS)): Promise<WebSocket> {
    const url = this.url(target, "ws");
    url.protocol = url.protocol === "https:" ? "wss:" : "ws:";
    // Node accepts an options object where browsers accept only protocols.
    const init = { ...this.#options.webSocketOptions, headers: await this.headers(target, signal) };
    signal.throwIfAborted();
    return new WebSocket(url, init as unknown as string[]);
  }

  /** @internal */
  url(target: Target, method: string): URL {
    const path = [target.namespace, target.actorId, method].map(escapeSegment).join("/");
    const url = new URL(this.#base);
    url.pathname = `${url.pathname.replace(/\/+$/, "")}/v1/actors/${path}`;
    return url;
  }

  /** @internal */
  async headers(target: Target, signal: AbortSignal): Promise<Record<string, string>> {
    const headers = { ...(await abortable((async () => this.#options.headers?.(signal))(), signal)) };
    if (this.#options.stickyRouting) {
      headers["x-actor-key"] = `${escapeSegment(target.namespace)}/${escapeSegment(target.actorId)}`;
    }
    return headers;
  }

  /** @internal */
  backoff(retry: number): number {
    return Math.random() * Math.min(this.#retry.maxDelayMs, this.#retry.baseDelayMs * 2 ** retry);
  }

  /** @internal Finds why an upgrade failed, which WebSocket does not report. */
  async upgradeStatus(target: Target, parent: AbortSignal): Promise<number> {
    const { signal, dispose } = deadline(5_000, parent);
    try {
      const response = await this.#fetch(this.url(target, "ws"), { headers: await this.headers(target, signal), redirect: "manual", signal });
      await response.body?.cancel();
      return response.status;
    } catch {
      return 0;
    } finally {
      dispose();
    }
  }
}

/** Reads a body, or cancels it and returns null when it exceeds the limit. */
async function readBody(response: Response, limit: number): Promise<Buffer | null> {
  const chunks: Uint8Array[] = [];
  let size = 0;
  for await (const chunk of response.body ?? []) {
    size += chunk.length;
    if (size > limit) return null; // leaving the loop cancels the body
    chunks.push(chunk);
  }
  return Buffer.concat(chunks);
}

export interface SubscribeOptions extends Target {
  /** Durable timeline. Default "". */
  tag?: string;
  /** Extra ephemeral audiences. */
  tags?: string[];
  attachment?: Uint8Array;
  /** Last durable event already applied, for this actor generation. Default 0n. */
  afterSeq?: bigint;
  /** Resume from the cursor after a disconnect. Otherwise the first one is final. */
  reconnect?: boolean;
  signal?: AbortSignal;
  /** Receives messages without a sequence. They are never replayed. */
  onEphemeral?: (message: EphemeralMessage) => void;
  /** Observes each failure before a reconnect. */
  onDisconnect?: (error: GodoError) => void;
  /** Bounds events not acknowledged yet. Defaults: 1024 events, 256 KiB of payload. */
  bufferEvents?: number;
  bufferBytes?: number;
  /**
   * Sends an application ping this often and reconnects after three intervals of
   * silence. Default 15000; 0 disables it, for services that refuse pings.
   */
  heartbeatMs?: number;
  /** Ping frame type, if the service changed `StreamConfig.Ping`. Default "ping". */
  pingType?: string;
}

export interface EphemeralMessage {
  type: string;
  tag: string;
  payload: Buffer;
}

export interface DurableEvent extends EphemeralMessage {
  seq: bigint;
}

interface Frame {
  type?: string;
  tag?: string;
  payload?: string;
  seq?: string | number;
  headSeq?: string | number;
}

interface Ended extends Failure {
  /** Set once the server accepted the subscription. */
  head?: bigint;
  /** The server refused with close 1008. */
  rejected?: boolean;
  /** The connection failed before it opened. */
  refused?: boolean;
}

/** Limits how many connections open at once and pauses all of them on overload. */
interface Gate {
  enter(signal: AbortSignal): Promise<() => void>;
  settle(overloaded: boolean): void;
}

/** Follows one timeline. Call next and ack from one task. */
export class Subscription {
  /** Resolves when the connection has ended for good. Never rejects. */
  readonly closed: Promise<void>;
  readonly #client: Client;
  readonly #options: SubscribeOptions;
  readonly #gate?: Gate;
  readonly #stop = new AbortController();
  readonly #maxEvents: number;
  readonly #maxBytes: number;
  readonly #heartbeatMs: number;
  #queue: DurableEvent[] = []; // cursor+1 through tail
  #bytes = 0;
  #cursor: bigint;
  #tail: bigint;
  #head: bigint;
  #socket?: WebSocket;
  #error?: GodoError;
  #changed = Promise.withResolvers<void>();
  #drained?: () => void;

  /** @internal Use Client.subscribe or SubscriptionManager.subscribe. */
  constructor(client: Client, options: SubscribeOptions, gate?: Gate) {
    client.url(options, "ws"); // validates the target
    this.#client = client;
    this.#options = { ...options };
    this.#gate = gate;
    this.#maxEvents = positive("bufferEvents", options.bufferEvents ?? 1024);
    this.#maxBytes = positive("bufferBytes", options.bufferBytes ?? 256 << 10);
    this.#heartbeatMs = options.heartbeatMs ?? 15_000;
    this.#cursor = this.#tail = this.#head = options.afterSeq ?? 0n;
    const abort = () => this.#stop.abort(options.signal?.reason);
    if (options.signal?.aborted) abort();
    options.signal?.addEventListener("abort", abort);
    this.closed = this.#run().then((error) => {
      options.signal?.removeEventListener("abort", abort);
      this.#error = error;
      this.#changed.resolve();
    });
  }

  /** Last acknowledged sequence. */
  get cursor(): bigint {
    return this.#cursor;
  }

  /** Newest sequence known to exist. Replay has caught up when cursor reaches it. */
  get head(): bigint {
    return this.#head > this.#tail ? this.#head : this.#tail;
  }

  /**
   * Returns the oldest event that is not acknowledged, waiting if needed. Until
   * ack, it returns the same event again. Queued events are returned before the
   * error that ended the subscription.
   */
  async next(options: { signal?: AbortSignal } = {}): Promise<DurableEvent> {
    for (;;) {
      if (options.signal?.aborted) throw new GodoError("canceled", { cause: options.signal.reason });
      if (this.#stop.signal.aborted) throw new GodoError("canceled", { cause: this.#stop.signal.reason });
      if (this.#queue.length > 0) return this.#queue[0];
      if (this.#error) throw this.#error;
      this.#changed = Promise.withResolvers();
      const wake = this.#changed.resolve;
      const signals = [this.#stop.signal, options.signal];
      for (const signal of signals) signal?.addEventListener("abort", wake as () => void);
      await this.#changed.promise;
      for (const signal of signals) signal?.removeEventListener("abort", wake as () => void);
    }
  }

  /**
   * Advances the cursor after the application applied the event from next.
   * Acknowledging an older event again does nothing; skipping one throws.
   */
  ack(seq: bigint): void {
    if (seq <= this.#cursor) return;
    if (seq !== this.#cursor + 1n || this.#queue.length === 0) {
      throw invalid("only the event returned by next can be acknowledged");
    }
    this.#bytes -= this.#queue.shift()!.payload.length;
    this.#cursor = seq;
    if (this.#queue.length === 0) this.#drained?.();
  }

  /**
   * Sends one ephemeral message to streams of this actor that match the tag,
   * including this one. Never retried; throws while disconnected.
   */
  broadcast(tag: string, payload: Uint8Array | string): void {
    const bytes = Buffer.from(payload as Uint8Array);
    if (bytes.length > MAX_PAYLOAD_BYTES) throw new GodoError("too_large");
    if (this.#socket?.readyState !== WebSocket.OPEN) throw new GodoError("unavailable");
    this.#socket.send(JSON.stringify({ type: "ephemeral.broadcast", tag, payload: bytes.toString("base64") }));
  }

  /**
   * Disconnects. cursor and ack still work, so an event being applied can be
   * finished.
   */
  close(): Promise<void> {
    this.#stop.abort();
    return this.closed;
  }

  async #run(): Promise<GodoError> {
    const { reconnect, onDisconnect } = this.#options;
    const stop = this.#stop.signal;
    for (let failures = 0; ; ) {
      const cursor = this.#cursor;
      const head = this.head;
      const tail = this.#tail;
      const started = performance.now();
      let ended = await this.#session(cursor, head);
      if (!stop.aborted && ended.rejected && ended.head === undefined && cursor > 0n) {
        // The server refuses a cursor above the head with the same close code
        // as any other bad subscription, so ask for the head from zero.
        const probe = await this.#session(0n, null);
        if (probe.head !== undefined && probe.head < head) ended = { code: "generation_changed" };
      }
      if (stop.aborted) return new GodoError("canceled", { cause: stop.reason });
      const error = new GodoError(ended.code, { status: ended.status, cause: ended.cause });
      if (!reconnect || !ended.retry) return error;
      if (onDisconnect) queueMicrotask(() => onDisconnect(error)); // its errors are not ours
      if (ended.code === "buffer_full") {
        // Reconnecting sooner would only fill the buffer again.
        await this.#waitDrained();
        failures = 0;
        continue;
      }
      if (this.#tail > tail || performance.now() - started > 15_000) failures = 0;
      await sleep(this.#client.backoff(++failures), stop);
    }
  }

  #waitDrained(): Promise<void> {
    const stop = this.#stop.signal;
    if (this.#queue.length === 0 || stop.aborted) return Promise.resolve();
    return new Promise((resolve) => {
      const done = () => {
        stop.removeEventListener("abort", done);
        resolve();
      };
      this.#drained = done;
      stop.addEventListener("abort", done);
    });
  }

  /** Runs one connection. With a null head it only reads the server's head. */
  async #session(after: bigint, head: bigint | null): Promise<Ended> {
    const stop = this.#stop.signal;
    const leave = await this.#gate?.enter(stop);
    let socket: WebSocket;
    try {
      socket = await this.#open();
    } catch (cause) {
      leave?.();
      return { code: "headers_failed", retry: true, cause };
    }
    let ended = await new Promise<Ended>((resolve) => {
      let accepted: bigint | undefined;
      let opened = false;
      let ping: ReturnType<typeof setInterval> | undefined;
      const silent = () => finish({ code: "timeout", retry: true });
      let silence = setTimeout(silent, OPEN_TIMEOUT_MS);

      const finish = (result: Ended) => {
        clearInterval(ping);
        clearTimeout(silence);
        stop.removeEventListener("abort", abort);
        for (const [type, listener] of Object.entries(listeners)) socket.removeEventListener(type, listener as EventListener);
        this.#socket = undefined;
        socket.close(1000);
        resolve({ ...result, head: accepted });
      };
      const abort = () => finish({ code: "canceled" });
      const listeners = {
        open: () => {
          opened = true;
          const { tag = "", tags = [], attachment } = this.#options;
          socket.send(
            JSON.stringify({
              type: "subscribe",
              tag,
              tags,
              afterSeq: String(after),
              ...(attachment && { attachment: Buffer.from(attachment).toString("base64") }),
            }),
          );
        },
        message: (event: MessageEvent) => {
          let frame: Frame;
          let seq: bigint;
          try {
            frame = JSON.parse(event.data);
            seq = BigInt(frame.seq ?? 0);
            if (accepted === undefined) {
              if (frame.type !== "subscribed") throw new Error("unexpected first frame");
              accepted = BigInt(frame.headSeq ?? 0);
            }
          } catch (cause) {
            return finish({ code: "unavailable", retry: true, cause });
          }
          if (frame.type === "subscribed") {
            leave?.();
            this.#gate?.settle(false);
            if (head === null) return finish({ code: "canceled" });
            if (accepted < head) return finish({ code: "generation_changed" });
            this.#head = accepted;
            this.#socket = socket;
            clearTimeout(silence);
            if (this.#heartbeatMs > 0) {
              const type = this.#options.pingType ?? "ping";
              ping = setInterval(() => socket.send(JSON.stringify({ type, payload: HEARTBEAT })), this.#heartbeatMs);
              silence = setTimeout(silent, 3 * this.#heartbeatMs);
            }
            return;
          }
          if (this.#heartbeatMs > 0) silence.refresh();
          const message = { type: frame.type ?? "", tag: frame.tag ?? "", payload: Buffer.from(frame.payload ?? "", "base64") };
          if (seq === 0n) {
            if (frame.type === "ephemeral.broadcast" || frame.payload !== HEARTBEAT) this.#options.onEphemeral?.(message);
            return;
          }
          const failure = this.#receive({ ...message, seq });
          if (failure) finish(failure);
        },
        close: (event: CloseEvent) => {
          const cause = new Error(`WebSocket closed with ${event.code}`);
          if (event.code === 1008) {
            // After "subscribed", this means expired credentials or a refused
            // broadcast or ping. A new connection can succeed.
            finish({ code: "invalid", rejected: true, retry: accepted !== undefined, cause });
          } else if (event.code === 1013) {
            finish({ code: "overloaded", retry: true, cause });
          } else {
            finish({ code: "unavailable", refused: !opened, retry: true, cause });
          }
        },
      };
      for (const [type, listener] of Object.entries(listeners)) socket.addEventListener(type, listener as EventListener);
      stop.addEventListener("abort", abort);
      if (stop.aborted) abort();
    });
    if (ended.refused) {
      const status = await this.#client.upgradeStatus(this.#options, stop);
      if ([401, 403, 404, 429].includes(status)) ended = { ...FAILURES[status], status };
    }
    leave?.();
    if (ended.code === "overloaded") this.#gate?.settle(true);
    return ended;
  }

  async #open(): Promise<WebSocket> {
    const { signal, dispose } = deadline(OPEN_TIMEOUT_MS, this.#stop.signal);
    try {
      return await this.#client.openSocket(this.#options, signal);
    } finally {
      dispose();
    }
  }

  #receive(event: DurableEvent): Failure | undefined {
    if (event.seq <= this.#tail) return;
    if (event.seq !== this.#tail + 1n) return { code: "gap", retry: true };
    const size = event.payload.length;
    if (this.#queue.length >= this.#maxEvents || (this.#queue.length > 0 && this.#bytes + size > this.#maxBytes)) {
      return { code: "buffer_full", retry: true };
    }
    this.#queue.push(event);
    this.#bytes += size;
    this.#tail = event.seq;
    this.#changed.resolve();
  }
}

export interface ManagerOptions {
  /** Refuses more subscriptions than this. Default 1000. */
  maxSubscriptions?: number;
  /** Connections being opened at once. Default 16. */
  maxConnecting?: number;
  /** Ends every subscription. */
  signal?: AbortSignal;
}

/**
 * Follows many timelines from one process. Each keeps its own connection, cursor
 * and buffer; they share the limit on opening connections and one backoff when
 * the service is overloaded.
 */
export class SubscriptionManager {
  readonly #client: Client;
  readonly #max: number;
  readonly #maxConnecting: number;
  readonly #stop = new AbortController();
  readonly #active = new Map<string, Subscription>();
  readonly #waiting: (() => void)[] = [];
  #connecting = 0;
  #overloads = 0;
  #resumeAt = 0;

  constructor(client: Client, options: ManagerOptions = {}) {
    this.#client = client;
    this.#max = positive("maxSubscriptions", options.maxSubscriptions ?? 1000);
    this.#maxConnecting = positive("maxConnecting", options.maxConnecting ?? 16);
    const { signal } = options;
    const abort = () => void this.close();
    if (signal?.aborted) abort();
    signal?.addEventListener("abort", abort, { once: true });
    this.#stop.signal.addEventListener("abort", () => signal?.removeEventListener("abort", abort));
  }

  /** Subscriptions that have not ended. */
  get size(): number {
    return this.#active.size;
  }

  /**
   * Follows one (namespace, actorId, tag). Reconnects unless told otherwise. It
   * leaves the manager when it ends.
   */
  subscribe(options: SubscribeOptions): Subscription {
    if (this.#stop.signal.aborted) throw new GodoError("canceled", { message: "the subscription manager is closed" });
    const id = JSON.stringify([options.namespace, options.actorId, options.tag ?? ""]);
    if (this.#active.has(id)) throw invalid("this timeline is already followed");
    if (this.#active.size >= this.#max) throw new GodoError("overloaded", { message: "too many subscriptions" });
    const gate = {
      enter: (signal: AbortSignal) => this.#enter(signal),
      settle: (overloaded: boolean) => this.#settle(overloaded),
    };
    const subscription = new Subscription(this.#client, { reconnect: true, ...options }, gate);
    this.#active.set(id, subscription);
    void subscription.closed.then(() => this.#active.delete(id));
    return subscription;
  }

  /** Disconnects every subscription and waits for them. No more can be added. */
  async close(): Promise<void> {
    this.#stop.abort();
    await Promise.all([...this.#active.values()].map((subscription) => subscription.close()));
  }

  async #enter(signal: AbortSignal): Promise<() => void> {
    while (!signal.aborted) {
      const pause = this.#resumeAt - performance.now();
      if (pause > 0) {
        await sleep(pause * (1 + Math.random()), signal);
      } else if (this.#connecting < this.#maxConnecting) {
        break;
      } else {
        await new Promise<void>((resolve) => {
          const wake = () => {
            signal.removeEventListener("abort", wake);
            const i = this.#waiting.indexOf(wake);
            if (i >= 0) this.#waiting.splice(i, 1);
            resolve();
          };
          this.#waiting.push(wake);
          signal.addEventListener("abort", wake);
        });
      }
    }
    this.#connecting++;
    let left = false;
    return () => {
      if (left) return;
      left = true;
      this.#connecting--;
      this.#waiting[0]?.();
    };
  }

  #settle(overloaded: boolean): void {
    if (!overloaded) {
      this.#overloads = 0;
      return;
    }
    // Refusals that arrive during a pause belong to the same overload.
    if (this.#resumeAt > performance.now()) return;
    this.#resumeAt = performance.now() + this.#client.backoff(++this.#overloads);
  }
}
