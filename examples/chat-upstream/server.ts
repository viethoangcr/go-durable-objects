// Upstream Beacon service: serves the browser chat client and calls godo.
import { readFile } from "node:fs/promises";
import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import path from "node:path";
import type { Duplex } from "node:stream";
import { fileURLToPath } from "node:url";
import { acceptWebSocket, type WebSocketPeer } from "./ws.ts";

const DEFAULT_GODO_URL = "http://127.0.0.1:8080";
const DEFAULT_HOST = "127.0.0.1";
const DEFAULT_PORT = 8081;
const CHAT_DIR = fileURLToPath(new URL("../chat/", import.meta.url));
const RETRY_STATUSES = new Set([429, 502, 503, 504]);
const FATAL_STATUSES = new Set([400, 404, 409, 413]);
const MIME: Record<string, string> = {
  ".css": "text/css; charset=utf-8",
  ".html": "text/html; charset=utf-8",
  ".js": "text/javascript; charset=utf-8",
  ".svg": "image/svg+xml; charset=utf-8",
};

export interface UpstreamConfig {
  host: string;
  port: number;
  godoUrl: string;
  chatDir: string;
  retries: number;
  backoffMs: number;
}

export function loadConfig(env: Record<string, string | undefined> = process.env): UpstreamConfig {
  const rawPort = env.PORT ?? String(DEFAULT_PORT);
  const port = Number(rawPort);
  if (!/^\d+$/.test(rawPort) || !Number.isInteger(port) || port > 65535) {
    throw new Error("PORT must be an integer from 0 to 65535");
  }
  const godoUrl = env.GODO_URL || DEFAULT_GODO_URL;
  let parsed: URL;
  try {
    parsed = new URL(godoUrl);
  } catch {
    throw new Error("GODO_URL must be a valid http(s) URL");
  }
  if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
    throw new Error("GODO_URL must be an http(s) URL");
  }
  if (parsed.search || parsed.hash) {
    throw new Error("GODO_URL must not include a query or fragment");
  }
  return {
    host: env.HOST || DEFAULT_HOST,
    port,
    godoUrl,
    chatDir: env.CHAT_DIR || CHAT_DIR,
    retries: 5,
    backoffMs: 100,
  };
}

export function createUpstreamServer(config: Partial<UpstreamConfig> = {}): Server {
  const cfg: UpstreamConfig = {
    host: DEFAULT_HOST,
    port: DEFAULT_PORT,
    godoUrl: DEFAULT_GODO_URL,
    chatDir: CHAT_DIR,
    retries: 5,
    backoffMs: 100,
    ...config,
  };
  const server = createServer((req, res) => {
    void handleHTTP(req, res, cfg).catch((err) => {
      console.error("chat-upstream request failed", err);
      if (!res.headersSent) sendText(res, 500, "internal error\n");
      else res.destroy();
    });
  });
  server.on("upgrade", (req, socket, head) => {
    let pathname: string;
    try {
      pathname = new URL(req.url ?? "/", "http://upstream").pathname;
    } catch {
      return rejectUpgrade(socket, 400, "Bad Request");
    }
    const match = /^\/v1\/actors\/chatroom\/([^/]+)\/ws$/.exec(pathname);
    if (!match) return rejectUpgrade(socket, 404, "Not Found");
    try {
      if (!decodeURIComponent(match[1])) return rejectUpgrade(socket, 400, "Bad Request");
    } catch {
      return rejectUpgrade(socket, 400, "Bad Request");
    }
    bridge(req, socket, head, match[1], cfg);
  });
  return server;
}

function sendText(res: ServerResponse, status: number, body: string, contentType = "text/plain; charset=utf-8") {
  res.writeHead(status, {
    "Content-Type": contentType,
    "Content-Length": Buffer.byteLength(body),
    "X-Content-Type-Options": "nosniff",
  });
  res.end(body);
}

function rejectUpgrade(socket: Duplex, status: number, message: string) {
  socket.end(`HTTP/1.1 ${status} ${message}\r\nConnection: close\r\nContent-Length: 0\r\n\r\n`);
}

async function handleHTTP(req: IncomingMessage, res: ServerResponse, cfg: UpstreamConfig) {
  const url = new URL(req.url ?? "/", "http://upstream");
  const pathname = url.pathname;
  if (pathname === "/healthz") {
    if (req.method !== "GET" && req.method !== "HEAD") return sendText(res, 405, "method not allowed\n");
    res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8", "Content-Length": 3 });
    res.end(req.method === "HEAD" ? undefined : "ok\n");
    return;
  }
  if (pathname === "/" || pathname === "/chat") {
    if (req.method !== "GET" && req.method !== "HEAD") return sendText(res, 405, "method not allowed\n");
    res.writeHead(302, { Location: `/chat/${url.search}` });
    res.end();
    return;
  }
  if (pathname.startsWith("/chat/")) {
    if (req.method !== "GET" && req.method !== "HEAD") return sendText(res, 405, "method not allowed\n");
    await serveStatic(req, res, pathname, cfg.chatDir);
    return;
  }
  sendText(res, 404, "not found\n");
}

async function serveStatic(req: IncomingMessage, res: ServerResponse, pathname: string, chatDir: string) {
  let relative: string;
  try {
    relative = decodeURIComponent(pathname.slice("/chat/".length));
  } catch {
    return sendText(res, 400, "invalid path\n");
  }
  if (relative === "") relative = "index.html";
  const root = path.resolve(chatDir) + path.sep;
  const target = path.resolve(chatDir, relative);
  if (relative.includes("\0") || relative.includes("\\") || !target.startsWith(root)) {
    return sendText(res, 404, "not found\n");
  }
  let data: Buffer;
  try {
    data = await readFile(target);
  } catch (err) {
    const code = (err as { code?: string }).code;
    if (code === "ENOENT" || code === "EISDIR") return sendText(res, 404, "not found\n");
    throw err;
  }
  res.writeHead(200, {
    "Content-Type": MIME[path.extname(target).toLowerCase()] ?? "application/octet-stream",
    "Content-Length": data.length,
    "X-Content-Type-Options": "nosniff",
  });
  res.end(req.method === "HEAD" ? undefined : data);
}

function bridge(req: IncomingMessage, socket: Duplex, head: Buffer, roomSegment: string, cfg: UpstreamConfig) {
  let peer: WebSocketPeer | null = null;
  let upstream: WebSocket | null = null;
  let upstreamOpen = false;
  let stopped = false;
  const queued: string[] = [];
  const controllers = new Set<AbortController>();

  function stop(code = 1000, reason = "") {
    if (stopped) return;
    stopped = true;
    for (const controller of controllers) controller.abort();
    controllers.clear();
    peer?.close(code, reason);
    try {
      upstream?.close(1000);
    } catch {
      // Already closed.
    }
  }

  async function invoke(frame: Record<string, unknown>) {
    if (
      frame.method !== "send_message" ||
      typeof frame.idempotencyKey !== "string" ||
      frame.idempotencyKey.length === 0 ||
      typeof frame.payload !== "string"
    ) {
      stop(1008, "unsupported invoke");
      return;
    }
    const body = Buffer.from(frame.payload, "base64");
    if (body.length === 0) {
      stop(1008, "empty message");
      return;
    }
    const controller = new AbortController();
    controllers.add(controller);
    try {
      const response = await callGodo(cfg, roomSegment, frame.idempotencyKey, body, controller.signal);
      if (stopped || controller.signal.aborted) return;
      if (response.status === 200) {
        const result = Buffer.from(await response.arrayBuffer());
        if (stopped || controller.signal.aborted) return;
        peer?.send(
          JSON.stringify({
            type: "result",
            idempotencyKey: frame.idempotencyKey,
            payload: result.toString("base64"),
          }),
        );
        return;
      }
      if (FATAL_STATUSES.has(response.status)) stop(1008, `godo rejected the request (${response.status})`);
      else stop(1013, `godo unavailable (${response.status})`);
    } catch {
      if (!stopped && !controller.signal.aborted) stop(1013, "godo unavailable");
    } finally {
      controllers.delete(controller);
    }
  }

  peer = acceptWebSocket(req, socket, head, {
    onMessage(text) {
      if (stopped) return;
      let frame: unknown;
      try {
        frame = JSON.parse(text);
      } catch {
        stop(1008, "invalid JSON");
        return;
      }
      if (frame === null || typeof frame !== "object" || Array.isArray(frame)) {
        stop(1008, "invalid frame");
        return;
      }
      const record = frame as Record<string, unknown>;
      if (record.type === "invoke") {
        void invoke(record);
        return;
      }
      const outbound = JSON.stringify(record);
      if (upstreamOpen && upstream) {
        try {
          upstream.send(outbound);
        } catch {
          stop(1013, "godo unavailable");
        }
      } else if (queued.length < 64) {
        queued.push(outbound);
      } else {
        stop(1013, "too many queued frames");
      }
    },
    onClose() {
      stop(1000);
    },
  });
  if (!peer) return;

  const upstreamURL = new URL(`/v1/actors/chatroom/${roomSegment}/ws`, cfg.godoUrl);
  upstreamURL.protocol = upstreamURL.protocol === "https:" ? "wss:" : "ws:";
  try {
    upstream = new WebSocket(upstreamURL.href);
  } catch {
    stop(1013, "godo connection failed");
    return;
  }

  upstream.addEventListener("open", () => {
    if (stopped) {
      upstream?.close(1000);
      return;
    }
    upstreamOpen = true;
    for (const frame of queued.splice(0)) {
      try {
        upstream?.send(frame);
      } catch {
        stop(1013, "godo unavailable");
        return;
      }
    }
  });
  upstream.addEventListener("message", (event) => {
    if (stopped) return;
    if (typeof event.data === "string") peer?.send(event.data);
  });
  upstream.addEventListener("close", (event) => {
    if (stopped) return;
    stop(normalizeCloseCode(event.code), event.reason);
  });
  upstream.addEventListener("error", () => {
    // A close event follows and reports the failure to the browser.
  });
}

function normalizeCloseCode(code: number): number {
  if (code === 1000 || code === 1001 || code === 1008 || code === 1011 || code === 1012 || code === 1013) {
    return code;
  }
  if (code >= 3000 && code <= 4999) return code;
  return 1011;
}

async function callGodo(
  cfg: UpstreamConfig,
  roomSegment: string,
  idempotencyKey: string,
  body: Buffer,
  signal: AbortSignal,
): Promise<Response> {
  const url = new URL(`/v1/actors/chatroom/${roomSegment}/send_message`, cfg.godoUrl);
  for (let attempt = 0; ; attempt++) {
    try {
      const response = await fetch(url, {
        method: "POST",
        headers: {
          "Content-Type": "application/octet-stream",
          "Idempotency-Key": idempotencyKey,
        },
        body,
        signal,
      });
      if (!RETRY_STATUSES.has(response.status) || attempt >= cfg.retries) return response;
      await response.arrayBuffer().catch(() => {});
    } catch (err) {
      if (signal.aborted || attempt >= cfg.retries) throw err;
    }
    // Ambiguous failures may have committed; retry with the same key and body.
    const delay = Math.min(2000, cfg.backoffMs * 2 ** attempt);
    await sleep(delay * (0.5 + Math.random() * 0.5), signal);
  }
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    const abort = () => {
      clearTimeout(timer);
      reject(signal.reason ?? new Error("aborted"));
    };
    const timer = setTimeout(() => {
      signal.removeEventListener("abort", abort);
      resolve();
    }, ms);
    if (signal.aborted) abort();
    else signal.addEventListener("abort", abort, { once: true });
  });
}

const isMain = process.argv[1] !== undefined && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  try {
    const cfg = loadConfig();
    const server = createUpstreamServer(cfg);
    server.listen(cfg.port, cfg.host, () => {
      console.log(`chat-upstream listening on http://${cfg.host}:${cfg.port} -> ${cfg.godoUrl}`);
    });
    for (const signal of ["SIGINT", "SIGTERM"] as const) {
      process.once(signal, () => {
        server.close(() => process.exit(0));
        setTimeout(() => process.exit(0), 500).unref();
      });
    }
  } catch (err) {
    console.error(err instanceof Error ? err.message : err);
    process.exit(1);
  }
}
