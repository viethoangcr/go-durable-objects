import assert from "node:assert/strict";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { test } from "node:test";
import { Client, type GodoError } from "../../client/ts/godo.ts";
import { ChatroomActor } from "./chatroom.ts";
import { createUpstreamServer } from "./server.ts";
import { acceptWebSocket, type WebSocketPeer } from "./ws.ts";

interface RecordedRequest {
  url: string | undefined;
  key: string | undefined;
  body: string;
}

interface FakeGodo {
  url: string;
  requests: RecordedRequest[];
  frames: Record<string, unknown>[];
  server: Server;
}

function listen(server: Server): Promise<void> {
  return new Promise((resolve) => server.listen(0, "127.0.0.1", resolve));
}

function urlOf(server: Server): string {
  return `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
}

function closeServer(server: Server): Promise<void> {
  return new Promise((resolve, reject) => {
    server.close((err) => (err ? reject(err) : resolve()));
    server.closeAllConnections();
  });
}

async function startFakeGodo(statuses: number[] = []): Promise<FakeGodo> {
  const requests: RecordedRequest[] = [];
  const frames: Record<string, unknown>[] = [];
  const server = createServer(async (req, res) => {
    if (req.method === "POST" && /^\/v1\/actors\/chatroom\/[^/]+\/send_message$/.test(req.url ?? "")) {
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk as Buffer);
      requests.push({
        url: req.url,
        key: req.headers["idempotency-key"] as string | undefined,
        body: Buffer.concat(chunks).toString("base64"),
      });
      const status = statuses.shift() ?? 200;
      if (status === 200) {
        res.writeHead(200, { "Content-Type": "application/octet-stream" });
        res.end(String(requests.length));
      } else {
        res.writeHead(status).end("failed");
      }
      return;
    }
    res.writeHead(404).end();
  });
  server.on("upgrade", (req, socket, head) => {
    let peer: WebSocketPeer | null = null;
    peer = acceptWebSocket(req, socket, head, {
      onMessage(text) {
        const frame = JSON.parse(text) as Record<string, unknown>;
        frames.push(frame);
        if (frame.type === "subscribe") {
          peer?.send(JSON.stringify({ type: "subscribed", headSeq: "0" }));
          peer?.send(
            JSON.stringify({
              type: "message.created",
              seq: 1,
              payload: Buffer.from("hello").toString("base64"),
            }),
          );
        } else if (frame.type === "ping") {
          peer?.send(JSON.stringify({ type: "pong" }));
        }
      },
      onClose() {},
    });
  });
  await listen(server);
  return { url: urlOf(server), requests, frames, server };
}

function openClient(url: string): Promise<{ ws: WebSocket; messages: Record<string, unknown>[] }> {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(url);
    const messages: Record<string, unknown>[] = [];
    ws.addEventListener("message", (event) => {
      messages.push(JSON.parse(event.data as string) as Record<string, unknown>);
    });
    ws.addEventListener("open", () => resolve({ ws, messages }));
    ws.addEventListener("error", () => reject(new Error("websocket failed to open")));
  });
}

async function waitFor(check: () => boolean, timeoutMs = 2000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error("timed out waiting for condition");
    await new Promise((resolve) => setTimeout(resolve, 10));
  }
}

test("serves the Beacon client and health probe", async () => {
  const upstream = createUpstreamServer({ godoUrl: "http://127.0.0.1:1" });
  await listen(upstream);
  const base = urlOf(upstream);
  try {
    const page = await fetch(`${base}/chat/`);
    assert.equal(page.status, 200);
    assert.match(await page.text(), /Beacon/);

    const redirect = await fetch(base, { redirect: "manual" });
    assert.equal(redirect.status, 302);
    assert.equal(redirect.headers.get("location"), "/chat/");

    const health = await fetch(`${base}/healthz`);
    assert.equal(health.status, 200);
    assert.equal(await health.text(), "ok\n");

    const traversal = await fetch(`${base}/chat/..%2fserver.ts`);
    assert.equal(traversal.status, 404);
  } finally {
    await closeServer(upstream);
  }
});

test("bridges streams and retries send_message with the same key and bytes", async () => {
  const godo = await startFakeGodo([503]);
  const upstream = createUpstreamServer({ godoUrl: godo.url, retries: 2, backoffMs: 1 });
  await listen(upstream);
  const client = await openClient(`${urlOf(upstream).replace("http:", "ws:")}/v1/actors/chatroom/harbor/ws`);
  try {
    client.ws.send(JSON.stringify({ type: "subscribe", afterSeq: "0" }));
    await waitFor(() => client.messages.length >= 2);
    assert.deepEqual(client.messages.slice(0, 2), [
      { type: "subscribed", headSeq: "0" },
      { type: "message.created", seq: 1, payload: Buffer.from("hello").toString("base64") },
    ]);
    assert.deepEqual(godo.frames, [{ type: "subscribe", afterSeq: "0" }]);

    const payload = Buffer.from(JSON.stringify({ client: "c", name: "A", text: "hi" }));
    client.ws.send(
      JSON.stringify({
        type: "invoke",
        method: "send_message",
        idempotencyKey: "k1",
        payload: payload.toString("base64"),
      }),
    );
    await waitFor(() => client.messages.some((frame) => frame.type === "result"));
    const result = client.messages.find((frame) => frame.type === "result");
    assert.deepEqual(result, {
      type: "result",
      idempotencyKey: "k1",
      payload: Buffer.from(String(godo.requests.length)).toString("base64"),
    });
    assert.equal(godo.requests.length, 2);
    assert.equal(godo.requests[0].key, "k1");
    assert.equal(godo.requests[0].body, payload.toString("base64"));
    assert.deepEqual(godo.requests[1], godo.requests[0]);

    client.ws.send(JSON.stringify({ type: "ping" }));
    await waitFor(() => client.messages.some((frame) => frame.type === "pong"));
    assert.deepEqual(godo.frames.at(-1), { type: "ping" });
  } finally {
    client.ws.close();
    await new Promise((resolve) => setTimeout(resolve, 50));
    await closeServer(upstream);
    await closeServer(godo.server);
  }
});

test("closes the browser socket on a fatal godo rejection", async () => {
  const godo = await startFakeGodo([409]);
  const upstream = createUpstreamServer({ godoUrl: godo.url, retries: 2, backoffMs: 1 });
  await listen(upstream);
  const client = await openClient(`${urlOf(upstream).replace("http:", "ws:")}/v1/actors/chatroom/harbor/ws`);
  try {
    client.ws.send(JSON.stringify({ type: "subscribe", afterSeq: "0" }));
    await waitFor(() => client.messages.length >= 2);
    const closed = new Promise<number>((resolve) => {
      client.ws.addEventListener("close", (event) => resolve(event.code));
    });
    client.ws.send(
      JSON.stringify({
        type: "invoke",
        method: "send_message",
        idempotencyKey: "conflict",
        payload: Buffer.from("{}").toString("base64"),
      }),
    );
    assert.equal(await closed, 1008);
    assert.equal(godo.requests.length, 1);
  } finally {
    client.ws.close();
    await new Promise((resolve) => setTimeout(resolve, 50));
    await closeServer(upstream);
    await closeServer(godo.server);
  }
});

test("closes with 1013 when retryable godo failures are exhausted", async () => {
  const godo = await startFakeGodo([503, 503, 503]);
  const upstream = createUpstreamServer({ godoUrl: godo.url, retries: 2, backoffMs: 1 });
  await listen(upstream);
  const client = await openClient(`${urlOf(upstream).replace("http:", "ws:")}/v1/actors/chatroom/harbor/ws`);
  try {
    client.ws.send(JSON.stringify({ type: "subscribe", afterSeq: "0" }));
    await waitFor(() => client.messages.length >= 2);
    const closed = new Promise<number>((resolve) => {
      client.ws.addEventListener("close", (event) => resolve(event.code));
    });
    client.ws.send(
      JSON.stringify({
        type: "invoke",
        method: "send_message",
        idempotencyKey: "retry",
        payload: Buffer.from("{}").toString("base64"),
      }),
    );
    assert.equal(await closed, 1013);
    assert.equal(godo.requests.length, 3);
  } finally {
    client.ws.close();
    await new Promise((resolve) => setTimeout(resolve, 50));
    await closeServer(upstream);
    await closeServer(godo.server);
  }
});

test("ChatroomActor sends raw bytes to its room and keeps GodoError", async () => {
  const godo = await startFakeGodo([200, 409]);
  try {
    const room = new ChatroomActor(new Client({ baseUrl: godo.url }), "a/b");
    const payload = Buffer.from([0, 255]);
    assert.deepEqual(await room.sendMessage(payload, "k1"), Buffer.from("1"));
    assert.deepEqual(godo.requests, [
      { url: "/v1/actors/chatroom/a%2Fb/send_message", key: "k1", body: payload.toString("base64") },
    ]);
    await assert.rejects(room.sendMessage(payload, "k1"), (err: GodoError) => err.code === "conflict" && err.status === 409);
    await assert.rejects(room.sendMessage(payload, "k2", AbortSignal.abort()), (err: GodoError) => err.code === "canceled");
    assert.equal(godo.requests.length, 2);
  } finally {
    await closeServer(godo.server);
  }
});

test("closes with 1008 without calling godo when the key is unsafe", async () => {
  const godo = await startFakeGodo();
  const upstream = createUpstreamServer({ godoUrl: godo.url, retries: 2, backoffMs: 1 });
  await listen(upstream);
  const client = await openClient(`${urlOf(upstream).replace("http:", "ws:")}/v1/actors/chatroom/harbor/ws`);
  try {
    client.ws.send(JSON.stringify({ type: "subscribe", afterSeq: "0" }));
    await waitFor(() => client.messages.length >= 2);
    const closed = new Promise<number>((resolve) => {
      client.ws.addEventListener("close", (event) => resolve(event.code));
    });
    client.ws.send(
      JSON.stringify({
        type: "invoke",
        method: "send_message",
        idempotencyKey: " padded",
        payload: Buffer.from("{}").toString("base64"),
      }),
    );
    assert.equal(await closed, 1008);
    assert.equal(godo.requests.length, 0);
  } finally {
    client.ws.close();
    await new Promise((resolve) => setTimeout(resolve, 50));
    await closeServer(upstream);
    await closeServer(godo.server);
  }
});
