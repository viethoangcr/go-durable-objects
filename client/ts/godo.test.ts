// Tests the client against a scripted backend. runtime.test.ts covers the real one.
import assert from "node:assert/strict";
import { createServer, type IncomingMessage, type ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import { test, type TestContext } from "node:test";
import { acceptWebSocket, type WebSocketPeer } from "../../examples/chat-upstream/ws.ts";
import { Client, GodoError, SubscriptionManager, type ErrorCode, type Operation, type Subscription } from "./godo.ts";

const mutation: Operation = {
  namespace: "inventory",
  actorId: "acme:widget",
  method: "reserve",
  key: "order-1",
  payload: Buffer.from('{"quantity": 3}\0\xff', "latin1"),
};
const target = { namespace: "inventory", actorId: "acme:widget" };
const fast = { baseDelayMs: 1 };

interface Recorded {
  url: string;
  headers: IncomingMessage["headers"];
  body: string;
}
type Handler = (res: ServerResponse, req: IncomingMessage) => void;
interface Session {
  after: string;
  peer: WebSocketPeer;
  frames: Record<string, unknown>[];
}

const reply = (status: number): Handler => (res) => void res.writeHead(status).end("ok");
const drop: Handler = (_, req) => req.socket.destroy();
const truncated: Handler = (res) => {
  res.writeHead(200, { "Content-Length": 10 }).write("ok");
  setTimeout(() => res.destroy(), 5);
};
const hang: Handler = () => {};

/** Answers attempt n with the nth handler and connection n with the nth script, then repeats the last. */
async function backend(t: TestContext, handlers: Handler[], scripts: ((session: Session) => void)[] = []) {
  const requests: Recorded[] = [];
  const sessions: Session[] = [];
  let connections = 0;
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    requests.push({ url: req.url!, headers: req.headers, body: Buffer.concat(chunks).toString("latin1") });
    handlers[Math.min(requests.length, handlers.length) - 1](res, req);
  });
  server.on("connection", () => connections++);
  if (scripts.length > 0) {
    server.on("upgrade", (req, socket, head) => {
      let session: Session | undefined;
      const peer = acceptWebSocket(req, socket, head, {
        onMessage(text) {
          const frame = JSON.parse(text);
          if (session) return void session.frames.push(frame);
          assert.equal(frame.type, "subscribe");
          session = { after: frame.afterSeq, peer: peer!, frames: [] };
          sessions.push(session);
          scripts[Math.min(sessions.length, scripts.length) - 1](session);
        },
        onClose() {},
      });
    });
  }
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  t.after(() => {
    server.close();
    server.closeAllConnections();
  });
  return { url: `http://127.0.0.1:${(server.address() as AddressInfo).port}`, requests, sessions, connections: () => connections };
}

const send = (peer: WebSocketPeer, frame: object) => peer.send(JSON.stringify(frame));
const event = (seq: number) => ({ type: "changed", seq: String(seq), payload: Buffer.from("data").toString("base64") });
const events = (head: number, ...seqs: number[]) => ({ peer }: Session) => {
  send(peer, { type: "subscribed", headSeq: String(head) });
  for (const seq of seqs) send(peer, event(seq));
};
const then = (first: (s: Session) => void, code: number) => (session: Session) => {
  first(session);
  session.peer.close(code);
};
const hangUp = (code: number) => ({ peer }: Session) => peer.close(code);

const is = (code: ErrorCode, unknown = false) => (err: unknown) => {
  assert.ok(err instanceof GodoError, String(err));
  assert.deepEqual({ code: err.code, unknown: err.unknown }, { code, unknown });
  return true;
};

async function apply(subscription: Subscription, ...seqs: number[]) {
  for (const seq of seqs) {
    const next = await subscription.next({ signal: AbortSignal.timeout(5000) });
    assert.equal(next.seq, BigInt(seq));
    subscription.ack(next.seq);
  }
}

async function until(check: () => boolean) {
  for (const end = Date.now() + 5000; !check(); ) {
    assert.ok(Date.now() < end, "timed out");
    await new Promise((resolve) => setTimeout(resolve, 5));
  }
}

test("retries keep the key and bytes and refresh the headers", async (t) => {
  const godo = await backend(t, [reply(429), reply(503), drop, truncated, reply(200)]);
  let token = 0;
  const client = new Client({
    baseUrl: `${godo.url}/prefix/`,
    headers: async () => ({ Authorization: `Bearer ${++token}`, traceparent: "00-1", "Idempotency-Key": "from-hook" }),
    stickyRouting: true,
    retry: fast,
  });
  const result = await client.call(mutation);
  assert.deepEqual(result, { payload: Buffer.from("ok"), provisional: false, attempts: 5 });
  assert.equal(godo.requests.length, 5);
  godo.requests.forEach(({ url, headers, body }, i) => {
    assert.equal(url, "/prefix/v1/actors/inventory/acme%3Awidget/reserve");
    assert.equal(body, '{"quantity": 3}\0\xff');
    assert.equal(headers["idempotency-key"], "order-1");
    assert.equal(headers.authorization, `Bearer ${i + 1}`);
    assert.equal(headers.traceparent, "00-1");
    assert.equal(headers["x-actor-key"], "inventory/acme%3Awidget");
    const ms = Number(headers["x-request-timeout-ms"]);
    assert.ok(Number.isInteger(ms) && ms >= 1 && ms <= 5000);
  });
});

// client/client_test.go expects the same key: a proxy that hashes it must send
// callers in both languages to one replica.
test("the routing key matches the Go client", async (t) => {
  const godo = await backend(t, [reply(200)]);
  const client = new Client({ baseUrl: godo.url, stickyRouting: true });
  await client.call({ namespace: "a b", actorId: "Az09-_.~!'()*@+=$&,;:/é", method: "get", readOnly: true });
  const want = "a%20b/Az09-_.~%21%27%28%29%2A%40%2B%3D%24%26%2C%3B%3A%2F%C3%A9";
  assert.equal(godo.requests[0].headers["x-actor-key"], want);
  assert.equal(godo.requests[0].url, `/v1/actors/${want}/get`);
});

test("each failure is typed and keeps an unknown outcome", async (t) => {
  const cases: [string, Handler[], ErrorCode, boolean, number][] = [
    ["invalid", [reply(400)], "invalid", false, 1],
    ["unauthenticated", [reply(401)], "unauthenticated", false, 1],
    ["forbidden", [reply(403)], "forbidden", false, 1],
    ["not found", [reply(404)], "not_found", false, 1],
    ["conflict", [reply(409)], "conflict", false, 1],
    ["too large", [reply(413)], "too_large", false, 1],
    ["handler", [reply(500)], "handler_failed", false, 1],
    ["redirect", [(res) => void res.writeHead(302, { Location: "/elsewhere" }).end()], "unavailable", true, 1],
    ["overloaded", [reply(429)], "overloaded", false, 3],
    ["server timeout", [reply(504)], "timeout", true, 3],
    ["lost reply", [drop], "unavailable", true, 3],
    ["overload does not settle a lost reply", [drop, reply(429)], "overloaded", true, 3],
    ["conflict does not settle a lost reply", [drop, reply(409)], "conflict", true, 2],
  ];
  for (const [name, handlers, code, unknown, attempts] of cases) {
    await t.test(name, async (t) => {
      const godo = await backend(t, handlers);
      const client = new Client({ baseUrl: godo.url, retry: { ...fast, maxAttempts: 3 } });
      await assert.rejects(client.call(mutation), (err: GodoError) => is(code, unknown)(err) && err.attempts === attempts);
      assert.equal(godo.requests.length, attempts);
      await assert.rejects(client.call({ ...target, method: "get", readOnly: true }), (err: GodoError) => !err.unknown);
    });
  }
});

test("deadlines and cancellation", async (t) => {
  const slow = await backend(t, [hang, reply(200)]);
  const patient = new Client({ baseUrl: slow.url, retry: { ...fast, attemptTimeoutMs: 50 } });
  assert.equal((await patient.call(mutation)).attempts, 2);

  const stuck = await backend(t, [hang]);
  await assert.rejects(new Client({ baseUrl: stuck.url, retry: { budgetMs: 50 } }).call(mutation), is("timeout", true));

  const down = await backend(t, [reply(503)]);
  const client = new Client({ baseUrl: down.url, retry: { baseDelayMs: 1e12, maxDelayMs: 1e12 } });
  await assert.rejects(client.call(mutation), is("unavailable", true));
  assert.equal(down.requests.length, 1);

  const controller = new AbortController();
  const canceling = await backend(t, [() => controller.abort()]);
  const options = { signal: controller.signal };
  await assert.rejects(new Client({ baseUrl: canceling.url }).call(mutation, options), is("canceled", true));
  await assert.rejects(new Client({ baseUrl: canceling.url }).call(mutation, options), is("canceled"));
  assert.equal(canceling.requests.length, 1);

  const token = new Client({ baseUrl: down.url, headers: () => new Promise(() => {}), retry: { budgetMs: 50 } });
  await assert.rejects(token.call(mutation), is("timeout"));
});

test("results are bounded and marked, and connections are reused", async (t) => {
  const provisional: Handler = (res) => void res.writeHead(200, { "X-Actor-Provisional": "true" }).end("four");
  const godo = await backend(t, [provisional]);
  assert.equal((await new Client({ baseUrl: godo.url }).call(mutation)).provisional, true);
  await assert.rejects(new Client({ baseUrl: godo.url, maxResponseBytes: 3 }).call(mutation), is("too_large", true));

  const down = await backend(t, [reply(503)]);
  await assert.rejects(new Client({ baseUrl: down.url, retry: { ...fast, maxAttempts: 5 } }).call(mutation));
  assert.equal(down.requests.length, 5);
  assert.equal(down.connections(), 1);
});

test("invalid input sends nothing", async (t) => {
  for (const baseUrl of ["", "localhost:8080", "ftp://a", "http://u:p@a", "http://a?q=1", "http://a#f"]) {
    assert.throws(() => new Client({ baseUrl }), is("invalid"));
  }
  const godo = await backend(t, [reply(200)]);
  const client = new Client({ baseUrl: godo.url });
  const changes = [{ key: "" }, { key: "a " }, { key: "é" }, { actorId: "" }, { actorId: ".." }, { actorId: "\ud800" }];
  for (const change of changes) await assert.rejects(client.call({ ...mutation, ...change } as Operation), is("invalid"));
  const failing = new Client({ baseUrl: godo.url, headers: () => Promise.reject(new Error("no token")) });
  await assert.rejects(failing.call(mutation), is("headers_failed"));
  assert.equal(godo.requests.length, 0);
});

test("a subscription resumes from the acknowledged cursor", async (t) => {
  const godo = await backend(t, [reply(400)], [
    then(events(3, 1, 2, 3), 1012),
    hangUp(1013),
    events(3, 2, 3, 4, 4, 6), // duplicates, then a gap
    events(6, 5, 6),
  ]);
  const failures: string[] = [];
  const subscription = new Client({ baseUrl: godo.url, retry: fast }).subscribe({
    ...target,
    reconnect: true,
    onDisconnect: (err) => failures.push(err.code),
  });
  t.after(() => subscription.close());
  const first = await subscription.next();
  assert.equal(await subscription.next(), first);
  assert.throws(() => subscription.ack(2n), is("invalid"));
  await apply(subscription, 1, 2, 3, 4, 5, 6);
  subscription.ack(1n);
  assert.deepEqual([subscription.cursor, subscription.head], [6n, 6n]);
  assert.deepEqual(failures, ["unavailable", "overloaded", "gap"]);
  const cursors = godo.sessions.map(({ after }) => Number(after));
  assert.equal(cursors[0], 0);
  assert.ok(cursors.every((c, i) => i === 0 || (c >= cursors[i - 1] && c <= 4)), String(cursors));
});

test("without reconnect the first disconnect is final", async (t) => {
  const godo = await backend(t, [reply(400)], [then(events(1, 1), 1012)]);
  const subscription = new Client({ baseUrl: godo.url }).subscribe(target);
  await apply(subscription, 1);
  await assert.rejects(subscription.next(), is("unavailable"));
  assert.throws(() => subscription.broadcast("", "x"), is("unavailable"));
});

test("a new generation is reported instead of skipped", async (t) => {
  const cases: [string, ((s: Session) => void)[], bigint, ErrorCode][] = [
    ["shorter timeline", [then(events(9), 1012), events(7)], 5n, "generation_changed"],
    ["cursor above the head", [hangUp(1008), events(4)], 5n, "generation_changed"],
    ["rejected for another reason", [hangUp(1008), events(5)], 5n, "invalid"],
    ["rejected from zero", [hangUp(1008)], 0n, "invalid"],
  ];
  for (const [name, scripts, afterSeq, code] of cases) {
    await t.test(name, async (t) => {
      const godo = await backend(t, [reply(400)], scripts);
      const subscription = new Client({ baseUrl: godo.url, retry: fast }).subscribe({ ...target, afterSeq, reconnect: true });
      await assert.rejects(subscription.next(), is(code));
      assert.equal(subscription.cursor, afterSeq);
    });
  }
});

test("a full buffer disconnects and resumes after it drains", async (t) => {
  for (const limit of [{ bufferEvents: 2 }, { bufferBytes: 8 }]) {
    const godo = await backend(t, [reply(400)], [events(4, 1, 2, 3, 4), events(4, 3, 4)]);
    const failures: string[] = [];
    const subscription = new Client({ baseUrl: godo.url }).subscribe({
      ...target,
      ...limit,
      reconnect: true,
      onDisconnect: (err) => failures.push(err.code),
    });
    await until(() => failures.length > 0);
    await apply(subscription, 1, 2, 3, 4);
    await subscription.close();
    assert.deepEqual(failures, ["buffer_full"]);
    assert.deepEqual(godo.sessions.map(({ after }) => after), ["0", "2"]);
  }
});

test("ephemeral messages and heartbeats stay out of the timeline", async (t) => {
  const godo = await backend(t, [reply(400)], [
    (session) => {
      events(0)(session);
      send(session.peer, { type: "ephemeral.broadcast", tag: "online", payload: "dHlwaW5n" });
      send(session.peer, event(1));
    },
  ]);
  const messages: string[] = [];
  const failures: string[] = [];
  const subscription = new Client({ baseUrl: godo.url, retry: fast }).subscribe({
    ...target,
    heartbeatMs: 40,
    reconnect: true,
    onEphemeral: (message) => messages.push(message.payload.toString()),
    onDisconnect: (err) => failures.push(err.code),
  });
  await apply(subscription, 1);
  subscription.broadcast("online", "here");
  assert.throws(() => subscription.broadcast("", Buffer.alloc((16 << 10) + 1)), is("too_large"));
  const [session] = godo.sessions;
  await until(() => session.frames.length >= 2);
  assert.deepEqual(session.frames[0], { type: "ephemeral.broadcast", tag: "online", payload: "aGVyZQ==" });
  send(session.peer, { ...session.frames[1], type: "pong" });
  await until(() => failures.length > 0); // the backend stopped answering pings
  await subscription.close();
  assert.equal(failures[0], "timeout");
  assert.equal(messages[0], "typing");
  assert.ok(messages.every((message) => message === "typing"));
});

test("cancellation ends a subscription but keeps its cursor usable", async (t) => {
  const godo = await backend(t, [reply(400)], [events(2, 1, 2)]);
  const client = new Client({ baseUrl: godo.url });
  const controller = new AbortController();
  const subscription = client.subscribe({ ...target, reconnect: true, signal: controller.signal });
  await subscription.next();
  controller.abort();
  await assert.rejects(subscription.next(), is("canceled"));
  await subscription.closed;
  subscription.ack(1n);
  assert.equal(subscription.cursor, 1n);

  const waiting = client.subscribe({ ...target, afterSeq: 2n });
  await assert.rejects(waiting.next({ signal: AbortSignal.timeout(20) }), is("canceled"));
  const pending = assert.rejects(waiting.next(), is("canceled"));
  await waiting.close();
  await pending;
});

test("a refused upgrade is typed", async (t) => {
  const godo = await backend(t, [reply(503), reply(503), reply(401)]);
  const client = new Client({ baseUrl: godo.url, headers: () => ({ Authorization: "Bearer x" }), retry: fast });
  const subscription = client.subscribe({ namespace: "inventory", actorId: "a/b", reconnect: true });
  await assert.rejects(subscription.next(), is("unauthenticated"));
  for (const { url, headers } of godo.requests) {
    assert.equal(url, "/v1/actors/inventory/a%2Fb/ws");
    assert.equal(headers.authorization, "Bearer x");
  }
});

test("a manager follows many timelines with one connection limit and backoff", async (t) => {
  let opening = 0;
  let widest = 0;
  let refused = 0;
  const godo = await backend(t, [reply(400)], [
    (session) => {
      widest = Math.max(widest, ++opening);
      setTimeout(() => {
        opening--;
        if (refused < 3) {
          refused++;
          return session.peer.close(1013);
        }
        events(1, 1)(session);
      }, 5);
    },
  ]);
  const controller = new AbortController();
  const manager = new SubscriptionManager(new Client({ baseUrl: godo.url, retry: fast }), {
    maxSubscriptions: 40,
    maxConnecting: 4,
    signal: controller.signal,
  });
  const subscriptions = Array.from({ length: 40 }, (_, i) => manager.subscribe({ ...target, actorId: `item-${i}` }));
  assert.throws(() => manager.subscribe({ ...target, actorId: "item-40" }), is("overloaded"));
  await Promise.all(subscriptions.map((subscription) => apply(subscription, 1)));
  assert.equal(widest, 4);

  await subscriptions[0].close();
  assert.equal(manager.size, 39);
  assert.throws(() => manager.subscribe({ ...target, actorId: "item-1" }), is("invalid"));
  await apply(manager.subscribe({ ...target, actorId: "item-0" }), 1);

  controller.abort();
  await manager.close();
  assert.equal(manager.size, 0);
  assert.throws(() => manager.subscribe(target), is("canceled"));
});
