// Runs upstream processes against the real Go service on an S3 test store. Needs
// Go and a C compiler. The tests share one item and run in order.
import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type Server } from "node:http";
import { connect, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { loadConfig } from "./server.ts";

const inventory = fileURLToPath(new URL("../inventory/", import.meta.url));
const identities = {
  "alice-token": { user: "alice", tenants: { acme: ["widget"], globex: ["widget"] } },
  "bob-token": { user: "bob", tenants: { acme: ["*"] } },
};

interface Call {
  path: string;
  key?: string;
  body: string;
}

let dir: string;
let bucket: string;
let backend: { url: string; child: ChildProcess };
let proxy: Server;
let proxyURL: string;
const children = new Set<ChildProcess>();
/** Every unary request that reached the backend's address. */
const calls: Call[] = [];
/** Called instead of delivering the next committed reply. */
let loseReply: ((drop: () => void) => void) | undefined;

async function start(command: string, args: string[], env: Record<string, string>) {
  const { PATH = "", HOME = "" } = process.env; // no inherited credentials
  const child = spawn(command, args, { env: { PATH, HOME, TMPDIR: dir, ...env }, stdio: ["ignore", "pipe", "pipe"] });
  children.add(child);
  child.once("exit", () => children.delete(child));
  const url = await new Promise<string>((resolve, reject) => {
    let output = "";
    child.once("error", reject);
    child.once("exit", (code) => reject(new Error(`${command} exited with ${code}: ${output}`)));
    for (const input of [child.stdout, child.stderr]) {
      createInterface({ input }).on("line", (line) => {
        output += `${line}\n`;
        const match = /listening on (http:\S+)/.exec(line);
        if (match) resolve(match[1]);
      });
    }
  });
  return { url, child };
}

async function stop(child: ChildProcess, signal: NodeJS.Signals = "SIGTERM") {
  const exited = once(child, "exit");
  child.kill(signal);
  const [code] = await exited;
  if (signal === "SIGTERM") assert.equal(code, 0);
}

const startBackend = () =>
  start(path.join(dir, "inventory"), ["-http", "127.0.0.1:0"], {
    BUCKET_URL: "s3://test/inventory",
    LEASE_TTL_S: "15",
    AWS_ENDPOINT_URL_S3: bucket,
    AWS_REGION: "us-east-1",
    AWS_ACCESS_KEY_ID: "test",
    AWS_SECRET_ACCESS_KEY: "test",
  });

const startUpstream = (env: Record<string, string> = {}) =>
  start(process.execPath, [fileURLToPath(new URL("server.ts", import.meta.url))], {
    PORT: "0",
    GODO_URL: proxyURL,
    DEV_IDENTITIES: JSON.stringify(identities),
    ...env,
  });

/** Stands in for the backend's stable address and injects faults. */
function startProxy(): Server {
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = Buffer.concat(chunks).toString();
    const key = req.headers["idempotency-key"] as string | undefined;
    calls.push({ path: req.url!, key, body });
    try {
      const reply = await fetch(backend.url + req.url, { method: "POST", headers: key ? { "Idempotency-Key": key } : {}, body });
      const payload = await reply.text();
      if (loseReply) {
        const lose = loseReply;
        loseReply = undefined;
        return lose(() => res.destroy());
      }
      res.writeHead(reply.status).end(payload);
    } catch {
      res.writeHead(502).end();
    }
  });
  server.on("upgrade", (req, client, head) => {
    const upstream = connect(Number(new URL(backend.url).port), "127.0.0.1", () => {
      const headers = Object.entries(req.headers).map(([name, value]) => `${name}: ${value}\r\n`);
      upstream.write(`GET ${req.url} HTTP/1.1\r\n${headers.join("")}\r\n`);
      upstream.write(head);
      upstream.pipe(client).pipe(upstream);
    });
    for (const [socket, peer] of [[client, upstream], [upstream, client]]) {
      socket.on("error", () => {});
      socket.on("close", () => peer.destroy());
    }
  });
  return server;
}

before(async () => {
  dir = mkdtempSync(path.join(tmpdir(), "inventory-upstream-"));
  execFileSync("go", ["build", "-o", `${dir}/`, ".", "./testbucket"], {
    cwd: inventory,
    env: { ...process.env, CGO_ENABLED: "1" },
    stdio: "inherit",
  });
  bucket = (await start(path.join(dir, "testbucket"), [], {})).url;
  backend = await startBackend();
  proxy = startProxy().listen(0, "127.0.0.1");
  await once(proxy, "listening");
  proxyURL = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
  await restock("restock-1", 10);
});

after(() => {
  for (const child of children) child.kill("SIGKILL");
  proxy?.close();
  proxy?.closeAllConnections();
  if (dir) rmSync(dir, { recursive: true, force: true });
});

/** The operator method, which the upstream does not expose. */
async function restock(key: string, quantity: number) {
  const reply = await fetch(`${backend.url}/v1/actors/inventory/acme%3Awidget/restock`, {
    method: "POST",
    headers: { "Idempotency-Key": key },
    body: JSON.stringify({ quantity }),
  });
  assert.equal(reply.status, 200);
}

const auth = (tenant = "acme", token = "alice-token") => ({ Authorization: `Bearer ${token}`, "X-Tenant": tenant });

async function request(url: string, init: RequestInit = {}): Promise<{ status: number; body: string }> {
  const reply = await fetch(url, { signal: AbortSignal.timeout(20_000), ...init });
  return { status: reply.status, body: await reply.text() };
}

const reserve = (url: string, key: string, quantity: number, headers: Record<string, string> = auth()) =>
  request(`${url}/items/widget/reservations`, {
    method: "POST",
    headers: { ...headers, "Idempotency-Key": key },
    body: JSON.stringify({ quantity }),
  });

const available = async (url: string, headers = auth()) =>
  JSON.parse((await request(`${url}/items/widget`, { headers })).body).available;

/** Opens the event stream after a cursor and reads events one at a time. */
async function follow(url: string, cursor: string) {
  const reply = await fetch(`${url}/items/widget/events`, { headers: { ...auth(), "Last-Event-ID": cursor } });
  assert.equal(reply.status, 200);
  const reader = reply.body!.pipeThrough(new TextDecoderStream()).getReader();
  let text = "";
  return {
    /** Resolves to null when the stream ends. */
    async next(): Promise<{ id: string; event: string; data: string } | null> {
      for (;;) {
        const end = text.indexOf("\n\n");
        if (end >= 0) {
          const fields = text.slice(0, end).split("\n").map((line) => line.split(/: (.*)/s, 2));
          text = text.slice(end + 2);
          return Object.fromEntries(fields);
        }
        const { done, value } = await reader.read();
        if (done) return null;
        text += value;
      }
    },
    close: () => reader.cancel(),
  };
}

const first = { status: 200, body: '{"outcome":"reserved","available":7,"reservation_id":1}' };

test("configuration must name the identities and a plain backend URL", () => {
  assert.throws(() => loadConfig({}), /DEV_IDENTITIES/);
  assert.throws(() => loadConfig({ GODO_URL: "ftp://backend", DEV_IDENTITIES: "{}" }), /GODO_URL/);
  assert.throws(() => loadConfig({ DEV_IDENTITIES: '{"t":{"user":"a:b","tenants":{}}}' }), /DEV_IDENTITIES/);
});

test("refused requests never reach the backend", async () => {
  const { url, child } = await startUpstream();
  const headers = { ...auth(), "Idempotency-Key": "order-1" };
  const post = (target: string, extra: Record<string, string>, body = '{"quantity":3}') =>
    request(url + target, { method: "POST", headers: { ...headers, ...extra }, body });
  const item = "/items/widget/reservations";

  assert.equal((await post(item, { Authorization: "Bearer wrong" })).status, 401);
  assert.equal((await post(item, { "X-Tenant": "initech" })).status, 403, "another tenant");
  assert.equal((await post(item, { "X-Tenant": "constructor" })).status, 403);
  assert.equal((await post("/items/gadget/reservations", {})).status, 403, "another item");
  assert.equal((await request(`${url}/items/widget`, { headers: auth("initech") })).status, 403);
  assert.equal((await request(`${url}/items/widget/events`, { headers: auth("initech") })).status, 403);

  assert.equal((await post(item, { "X-Tenant": "acme:widget" })).status, 400);
  assert.equal((await post("/items/a%2Fb/reservations", {}, "")).status, 400);
  assert.equal((await post(item, { "Idempotency-Key": "a:b" })).status, 400);
  for (const body of ["{", "null", "{}", '{"quantity":0}', '{"quantity":1.5}', '{"quantity":"3"}']) {
    assert.equal((await post(item, {}, body)).status, 400, body);
  }
  assert.equal((await post(item, {}, `{"quantity":3}${" ".repeat(1024)}`)).status, 413);

  assert.equal((await post("/items/widget/restock", {})).status, 404, "not a public operation");
  assert.equal((await post("/v1/actors/inventory/acme%3Awidget/reserve", {})).status, 404);
  assert.equal((await post("/items/widget", {})).status, 405);
  assert.deepEqual(calls, []);
  await stop(child);
});

test("a lost committed reply is recovered by another instance", async () => {
  const a = await startUpstream();
  const committed = new Promise<void>((resolve) => (loseReply = () => resolve()));
  const lost = assert.rejects(reserve(a.url, "order-1", 3));
  await committed;
  await stop(a.child, "SIGKILL"); // the only process that knew about the request
  await lost;

  const b = await startUpstream();
  assert.deepEqual(await reserve(b.url, "order-1", 3), first);
  assert.equal(await available(b.url), 7);
  const attempt = { path: "/v1/actors/inventory/acme%3Awidget/reserve", key: "reserve:alice:order-1", body: '{"quantity":3}' };
  assert.deepEqual(calls.slice(0, 2), [attempt, attempt]);

  // One event for the restock and one for the reservation. The next one comes
  // from a reservation whose lost reply the upstream retries by itself.
  const events = await follow(b.url, "0");
  assert.deepEqual(await events.next(), { id: "1", event: "stock.changed", data: '{"available":10}' });
  assert.deepEqual(await events.next(), { id: "2", event: "stock.changed", data: '{"available":7,"reservation_id":1}' });
  loseReply = (drop) => drop();
  assert.deepEqual(await reserve(b.url, "order-2", 1), {
    status: 200,
    body: '{"outcome":"reserved","available":6,"reservation_id":2}',
  });
  assert.deepEqual(await events.next(), { id: "3", event: "stock.changed", data: '{"available":6,"reservation_id":2}' });
  await events.close();
  await stop(b.child);
});

test("a reused key conflicts, and keys and stock are scoped", async () => {
  const { url, child } = await startUpstream();
  assert.deepEqual(await reserve(url, "order-1", 4), { status: 409, body: '{"error":"idempotency_conflict"}' });
  assert.equal(await available(url), 6);

  // Another user's equal key is another operation, and so is another tenant's item.
  assert.equal((await reserve(url, "order-1", 1, auth("acme", "bob-token"))).body, '{"outcome":"reserved","available":5,"reservation_id":3}');
  assert.equal((await reserve(url, "order-1", 3, auth("globex"))).body, '{"outcome":"out_of_stock","available":0}');
  assert.equal(await available(url), 5);
  await stop(child);
});

test("a restarted backend recovers state, replies and events from storage", async () => {
  const a = await startUpstream({ REQUEST_BUDGET_MS: "300" });
  const b = await startUpstream();
  const events = await follow(a.url, "3");
  let applied = await events.next();
  assert.equal(applied?.id, "4");

  await stop(backend.child);
  assert.equal(await events.next(), null);
  // An outage is not a business answer: the caller keeps the operation.
  assert.deepEqual(await reserve(a.url, "order-3", 2), { status: 504, body: '{"error":"outcome_unknown"}' });
  assert.equal((await request(`${a.url}/items/widget`, { headers: auth() })).status, 503);

  backend = await startBackend();
  assert.equal(await available(b.url), 5);
  assert.deepEqual(await reserve(b.url, "order-1", 3), first);
  assert.equal((await reserve(b.url, "order-3", 2)).body, '{"outcome":"reserved","available":3,"reservation_id":4}');
  assert.equal((await reserve(b.url, "order-4", 9)).body, '{"outcome":"out_of_stock","available":3}');

  // The caller resumes on the other instance from the last event it applied.
  const resumed = await follow(b.url, applied!.id);
  assert.deepEqual(await resumed.next(), { id: "5", event: "stock.changed", data: '{"available":3,"reservation_id":4}' });
  await restock("restock-2", 1);
  applied = await resumed.next();
  assert.deepEqual(applied, { id: "6", event: "stock.changed", data: '{"available":4}' });

  const ahead = await request(`${b.url}/items/widget/events`, { headers: { ...auth(), "Last-Event-ID": "99" } });
  assert.deepEqual(ahead, { status: 409, body: '{"error":"cursor_reset"}' });

  await stop(b.child); // ends the open stream
  assert.equal(await resumed.next(), null);
  await stop(a.child);
});
