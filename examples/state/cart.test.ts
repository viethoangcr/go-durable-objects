// Runs the caller against the real Go service. Needs Go and a C compiler.
import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, rmSync } from "node:fs";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { after, before, beforeEach, test } from "node:test";
import { fileURLToPath } from "node:url";
import { addLine, type Cart } from "./cart.ts";
import { GodoError, read, update } from "./state.ts";

let dir: string;
let child: ChildProcess;
let backend: string;
let proxy: Server;
let url: string;
/** Every commit that reached the service. */
let commits: { key: string; body: string; status: number }[] = [];
/** Runs once, just before the next commit reaches the service. */
let rival: (() => Promise<unknown>) | undefined;
/** Drops the reply if it returns true, or replaces its status. Reads have no key. */
let lose: (key: string | undefined, status: number) => boolean | number;

before(async () => {
  dir = mkdtempSync(path.join(tmpdir(), "state-"));
  const cwd = fileURLToPath(new URL(".", import.meta.url));
  execFileSync("go", ["build", "-o", `${dir}/state`, "."], { cwd, env: { ...process.env, CGO_ENABLED: "1" }, stdio: "inherit" });
  const { PATH = "", HOME = "" } = process.env; // no inherited settings
  child = spawn(`${dir}/state`, ["-local", "-http", "127.0.0.1:0"], { env: { PATH, HOME, TMPDIR: dir }, stdio: ["ignore", "ignore", "pipe"] });
  backend = await new Promise((resolve, reject) => {
    child.once("error", reject);
    child.once("exit", (code) => reject(new Error(`state exited with ${code}`)));
    createInterface({ input: child.stderr! }).on("line", (line) => {
      const match = /listening on (http:\S+)/.exec(line);
      if (match) resolve(match[1]);
    });
  });
  proxy = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk);
    const body = Buffer.concat(chunks).toString();
    const key = req.headers["idempotency-key"] as string | undefined;
    if (key && rival) {
      const write = rival;
      rival = undefined;
      await write();
    }
    const reply = await fetch(backend + req.url, { method: "POST", headers: key ? { "Idempotency-Key": key } : {}, body });
    const text = await reply.text();
    if (key) commits.push({ key, body, status: reply.status });
    const lost = lose(key, reply.status);
    if (lost === true) return res.destroy();
    res.writeHead(lost || reply.status).end(text);
  }).listen(0, "127.0.0.1");
  await once(proxy, "listening");
  url = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
});

after(() => {
  child?.kill("SIGKILL");
  proxy?.close();
  proxy?.closeAllConnections();
  rmSync(dir, { recursive: true, force: true });
});

beforeEach(() => {
  commits = [];
  rival = undefined;
  lose = () => false;
});

test("concurrent writers lose no update", async () => {
  await Promise.all(Array.from({ length: 10 }, (_, i) => addLine(url, "busy", `op-${i}`, "apple", 1)));
  const { revision, state } = await read<Cart>(url, "busy");
  assert.equal(revision, 10);
  assert.equal(Object.keys(state!.lines).length, 10);
  assert.ok(commits.some(({ status }) => status === 400), "no writer was stale");
  await assert.rejects(addLine(url, "busy", "op-10", "apple", 1), /at most 10/);
});

test("a lost reply is replayed", async () => {
  lose = (key) => key !== undefined && commits.length === 1;
  const cart = "acme/lost cart";
  await addLine(url, cart, "op-1", "apple", 1);
  assert.equal(commits.length, 2);
  assert.deepEqual(commits[0], commits[1]);
  assert.equal((await read(backend, cart)).revision, 1);
});

test("a full cart does not refuse a line it already holds", async () => {
  await addLine(url, "restart", "op-1", "apple", 10);
  // The cart is full, but the line is already there: not a refusal.
  assert.deepEqual(await addLine(url, "restart", "op-1", "apple", 10), { lines: { "op-1": { sku: "apple", quantity: 10 } } });
  assert.equal(commits.length, 1);
});

test("one key covers an operation across a conflict and a restart", async () => {
  const add = (base: string, operation: string, n: number) =>
    update<number>(base, "number", operation, (sum) => ({ state: (sum ?? 0) + n }));
  rival = () => add(backend, "rival", 100);
  assert.equal(await add(url, "op-1", 1), 101);
  assert.equal(await add(url, "op-1", 1), 101);
  assert.deepEqual(commits.map(({ status }) => status), [400, 200, 409]);
});

test("a change that may be saved is reported as unknown", async () => {
  const unknown = (err: unknown) => err instanceof GodoError && err.unknown;
  lose = (key) => key !== undefined;
  await assert.rejects(update(url, "unknown", "op-1", () => ({ state: 1 }), 300), unknown);

  let saved = false;
  lose = (key, status) => {
    saved ||= status === 409;
    return saved && key === undefined;
  };
  await assert.rejects(update(url, "unknown", "op-1", () => ({ state: 2 }), 300), unknown);
  assert.ok(saved);
});

test("a later refusal does not settle an earlier reply", async () => {
  for (const status of [0, 408, 429, 502, 503, 504]) {
    commits = [];
    lose = (key) => key !== undefined && (commits.length > 1 ? 500 : status || true);
    // Only 429 says that the change was not saved.
    await assert.rejects(update(url, `status-${status}`, "op-1", () => ({ state: 1 })), (err) =>
      err instanceof GodoError && err.status === 500 && err.unknown === (status !== 429), `status ${status}`);
    assert.equal(commits.length, 2);
  }
});

test("losing to other writers until time runs out can be retried", async (t) => {
  t.mock.method(Math, "random", () => 0.99); // the last wait, not a request, ends the budget
  let n = 0;
  const write = async () => {
    await update<number>(backend, "contended", `rival-${n++}`, () => ({ state: n }));
    rival = write;
  };
  rival = write;
  await assert.rejects(update(url, "contended", "op-1", () => ({ state: 0 }), 1_000), (err) =>
    err instanceof GodoError && err.status === 429 && !err.unknown);
});

test("an operation ID that HTTP would change is refused", async () => {
  for (const id of ["", "op-1 ", "op-€"]) {
    await assert.rejects(update(url, "id", id, () => ({ state: 1 })), TypeError);
  }
  assert.deepEqual(commits, []);
});

test("a request the actor refuses is not retried forever", async () => {
  const event = "x".repeat(16 << 10); // over the stream limit with its quotes
  await assert.rejects(update(url, "large", "op-1", () => ({ state: 1, event })), (err) =>
    err instanceof GodoError && err.status === 400 && !err.unknown);
  assert.equal(commits.length, 1);
  assert.deepEqual(await read(url, "large"), { revision: 0, state: null });
});
