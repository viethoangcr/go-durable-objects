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
/** Runs once instead of delivering the next successful commit's reply. */
let loseReply: (() => Promise<void> | void) | undefined;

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
    const reply = await fetch(backend + req.url, { method: "POST", headers: key ? { "Idempotency-Key": key } : {}, body });
    const text = await reply.text();
    if (key) commits.push({ key, body, status: reply.status });
    if (key && reply.status === 200 && loseReply) {
      const lose = loseReply;
      loseReply = undefined;
      await lose();
      return res.destroy();
    }
    res.writeHead(reply.status).end(text);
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
  loseReply = undefined;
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
  loseReply = () => {};
  await addLine(url, "lost", "op-1", "apple", 1);
  assert.equal(commits.length, 2);
  assert.deepEqual(commits[0], commits[1]);
  assert.equal((await read(url, "lost")).revision, 1);
});

test("another process finishes an operation whose reply was lost", async () => {
  await addLine(url, "restart", "op-1", "apple", 10);
  // The cart is full, but the line is already there: not a refusal.
  assert.deepEqual(await addLine(url, "restart", "op-1", "apple", 10), { lines: { "op-1": { sku: "apple", quantity: 10 } } });
  assert.equal(commits.length, 1);
});

test("a rule that does not recognize its change still applies once", async () => {
  const increment = () => update<number>(url, "number", "op-1", (n) => ({ state: (n ?? 0) + 1 }));
  assert.equal(await increment(), 1);
  assert.equal(await increment(), 1);
  assert.deepEqual(commits.map(({ status }) => status), [200, 409]);
});

test("a request the actor refuses is not retried forever", async () => {
  const event = "x".repeat(16 << 10); // over the stream limit with its quotes
  await assert.rejects(update(url, "large", "op-1", () => ({ state: 1, event })), (err) =>
    err instanceof GodoError && err.status === 400 && !err.unknown);
  assert.equal(commits.length, 1);
  assert.deepEqual(await read(url, "large"), { revision: 0, state: null });
});
