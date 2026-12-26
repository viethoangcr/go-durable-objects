// Runs the shared inventory fixtures and connection faults against the real
// service. Needs Go and a C compiler.
import assert from "node:assert/strict";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { connect, createServer, type AddressInfo, type Server, type Socket } from "node:net";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";
import { Client, GodoError, SubscriptionManager, type ErrorCode, type Operation, type Subscription } from "./godo.ts";

const inventory = new URL("../../examples/inventory/", import.meta.url);
const load = (name: string) => JSON.parse(readFileSync(new URL(`contract/${name}`, inventory), "utf8"));
const contract = load("contract.json");
const fixtures = load("fixtures.json");
const codes: Record<number, ErrorCode> = { 400: "invalid", 404: "not_found", 409: "conflict" };
const MAX_STREAMS = 256; // the library default, which -local uses

let dir: string;
let server: ChildProcess;
let base: string;
let proxy: Server;
let proxied: string;
const links = new Set<Socket>();
/** Applied once to the next reply that crosses the proxy. */
let fault: "" | "drop" | "stall" = "";

before(async () => {
  dir = mkdtempSync(path.join(tmpdir(), "inventory-client-"));
  const binary = path.join(dir, "inventory");
  execFileSync("go", ["build", "-o", binary, "."], {
    cwd: fileURLToPath(inventory),
    env: { ...process.env, CGO_ENABLED: "1" },
    stdio: "inherit",
  });
  server = spawn(binary, ["-local", "-http", "127.0.0.1:0"], {
    stdio: ["ignore", "ignore", "pipe"],
  });
  base = await new Promise((resolve, reject) => {
    server.once("error", reject);
    server.once("exit", (code) => reject(new Error(`inventory exited with ${code}`)));
    createInterface({ input: server.stderr! }).on("line", (line) => {
      const match = /listening on (http:\S+)/.exec(line);
      if (match) resolve(match[1]);
    });
  });
  proxy = createServer((client) => {
    const upstream = connect(Number(new URL(base).port), "127.0.0.1");
    links.add(client);
    client.on("close", () => {
      links.delete(client);
      upstream.destroy();
    });
    upstream.on("close", () => client.destroy());
    for (const socket of [client, upstream]) socket.on("error", () => {});
    client.pipe(upstream);
    upstream.on("data", (chunk) => {
      if (fault === "") return void client.write(chunk);
      if (fault === "drop") client.destroy();
      fault = "";
    });
  });
  await new Promise<void>((resolve) => proxy.listen(0, "127.0.0.1", resolve));
  proxied = `http://127.0.0.1:${(proxy.address() as AddressInfo).port}`;
});

after(() => {
  server?.kill();
  for (const link of links) link.destroy();
  proxy?.close();
  if (dir) rmSync(dir, { recursive: true, force: true });
});

const restock = (actorId: string, key: string): Operation => ({
  namespace: "inventory",
  actorId,
  method: "restock",
  key,
  payload: '{"quantity":10}',
});

async function apply(subscription: Subscription, count: number) {
  const applied: { seq: string; type: string; payload: string }[] = [];
  for (let i = 0; i < count; i++) {
    const event = await subscription.next({ signal: AbortSignal.timeout(10_000) });
    applied.push({ seq: String(event.seq), type: event.type, payload: event.payload.toString("base64") });
    subscription.ack(event.seq);
  }
  return applied;
}

test("shared fixtures", async (t) => {
  const client = new Client({ baseUrl: base });
  const target = { namespace: contract.namespace, actorId: fixtures.actorId };
  for (const { name, operation, method, key, payload, status, result } of fixtures.requests) {
    await t.test(name, async () => {
      const readOnly = contract.operations[operation]?.access === "read";
      const call = client.call({ ...target, method, key, payload, readOnly } as Operation);
      if (status !== 200) {
        await assert.rejects(call, (err: GodoError) => err.code === codes[status] && !err.unknown);
        return;
      }
      const got = await call;
      assert.equal(got.payload.toString(), result);
      assert.equal(got.provisional, false);
    });
  }
  for (const { name, send, receive, closeCode } of fixtures.streams) {
    await t.test(name, async () => {
      const [{ tag, afterSeq }, invoke] = send;
      const subscription = client.subscribe({ ...target, tag, afterSeq: BigInt(afterSeq) });
      if (closeCode) {
        await assert.rejects(subscription.next(), (err: GodoError) => err.code === "generation_changed");
        return;
      }
      // Mutations go through call, which reports their status.
      const { method, idempotencyKey: key, payload } = invoke;
      const result = await client.call({ ...target, method, key, payload: Buffer.from(payload, "base64") });
      assert.equal(result.payload.toString("base64"), receive.find((f: { type: string }) => f.type === "result").payload);
      const events = receive.filter((f: { seq?: string }) => f.seq);
      assert.deepEqual(
        await apply(subscription, events.length),
        events.map(({ seq, type, payload }: Record<string, string>) => ({ seq, type, payload })),
      );
      await subscription.close();
    });
  }
  for (const { id } of fixtures.pathSegments.slice(1)) {
    const { payload } = await client.call(restock(id, "restock-1"));
    assert.equal(payload.toString(), '{"available":10}', id);
  }
});

test("a lost or late reply is retried without applying twice", async () => {
  const client = new Client({ baseUrl: proxied, retry: { attemptTimeoutMs: 500 } });
  for (const kind of ["drop", "stall"] as const) {
    fault = kind;
    const result = await client.call(restock(kind, "restock-1"));
    assert.deepEqual([result.attempts, result.payload.toString()], [2, '{"available":10}'], kind);

    fault = kind;
    const once = new Client({ baseUrl: proxied, retry: { attemptTimeoutMs: 500, maxAttempts: 1 } });
    const pending = restock(kind, "restock-2");
    await assert.rejects(once.call(pending), (err: GodoError) => err.unknown);
    assert.equal((await client.call(pending)).payload.toString(), '{"available":20}'); // settles it
  }
});

test("overload is retried within the budget and leaves nothing applied", async () => {
  const client = new Client({ baseUrl: base, retry: { maxAttempts: 2, baseDelayMs: 1 } });
  // A request that nearly fills the runtime's memory budget is never admitted.
  const payload = Buffer.alloc((8 << 20) - 64);
  await assert.rejects(
    client.call({ ...restock("big", "restock-1"), payload }),
    (err: GodoError) => err.code === "overloaded" && err.status === 429 && !err.unknown && err.attempts === 2,
  );
});

test("a subscription survives disconnects without losing or repeating events", async () => {
  const client = new Client({ baseUrl: proxied, retry: { baseDelayMs: 10 } });
  const direct = new Client({ baseUrl: base });
  const subscription = client.subscribe({ namespace: "inventory", actorId: "live", tag: "stock", reconnect: true });
  const seqs: string[] = [];
  for (let i = 1; i <= 3; i++) {
    await direct.call(restock("live", `restock-${i}`));
    seqs.push(...(await apply(subscription, 1)).map(({ seq }) => seq));
    for (const link of links) link.destroy();
  }
  assert.deepEqual(seqs, ["1", "2", "3"]);
  await subscription.close();
});

test("a manager waits for stream capacity", async () => {
  const client = new Client({ baseUrl: base, retry: { baseDelayMs: 10, maxDelayMs: 50 } });
  const manager = new SubscriptionManager(client);
  const follow = (tag: string, onDisconnect?: (err: GodoError) => void) =>
    manager.subscribe({ namespace: "inventory", actorId: "crowded", tag, onDisconnect });
  try {
    await client.call(restock("crowded", "restock-1"));
    const refused = Promise.withResolvers<void>();
    const held = Array.from({ length: MAX_STREAMS + 10 }, (_, i) =>
      follow(`held-${i}`, (err) => err.code === "overloaded" && refused.resolve()),
    );
    await refused.promise;
    const stock = follow("stock");
    await Promise.all(held.slice(0, 50).map((subscription) => subscription.close()));
    await apply(stock, 1);
  } finally {
    await manager.close();
  }
});
