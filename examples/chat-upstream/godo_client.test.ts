import assert from "node:assert/strict";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { test } from "node:test";
import { GodoClient } from "./godo_client.ts";

interface RecordedRequest {
  key: string | undefined;
  body: string;
}

const DROP = 0; // Read the request, then close the connection without a response.

async function startServer(respond: (body: string) => { status: number; body: string }) {
  const requests: RecordedRequest[] = [];
  const server = createServer(async (req, res) => {
    const chunks: Buffer[] = [];
    for await (const chunk of req) chunks.push(chunk as Buffer);
    const body = Buffer.concat(chunks).toString("utf8");
    requests.push({ key: req.headers["idempotency-key"] as string | undefined, body });
    const reply = respond(body);
    if (reply.status === DROP) {
      req.socket.destroy();
      return;
    }
    res.writeHead(reply.status).end(reply.body);
  });
  await new Promise<void>((resolve) => server.listen(0, "127.0.0.1", resolve));
  const baseUrl = `http://127.0.0.1:${(server.address() as AddressInfo).port}`;
  return { server, requests, client: new GodoClient({ baseUrl, retries: 2, backoffMs: 1 }) };
}

function closeServer(server: Server): Promise<void> {
  return new Promise((resolve, reject) => {
    server.close((err) => (err ? reject(err) : resolve()));
    server.closeAllConnections();
  });
}

test("query without input sends an empty body", async () => {
  const { server, requests, client } = await startServer((body) =>
    body.length > 0 ? { status: 400, body: "invalid request" } : { status: 200, body: '{"available":7}' },
  );
  try {
    assert.deepEqual(await client.query("inventory", "widget", "get", undefined), { available: 7 });
    assert.deepEqual(await client.query("inventory", "widget", "get"), { available: 7 });
    await assert.rejects(client.query("inventory", "widget", "get", {}), { name: "GodoError", status: 400 });
    assert.deepEqual(
      requests.map((r) => r.body),
      ["", "", "{}"],
    );
  } finally {
    await closeServer(server);
  }
});

test("mutate requires a key and retries with the same key and body", async () => {
  const statuses = [503, 200];
  const { server, requests, client } = await startServer(() => ({ status: statuses.shift() ?? 500, body: "{}" }));
  try {
    await assert.rejects(client.mutate("inventory", "widget", "reserve", { quantity: 3 }, ""), { status: 400 });
    assert.equal(requests.length, 0);

    await client.mutate("inventory", "widget", "reserve", { quantity: 3 }, "order-1");
    const want = { key: "order-1", body: '{"quantity":3}' };
    assert.deepEqual(requests, [want, want]);
  } finally {
    await closeServer(server);
  }
});

for (const { statuses, want } of [
  { statuses: [503, 429, 429], want: 503 },
  { statuses: [DROP, 429, 429], want: 503 },
  { statuses: [504, 409], want: 503 },
  { statuses: [504, 504, 504], want: 504 },
  { statuses: [429, 429, 429], want: 429 },
  { statuses: [429, 400], want: 400 },
]) {
  test(`attempts ${statuses.join(", ")} end as ${want}`, async () => {
    const queue = [...statuses];
    const { server, requests, client } = await startServer(() => ({ status: queue.shift() ?? 500, body: "failed" }));
    try {
      await assert.rejects(client.mutate("inventory", "widget", "reserve", { quantity: 3 }, "order-1"), {
        name: "GodoError",
        status: want,
      });
      assert.equal(requests.length, statuses.length);
    } finally {
      await closeServer(server);
    }
  });
}

test("rejects keys that a header cannot carry unchanged", async () => {
  const { server, requests, client } = await startServer(() => ({ status: 200, body: "{}" }));
  try {
    for (const key of ["bad\nkey", " order-1", "order-1 ", "order\x00", "order\x7f"]) {
      await assert.rejects(client.mutate("inventory", "widget", "reserve", { quantity: 3 }, key), {
        name: "GodoError",
        status: 400,
        fatal: true,
      });
    }
    assert.equal(requests.length, 0);

    // Node decodes header bytes as Latin-1; godo reads them as UTF-8.
    for (const key of ["order 1", "é", "ключ"]) {
      await client.mutate("inventory", "widget", "reserve", { quantity: 3 }, key);
      assert.equal(Buffer.from(requests.at(-1)?.key ?? "", "latin1").toString("utf8"), key);
    }
  } finally {
    await closeServer(server);
  }
});
