// Runs the shared fixtures against the real inventory service over HTTP and
// WebSocket. contract_test.go runs the same fixtures over HTTP and gRPC.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { once } from "node:events";
import { mkdtempSync, readFileSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { createInterface } from "node:readline";
import { after, before, test } from "node:test";
import { fileURLToPath } from "node:url";

const load = (name) => JSON.parse(readFileSync(new URL(name, import.meta.url), "utf8"));
const contract = load("contract.json");
const fixtures = load("fixtures.json");
const segment = encodeURIComponent(fixtures.actorId);

let dir;
let server;
let base;

before(async () => {
  dir = mkdtempSync(path.join(tmpdir(), "inventory-contract-"));
  const binary = path.join(dir, "inventory");
  execFileSync("go", ["build", "-o", binary, "."], {
    cwd: fileURLToPath(new URL("..", import.meta.url)),
    env: { ...process.env, CGO_ENABLED: "1" },
    stdio: "inherit",
  });
  server = spawn(binary, ["-local", "-http", "127.0.0.1:0"], { stdio: ["ignore", "ignore", "pipe"] });
  const lines = createInterface({ input: server.stderr });
  try {
    base = await new Promise((resolve, reject) => {
      server.once("error", reject);
      server.once("exit", (code) => reject(new Error(`inventory exited with ${code}`)));
      lines.on("line", (line) => {
        const match = /listening on (http:\S+)/.exec(line);
        if (match) resolve(match[1]);
      });
    });
  } finally {
    lines.close();
  }
});

after(async () => {
  if (server && server.exitCode === null && server.signalCode === null) {
    const exited = once(server, "exit");
    server.kill();
    await exited;
  }
  if (dir) rmSync(dir, { recursive: true, force: true });
});

// Checks only the JSON Schema keywords used by contract.json.
function matches(schema, value) {
  if (schema.type === "object") {
    return (
      value !== null &&
      typeof value === "object" &&
      !Array.isArray(value) &&
      schema.required.every((name) => name in value) &&
      Object.entries(schema.properties).every(([name, field]) => !(name in value) || matches(field, value[name]))
    );
  }
  if (schema.type === "integer") {
    return Number.isInteger(value) && value >= schema.minimum && value <= (schema.maximum ?? Infinity);
  }
  assert.equal(schema.type, "string");
  return typeof value === "string" && schema.enum.includes(value);
}

function exchange({ send, receive, closeCode }) {
  return new Promise((resolve, reject) => {
    const ws = new WebSocket(`${base.replace(/^http/, "ws")}/v1/actors/${contract.namespace}/${segment}/ws`);
    const frames = [];
    let closed = false;
    const timer = setTimeout(() => {
      ws.close();
      reject(new Error(`timed out after ${JSON.stringify(frames)}`));
    }, 10_000);
    ws.addEventListener("open", () => send.forEach((frame) => ws.send(JSON.stringify(frame))));
    ws.addEventListener("message", (event) => {
      frames.push(JSON.parse(event.data));
      if (closeCode === undefined && frames.length === receive.length) ws.close();
    });
    ws.addEventListener("error", (event) => {
      if (!closed && closeCode === undefined) {
        clearTimeout(timer);
        reject(event.error ?? new Error("websocket error"));
      }
    });
    ws.addEventListener("close", (event) => {
      closed = true;
      clearTimeout(timer);
      resolve({ frames, code: event.code });
    });
  });
}

test("fixtures match the contract schemas", () => {
  assert.equal(fixtures.contract, contract.contract);
  assert.equal(fixtures.version, contract.version);
  const part = new RegExp(contract.actorId.partPattern);
  assert.ok(fixtures.actorId.split(":").length === 2 && fixtures.actorId.split(":").every((p) => part.test(p)));
  for (const { id, segment } of fixtures.pathSegments) assert.equal(encodeURIComponent(id), segment);

  for (const request of fixtures.requests.filter((r) => r.operation)) {
    const operation = contract.operations[request.operation];
    assert.equal(operation.method, request.method, request.name);
    const inputBytes = Buffer.byteLength(request.payload ?? "", "utf8");
    assert.ok(inputBytes <= operation.maxInputBytes, `${request.name}: input ${inputBytes} > ${operation.maxInputBytes}`);
    if (operation.input) {
      const valid = matches(operation.input, JSON.parse(request.payload));
      assert.equal(valid, !request.invalidInput, request.name);
    }
    if (request.result) {
      const resultBytes = Buffer.byteLength(request.result, "utf8");
      assert.ok(resultBytes <= operation.maxResultBytes, `${request.name}: result ${resultBytes} > ${operation.maxResultBytes}`);
      assert.ok(matches(operation.result, JSON.parse(request.result)), request.name);
    }
  }
  for (const frame of fixtures.streams.flatMap((s) => s.receive).filter((f) => f.seq)) {
    const event = contract.events[frame.type];
    assert.equal(event.tag, frame.tag);
    const decoded = Buffer.from(frame.payload, "base64");
    assert.ok(decoded.length <= event.maxPayloadBytes, `${frame.type}: payload ${decoded.length} > ${event.maxPayloadBytes}`);
    assert.ok(matches(event.payload, JSON.parse(decoded)));
  }
});

test("runtime matches the fixtures", async (t) => {
  for (const request of fixtures.requests) {
    await t.test(`HTTP: ${request.name}`, async () => {
      const response = await fetch(`${base}/v1/actors/${contract.namespace}/${segment}/${request.method}`, {
        method: "POST",
        headers: {
          "X-Request-Timeout-Ms": "5000",
          ...(request.key && { "Idempotency-Key": request.key }),
        },
        body: request.payload,
        signal: AbortSignal.timeout(6000),
      });
      const body = await response.text();
      assert.equal(response.status, request.status, body);
      if (response.status === 200) {
        assert.equal(response.headers.get("Content-Type"), "application/octet-stream");
      }
      assert.equal(response.headers.get("X-Actor-Provisional"), null);
      if (request.result) assert.equal(body, request.result);
    });
  }
  for (const stream of fixtures.streams) {
    await t.test(`WebSocket: ${stream.name}`, async () => {
      const { frames, code } = await exchange(stream);
      // Events and results may interleave; events themselves stay in order.
      const split = (list) => [list.filter((f) => f.seq), list.filter((f) => !f.seq)];
      assert.deepEqual(split(frames), split(stream.receive));
      if (stream.closeCode) assert.equal(code, stream.closeCode);
    });
  }
});
