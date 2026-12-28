import assert from "node:assert/strict";
import test from "node:test";
import { parseManifest } from "./barrier.mjs";
import { NetemController, classifyOp, mulberry32, sampleLogNormal } from "./netem.mjs";

function quantile(arr, q) {
  const sorted = [...arr].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))];
}

test("sampleLogNormal is deterministic for a fixed seed", () => {
  const a = mulberry32(12345);
  const b = mulberry32(12345);
  for (let i = 0; i < 20; i++) {
    assert.equal(sampleLogNormal(a, 25, 45, 250), sampleLogNormal(b, 25, 45, 250));
  }
});

test("sampleLogNormal matches empirical p50 and p95 within 10%", () => {
  for (const [p50, p95, maxMs] of [[25, 45, 250], [190, 380, 1500]]) {
    const rng = mulberry32(42);
    const samples = Array.from({ length: 10000 }, () => sampleLogNormal(rng, p50, p95, maxMs));
    const emp50 = quantile(samples, 0.5);
    const emp95 = quantile(samples, 0.95);
    assert.ok(Math.abs(emp50 - p50) / p50 < 0.1, `p50=${emp50} vs target ${p50}`);
    assert.ok(Math.abs(emp95 - p95) / p95 < 0.1, `p95=${emp95} vs target ${p95}`);
    assert.ok(Math.max(...samples) <= maxMs);
  }
});

test("classifyOp distinguishes LIST from GET and preserves write verbs", () => {
  assert.equal(classifyOp("GET", "/bucket/v1/meta/do/x/leader.json"), "GET");
  assert.equal(classifyOp("GET", "/bucket?list-type=2&prefix=v1/"), "LIST");
  assert.equal(classifyOp("GET", "/bucket?prefix=meta/nodes/"), "LIST");
  assert.equal(classifyOp("PUT", "/bucket/v1/data/do/x.seg"), "PUT");
  assert.equal(classifyOp("DELETE", "/bucket/v1/meta/alarms/00/x"), "DELETE");
  assert.equal(classifyOp("HEAD", "/bucket/v1/x"), "HEAD");
});

test("NetemController blackout, faults, and reset", () => {
  const nc = new NetemController();
  assert.equal(nc.isBlackoutActive(), false);
  assert.equal(nc.sampleDelayMs("PUT"), 0);

  nc.configure({
    enabled: true,
    profile: "test",
    seed: 7,
    ops: { PUT: { p50_ms: 50, p95_ms: 90, max_ms: 200 } },
    error_503_prob: 1.0,
    drop_after_apply_prob: 1.0,
    tail_spike_prob: 1.0,
    tail_spike_ms: 500,
  });
  assert.equal(nc.shouldFail503(), true);
  assert.equal(nc.shouldDropAfterApply(), true);
  assert.ok(nc.sampleDelayMs("PUT") >= 500);

  nc.startBlackout("hang", 60000);
  assert.equal(nc.isBlackoutActive(), true);
  nc.recordBlackoutHit();
  let freed = false;
  nc.trackHeld(() => { freed = true; });
  nc.stopBlackout();
  assert.equal(freed, true);
  assert.equal(nc.isBlackoutActive(), false);

  const st = nc.stats();
  assert.equal(st.errors_503, 1);
  assert.equal(st.dropped_after_apply, 1);
  assert.equal(st.blackout_hits, 1);
  assert.equal(st.tail_spikes, 1);

  const cleared = nc.reset();
  assert.equal(cleared.enabled, false);
  assert.equal(cleared.profile, "local");
  assert.equal(cleared.errors_503, 0);
});

test("parseManifest reads plain JSON and a JSON line before a binary trailer", () => {
  const head = { owner: "o", latest: { batch: 2 } };
  const line = Buffer.from(JSON.stringify(head));
  assert.deepEqual(parseManifest(line), head);
  assert.deepEqual(parseManifest(Buffer.concat([line, Buffer.from("\n")])), head);
  // The trailer is not UTF-8 and may itself contain newlines.
  const trailer = Buffer.from([10, 0, 0, 0, 4, 0xff, 10, 0x7b, 0]);
  assert.deepEqual(parseManifest(Buffer.concat([line, trailer])), head);
  assert.throws(() => parseManifest(Buffer.from("not json\n")), SyntaxError);
});
