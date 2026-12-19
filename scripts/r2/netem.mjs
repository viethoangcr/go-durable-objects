// Pure Node 24 ESM seeded latency, fault, and blackout simulator for the kind R2 proxy.

const Z_95 = 1.6448536269514722;

/** Deterministic PRNG returning floats in [0, 1). */
export function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** Sample a Box-Muller standard normal variate using rng. */
function sampleStandardNormal(rng) {
  let u1 = rng();
  if (u1 < 1e-12) u1 = 1e-12;
  const u2 = rng();
  return Math.sqrt(-2.0 * Math.log(u1)) * Math.cos(2.0 * Math.PI * u2);
}

/**
 * Sample a log-normal latency (ms) fitted to target p50 and p95, clamped to [0, maxMs].
 * Returns 0 when p50 <= 0.
 */
export function sampleLogNormal(rng, p50, p95, maxMs = 10000) {
  if (!Number.isFinite(p50) || p50 <= 0) return 0;
  const hi = Number.isFinite(p95) && p95 > p50 ? p95 : p50;
  const mu = Math.log(p50);
  const sigma = hi > p50 ? Math.log(hi / p50) / Z_95 : 0;
  const raw = Math.exp(mu + sigma * sampleStandardNormal(rng));
  const cap = Number.isFinite(maxMs) && maxMs > 0 ? maxMs : raw;
  return Math.max(0, Math.min(cap, raw));
}

/** Classify an S3 HTTP request into GET, LIST, PUT, DELETE, or HEAD. */
export function classifyOp(method, urlPath) {
  const m = (method || "GET").toUpperCase();
  if (m === "GET") {
    const qIdx = urlPath.indexOf("?");
    if (qIdx !== -1) {
      const qs = urlPath.slice(qIdx + 1);
      if (/(?:^|&)(?:list-type|prefix)=/.test(qs)) {
        return "LIST";
      }
    }
  }
  return m;
}

function emptyStats() {
  return {
    requestsByOp: {},
    delaySumByOp: {},
    tailSpikes: 0,
    errors503: 0,
    droppedAfterApply: 0,
    blackoutHits: 0,
  };
}

/**
 * Controller managing per-operation log-normal latency, random 503 errors,
 * drop-after-apply lost responses, and full storage blackouts.
 */
export class NetemController {
  constructor() {
    this.enabled = false;
    this.profile = "local";
    this.seed = 42;
    this.rng = mulberry32(42);
    this.ops = {};
    this.error503Prob = 0;
    this.dropAfterApplyProb = 0;
    this.tailSpikeProb = 0;
    this.tailSpikeMs = 0;
    this.blackoutMode = "";
    this.blackoutUntil = 0;
    this._held = new Set();
    this._stats = emptyStats();
  }

  configure(cfg = {}) {
    this.enabled = Boolean(cfg.enabled);
    this.profile = typeof cfg.profile === "string" ? cfg.profile : (this.enabled ? "custom" : "local");
    this.seed = Number.isFinite(cfg.seed) ? (cfg.seed >>> 0) : 42;
    this.rng = mulberry32(this.seed);
    this.ops = cfg.ops && typeof cfg.ops === "object" ? { ...cfg.ops } : {};
    this.error503Prob = Math.max(0, Math.min(1, Number(cfg.error_503_prob || 0)));
    this.dropAfterApplyProb = Math.max(0, Math.min(1, Number(cfg.drop_after_apply_prob || 0)));
    this.tailSpikeProb = Math.max(0, Math.min(1, Number(cfg.tail_spike_prob || 0)));
    this.tailSpikeMs = Math.max(0, Number(cfg.tail_spike_ms || 0));
    if (cfg.reset_stats !== false) {
      this._stats = emptyStats();
    }
    return this.stats();
  }

  startBlackout(mode = "hang", durationMs = 5000) {
    if (!["hang", "503", "reset"].includes(mode)) {
      throw new Error(`unsupported blackout mode: ${mode}`);
    }
    const dur = Math.max(0, Number(durationMs || 0));
    this.blackoutMode = mode;
    this.blackoutUntil = Date.now() + dur;
    return this.stats();
  }

  stopBlackout() {
    this.blackoutMode = "";
    this.blackoutUntil = 0;
    for (const finish of this._held) {
      finish();
    }
    this._held.clear();
    return this.stats();
  }

  reset() {
    this.stopBlackout();
    this.enabled = false;
    this.profile = "local";
    this.ops = {};
    this.error503Prob = 0;
    this.dropAfterApplyProb = 0;
    this.tailSpikeProb = 0;
    this.tailSpikeMs = 0;
    this._stats = emptyStats();
    return this.stats();
  }

  isBlackoutActive() {
    if (!this.blackoutMode) return false;
    if (Date.now() >= this.blackoutUntil) {
      this.stopBlackout();
      return false;
    }
    return true;
  }

  remainingBlackoutMs() {
    if (!this.isBlackoutActive()) return 0;
    return Math.max(0, this.blackoutUntil - Date.now());
  }

  recordBlackoutHit() {
    this._stats.blackoutHits++;
  }

  trackHeld(finishFn) {
    this._held.add(finishFn);
    return () => {
      this._held.delete(finishFn);
    };
  }

  shouldFail503() {
    if (!this.enabled || this.error503Prob <= 0) return false;
    if (this.rng() < this.error503Prob) {
      this._stats.errors503++;
      return true;
    }
    return false;
  }

  shouldDropAfterApply() {
    if (!this.enabled || this.dropAfterApplyProb <= 0) return false;
    if (this.rng() < this.dropAfterApplyProb) {
      this._stats.droppedAfterApply++;
      return true;
    }
    return false;
  }

  sampleDelayMs(op) {
    const key = (op || "GET").toUpperCase();
    this._stats.requestsByOp[key] = (this._stats.requestsByOp[key] || 0) + 1;
    if (!this.enabled) return 0;
    const spec = this.ops[key] || this.ops.GET || null;
    let delay = spec ? sampleLogNormal(this.rng, spec.p50_ms, spec.p95_ms, spec.max_ms) : 0;
    if (this.tailSpikeProb > 0 && this.tailSpikeMs > 0 && this.rng() < this.tailSpikeProb) {
      delay += this.tailSpikeMs;
      this._stats.tailSpikes++;
    }
    this._stats.delaySumByOp[key] = (this._stats.delaySumByOp[key] || 0) + delay;
    return Math.round(delay);
  }

  stats() {
    const active = this.isBlackoutActive();
    const avg = {};
    for (const [op, count] of Object.entries(this._stats.requestsByOp)) {
      avg[op] = count > 0 ? Math.round(((this._stats.delaySumByOp[op] || 0) / count) * 100) / 100 : 0;
    }
    return {
      enabled: this.enabled,
      profile: this.profile,
      seed: this.seed,
      blackout_active: active,
      blackout_mode: active ? this.blackoutMode : "",
      requests_by_op: { ...this._stats.requestsByOp },
      avg_delay_ms_by_op: avg,
      tail_spikes: this._stats.tailSpikes,
      errors_503: this._stats.errors503,
      dropped_after_apply: this._stats.droppedAfterApply,
      blackout_hits: this._stats.blackoutHits,
    };
  }
}
