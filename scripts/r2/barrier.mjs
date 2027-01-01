// Kind only. Forward signed S3 traffic unchanged to loopback Miniflare.
// Withhold one successful hot-actor publication response until the owner dies.
import { readFileSync } from "node:fs";
import http from "node:http";
import https from "node:https";
import { NetemController, classifyOp } from "./netem.mjs";

function readJSONBody(req) {
  return new Promise((resolve, reject) => {
    const parts = [];
    req.on("data", (c) => parts.push(c));
    req.on("end", () => {
      const raw = Buffer.concat(parts).toString("utf8").trim();
      if (!raw) return resolve({});
      try {
        resolve(JSON.parse(raw));
      } catch (err) {
        reject(err);
      }
    });
    req.on("error", reject);
  });
}

// A v2 manifest is one JSON line followed by a binary trailer.
export function parseManifest(raw) {
  try {
    return JSON.parse(raw);
  } catch {
    const nl = raw.indexOf(10);
    return JSON.parse(nl === -1 ? raw : raw.subarray(0, nl));
  }
}

export function serveFixture(port, bucket) {
  const netem = new NetemController();
  let waiter;
  let held;
  let recipient, resume;
  let restore;
  let hotHead;
  let interrupted = "";
  const rejected = { GET: 0, PUT: 0 }, accepted = { GET: 0, PUT: 0 };
  const nodes = {}, actors = {}, releases = {}, renewed = {}, claimed = {};
  const claims = [];
  let release;
  const race = new Promise(resolve => { release = resolve; });
  // Control is accessible only inside the fixture pod via kubectl exec.
  http.createServer((req, res) => {
    if (req.url === "/netem" && req.method === "GET") {
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify(netem.stats()));
    } else if (req.url === "/netem" && req.method === "POST") {
      readJSONBody(req)
        .then((body) => {
          res.setHeader("content-type", "application/json");
          res.end(JSON.stringify(netem.configure(body)));
        })
        .catch((err) => res.writeHead(400).end(JSON.stringify({ error: String(err) })));
    } else if (req.url === "/netem/blackout" && req.method === "POST") {
      readJSONBody(req)
        .then((body) => {
          res.setHeader("content-type", "application/json");
          if (body.stop) {
            res.end(JSON.stringify(netem.stopBlackout()));
          } else {
            res.end(JSON.stringify(netem.startBlackout(body.mode || "hang", body.duration_ms ?? 5000)));
          }
        })
        .catch((err) => res.writeHead(400).end(JSON.stringify({ error: String(err) })));
    } else if (req.url === "/netem/reset" && req.method === "POST") {
      res.setHeader("content-type", "application/json");
      res.end(JSON.stringify(netem.reset()));
    } else if (req.url === "/drop-hint") {
      const key = actors.missing.latest.head.alarm;
      const path = new URL(process.env.BUCKET_URL).pathname.slice(1) + "/v1/" + key;
      (async () => {
        if (!await bucket.head(path)) throw new Error("no hint");
        await bucket.delete(path);
        res.end(JSON.stringify({removed: !await bucket.head(path)}));
      })().catch(err => res.writeHead(500).end(JSON.stringify({error: String(err)})));
    } else if (req.url === "/arm-restore" && !restore) {
      restore = { epoch: actors.takeover.epoch + 1, requests: 0 };
      res.end(JSON.stringify(restore));
    } else if (req.url === "/kill-restore" && restore?.pending) {
      restore.killStart = performance.now();
      res.end(JSON.stringify(restore));
    } else if (["/state", "/block-GET", "/block-PUT", "/block-room", "/up"].includes(req.url)) {
      if (req.url !== "/state") interrupted = req.url.slice(7);
      res.end(JSON.stringify({nodes, actors, releases, claims, interrupted, rejected, accepted, renewed, claimed, restore, armed: !!waiter}));
    } else if (req.url === "/status") {
      res.end(JSON.stringify(held ?? null));
    } else if (/^\/arm\/[A-Za-z0-9_-]{16,64}$/.test(req.url) && !held?.pending) {
      recipient = req.url.slice(5);
      res.end(JSON.stringify({recipient}));
    } else if (req.url === "/resume" && resume) {
      resume();
      resume = undefined;
      res.end("true");
    } else if (req.url === "/arm" && !waiter && !held?.pending) {
      waiter = res;
      const timer = setTimeout(() => res.end("null"), 3000);
      res.on("close", () => {
        clearTimeout(timer);
        if (waiter === res) waiter = undefined;
      });
    } else {
      res.writeHead(409).end();
    }
  }).listen(8888, "127.0.0.1");

  const tls = { key: readFileSync("/tls/tls.key"), cert: readFileSync("/tls/tls.crt") };
  https.createServer(tls, (req, res) => {
    const { method, headers, url: path } = req;
    const key = path.split("?")[0];
    // Count only the test actor's signed manifest operations, not discovery,
    // probes, heartbeats or unrelated traffic. IDs are base64url encoded.
    const id = interrupted === "room" ? "cm9vbQ" : "YnVja2V0";
    const target = key.endsWith(`/${id}/leader.json`) && headers.authorization?.startsWith("AWS4-HMAC-SHA256 ");
    if (target && (interrupted === method || interrupted === "room" && method === "PUT")) {
      rejected[method]++;
      req.resume();
      res.writeHead(503).end();
      return;
    }
    const op = classifyOp(method, path);
    const member = key.includes("/meta/nodes/") && key.endsWith(".json");
    const actor = key.endsWith("/leader.json");
    const signed = headers.authorization?.startsWith("AWS4-HMAC-SHA256 ");
    // Full storage blackout: stop responding (hang), return 503, or drop TCP connection.
    if (netem.isBlackoutActive()) {
      netem.recordBlackoutHit();
      const mode = netem.blackoutMode;
      if (mode === "503") {
        req.resume();
        res.writeHead(503).end();
        return;
      }
      if (mode === "reset") {
        req.resume();
        res.destroy();
        return;
      }
      // "hang": hold silent without contacting upstream until blackout expires.
      req.resume();
      const waitMs = netem.remainingBlackoutMs();
      let timer;
      let untrack = () => {};
      const finish = () => {
        clearTimeout(timer);
        untrack();
        if (!res.destroyed) res.destroy();
      };
      untrack = netem.trackHeld(finish);
      timer = setTimeout(finish, waitMs);
      req.once("close", finish);
      res.once("close", finish);
      return;
    }
    // Random pre-apply 503 fault (only on signed non-heartbeat requests).
    if (netem.enabled && signed && !member && netem.shouldFail503()) {
      const delayMs = netem.sampleDelayMs(op);
      req.resume();
      setTimeout(() => {
        if (!res.destroyed) res.writeHead(503).end();
      }, delayMs);
      return;
    }
    const observe = process.env.DISTRIBUTED && method === "PUT" && (member || actor);
    const start = performance.now();
    const chunks = [];
    const hot = method === "PUT" && headers["if-match"] && key.endsWith("/aG90/leader.json");
    if (observe || hot) {
      req.on("data", (chunk) => chunks.push(chunk));
    }
    const upstream = http.request({ hostname: "127.0.0.1", port, method, headers, path }, (reply) => {
      if (target && reply.statusCode === 200) accepted[method]++;
      if (observe && reply.statusCode === 200) {
        const value = parseManifest(Buffer.concat(chunks));
        if (member) {
          nodes[value.node] = value;
          renewed[value.node] = start;
        } else {
          const id = Buffer.from(key.split("/").at(-2), "base64url").toString();
          const intercept = recipient === id && actors[id]?.latest.operation !== value.latest.operation;
          if (actors[id]?.epoch !== value.epoch) claimed[id] = start;
          actors[id] = value;
          if (id === "takeover" && restore?.epoch === value.epoch && !restore.claim &&
              headers["if-match"] && headers.authorization?.startsWith("AWS4-HMAC-SHA256 ")) {
            restore.claim = value;
          }
          if (/^0+$/.test(value.owner)) releases[id] = value.epoch;
          // ACP: the recipient's new head is durable, but its owner cannot
          // release the response to the sender until the test kills it.
          if (intercept) {
            recipient = undefined;
            held = {id, operation: value.latest.operation, pending: true};
            res.once("close", () => { held.pending = false; });
            resume = () => {
              res.writeHead(reply.statusCode, reply.headers);
              reply.pipe(res);
            };
            return;
          }
        }
      }
      // Hold the claimant inside an actual snapshot read, which it starts just
      // before its signed conditional claim. Never unblock a retry, and never
      // hold the next claimant.
      const current = actors.takeover;
      const source = req.socket.remoteAddress.replace(/^::ffff:/, "");
      if (restore && current.epoch <= restore.epoch && (restore.source ?? source) === source && method === "GET" &&
          key.includes(`/dGFrZW92ZXI/${current.generation}/snapshot/`) &&
          key.endsWith(`-${current.snapshot.operation}.ltx`) && reply.statusCode === 200 &&
          headers.authorization?.startsWith("AWS4-HMAC-SHA256 ")) {
        restore.requests++;
        restore.source = source;
        restore.key = key;
        res.writeHead(reply.statusCode, reply.headers);
        reply.once("data", chunk => {
          res.write(chunk.subarray(0, 1));
          restore.pending = true;
        });
        res.once("close", () => {
          restore.pending = false;
          restore.disconnected = performance.now();
        });
        return;
      }
      if (hot && reply.statusCode === 200 && !res.destroyed) {
        const { latest, owner, epoch } = parseManifest(Buffer.concat(chunks));
        // A snapshot CAS can retain an existing head with newer trailing logs.
        const changed = hotHead !== latest.operation;
        hotHead = latest.operation;
        if (waiter && changed && latest.batch > 1 && latest.epoch === epoch && !/^0+$/.test(owner)) {
          reply.resume();
          const start = performance.now();
          held = { operation: latest.operation, txid: latest.head.Pos.TXID, pending: true };
          res.once("close", () => {
            held.pending = false;
            held.disconnectMs = performance.now() - start;
          });
          waiter.end(JSON.stringify(held));
          waiter = undefined;
          return;
        }
      }
      const forwardReply = () => {
        if (res.destroyed) {
          reply.resume();
          return;
        }
        res.writeHead(reply.statusCode, reply.headers);
        reply.pipe(res);
      };
      if (netem.enabled) {
        reply.pause();
        const delayMs = netem.sampleDelayMs(op);
        const dropAfter = method === "PUT" && reply.statusCode === 200 && signed && !member && netem.shouldDropAfterApply();
        setTimeout(() => {
          if (dropAfter) {
            reply.resume();
            res.destroy();
            return;
          }
          forwardReply();
          reply.resume();
        }, delayMs);
        return;
      }
      forwardReply();
    });
    upstream.on("error", () => res.destroy());
    // Force both contenders past their absent-manifest read before either
    // conditional claim reaches Miniflare. Never fabricate the CAS result.
    if (observe && headers["if-none-match"] && key.endsWith("/cmFjZQ/leader.json")) {
      req.on("end", async () => {
        claims.push(parseManifest(Buffer.concat(chunks)).owner);
        if (claims.length === 2) release();
        await Promise.race([race, new Promise(resolve => setTimeout(resolve, 4000))]);
        upstream.end(Buffer.concat(chunks));
      });
    } else req.pipe(upstream);
  }).listen(8443, "0.0.0.0");
}
