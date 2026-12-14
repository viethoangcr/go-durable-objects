// Kind only. Forward signed S3 traffic unchanged to loopback Miniflare.
// Withhold one successful hot-actor publication response until the owner dies.
import { readFileSync } from "node:fs";
import http from "node:http";
import https from "node:https";

export function serveFixture(port) {
  let waiter;
  let held;
  // Control is accessible only inside the fixture pod via kubectl exec.
  http.createServer((req, res) => {
    if (req.url === "/status") {
      res.end(JSON.stringify(held ?? null));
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
    const chunks = [];
    if (waiter && method === "PUT" && headers["if-match"] &&
        path.split("?")[0].endsWith("/aG90/leader.json")) { // base64url("hot")
      req.on("data", (chunk) => chunks.push(chunk));
    }
    const upstream = http.request({ hostname: "127.0.0.1", port, method, headers, path }, (reply) => {
      if (waiter && chunks.length && reply.statusCode === 200 && !res.destroyed) {
        const { latest, owner, epoch } = JSON.parse(Buffer.concat(chunks));
        // Exclude baseline, claim (older head epoch), and owner release.
        if (latest.batch > 1 && latest.epoch === epoch && !/^0+$/.test(owner)) {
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
      res.writeHead(reply.statusCode, reply.headers);
      reply.pipe(res);
    });
    upstream.on("error", () => res.destroy());
    req.pipe(upstream);
  }).listen(8443, "0.0.0.0");
}
