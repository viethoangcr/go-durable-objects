// Optional: relays stock.changed events from the backend WebSocket as server-sent
// events. The caller keeps the cursor and sends it as Last-Event-ID, so it can
// reconnect to any replica.
import type { ServerResponse } from "node:http";

const TAG = "stock"; // contract.json events
const OPEN_TIMEOUT_MS = 30_000;
const HEARTBEAT_MS = 15_000;
const MAX_BUFFERED_BYTES = 256 << 10;

export function streamEvents(res: ServerResponse, url: string, cursor: string, stop?: AbortSignal): void {
  const ws = new WebSocket(url.replace(/^http/, "ws"));
  let heard = true;
  let heartbeat: ReturnType<typeof setInterval> | undefined;
  const opening = setTimeout(() => finish(503, "unavailable"), OPEN_TIMEOUT_MS);

  let finished = false;
  function finish(status: number, error: string) {
    if (finished) return;
    finished = true;
    clearTimeout(opening);
    clearInterval(heartbeat);
    stop?.removeEventListener("abort", stopped);
    ws.close();
    if (res.headersSent) return void res.end(); // the caller resumes from its cursor
    res.writeHead(status, { "Content-Type": "application/json; charset=utf-8" });
    res.end(JSON.stringify({ error }));
  }
  const stopped = () => finish(503, "unavailable");
  stop?.addEventListener("abort", stopped);
  res.on("close", stopped);

  ws.addEventListener("open", () => ws.send(JSON.stringify({ type: "subscribe", tag: TAG, afterSeq: cursor })));
  ws.addEventListener("message", ({ data }) => {
    if (finished) return;
    heard = true;
    const frame = JSON.parse(data);
    if (frame.type === "subscribed") {
      clearTimeout(opening);
      res.writeHead(200, { "Content-Type": "text/event-stream", "Cache-Control": "no-store" });
      res.flushHeaders();
      heartbeat = setInterval(() => {
        if (!heard) return finish(503, "unavailable");
        heard = false;
        ws.send(JSON.stringify({ type: "ping" }));
        res.write(":\n\n");
      }, HEARTBEAT_MS);
    } else if (frame.seq) {
      const payload = Buffer.from(frame.payload ?? "", "base64").toString().replace(/\r\n?|\n/g, "\ndata: ");
      res.write(`id: ${frame.seq}\nevent: ${frame.type}\ndata: ${payload}\n\n`);
      // Dropping an event would leave a gap, so disconnect a slow reader.
      if (res.writableLength > MAX_BUFFERED_BYTES) res.destroy();
    }
  });
  ws.addEventListener("close", ({ code }) => {
    // Before "subscribed", 1008 means the cursor is above the newest event: the
    // item was deleted and recreated.
    if (code === 1008) finish(409, "cursor_reset");
    else finish(503, "unavailable");
  });
}
