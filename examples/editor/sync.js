const id = new URL(location.href).searchParams.get("doc") ?? "harbor";
export const name = /^[a-zA-Z0-9_-]{1,64}$/.test(id) ? id : null;
const path = `/v1/actors/document/${name}/`;

export async function invoke(method, entry) {
  const response = await fetch(path + method, {
    method: "POST",
    headers: entry ? {"Idempotency-Key": entry.key} : {},
    body: entry?.body,
    signal: AbortSignal.timeout(30000),
  });
  if ([400, 409, 413].includes(response.status)) {
    return {conflict: "Request rejected. Check the document size and retry key."};
  }
  if (!response.ok) throw new Error(response.status);
  return response.json();
}

// Bootstrap once from a strong snapshot, then resume only after the last
// contiguous event. A POST receipt never moves this cursor.
export function follow(update, status) {
  let cursor, socket, retry, heartbeat, watchdog;
  let backoff = 400;
  const url = new URL(path + "ws", location.href);
  url.protocol = location.protocol === "https:" ? "wss:" : "ws:";

  function stop() {
    clearTimeout(retry);
    clearInterval(heartbeat);
    clearTimeout(watchdog);
    socket?.close();
    socket = null;
  }

  function reconnect() {
    stop();
    status("Reconnecting…");
    retry = setTimeout(connect, backoff * (.5 + Math.random() / 2));
    backoff = Math.min(backoff * 2, 8000);
  }

  async function connect() {
    if (cursor === undefined) {
      let snapshot;
      try {
        snapshot = await invoke("read");
      } catch {
        return reconnect();
      }
      update(snapshot);
      cursor = snapshot.revision;
    }
    let head;
    const ws = socket = new WebSocket(url);
    watchdog = setTimeout(reconnect, 35000);
    ws.onopen = () => {
      if (socket === ws) ws.send(JSON.stringify({type: "subscribe", afterSeq: String(cursor)}));
    };
    ws.onclose = event => {
      if (socket !== ws) return;
      if (event.code === 1008) {
        stop();
        status("History reset · reload");
      } else reconnect();
    };
    ws.onmessage = event => {
      if (socket !== ws) return;
      clearTimeout(watchdog);
      watchdog = setTimeout(reconnect, 35000);
      const frame = JSON.parse(event.data);
      if (frame.type === "subscribed") {
        head = Number(frame.headSeq ?? 0);
        heartbeat = setInterval(() => ws.send('{"type":"ping"}'), 15000);
      } else if (frame.type === "document.changed") {
        const seq = Number(frame.seq);
        if (seq <= cursor) return;
        if (seq !== cursor + 1) return reconnect();
        const data = Uint8Array.from(atob(frame.payload), c => c.charCodeAt(0));
        const snapshot = JSON.parse(new TextDecoder().decode(data));
        if (snapshot.revision !== seq) return reconnect();
        update(snapshot);
        cursor = seq;
      } else return;
      if (cursor === head) {
        backoff = 400;
        status("Live");
      }
    };
  }

  connect();
  return paused => {
    stop();
    status(paused ? "Paused" : "Connecting…");
    if (!paused) connect();
  };
}
