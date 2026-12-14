const $ = id => document.getElementById(id);
const token = () => Array.from(crypto.getRandomValues(new Uint8Array(16)),
  n => n.toString(16).padStart(2, "0")).join("");
const url = new URL(location.href);
const room = url.searchParams.get("room") ?? "harbor";
const socketURL = new URL(`/v1/actors/chatroom/${encodeURIComponent(room)}/ws`, url);
socketURL.protocol = url.protocol === "https:" ? "wss:" : "ws:";
const outbox = `beacon.pending.${room}`;
const feed = $("feed");
const messages = $("messages");
const text = $("text");

let client, name, pending;
let socket, retry, watchdog, heartbeat, receipt;
let cursor = 0n;
let boundary = 0n;
let backoff = 500;
let live = false;

function status(label, action, onClick) {
  $("status").textContent = label;
  $("status").classList.toggle("live", live);
  $("connection").textContent = action;
  $("connection").onclick = onClick;
}

function pause() {
  stop();
  status("Paused", "Resume", connect);
}

function error(label) {
  stop();
  $("send").disabled = text.disabled = true;
  status(label, "Reload", () => location.reload());
}

function showPending() {
  $("pending").textContent = pending ? `Waiting for confirmation: ${pending.text}` : "";
  $("send").disabled = $("join").disabled = !!pending;
}

function stop() {
  live = false;
  clearTimeout(retry);
  clearTimeout(watchdog);
  clearTimeout(receipt);
  clearInterval(heartbeat);
  socket?.close();
  socket = null;
}

function reconnect() {
  stop();
  status("Reconnecting…", "Retry now", connect);
  retry = setTimeout(connect, backoff * (0.5 + Math.random() / 2));
  backoff = Math.min(backoff * 2, 10000);
}

function transmit() {
  if (live && pending) {
    socket.send(JSON.stringify(pending.frame));
    receipt = setTimeout(reconnect, 30000);
  }
}

function connect() {
  stop();
  status("Connecting…", "Pause", pause);
  const ws = socket = new WebSocket(socketURL);
  watchdog = setTimeout(reconnect, 35000);
  ws.onopen = () => {
    if (ws === socket) ws.send(JSON.stringify({type: "subscribe", afterSeq: String(cursor)}));
  };
  ws.onclose = event => {
    if (ws !== socket) return;
    if (event.code === 1008) {
      error("Rejected · check room history or send key");
    } else {
      reconnect();
    }
  };
  ws.onmessage = event => {
    if (ws !== socket) return;
    clearTimeout(watchdog);
    watchdog = setTimeout(reconnect, 35000);
    const frame = JSON.parse(event.data);
    switch (frame.type) {
      case "subscribed":
        boundary = BigInt(frame.headSeq ?? 0);
        status("Catching up…", "Pause", pause);
        heartbeat = setInterval(() => ws.send('{"type":"ping"}'), 15000);
        break;
      case "message.created": {
        const seq = BigInt(frame.seq);
        if (seq <= cursor) return;
        if (seq !== cursor + 1n) return reconnect();
        render(seq, frame.payload);
        cursor = seq;
        break;
      }
      case "result":
        if (pending && frame.idempotencyKey === pending.frame.idempotencyKey) {
          clearTimeout(receipt);
          sessionStorage.removeItem(outbox);
          pending = null;
          showPending();
        }
        return;
      default:
        return;
    }
    if (!live && cursor === boundary) {
      live = true;
      backoff = 500;
      status("Live", "Pause", pause);
      $("empty").hidden = cursor !== 0n;
      feed.scrollTop = feed.scrollHeight;
      transmit();
    }
  };
}

function render(seq, payload) {
  const raw = new TextDecoder().decode(Uint8Array.from(atob(payload), c => c.charCodeAt(0)));
  let message;
  try {
    message = JSON.parse(raw);
  } catch {
    // The actor also accepts opaque bytes from other clients.
  }
  if (typeof message?.text !== "string" || typeof message.name !== "string") {
    message = {name: "Guest", text: raw};
  }
  const follow = live && feed.scrollHeight - feed.scrollTop - feed.clientHeight < 60;
  const row = document.createElement("article");
  const sender = document.createElement("bdi");
  const meta = document.createElement("small");
  const body = document.createElement("p");
  if (message.client === client) row.className = "mine";
  sender.textContent = message.name;
  meta.append(sender, `#${seq}`);
  body.dir = "auto";
  body.textContent = message.text;
  row.append(meta, body);
  $("empty").hidden = true;
  messages.append(row);
  if (messages.childElementCount > 200) messages.firstChild.remove();
  if (follow || row.className === "mine") feed.scrollTop = feed.scrollHeight;
}

$("compose").onsubmit = event => {
  event.preventDefault();
  const value = text.value.trim();
  if (!value || $("send").disabled) return;
  const bytes = new TextEncoder().encode(JSON.stringify({client, name, text: value}));
  const frame = {
    type: "invoke", method: "send_message", idempotencyKey: token(),
    payload: btoa(String.fromCharCode(...bytes)),
  };
  const entry = {frame, text: value};
  try {
    sessionStorage.setItem(outbox, JSON.stringify(entry));
  } catch {
    $("notice").textContent = "Could not save the retry key. Free up browser storage to send.";
    return;
  }
  pending = entry;
  text.value = "";
  text.focus();
  showPending();
  transmit();
};

text.onkeydown = event => {
  if (event.key === "Enter" && !event.shiftKey && !event.isComposing) {
    event.preventDefault();
    $("compose").requestSubmit();
  }
};

$("settings").onclick = () => {
  const button = $("settings");
  button.setAttribute("aria-expanded", button.getAttribute("aria-expanded") !== "true");
};

$("profile").onsubmit = event => {
  event.preventDefault();
  if ($("join").disabled) return;
  sessionStorage.setItem("beacon.name", $("name").value.trim());
  url.searchParams.set("room", $("room").value);
  location.replace(url);
};

$("share").onclick = async () => {
  try {
    await navigator.clipboard.writeText(location.href);
    $("notice").textContent = "Room link copied.";
  } catch {
    $("notice").textContent = "Copy the room link from your address bar.";
  }
  setTimeout(() => $("notice").textContent = "", 4000);
};

function start() {
  $("room").value = room.slice(0, 40);
  try {
    client = sessionStorage.getItem("beacon.client") || token();
    sessionStorage.setItem("beacon.client", client);
    name = $("name").value = sessionStorage.getItem("beacon.name") || `Sailor ${client.slice(0, 4)}`;
    pending = JSON.parse(sessionStorage.getItem(outbox));
  } catch {
    $("join").disabled = true;
    error("Enable tab storage to use chat");
    return;
  }
  showPending();
  if (!$("room").validity.valid || room !== $("room").value) {
    $("share").disabled = true;
    $("settings").setAttribute("aria-expanded", "true");
    error("Invalid link · choose another room");
    return;
  }
  $("title").textContent = room;
  text.placeholder = `Message #${room}`;
  connect();
}

start();
