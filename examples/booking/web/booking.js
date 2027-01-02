const $ = id => document.getElementById(id);
const show = new URLSearchParams(location.search).get("show") ?? "friday";
const actor = `/v1/actors/booking/${encodeURIComponent(show)}`;
const sleep = ms => new Promise(done => setTimeout(done, ms));
const newID = () => Array.from(crypto.getRandomValues(new Uint8Array(16)), n => n.toString(16).padStart(2, "0")).join("");

// One customer per tab. A real application takes the customer from a login.
const customer = sessionStorage.getItem("booking.customer") ?? newID();
sessionStorage.setItem("booking.customer", customer);

let seats = new Map(); // what is not free, by seat
let asked = 0;
let shown = 0;

// call retries with the same key and bytes, so a lost reply never books twice.
async function call(method, names) {
  const body = JSON.stringify({customer, seats: names});
  const headers = {"Idempotency-Key": newID()};
  for (let attempt = 0; attempt < 6; attempt++) {
    if (attempt) await sleep(250 * 2 ** attempt);
    try {
      const reply = await fetch(`${actor}/${method}`, {method: "POST", headers, body, signal: AbortSignal.timeout(15000)});
      if (reply.ok) return await reply.json();
      if (![408, 429, 502, 503, 504].includes(reply.status)) break;
    } catch {
      // The network failed or the reply was lost: try again.
    }
  }
  throw new Error("No answer from the server. Reload the page to see your seats.");
}

async function refresh() {
  const turn = ++asked;
  const list = await call("get", []);
  if (turn < shown) return; // a newer answer is already on the page
  shown = turn;
  const now = performance.now();
  seats = new Map(list.map(s => [s.seat, {...s, until: now + (s.time_left_ms ?? 0)}]));
  render();
}

const held = () => [...seats.values()].filter(s => s.mine && !s.sold);

function render() {
  for (const button of $("seats").children) {
    const name = button.textContent;
    const s = seats.get(name);
    const state = !s ? "free" : s.sold ? "sold" : s.mine ? "held for you" : "held";
    button.className = !s ? "" : s.sold ? (s.mine ? "sold mine" : "sold") : s.mine ? "mine" : "held";
    button.disabled = !!s && (s.sold || !s.mine);
    button.ariaLabel = `Seat ${name}, ${s?.sold && s.mine ? "bought by you" : state}`;
  }
  const names = [...seats.values()].filter(s => s.mine);
  const bought = names.filter(s => s.sold).map(s => s.seat);
  const mine = held().map(s => s.seat);
  $("summary").textContent = [
    mine.length && `Held: ${mine.join(", ")}`,
    bought.length && `Bought: ${bought.join(", ")}`,
  ].filter(Boolean).join(" · ") || "No seats yet.";
  $("buy").textContent = mine.length ? `Pay for ${mine.length} ${mine.length === 1 ? "seat" : "seats"}` : "Pay";
  $("buy").disabled = !mine.length;
  tick();
}

// The page only shows the time. The actor decides when a hold ends.
function tick() {
  const left = Math.min(...held().map(s => s.until)) - performance.now();
  const seconds = Math.max(0, Math.ceil(left / 1000));
  $("timer").textContent = Number.isFinite(left) ? `${Math.floor(seconds / 60)}:${String(seconds % 60).padStart(2, "0")}` : "";
}

const answers = {
  taken: "Someone was faster. That seat is taken.",
  expired: "Your time was up, so nothing was sold. Choose again.",
  sold: "Paid. Enjoy the show!",
};

async function change(method, names) {
  $("notice").textContent = "";
  try {
    const {outcome} = await call(method, names);
    $("notice").textContent = answers[outcome] ?? "";
    await refresh();
  } catch (error) {
    $("notice").textContent = error.message;
  }
}

// onClick ignores more clicks until the first one has its answer. A second request would
// say that the seat is taken, or the time is up, because the first one succeeded.
function onClick(button, action) {
  button.onclick = async () => {
    if (button.ariaBusy === "true") return;
    button.ariaBusy = "true";
    await action();
    button.ariaBusy = "false";
  };
}

// follow refreshes whenever the actor says that a seat changed, and after each
// reconnection, because the messages are not stored.
async function follow() {
  for (let wait = 500; ; wait = Math.min(wait * 2, 10000)) {
    await new Promise(closed => {
      const ws = new WebSocket(`${actor}/ws`);
      const ping = setInterval(() => ws.readyState === WebSocket.OPEN && ws.send('{"type":"ping"}'), 15000);
      let silence = setTimeout(() => ws.close(), 35000);
      ws.onopen = () => ws.send('{"type":"subscribe"}');
      ws.onmessage = event => {
        clearTimeout(silence);
        silence = setTimeout(() => ws.close(), 35000);
        const {type} = JSON.parse(event.data);
        if (type === "subscribed") {
          wait = 500;
          $("status").textContent = "Live";
        }
        if (type === "subscribed" || type === "seats.changed") refresh().catch(() => ws.close());
      };
      ws.onclose = () => {
        clearInterval(ping);
        clearTimeout(silence);
        closed();
      };
    });
    $("status").textContent = "Reconnecting…";
    await sleep(wait);
  }
}

$("show").textContent = show;
document.querySelector(".tip a").href = location.href;
for (const row of "ABCDEF") {
  for (let n = 1; n <= 8; n++) {
    const button = document.createElement("button");
    button.textContent = row + n;
    onClick(button, () => change(seats.has(button.textContent) ? "release" : "hold", [button.textContent]));
    $("seats").append(button);
  }
}
onClick($("buy"), () => change("buy", held().map(s => s.seat)));
setInterval(tick, 250);
render();
follow();
