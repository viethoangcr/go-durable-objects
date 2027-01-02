# Beacon · browser chat

Beacon is a multi-tab browser chat demo backed by one `godo` actor per room,
demonstrating resumable WebSocket event replay, idempotent retries across
disconnects, and zero-message-loss pod failover.

From the repository root with **Go 1.27+** and a C compiler:

```sh
CGO_ENABLED=1 go run ./examples/cmd/godo -local
```

Open **[the harbor](http://127.0.0.1:8080/chat/?room=harbor)** in a browser
and a private window. No keys, frontend build or external assets are needed.
The Go runtime uses native SQLite with a volatile publisher here. Stopping
the process loses all rooms; start fresh tabs after restarting it.

1. Choose different names and press **Join room** in each window. On a
   phone, open **Room settings** first. **Copy link** shares the room URL.
2. Send from both windows. Compare the sequence numbers above the messages.
3. **Pause** one window. Post from the other, then send once while paused.
   The pending text stays outside the log. **Resume** catches up before
   retrying the pending send. Both windows should show the same order.
4. Join `pier` in one window. Its first message starts at #1 and never
   appears in `harbor`. Names are display labels; room IDs are case-sensitive.

## How recovery works

Each tab connects directly to the real [WebSocket API](../../docs/guides/streams.md)
at `/v1/actors/chatroom/{room}/ws`. All tabs in a room share one
[actor](../internal/actors/chatroom/actor.go). The browser client is in
[`chat.js`](chat.js), [`index.html`](index.html) and [`chat.css`](chat.css).
The browser encodes `{client, name, text}` as UTF-8 JSON. `send_message`
stores the body, event and idempotency result in the same transaction. Only
committed `message.created` events enter the log.

The tab keeps one unconfirmed invocation per room in `sessionStorage`, including
the random key and original bytes, until its matching result arrives. Keep
the tab open. A reload replays from zero and retries any outstanding send.
During a disconnect the client backs off with jitter, subscribes after the last
contiguous sequence, ignores duplicates and reconnects on gaps. Neither the
subscription boundary nor a send result advances that cursor. It displays
the latest 200 messages. Use small rooms: full replay still reads all events.
Keys and sequences are scoped to one actor generation; start a fresh tab
after intentional room deletion or a local reset.

## Distributed backend

Deploy this revision using the [multiple replicas guide](../../docs/guides/kubernetes.md#multiple-replicas).
With the three pods ready, run these in separate terminals, substituting two
different names from `kubectl get pods -l app=godo`:

```sh
kubectl port-forward pod/POD_A 18080:8080
kubectl port-forward pod/POD_B 28080:8080
```

Open `http://127.0.0.1:18080/chat/?room=harbor` and
`http://127.0.0.1:28080/chat/?room=harbor`. The nonowner forwards to the
owner over mTLS. To move a browser connection, stop its forward, then
forward the same local port to another ready pod. For automatic failover,
route `/chat/` and `/v1/actors/chatroom/` through the same trusted HTTPS
gateway to Service `godo:8080`, preserving Host and WebSocket upgrades.
This demo has one socket per tab and no authentication; enforce identity and
room access at the gateway before sharing outside a trusted environment.

## Browser checks

Use a Python virtual environment and installed Chromium or Chrome. With the
local server running, from the repository root:

```sh
python3 -m venv /tmp/beacon-test
source /tmp/beacon-test/bin/activate
pip install playwright==1.66.0
export CHROME="$(command -v chromium || command -v google-chrome)"
python3 -I -B scripts/kind/chat.py 127.0.0.1:8080
```

Set `CHAT_SCREENSHOTS` to a directory for empty, desktop and mobile captures.
With the same environment and [kind prerequisites](../../docs/guides/testing.md#reproduce-the-failure-test-without-cloud-credentials),
run `./scripts/test-kind.sh chat` without a local server or cloud credentials.
CI runs this against three workers and signed Miniflare. It drops a committed
reply in the browser and checks the byte-identical retry, then kills a real
proxy and owner. Before each kill it watches the active WebSocket for close.
It verifies the terminated container and new boot identities, the new
socket's cursor and replay frames, and both browsers' histories through
takeover.

## Enterprise scale simulator

`examples/chat/sim/` models skewed Slack-like workloads from `1,000` to
`100,000` users and `150` to `10,000` channels (mega channels, firehose rooms,
active team channels, and quiet rooms) to evaluate direct vs. gateway-muxed
deployments and run live multi-pod tests:

```sh
go run ./examples/chat/cmd/chatsim -mode=matrix   # prints direct vs. gateway-muxed capacity/bottleneck tables (also supports -mode=live)
CGO_ENABLED=1 go test -race -v ./examples/chat/sim
```
