# Two ACP agents, one actor per session

This example demonstrates durable, crash-safe multi-agent sessions using the
[Agent Client Protocol (ACP v1)](https://agentclientprotocol.com/protocol/v1/).
Each agent session lives in its own `godo` actor (storing transcript history and
an outbox in SQLite), while a stdio bridge translates JSON-RPC frames between
any ACP client and `godo`:

```text
ACP client (stdio JSON-RPC)  <-->  godo-acp bridge  <-->  godo server (1 actor/session)
```

The bridge is in [`cmd/acp`](cmd/acp/main.go). The session actor is in
[`../internal/actors/agent`](../internal/actors/agent/actor.go).

Requires **Go 1.27+** and a C compiler (no API key, model download, or cloud
account needed). From the repository root, start the volatile server:

```sh
CGO_ENABLED=1 go run ./examples/cmd/godo -local
```

In a second terminal, run the demo:

```sh
go run ./examples/agents/cmd/acp -demo
```

The demo launches the stdio bridge, creates two sessions, and sends
`/ask <other-session-id> Hello from the other session!`. Expect output showing
`Asking …`, `Echo from …` (with the peer's session ID), and the same exchange
replayed under `Recipient replay`. Local mode delivers once after commit; the
3-worker `kind` test below exercises durable alarms and crash recovery.

## Connect a client

```sh
go build -o /tmp/godo-acp ./examples/agents/cmd/acp
/tmp/godo-acp -server http://127.0.0.1:8080
```

Set an ACP client's agent command and arguments to that second line, or
paste one JSON object per line into the terminal. Wait for each response,
then substitute the returned `sessionId` for `ID`. The `/wait` prompt
stays active: send the cancellation after `Working…`.

```jsonl
{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientCapabilities":{}}}
{"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/","mcpServers":[]}}
{"jsonrpc":"2.0","id":3,"method":"session/prompt","params":{"sessionId":"ID","prompt":[{"type":"text","text":"/wait"}]}}
{"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"ID"}}
{"jsonrpc":"2.0","id":4,"method":"session/load","params":{"sessionId":"ID","cwd":"/","mcpServers":[]}}
```

### Session lifecycle, retries, and limits

- **Cancellation and replay:** `session/cancel` has no response of its own;
  request 3 returns `cancelled`. `session/load` emits ordered `session/update`
  notifications before its response (re-initialize with the original absolute
  `cwd` on a new connection).
- **Single-bridge fencing:** Only one bridge owns a session at a time. Loading
  takes over, fences late runner results, and records one interruption for any
  unfinished prompt (submit a new prompt to continue). Already-committed
  handoffs still complete; cancelling cannot undo an already-delivered effect.
  Overlapping prompts are rejected without cancelling the active one.
- **Retry settling:** Cancellation stops connection setup and retries after a
  definite `429`. Once a prompt body starts reading, the bridge allows up to
  `80s` total to settle a lost reply with the original key and bytes. Unknown
  sessions return JSON-RPC error `-32002` with `data.sessionId`.
- **Limits and metadata:** Ordinary prompts echo text and resource-link URIs
  without fetching them. Each session allows 1 active prompt, up to **128**
  transcript chunks, and a **4 KiB** JSON prompt array. `_meta` carries
  `godo.dev/seq` (1-based) and `godo.dev/messageId` to correlate handoffs.
  `/ask` is an example text command; the inter-actor RPC is private to this
  example.

### Stdio MCP servers

Use `mcpServers: []` for the demo. A trusted local ACP client may supply
[stdio MCP configurations](https://agentclientprotocol.com/protocol/v1/session-setup#mcp-servers)
on new and load. These launch **local processes** with an absolute command,
separate arguments, the requested working directory and the supplied `env`.
The echo agent connects and initializes the servers but calls no tools.
When using `-agent` with MCP servers, the bridge initializes the local
runner and passes the configurations to its `session/new` **during setup**.
That prepared session serves the first ordinary prompt. Supply the servers
again on load. Neither configuration nor credentials are written to the
actor. The bridge discards child stderr. HTTP and SSE transports are
unsupported.

### Optional external runner

Use `-agent /path/to/agent -- arg1 arg2` on the bridge command to delegate
ordinary prompts to a trusted local stdio ACP v1 executable. To exercise
that path without credentials, use a second instance of this bridge:

```sh
/tmp/godo-acp -agent /tmp/godo-acp -- -server http://127.0.0.1:8080
```

Each ordinary prompt uses a fresh child session with the current prompt only.
The bridge runs it on the client host, asks for no client capabilities,
collects at most 4 KiB of agent text and commits the answer before sending
it. An oversized reply or child failure records an interruption. MCP setup
has a 15-second deadline. Each runner turn has a four-minute deadline,
including any startup it needs. On EOF, SIGINT or SIGTERM the bridge stops
and reaps its children. `/ask` always uses the
deterministic recipient. Use a trusted private godo endpoint: the example
actor HTTP API has no authentication. The bridge's connection token is a
write fence, not an access control.

## Prove recovery on three workers

With Linux, Docker, Go 1.27+, kind at the version in `scripts/kind/version`,
kubectl, Python 3 and OpenSSL:

```sh
./scripts/test-kind.sh agents
```

The test creates a temporary cluster and signed Miniflare bucket. It prints the
two actual owner pods and verifies that they run on distinct workers using the
committed manifests. It holds the successful recipient manifest PUT response,
kills the sender owner with `SIGKILL`, and stops the ACP process. Without
another prompt, a new owner must drain the pending outbox. After replacing every
application pod, the test compares the complete ordered ACP histories, checks
for a single recipient effect, and tests interruption of an unrelated `/wait`
without rerunning it.

For a [durable deployment](../../docs/guides/alarms.md), set
`ALARMS_ENABLED=1` on every pod before using `-server`. The sender stores
its outbox and alarm in the same turn as the prompt. The alarm callback
reads the outbox and invokes the recipient outside the transaction.
The recipient commits its history and reply under a stable
`receive:<sender>:<prompt>` key. Retries get the same reply; the sender's
fenced alarm turn appends it and clears the outbox together. Transient
failures use the runtime's six retries. A terminal delivery error is
reported as interrupted; inspect both histories before sending again.
