# Two ACP agents, one actor per session

Run from the repository root with Go and a C compiler. No API key, model
download or cloud account is needed. Start the volatile server:

```sh
go run ./examples/cmd/godo -local
```

In another terminal:

```sh
go run ./examples/agents/cmd/acp -demo
```

The demo is an [ACP v1](https://agentclientprotocol.com/protocol/v1/)
client. It launches the stdio bridge, negotiates `loadSession`, creates
two sessions and prompts one with `/ask <other-session-id> Hello from the
other session!`. Look for `Asking …`, the other ID in `Echo from …`, then
the same request and answer under `Recipient replay`. Stop the local
server to discard the sessions. Local delivery runs once after commit;
the distributed test below exercises alarms and recovery.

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

Cancellation has no response of its own. Request 3 returns `cancelled`.
Load emits `session/update` notifications for the user and agent chunks
in order **before** its response. On a new connection initialize again
and load with the original absolute `cwd`. Only one bridge controls a
session at a time: loading takes over, fences late runner results and
records a single interruption for an unfinished ordinary prompt. Submit
a new prompt explicitly to continue. An already committed handoff can
still complete. Cancelling cannot undo an effect already at its recipient.
An overlapping prompt is rejected without cancelling the active one.
Cancellation stops connection setup (including TLS) and retries after a
definite rejection (`429`). Once the transport starts reading a prompt
body, the bridge allows up to 80 seconds total to settle a lost response
with the original key and bytes. A later rejection cannot erase an earlier
uncertain outcome. Unknown sessions receive `-32002` with the requested
`data.sessionId`.

Ordinary prompts echo text and resource-link URIs without fetching them.
The bridge advertises no optional prompt formats, tools or workspace
services. Each session accepts one active prompt and up to 128 transcript
chunks. The JSON-encoded prompt array is limited to 4 KiB. The `_meta`
fields `godo.dev/seq` (one-based) and
`godo.dev/messageId` identify transcript positions and correlate both
sides of a handoff. `/ask` is an example command inside a text prompt;
the inter-actor RPC is private to this example.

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

With Linux, Docker, kind at the version in `scripts/kind/version`, kubectl, Python 3 and OpenSSL:

```sh
./scripts/test-kind.sh agents
```

The harness creates a temporary cluster and signed Miniflare bucket. It
prints the two actual owner pods and verifies distinct workers via the
committed manifests. It holds the successful recipient manifest PUT
response, kills the sender owner with `SIGKILL` and stops the ACP process.
Without another prompt, a new owner must drain the pending outbox. After
replacing every application pod, the test compares the complete ordered
ACP histories, checks for a single recipient effect and tests interruption
of an unrelated `/wait` without rerunning it.

For a [durable deployment](../../docs/operations/operations.md), set
`ALARMS_ENABLED=1` on every pod before using `-server`. The sender stores
its outbox and alarm in the same turn as the prompt. The alarm callback
reads the outbox and invokes the recipient outside the transaction.
The recipient commits its history and reply under a stable
`receive:<sender>:<prompt>` key. Retries get the same reply; the sender's
fenced alarm turn appends it and clears the outbox together. Transient
failures use the runtime's six retries. A terminal delivery error is
reported as interrupted; inspect both histories before sending again.
