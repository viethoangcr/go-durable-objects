# Folio · collaborative Markdown

Folio is a collaborative browser Markdown editor with inline comment threads and
an automated "Copy desk" agent, backed by one `godo` `document` actor per
document (storing the draft, comments, and revision history in an isolated
SQLite database). Following the read-then-apply pattern of
[Scholia's agent tools](https://github.com/viethoangcr/scholia/blob/04467eeae314018a55fc15d207637b6b58d52e82/packages/mcp/src/server.ts#L149-L199),
text edits, replies, and thread resolutions commit together in **one SQLite
transaction (turn)** with one durable stream event and one idempotency receipt.

The browser client is in [`editor.js`](editor.js) and [`sync.js`](sync.js). The
actor is in [`../internal/actors/document`](../internal/actors/document/actor.go).

From the repository root with **Go 1.27+** and a C compiler:

```sh
CGO_ENABLED=1 go run ./examples/cmd/godo -local
```

Open [harbor.md](http://127.0.0.1:8080/editor/?doc=harbor) in two windows.
Use different names. No credentials, model download or frontend build.
Only `harbor` starts with sample text. Change `?doc=` to open a blank document
(1 to 64 ASCII letters, digits, `_` or `-`, case-sensitive). **Copy link** shares it.

1. Type in either window. Each brief pause saves one replacement spanning
   the edited ranges. Selecting and replacing the whole document counts as
   one whole-document edit. **Preview** shows headings, quotes and dash bullets;
   raw HTML is text. The saved source stays Markdown.
2. Select `old pier` in **Write**, choose **+ Comment**, type
   `Replace with: east jetty` and post. Or choose **Try a sample request**
   and post the prefilled comment. Click a quoted passage to select it again.
3. Choose **Review agent edits**. [Copy desk](agent.js) makes a fresh
   `read` and proposes replacements for attached, open threads whose
   latest message starts with `Replace with:`. Check the diff. In the
   other window, add a line at the top. **Apply & resolve** should keep
   the new line, replace the passage, reply and resolve in one revision.
   Expand **Resolved** to see the reply.
4. Repeat on another passage, but change the passage itself in the other
   window before applying. The stale batch is refused. Review the saved
   proposal, then choose **Review agent edits** again to re-read the text
   and feedback. A removed passage retains its quote; create a new thread
   on the intended text. Humans can also **Reply** and **Resolve** directly.
5. For a human conflict, **Pause sync**, edit a word, replace the same
   word elsewhere and wait for **Saved** there. **Resume sync**. Your
   draft stays visible above a copy of the latest version. Edit that copy
   and **Save merge**, or explicitly discard your draft.

## Agent API

Use `POST /v1/actors/document/{doc}/read` for a strong JSON snapshot:
`{revision, markdown, author, threads, spans?}`. Each thread has `id`, `updated`
(last substantive revision), `start`, `quote`, `resolved` and ordered
`messages` of `{author, body}`. Filter `!resolved` for open feedback.
`start: -1` means the original passage was removed or crossed by an edit.

For a blank `expedition` document, try this from another terminal. Open
[expedition.md](http://127.0.0.1:8080/editor/?doc=expedition) to watch.

```sh
api=http://127.0.0.1:8080/v1/actors/document/expedition
curl -fsS "$api/apply" -H 'Idempotency-Key: draft-1' --data-binary \
  '{"base":0,"author":"An","edits":[{"start":0,"before":"","text":"🌊 Meet at dawn."}]}'
# {"revision":1,"start":0}
curl -fsS "$api/apply" -H 'Idempotency-Key: note-1' --data-binary \
  '{"base":1,"author":"Mai","comment":{"start":10,"quote":"dawn","body":"Can we meet later?"}}'
# {"revision":2}
curl -fsS -X POST "$api/read"
# {"revision":2,"markdown":"🌊 Meet at dawn.","threads":[...],"author":"Mai"}
curl -fsS "$api/apply" -H 'Idempotency-Key: agent-1' --data-binary \
  '{"base":2,"author":"Planner","edits":[{"start":10,"before":"dawn","text":"noon"}],"actions":[{"id":2,"reply":"Moved the meeting to noon.","resolve":true}]}'
# {"revision":3,"start":10}
curl -fsS -X POST "$api/read"
```

- `apply` needs a stable `Idempotency-Key`, a nonblank `author` (≤128 UTF-8
  bytes) and `base` from `read`. Send a new `comment` alone, or up to 64
  `edits` and 64 `actions` together. A thread's ID is its creation revision.
  Use one action per open thread: `reply`, `resolve: true`, or both.
- `start` is zero-based in **Unicode code points** in the base Markdown
  (JavaScript `Array.from`, Go runes). Use LF line endings. Specify distinct
  increasing starts, nonoverlapping exact `before` strings and replacement
  `text`. Empty `before` inserts; empty `text` deletes. No normalization.
  Intervening edits shift unaffected ranges. Insertions at passage edges
  stay outside; concurrent insertions at the same point conflict. The browser
  captures the selection before an edit. For changes without a reliable
  range (such as undo), it covers all ambiguous occurrences so a stale
  proposal cannot silently switch targets.
- Success: HTTP 200 with `{revision}` and, for one edit, its rebased `start`.
  **Check for `conflict` even on HTTP 200**: `{revision, conflict}` is a
  durable refusal with no document, feedback or event changes. An overlap,
  changed target thread, mismatched quote, base older than 256 revisions or
  oversized snapshot requires review. Read again and submit a revised batch
  with a new key. Invalid input returns 400; reusing a committed key with
  different bytes returns 409. After transport loss, 429 or 5xx, back off
  and retry with the **same key and exact body**.
- Keep documents small. An apply request is at most 64 KiB; the complete
  encoded snapshot including feedback must fit a 16 KiB event. Events
  accumulate. Keys are kept for
  [at least 24 hours](../../docs/guides/embedding.md#how-long-to-keep-keys).
  The browser keeps one pending request, drafts and proposals in tab session
  storage across reload. Keep that tab open.

## Replay and failover

Subscribe to `/v1/actors/document/{doc}/ws` using the [stream protocol](../../docs/guides/streams.md)
with `afterSeq` set to the revision from `read`. Each `document.changed`
payload is a complete committed UTF-8 JSON snapshot (base64 on WebSocket).
Its sequence equals its revision. Text changes include `spans`, sorted by
start. Each span is a `[start, end, added]` triple in Unicode code points. It
replaces the half-open range `[start, end)` of the **previous** revision with
`added` code points. The editor maps selections from right to left, keeping
inserted text outside both edges. Overlapping changes collapse the selection.
Ignore duplicates and resubscribe on gaps
after the last contiguous snapshot. Neither a receipt nor `headSeq` moves
the browser cursor. A new page bootstraps with a fresh strong read.

`-local` loses all state at process exit. Use fresh tabs after a reset or
document recreation. For durable storage follow [multiple replicas](../../docs/guides/kubernetes.md#multiple-replicas)
and the [two-pod port forwards](../chat/README.md#distributed-backend),
using `/editor/?doc=harbor` on both ports. Route `/editor/` and
`/v1/actors/document/` through the same trusted gateway with WebSocket
upgrades. Names are labels; enforce identity and document access there.

With [Playwright and Chrome](../chat/README.md#browser-checks) installed:

```sh
export CHROME="$(command -v chromium || command -v google-chrome)"
# Against the running local server; optionally set EDITOR_SCREENSHOTS.
python3 -I -B scripts/kind/editor.py 127.0.0.1:8080
# Standalone with the repository's kind prerequisites:
./scripts/test-kind.sh editor
```

CI runs the browser checks against three workers and signed local Miniflare.
It holds a successful publication response, kills the document owner,
checks convergence through two other pods, then replaces all application
pods and compares every receipt and replayed snapshot with the host ledger.
