import {follow, invoke, name} from "./sync.js";
import {propose} from "./agent.js";

const $ = id => document.getElementById(id);
const text = $("markdown");
const token = () => Array.from(crypto.getRandomValues(new Uint8Array(16)),
  n => n.toString(16).padStart(2, "0")).join("");
const storage = `folio.${name}`;
const local = JSON.parse(sessionStorage.getItem(storage) ?? "{}");
let doc, timer, sending, live, composing, reviewing;
let delay = 500;

function node(tag, content, click) {
  const el = document.createElement(tag);
  el.textContent = content;
  if (click) el.onclick = click;
  return el;
}

function persist() {
  try {
    sessionStorage.setItem(storage, JSON.stringify(local));
    return true;
  } catch {
    $("notice").textContent = "Storage full. Copy your draft before leaving. Sync is suspended.";
    return false;
  }
}

function controls() {
  const busy = !doc || !!(local.pending || local.draft || reviewing);
  text.readOnly = !!local.problem || !!(local.pending && !local.draft);
  $("saved").textContent = local.problem ? "Draft needs review" :
    busy ? (live ? "Syncing…" : "Waiting for sync") : "Saved";
  $("comment").disabled = busy || text.hidden || !!local.compose && !local.compose.stale;
  $("comment").textContent = local.compose?.stale ? "Reattach" : "+ Comment";
  $("post").disabled = busy || !!local.compose?.stale;
  $("body").readOnly = !!local.pending;
  $("review").disabled = busy || !live;
  $("apply").disabled = busy || !live || !local.plan;
  $("sample").disabled = busy || !!local.compose;
  $("sample").hidden = !doc?.markdown.includes("old pier") || doc.threads.length > 0;
  $("cancel").disabled = $("dismiss").disabled = !!local.pending;
  for (const button of $("threads").querySelectorAll("button")) {
    button.disabled = busy || !!local.compose;
  }
}

// Track unchanged margins through every input, including edits batched while
// a request is outstanding. A longest prefix alone loses which "red" was cut.
function margins(previous, current, target) {
  const a = Array.from(previous), b = Array.from(current);
  const limit = Math.min(a.length, b.length);
  let left = 0, right = 0;
  while (left < limit && a[left] === b[left]) left++;
  while (right < limit && a.at(-1-right) === b.at(-1-right)) right++;
  if (target) {
    let {start, end, type} = target;
    if (start === end && type.endsWith("Backward")) start -= a.length - b.length;
    if (start === end && type.endsWith("Forward")) end += a.length - b.length;
    const tail = a.length - end;
    if (start >= 0 && tail >= 0 && start <= left && tail <= right && start + tail <= limit) {
      return {left: start, right: tail};
    }
  }
  // Unknown input (e.g. undo): cover every possible placement. Any stale
  // edit touching the ambiguous region must conflict, not silently retarget.
  return {left: Math.min(left, limit - right), right: Math.min(right, limit - left)};
}

function diff(previous, current, edges = margins(previous, current)) {
  const {left, right} = edges;
  const middle = value => Array.from(value).slice(left, right ? -right : undefined).join("");
  return {start: left, before: middle(previous), text: middle(current)};
}

function track(el, draft) {
  const previous = draft.value ?? draft.original;
  const target = targets.get(el);
  targets.delete(el);
  if (previous !== el.value) {
    const edges = margins(previous, el.value, target);
    const {left, right} = draft.edges ?? edges;
    draft.edges = {left: Math.min(left, edges.left), right: Math.min(right, edges.right)};
  }
  draft.value = el.value;
}

const targets = new WeakMap();
for (const el of [text, $("merge")]) {
  el.onbeforeinput = ({inputType: type}) => {
    targets.delete(el);
    if (!/^(insertText|insertLineBreak|insertFromPaste|deleteByCut|delete\w+(Backward|Forward))$/.test(type)) return;
    const offset = n => Array.from(el.value.slice(0, n)).length;
    targets.set(el, {start: offset(el.selectionStart), end: offset(el.selectionEnd), type});
  };
}

function display(value, spans) {
  if (text.value !== value || spans?.length) {
    const direction = text.selectionDirection;
    let a = Array.from(text.value.slice(0, text.selectionStart)).length;
    let b = Array.from(text.value.slice(0, text.selectionEnd)).length;
    const chars = Array.from(value);
    if (!spans) {
      // A restored draft or older snapshot has no exact transition.
      const {left, right} = margins(text.value, value);
      spans = [[left, Array.from(text.value).length - right, chars.length - left - right]];
    }
    // All offsets refer to the prior revision. Keep insertions outside both
    // selection edges and collapse on overlap before typing can replace it.
    for (let i = spans.length - 1; i >= 0; i--) {
      const [start, end, added] = spans[i];
      if (end <= a && (a !== b || start < a)) {
        const shift = added - (end - start);
        a += shift;
        b += shift;
      } else if (start < b) {
        if (start < a) a = start + added;
        b = a;
      }
    }
    const offset = n => chars.slice(0, n).join("").length;
    text.value = value;
    text.setSelectionRange(offset(a), offset(b), direction);
  }
  if (text.hidden) preview(true);
}

function preview(on) {
  text.hidden = on;
  $("rendered").hidden = !on;
  $("write").setAttribute("aria-pressed", !on);
  $("preview").setAttribute("aria-pressed", on);
  if (on) {
    const output = $("rendered");
    output.replaceChildren();
    for (const line of text.value.split("\n")) {
      const [, mark, body] = /^(?:(#{1,3}|-|>) )?(.*)$/s.exec(line);
      const tag = mark === ">" ? "blockquote" : mark?.startsWith("#") ? `h${mark.length}` : "p";
      output.append(node(tag, mark === "-" ? `• ${body}` : body));
    }
  }
  controls();
}

// Keep at most one unconfirmed request. Store exact bytes before sending,
// and keep accepting keystrokes while a text edit is in flight.
function queue(kind, patch) {
  local.pending = {
    kind, key: token(), body: JSON.stringify(patch),
    submitted: local.draft?.value,
  };
  if (kind === "text") delete local.draft.edges;
  controls();
  transmit();
}

async function transmit() {
  const entry = local.pending;
  if (!persist() || !entry || sending || !live || entry.receipt) return;
  sending = true;
  try {
    entry.receipt = await invoke("apply", entry);
    delay = 500;
  } catch {
    setTimeout(transmit, delay * (.5 + Math.random() / 2));
    delay = Math.min(8000, delay * 2);
  } finally {
    sending = false;
  }
  settle();
}

function settle() {
  const entry = local.pending;
  if (!entry?.receipt || composing || entry.receipt.revision > doc.revision) return;
  const {conflict, revision, start} = entry.receipt;
  delete local.pending;
  if (entry.kind === "text") {
    const draft = local.draft;
    if (conflict) {
      problem(conflict);
    } else if (draft.value === entry.submitted) {
      delete local.draft;
      display(doc.markdown);
    } else {
      // More typing during publication: carry it over a concurrent prefix
      // only when it remains inside the passage we just wrote.
      const sent = JSON.parse(entry.body);
      draft.base = revision;
      draft.original = entry.submitted;
      if (revision !== sent.base + 1) {
        const edit = diff(entry.submitted, draft.value, draft.edges);
        const previous = sent.edits[0];
        const size = Array.from(edit.before).length;
        if (revision !== doc.revision || edit.start < previous.start ||
            edit.start + size > previous.start + Array.from(previous.text).length) {
          problem("The document moved while you were typing.");
        } else {
          const chars = Array.from(doc.markdown);
          const left = start + edit.start - previous.start;
          draft.edges = {left, right: chars.length - left - size};
          chars.splice(left, size, edit.text);
          draft.original = doc.markdown;
          draft.value = chars.join("");
          display(draft.value);
        }
      }
      save();
    }
  } else if (entry.kind === "agent") {
    if (!conflict) delete local.plan;
    showPlan(conflict ? `${conflict} Nothing applied. Review agent edits again.` :
      `Applied and resolved at revision ${revision}.`);
  } else if (conflict) {
    if (local.compose) {
      local.compose.stale = true;
      $("notice").textContent = `${conflict} Select a passage and choose Reattach to keep your draft as a new comment.`;
    } else {
      $("notice").textContent = conflict;
    }
  } else {
    closeCompose();
    $("notice").textContent = "";
  }
  persist();
  controls();
}

function problem(reason) {
  local.problem = {reason, base: doc.revision, original: doc.markdown, value: doc.markdown};
  showProblem();
  $("conflict").scrollIntoView({block: "nearest"});
}

function showProblem() {
  const item = local.problem;
  $("conflict").hidden = !item;
  if (!item) return;
  preview(false);
  $("reason").textContent = item.reason;
  $("mergeLabel").textContent = `Merge into revision ${item.base}`;
  $("merge").value = item.value;
  $("saveMerge").disabled = item.value === item.original;
}

$("merge").oninput = () => {
  track($("merge"), local.problem);
  $("saveMerge").disabled = local.problem.value === local.problem.original;
  persist();
};
$("saveMerge").onclick = () => {
  local.draft = local.problem;
  delete local.problem;
  showProblem();
  display(local.draft.value);
  save();
};
$("discard").onclick = () => {
  delete local.problem;
  delete local.draft;
  showProblem();
  display(doc.markdown);
  persist();
  controls();
};

function save() {
  const draft = local.draft;
  if (!draft || composing || local.pending || local.problem) return;
  if (draft.value === draft.original) {
    delete local.draft;
    display(doc.markdown);
    persist();
    controls();
    return;
  }
  queue("text", {base: draft.base, author: local.author, edits: [diff(draft.original, draft.value, draft.edges)]});
}

function input() {
  local.draft ??= {base: doc.revision, original: doc.markdown};
  track(text, local.draft);
  persist();
  controls();
  clearTimeout(timer);
  timer = setTimeout(save, 300);
}
text.oninput = input;
text.oncompositionstart = () => { composing = true; input(); };
text.oncompositionend = () => { composing = false; input(); settle(); };
$("write").onclick = () => preview(false);
$("preview").onclick = () => preview(true);

function compose(item) {
  local.compose = item;
  $("compose").hidden = false;
  $("quote").textContent = item.quote;
  $("body").value = item.body ?? "";
  $("post").textContent = item.id ? "Reply" : "Post comment";
  $("body").focus();
  persist();
  controls();
}

function closeCompose() {
  delete local.compose;
  $("compose").hidden = true;
  persist();
  controls();
}

$("comment").onclick = () => {
  const quote = text.value.slice(text.selectionStart, text.selectionEnd);
  if (!quote.trim()) {
    $("notice").textContent = "Select some text first.";
    text.focus();
    return;
  }
  $("notice").textContent = "";
  compose({base: doc.revision, quote, body: local.compose?.body,
    start: Array.from(text.value.slice(0, text.selectionStart)).length});
};
$("sample").onclick = () => {
  const start = Array.from(doc.markdown.split("old pier")[0]).length;
  compose({base: doc.revision, quote: "old pier", start, body: "Replace with: east jetty"});
};
$("body").oninput = () => {
  local.compose.body = $("body").value;
  persist();
};
$("cancel").onclick = closeCompose;
$("compose").onsubmit = event => {
  event.preventDefault();
  const {base, id, quote, start} = local.compose;
  const body = $("body").value.trim();
  if (!body) return;
  const change = id ? {actions: [{id, reply: body}]} : {comment: {start, quote, body}};
  queue("feedback", {base, author: local.author, ...change});
};

function threads() {
  $("threads").replaceChildren();
  $("archive").replaceChildren();
  for (const {id, start, quote, messages, resolved} of doc.threads) {
    const article = node("article", "");
    const anchor = node(start < 0 || resolved ? "blockquote" : "button",
      start < 0 ? `Removed: ${quote}` : quote);
    if (anchor.tagName === "BUTTON") {
      anchor.className = "anchor";
      anchor.title = "Select this passage";
      anchor.onclick = () => {
        preview(false);
        const offset = Array.from(doc.markdown).slice(0, start).join("").length;
        text.focus();
        text.setSelectionRange(offset, offset + quote.length);
      };
    }
    article.append(anchor);
    for (const m of messages) article.append(node("bdi", m.author), node("p", m.body));
    if (!resolved) {
      article.append(node("button", "Reply", () => compose({base: doc.revision, quote, id})),
        node("button", "Resolve", () => queue("feedback", {
          base: doc.revision, author: local.author, actions: [{id, resolve: true}],
        })));
    }
    $(resolved ? "archive" : "threads").append(article);
  }
  $("count").textContent = $("threads").childElementCount;
  $("empty").hidden = !!$("threads").childElementCount;
  $("closed").hidden = !$("archive").childElementCount;
}

function showPlan(message) {
  $("agentStatus").textContent = message ?? (local.plan ? `Proposed at revision ${local.plan.base}` : "");
  $("proposal").hidden = !local.plan;
  $("changes").replaceChildren();
  for (const edit of local.plan?.edits ?? []) {
    $("changes").append(node("del", edit.before), node("ins", edit.text));
  }
  persist();
}
$("review").onclick = async () => {
  reviewing = true;
  delete local.plan;
  showPlan("Reading open requests…");
  controls();
  try {
    const plan = propose(await invoke("read"));
    local.plan = plan.edits.length ? plan : null;
    showPlan(local.plan ? undefined : "No open replacement requests on attached passages.");
  } catch (err) {
    showPlan(`Review failed. ${err.message}`);
  } finally {
    reviewing = false;
    controls();
  }
};
$("apply").onclick = () => queue("agent", local.plan);
$("dismiss").onclick = () => { delete local.plan; showPlan(); };

function update(snapshot) {
  const spans = doc && snapshot.spans;
  doc = snapshot;
  text.disabled = false;
  if (!local.draft) display(doc.markdown, spans);
  $("revision").textContent = `Revision ${doc.revision}${doc.author ? ` · ${doc.author}` : ""}`;
  threads();
  settle();
  controls();
}

function status(label) {
  live = label === "Live";
  $("status").textContent = label;
  $("status").classList.toggle("live", live);
  if (live) {
    save();
    transmit();
  }
  controls();
}

$("pause").disabled = true;
if (name) {
  $("filename").textContent = `${name}.md`;
  document.title = `${name}.md · Folio`;
  local.author ??= `Writer ${token().slice(0, 4)}`;
  $("author").value = local.author;
  $("author").onchange = () => {
    local.author = $("author").value.trim() || local.author;
    $("author").value = local.author;
    persist();
  };
  $("copy").onclick = async () => {
    try {
      await navigator.clipboard.writeText(location.href);
      $("notice").textContent = "Link copied.";
    } catch {
      $("notice").textContent = "Copy the address from your browser to share this document.";
    }
  };
  if (local.draft) text.value = local.draft.value;
  if (local.compose) compose(local.compose);
  showProblem();
  showPlan();
  const pause = follow(update, label => {
    $("pause").disabled = !doc;
    status(label);
  });
  let paused = false;
  $("pause").onclick = () => {
    paused = !paused;
    $("pause").textContent = paused ? "Resume sync" : "Pause sync";
    pause(paused);
  };
} else {
  $("status").textContent = "Invalid document link";
}
