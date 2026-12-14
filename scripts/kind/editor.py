"""Two browser clients and a deterministic agent against the real document actor."""
import base64
import http.client
import json
import os
from pathlib import Path
import re
import sys
import time
from uuid import uuid4

from playwright.sync_api import expect, sync_playwright


def open_doc(browser, address, doc, author, mobile=False):
    width, height = (390, 844) if mobile else (1360, 850)
    page = browser.new_page(viewport={"width": width, "height": height})
    page.goto(f"http://{address}/editor/?doc={doc}")
    expect(page.locator("#status")).to_have_text("Live", timeout=45000)
    page.locator("#author").fill(author)
    page.locator("#author").press("Tab")
    return page


def saved(page, revision, text):
    expect(page.locator("#status")).to_have_text("Live", timeout=90000)
    expect(page.locator("#revision")).to_have_text(re.compile(f"^Revision {revision}( ·|$)"), timeout=45000)
    expect(page.locator("#saved")).to_have_text("Saved", timeout=30000)
    assert page.locator("#markdown").input_value() == text
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    assert not page.page_errors(), page.page_errors()


def select(page, quote):
    page.locator("#markdown").evaluate("""(el, quote) => {
        const i = el.value.indexOf(quote);
        if (i < 0) throw new Error(quote);
        el.focus();
        el.setSelectionRange(i, i + quote.length);
    }""", quote)


def feedback(page, quote, replacement):
    select(page, quote)
    page.locator("#comment").click()
    page.locator("#body").fill("Replace with: " + replacement)
    page.locator("#post").click()


def review(page, replacement):
    page.locator("#review").click()
    expect(page.locator("#changes ins")).to_have_text(replacement)


def capture(page, label):
    if folder := os.getenv("EDITOR_SCREENSHOTS"):
        page.screenshot(path=Path(folder) / f"folio-{label}.png", full_page=True)


def smoke(browser, address):
    doc = "notes-" + uuid4().hex[:5]
    a = open_doc(browser, address, doc, "An")
    b = open_doc(browser, address, doc, "Mai", mobile=True)
    initial = "# Harbor field notes\n\n🌊 Meet at the old pier before sunrise.\n\n## Bring\n\n- A notebook\n- A warm coat"
    a.locator("#markdown").fill(initial)
    saved(b, 1, initial)
    feedback(b, "old pier", "east jetty")
    saved(a, 2, initial)
    review(a, "east jetty")
    saved(b, 2, initial)
    capture(a, "desktop")
    capture(b, "mobile")
    # While the agent thinks, move its target by more than one UTF-16 unit.
    new = "⛵ é\n" + initial
    b.locator("#markdown").press("Control+Home")
    b.keyboard.insert_text("⛵ é\n")
    saved(a, 3, new)
    attempts = []

    def drop_first(route):
        request = route.request
        attempts.append((request.headers["idempotency-key"], request.post_data_buffer))
        if len(attempts) == 1:
            assert route.fetch().json()["revision"] == 4
            route.abort()
        else:
            route.continue_()

    a.route("**/apply", drop_first)
    a.locator("#apply").click()
    new = new.replace("old pier", "east jetty")
    for page in (a, b):
        saved(page, 4, new)
        expect(page.locator("#archive p")).to_have_count(2)
        expect(page.locator("#archive blockquote")).to_have_text("east jetty")
    assert len(attempts) == 2 and attempts[0] == attempts[1]
    a.unroute("**/apply")
    feedback(a, "notebook", "sketchbook")
    saved(a, 5, new)
    review(a, "sketchbook")
    edited = new.replace("notebook", "journal")
    select(b, "notebook")
    b.keyboard.insert_text("journal")
    saved(a, 6, edited)
    a.locator("#apply").click()
    expect(a.locator("#agentStatus")).to_contain_text("Nothing applied")
    expect(a.locator("#changes ins")).to_have_text("sketchbook")
    for page in (a, b):
        saved(page, 6, edited)
        expect(page.locator("#threads p")).to_have_count(1)
    # Two overlapping human drafts: explicit recovery survives a reload.
    b.locator("#pause").click()
    mine = edited.replace("journal", "pencil")
    select(b, "journal")
    b.keyboard.insert_text("pencil")
    theirs = edited.replace("journal", "pen")
    select(a, "journal")
    a.keyboard.insert_text("pen")
    saved(a, 7, theirs)
    b.locator("#pause").click()
    expect(b.locator("#merge")).to_have_value(theirs)
    merged = theirs.replace("pen", "pen and pencil")
    b.locator("#merge").fill(merged)
    b.reload()
    expect(b.locator("#status")).to_have_text("Live")
    expect(b.locator("#markdown")).to_have_value(mine)
    expect(b.locator("#merge")).to_have_value(merged)
    b.locator("#saveMerge").click()
    for page in (a, b):
        saved(page, 8, merged)
    a.locator("#dismiss").click()
    a.locator("#preview").click()
    expect(a.locator("#rendered h1")).to_have_text("Harbor field notes")
    capture(a, "preview")
    a.locator("#write").click()
    # Type through two delayed requests after a compatible concurrent prefix.
    b.locator("#pause").click()
    prefixed = "📔 " + merged
    a.locator("#markdown").press("Control+Home")
    a.keyboard.insert_text("📔 ")
    saved(a, 9, prefixed)
    pending = []
    b.route("**/apply", pending.append, times=2)
    b.locator("#markdown").press("Control+End")
    b.keyboard.insert_text("X")
    with b.expect_request("**/apply"):
        b.locator("#pause").click()
    for i, letter in enumerate("YZ"):
        b.locator("#markdown").press("Control+End")
        b.keyboard.insert_text(letter)
        with b.expect_request("**/apply"):
            pending[i].continue_()
    for page in (a, b):
        saved(page, 12, prefixed + "XYZ")
    a.context.close()
    b.context.close()
    print("Two contexts converged through revision 12; lost receipt retry, stale agent refusal, human merge and queued typing passed")


def repeated_passage(browser, address):
    doc = "repeat-" + uuid4().hex[:5]
    a = open_doc(browser, address, doc, "An")
    b = open_doc(browser, address, doc, "Mai")
    a.locator("#markdown").fill("red red")
    saved(b, 1, "red red")
    feedback(b, "red", "blue")
    saved(a, 2, "red red")
    review(a, "blue")
    saved(b, 2, "red red")
    select(b, "red ")
    with b.expect_request("**/apply") as deletion:
        b.keyboard.press("Backspace")
    saved(a, 3, "red")
    a.locator("#apply").click()
    expect(a.locator("#saved")).to_have_text("Saved")
    assert deletion.value.post_data_json["edits"] == [{"start": 0, "before": "red ", "text": ""}]
    expect(a.locator("#agentStatus")).to_contain_text("Nothing applied")
    for page in (a, b):
        saved(page, 3, "red")
        expect(page.locator("#threads blockquote")).to_have_text("Removed: red")
        expect(page.locator("#threads p")).to_have_count(1)
        expect(page.locator("#archive article")).to_have_count(0)
    # An insertion at the first occurrence must carry the original right.
    feedback(b, "red", "gold")
    saved(a, 4, "red")
    review(a, "gold")
    saved(b, 4, "red")
    b.locator("#markdown").press("Control+Home")
    b.keyboard.insert_text("red ")
    saved(a, 5, "red red")
    a.locator("#apply").click()
    for page in (a, b):
        saved(page, 6, "red gold")
    # No beforeinput range: the browser must treat every possible deletion
    # as touched, rather than silently picking the last occurrence.
    b.locator("#markdown").fill("🌊 red red")
    saved(a, 7, "🌊 red red")
    feedback(a, "red", "green")
    saved(b, 8, "🌊 red red")
    review(a, "green")
    b.locator("#markdown").evaluate("""el => {
        el.value = '🌊 red';
        el.dispatchEvent(new InputEvent('input', {inputType: 'historyUndo'}));
    }""")
    saved(a, 9, "🌊 red")
    a.locator("#apply").click()
    expect(a.locator("#agentStatus")).to_contain_text("Nothing applied")
    for page in (a, b):
        saved(page, 9, "🌊 red")
        expect(page.locator("#threads blockquote")).to_have_count(2)
        page.context.close()
    print("Repeated passages: selected deletion, compatible insertion and ambiguous undo passed")


def selection_affinity(browser, address):
    doc = "selection-" + uuid4().hex[:5]
    a = open_doc(browser, address, doc, "An")
    b = open_doc(browser, address, doc, "Mai")
    text = b.locator("#markdown")
    a.locator("#markdown").fill("red end")
    saved(a, 1, "red end")
    saved(b, 1, "red end")
    select(b, "red")
    a.locator("#markdown").press("Control+Home")
    a.keyboard.insert_text("new ")
    saved(b, 2, "new red end")
    selection = text.evaluate("el => [el.selectionStart, el.selectionEnd]")
    b.keyboard.insert_text("blue")
    expect(a.locator("#revision")).to_contain_text("Revision 3")
    assert a.locator("#markdown").input_value() == "new blue end", (selection, text.input_value())
    assert selection == [4, 7]
    saved(b, 3, "new blue end")

    def batch(base, edits):
        result = a.request.post(f"http://{address}/v1/actors/document/{doc}/apply",
                                headers={"Idempotency-Key": uuid4().hex},
                                data={"base": base, "author": "Agent", "edits": [
                                    {"start": i, "before": old, "text": new} for i, old, new in edits]})
        assert result.ok and result.json() == {"revision": base + 1}, result.body()

    a.locator("#markdown").fill("red middle end")
    saved(b, 4, "red middle end")
    text.evaluate("el => el.setSelectionRange(7, 7)")
    batch(4, [(0, "red", "sun"), (11, "end", "sky")])
    saved(b, 5, "sun middle sky")
    assert text.evaluate("el => [el.selectionStart, el.selectionEnd]") == [7, 7]
    text.evaluate("el => el.setSelectionRange(4, 10, 'backward')")
    batch(5, [(0, "sun", "🌞"), (4, "", "🌊 "), (10, "", " é"), (11, "sky", "🌙")])
    saved(b, 6, "🌞 🌊 middle é 🌙")
    assert text.evaluate("el => [el.selectionStart, el.selectionEnd, el.selectionDirection]") == [6, 12, "backward"]
    b.keyboard.insert_text("blue")
    for page in (a, b):
        saved(page, 7, "🌞 🌊 blue é 🌙")
    feedback(b, "blue", "green")
    saved(a, 8, "🌞 🌊 blue é 🌙")
    review(a, "green")
    a.route("**/read", lambda route: route.abort(), times=1)
    a.locator("#review").click()
    expect(a.locator("#agentStatus")).to_contain_text("Review failed")
    expect(a.locator("#apply")).to_be_hidden()
    a.reload()
    saved(a, 8, "🌞 🌊 blue é 🌙")
    expect(a.locator("#apply")).to_be_hidden()
    a.context.close()
    b.context.close()
    print("Selection edges, disjoint edits, Unicode, untouched caret and failed re-review passed")


def faults(browser):
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import multi as m

    ledger = {}
    snapshots = []

    def record(response):
        if response.url.endswith("/apply") and response.ok:
            req = response.request
            key = req.headers["idempotency-key"]
            pair = (req.post_data_buffer, response.body())
            assert ledger.setdefault(key, pair) == pair

    def frame(data):
        event = json.loads(data)
        if event["type"] == "document.changed":
            state = json.loads(base64.b64decode(event["payload"]))
            assert state["revision"] == int(event["seq"]) == len(snapshots) + 1
            snapshots.append(state)

    with m.forward("miniflare", 8888) as m.fixture:
        nodes = m.members()
        assert len({p["worker"] for p in nodes.values()}) == 3
        seed = open_doc(browser, m.service, "hot", "Ada")
        before = m.manifest("hot")
        owner = before["owner"]
        left, right = [pod["name"] for node, pod in nodes.items() if node != owner]
        seed.context.close()
        with m.forward(left, 8080) as x, m.forward(right, 8080) as y:
            a = open_doc(browser, x, "hot", "Ada")
            b = open_doc(browser, y, "hot", "Bo", mobile=True)
            for page in (a, b):
                page.on("response", record)
            b.on("websocket", lambda ws: ws.on("framereceived", frame))
            b.reload()
            saved(b, 0, "")
            first = "# Dawn\n\n🌅 Take the ferry."
            a.locator("#markdown").fill(first)
            saved(a, 1, first)
            saved(b, 1, first)
            feedback(b, "ferry", "train")
            saved(b, 2, first)
            saved(a, 2, first)
            review(a, "train")
            second = first + "\n\nBring a map."
            b.locator("#markdown").press("Control+End")
            b.keyboard.insert_text("\n\nBring a map.")
            saved(a, 3, second)
            saved(b, 3, second)
            # Hold the successful signed manifest response, not the browser's HTTP reply.
            barrier = http.client.HTTPConnection(m.fixture, timeout=6)
            try:
                barrier.request("GET", "/arm")
                m.wait(lambda: m.state()["armed"], seconds=2)
                a.locator("#apply").click()
                held = json.loads(barrier.getresponse().read())
                assert held and held["pending"], held
            finally:
                barrier.close()
            assert len(ledger) == len(snapshots) == 3
            assert a.locator("#saved").inner_text() == "Syncing…"
            assert b.locator("#markdown").input_value() == second
            assert m.state("status")["pending"] and m.manifest("hot")["owner"] == owner
            start = time.monotonic()
            m.kill(nodes[owner])
            final = second.replace("ferry", "train")
            for page in (a, b):
                saved(page, 4, final)
                expect(page.locator("#archive p")).to_have_count(2)
            after = m.manifest("hot")
            assert after["owner"] != owner and after["epoch"] > before["epoch"]
            assert len(ledger) == len(snapshots) == 4
            print("Held publication, owner SIGKILL through revision 4 on two proxies",
                  round(time.monotonic()-start, 2), "s; epoch", before["epoch"], "->", after["epoch"])
            a.context.close()
            b.context.close()

        # Drop every working copy. Compare all cold events and every receipt
        # with the independent host records, not just the last revision.
        m.k("scale", "deployment/godo", "--replicas=0")
        m.k("wait", "--for=delete", "pods", "-l", "app=godo", "--timeout=120s", timeout=130)
        m.k("scale", "deployment/godo", "--replicas=3")
        m.k("rollout", "status", "deployment/godo", "--timeout=90s", timeout=100)
        assert nodes.keys().isdisjoint(m.members())
        page = open_doc(browser, m.service, "hot", "Cam")
        saved(page, 4, final)
        api = f"http://{m.service}/v1/actors/document/hot/"
        for key, (body, receipt) in ledger.items():
            result = page.request.post(api+"apply", data=body, headers={"Idempotency-Key": key})
            assert result.ok and result.body() == receipt, key
        assert page.request.post(api+"read").json() == snapshots[-1]
        cold = page.evaluate("""() => new Promise((resolve, reject) => {
            const ws = new WebSocket(`ws://${location.host}/v1/actors/document/hot/ws`);
            const events = [];
            const timer = setTimeout(() => reject(Error("cold replay timed out")), 15000);
            ws.onopen = () => ws.send('{"type":"subscribe"}');
            ws.onmessage = e => {
                const f = JSON.parse(e.data);
                if (f.type === "subscribed" && Number(f.headSeq) !== 4) reject(Error(e.data));
                if (f.type !== "document.changed") return;
                events.push(f);
                if (events.length === 4) { clearTimeout(timer); ws.close(); resolve(events); }
            };
        })""")
        assert [int(f["seq"]) for f in cold] == [1, 2, 3, 4]
        assert [json.loads(base64.b64decode(f["payload"])) for f in cold] == snapshots
        print("All three pods replaced: matched four exact receipts, four replayed snapshots and the strong read")
        page.context.close()


if __name__ == "__main__":
    with sync_playwright() as driver:
        browser = driver.chromium.launch(executable_path=os.getenv("CHROME"))
        try:
            selection_affinity(browser, sys.argv[1])
            smoke(browser, sys.argv[1])
            repeated_passage(browser, sys.argv[1])
            if os.getenv("KIND_MODE") == "editor":
                faults(browser)
        finally:
            browser.close()
