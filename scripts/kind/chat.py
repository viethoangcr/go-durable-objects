"""Exercise the actual browser client locally or through the three-worker fixture."""
import json
import os
from pathlib import Path
import sys
import time
from uuid import uuid4

from playwright.sync_api import expect, sync_playwright


def open_room(browser, address, room, mobile=False, sockets=None):
    width, height = (390, 844) if mobile else (1360, 850)
    page = browser.new_page(viewport={"width": width, "height": height})
    if sockets is not None:
        page.on("websocket", lambda ws: sockets.append(Subscription(ws)))
    page.goto(f"http://{address}/chat/?room={room}")
    expect(page.locator("#status")).to_have_text("Live", timeout=30000)
    return page


def send(page, body):
    page.get_by_label("Message", exact=True).fill(body)
    page.get_by_role("button", name="Send", exact=True).click()


def history(page, expected):
    expect(page.locator("#pending")).to_be_empty(timeout=90000)
    expect(page.locator("#status")).to_have_text("Live", timeout=90000)
    expect(page.locator("article p")).to_have_text(expected, timeout=15000)
    assert [s.rsplit("#", 1)[-1] for s in page.locator("article small").all_text_contents()] == [
        str(i+1) for i in range(len(expected))]
    assert page.evaluate("document.documentElement.scrollWidth <= innerWidth")
    assert not page.page_errors()


def capture(page, name):
    if folder := os.getenv("CHAT_SCREENSHOTS"):
        page.screenshot(path=Path(folder) / f"beacon-{name}.png")


def smoke(browser, address):
    room = "harbor-" + uuid4().hex[:5]
    a = open_room(browser, address, room)
    b = open_room(browser, address, room, mobile=True)
    expect(a.locator("#empty")).to_be_visible()
    capture(a, "empty")
    bodies = ["Meet at the lighthouse?", "On my way! ⛵", "The tide is turning.",
              "I can see the light now.", "See you on the pier."]
    send(a, bodies[0])
    history(b, bodies[:1])
    send(b, bodies[1])
    history(a, bodies[:2])
    b.get_by_text("Pause", exact=True).click()
    send(a, bodies[2])
    history(a, bodies[:3])
    send(b, bodies[3])
    expect(b.locator("article")).to_have_count(2)
    resumed = []
    b.on("websocket", lambda ws: ws.on("framesent", lambda data: resumed.append(json.loads(data))))
    b.get_by_text("Resume", exact=True).click()
    for page in (a, b):
        history(page, bodies[:4])
    assert resumed[0] == {"type": "subscribe", "afterSeq": "2"}, resumed

    # Lose a real committed result before it reaches the application.
    invokes = []

    def sent(data):
        if json.loads(data)["type"] == "invoke":
            invokes.append(data)

    a.on("websocket", lambda ws: ws.on("framesent", sent))
    a.add_init_script("""
      window.WebSocket = class extends WebSocket {
        constructor(...args) {
          super(...args);
          this.addEventListener("message", e => {
            if (JSON.parse(e.data).type === "result" && !window.dropped) {
              window.dropped = true;
              e.stopImmediatePropagation();
              this.close();
            }
          });
        }
      };
    """)
    a.reload()
    history(a, bodies[:4])
    send(a, bodies[4])
    for page in (a, b):
        history(page, bodies)
    assert len(invokes) == 2 and invokes[0] == invokes[1], invokes
    capture(a, "desktop")
    capture(b, "mobile")
    b.get_by_text("Room settings").click()
    b.locator("#room").fill(room+"-private")
    b.get_by_text("Join room").click()
    expect(b.locator("#empty")).to_be_visible(timeout=15000)
    send(b, "<b>isolated</b>")
    history(b, ["<b>isolated</b>"])
    b.goto(f"http://{address}/chat/?room=bad%2Froom")
    expect(b.locator("#status")).to_contain_text("Invalid link")
    expect(b.locator("#text")).to_be_disabled()
    a.reload()
    history(a, bodies)
    a.context.close()
    b.context.close()
    print("Two contexts, paused send, ordered replay, lost result with byte-identical retry and isolation passed")


class Subscription:
    """Observe the real browser socket, including the frames before the first render."""

    def __init__(self, ws):
        self.ws = ws
        self.sent, self.received = [], []
        ws.on("framesent", lambda data: self.sent.append(json.loads(data)))
        ws.on("framereceived", lambda data: self.received.append(json.loads(data)))

    def check(self, after, head, events):
        assert not self.ws.is_closed()
        assert self.sent[0] == {"type": "subscribe", "afterSeq": str(after)}, self.sent
        assert self.received[0] == {"type": "subscribed", "headSeq": str(head)}, self.received
        assert [int(f["seq"]) for f in self.received if f["type"] == "message.created"] == events, self.received


def restarted(m, nodes, victim):
    current = m.members(exclude=victim)
    old = nodes[victim]
    new = next(n for n, pod in current.items() if pod["name"] == old["name"])
    assert current[new]["cid"] != old["cid"]
    status = json.loads(m.k("get", "pod", old["name"], "-ojson"))["status"]["containerStatuses"][0]
    terminated = status["lastState"]["terminated"]
    assert terminated["exitCode"] == 137 and terminated["containerID"].endswith(old["cid"]), terminated
    print("confirmed SIGKILL", old["name"], "boot", victim, "->", new)
    return current


def faults(browser):
    sys.path.insert(0, str(Path(__file__).resolve().parent))
    import multi as m

    with m.forward("miniflare", 8888) as m.fixture:
        nodes = m.members()
        assert len({pod["worker"] for pod in nodes.values()}) == 3
        a = open_room(browser, m.service, "beacon")
        bodies = ["First light", "Across the bay", "Missed at the proxy", "After takeover"]
        send(a, bodies[0])
        history(a, bodies[:1])
        before = m.manifest("beacon")
        owner = before["owner"]
        proxy, other = [n for n in nodes if n != owner]
        sockets = []
        with m.forward(nodes[proxy]["name"], 8080) as address:
            b = open_room(browser, address, "beacon", sockets=sockets)
            send(b, bodies[1])
            history(a, bodies[:2])
            history(b, bodies[:2])
            original = sockets[-1]
            original.check(0, 1, [1, 2])
            # Arm before killing: a new Live socket can replace this one
            # between DOM samples. Keep the forward running until close.
            start = time.monotonic()
            with original.ws.expect_event("close", timeout=15000):
                m.kill(nodes[proxy])
            assert original.ws.is_closed()
        send(a, bodies[2])
        history(a, bodies[:3])
        expect(b.locator("article p")).to_have_text(bodies[:2])
        # Rebind the same browser origin to a different pod, with no page reload.
        with m.forward(nodes[other]["name"], 8080, address.split(":")[1]):
            history(b, bodies[:3])
            replay = sockets[-1]
            assert replay.ws is not original.ws
            replay.check(2, 3, [3])
            current = m.manifest("beacon")
            assert current["owner"] == owner and current["epoch"] == before["epoch"]
            print("proxy SIGKILL through replay #3", round(time.monotonic()-start, 2), "s")
            current_nodes = restarted(m, nodes, proxy)
            assert current_nodes[owner] == nodes[owner] and current_nodes[other] == nodes[other]
            start = time.monotonic()
            with replay.ws.expect_event("close", timeout=45000):
                m.kill(nodes[owner])
            assert replay.ws.is_closed()
            send(b, bodies[3])
            history(b, bodies)
            history(a, bodies)
            after = m.manifest("beacon")
            assert after["owner"] not in (owner, m.zero) and after["epoch"] > current["epoch"]
            assert sockets[-1].ws is not replay.ws
            sockets[-1].check(3, 3, [4])
            print("owner SIGKILL through #4 on both clients", round(time.monotonic()-start, 2), "s")
            assert after["owner"] in restarted(m, current_nodes, owner)
            b.reload()
            history(b, bodies)


if __name__ == "__main__":
    with sync_playwright() as driver:
        browser = driver.chromium.launch(executable_path=os.getenv("CHROME"))
        try:
            smoke(browser, sys.argv[1])
            if os.getenv("KIND_MODE") == "chat":
                faults(browser)
        finally:
            browser.close()
