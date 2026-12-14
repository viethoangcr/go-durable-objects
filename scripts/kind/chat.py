"""Exercise the actual browser client locally or through the three-worker fixture."""
import json
import os
from pathlib import Path
import sys
import time
from uuid import uuid4

from playwright.sync_api import expect, sync_playwright


def open_room(browser, address, room, mobile=False):
    width, height = (390, 844) if mobile else (1360, 850)
    page = browser.new_page(viewport={"width": width, "height": height})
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
        with m.forward(nodes[proxy]["name"], 8080) as address:
            b = open_room(browser, address, "beacon")
            send(b, bodies[1])
            history(a, bodies[:2])
            history(b, bodies[:2])
            start = time.monotonic()
            m.kill(nodes[proxy])
            expect(b.locator("#status")).not_to_have_text("Live", timeout=15000)
        send(a, bodies[2])
        history(a, bodies[:3])
        # Rebind the same browser origin to a different pod, with no page reload.
        with m.forward(nodes[other]["name"], 8080, address.split(":")[1]):
            history(b, bodies[:3])
            current = m.manifest("beacon")
            assert current["owner"] == owner and current["epoch"] == before["epoch"]
            print("proxy SIGKILL through replay #3", round(time.monotonic()-start, 2), "s")
            m.members(exclude=proxy)
            start = time.monotonic()
            m.kill(nodes[owner])
            expect(b.locator("#status")).not_to_have_text("Live", timeout=45000)
            send(b, bodies[3])
            history(b, bodies)
            history(a, bodies)
            after = m.manifest("beacon")
            assert after["owner"] != owner and after["epoch"] > current["epoch"]
            print("owner SIGKILL through #4 on both clients", round(time.monotonic()-start, 2), "s")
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
