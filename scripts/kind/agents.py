"""An independent ACP client, two actor owners and a real ambiguous delivery."""
import json
from pathlib import Path
import select
import subprocess
import sys
import time

sys.path.insert(0, str(Path(__file__).resolve().parent))
import multi as m


class Client:
    def __enter__(self):
        self.child = subprocess.Popen([Path(m.ledger).with_name("acp"), "-server", "http://"+m.service],
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
        self.updates = {}
        result = self.call("initialize", protocolVersion=1, clientCapabilities={})
        assert result["protocolVersion"] == 1 and result["agentCapabilities"]["loadSession"]
        return self

    def __exit__(self, *_):
        self.child.kill()
        self.child.wait(timeout=10)

    def send(self, method, **params):
        msg = dict(jsonrpc="2.0", method=method, params=params)
        if method != "session/cancel":
            msg["id"] = method+":"+params.get("sessionId", "")
        self.child.stdin.write((json.dumps(msg)+"\n").encode())
        return msg.get("id")

    def recv(self):
        assert select.select([self.child.stdout], [], [], 90)[0], "ACP timeout"
        msg = json.loads(self.child.stdout.readline())
        assert msg["jsonrpc"] == "2.0" and "error" not in msg, msg
        if "id" not in msg:
            assert msg["method"] == "session/update", msg
            n = msg["params"]
            self.updates.setdefault(n["sessionId"], []).append(n)
        return msg

    def call(self, method, **params):
        request = self.send(method, **params)
        while True:
            msg = self.recv()
            if "id" in msg:
                assert msg["id"] == request, msg
                return msg["result"]

    def new(self):
        return self.call("session/new", cwd="/", mcpServers=[])["sessionId"]

    def load(self, session):
        self.updates[session] = []
        self.call("session/load", sessionId=session, cwd="/", mcpServers=[])
        # Freeze the replay at the response boundary, before later prompts.
        return self.updates[session].copy()

    def start(self, session, text):
        self.send("session/prompt", sessionId=session, prompt=[dict(type="text", text=text)])
        n = self.recv()["params"]
        assert n["sessionId"] == session and n["update"]["sessionUpdate"] == "agent_message_chunk"
        return n


def transcript(history, texts, message_id):
    assert [n["_meta"]["godo.dev/seq"] for n in history] == list(range(1, len(texts)+1))
    assert all(n["_meta"]["godo.dev/messageId"] == message_id for n in history)
    assert [n["update"]["content"]["text"] for n in history] == texts
    assert [n["update"]["sessionUpdate"] for n in history] == ["user_message_chunk"]+["agent_message_chunk"]*(len(texts)-1)


def faults():
    nodes = m.members()
    with Client() as c:
        a = c.new()
        owner = m.manifest(a)["owner"]
        def other_owner():
            candidate = c.new()
            if m.manifest(candidate)["owner"] != owner:
                return candidate
        b = m.wait(other_owner)
        peer = m.manifest(b)["owner"]
        assert nodes[owner]["worker"] != nodes[peer]["worker"]
        print("ACP sender", a, nodes[owner]["name"], "recipient", b, nodes[peer]["name"])
        assert m.state("arm/"+b) == {"recipient": b}
        ask = f"/ask {b} café 🌏"
        progress = c.start(a, ask)
        message_id = progress["_meta"]["godo.dev/messageId"]
        before = m.manifest(a)
        assert before["latest"]["head"]["alarm"] and before["owner"] == owner
        held = m.wait(lambda: m.state("status"), 15)
        assert held["id"] == b and held["pending"]
        assert m.manifest(b)["latest"]["operation"] == held["operation"]
        assert m.manifest(b)["owner"] == peer
        assert m.manifest(a)["latest"] == before["latest"]
        assert not select.select([c.child.stdout], [], [], 0)[0], "premature ACP reply"
        start = time.monotonic()
        m.kill(nodes[owner])
        assert m.state("status")["pending"]
        assert m.state("resume")
    # There is no ACP process now. The sender must wake and finish unaided.
    def completed():
        head = m.manifest(a)
        if not head["latest"]["head"].get("alarm") and head["epoch"] > before["epoch"]:
            return head
    after = m.wait(completed, 150)
    assert after["owner"] not in (owner, m.zero)
    print("Autonomous alarm recovery", before["epoch"], "->", after["epoch"], round(time.monotonic()-start, 2), "s")
    with Client() as c:
        left, right = c.load(a), c.load(b)
        reply = f"Echo from {b}: café 🌏"
        transcript(left, [ask, f"Asking {b}…\n", reply], message_id)
        transcript(right, [f"From {a}: café 🌏", reply], message_id)
        assert left[1] == progress
        # Now lose a non-idempotent runner before it produces an answer.
        pending = c.start(a, "/wait")
    m.k("scale", "deployment/godo", "--replicas=0")
    m.k("wait", "--for=delete", "pods", "-l", "app=godo", "--timeout=120s", timeout=130)
    m.k("scale", "deployment/godo", "--replicas=3")
    m.k("rollout", "status", "deployment/godo", "--timeout=90s", timeout=100)
    assert nodes.keys().isdisjoint(m.members())
    with Client() as c:
        replay = c.load(a)
        assert replay[:3] == left and len(replay) == 6 and replay[4] == pending, (left, replay, pending)
        assert replay[5]["update"]["content"]["text"].startswith("[Interrupted.")
        assert c.load(a) == replay and c.load(b) == right
        print("Cold ACP replay exact: one delivery, one reply, one explicit interruption")
        c.start(a, "/wait")
        result = c.call("session/prompt", sessionId=b, prompt=[dict(type="text", text="still live")])
        assert result["stopReason"] == "end_turn"
        c.send("session/cancel", sessionId=a)
        assert c.recv()["params"]["sessionId"] == a
        stop = c.recv()
        assert stop["id"] == "session/prompt:"+a and stop["result"]["stopReason"] == "cancelled"
        live = c.updates[b][-2:]
        assert c.load(b)[-2:] == live and live[-1]["update"]["content"]["text"] == "Echo: still live"
        assert c.load(a)[-1]["update"]["content"]["text"] == "[Cancelled.]"
        print("Session-scoped cancel and concurrent completed prompt replayed")


with m.forward("miniflare", 8888) as m.fixture:
    faults()
