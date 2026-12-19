"""Shared kubectl, port-forward, and polling helpers for scripts/kind/."""
import collections
import contextlib
import http.client
import json
import re
import select
import subprocess
import threading
import time


def run(*args, timeout=30, data=None):
    return subprocess.check_output(args, text=True, timeout=timeout, input=data).strip()


def kubectl(*args, **kw):
    return run("kubectl", *args, **kw)


def wait_until(check, seconds=90, interval=0.4, on_timeout=None):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(interval)
    detail = on_timeout() if on_timeout is not None else check
    raise TimeoutError(detail)


@contextlib.contextmanager
def port_forward(pod, port, local=""):
    with subprocess.Popen(
        ["kubectl", "port-forward", "--address=127.0.0.1", "pod/" + pod, f"{local}:{port}"],
        stdout=subprocess.PIPE,
        text=True,
    ) as child:
        try:
            assert select.select([child.stdout], [], [], 12)[0], pod
            line = child.stdout.readline()
            match = re.search(r"127\.0\.0\.1:\d+", line)
            assert match, line
            threading.Thread(target=collections.deque, args=(child.stdout, 0), daemon=True).start()
            yield match.group()
        finally:
            child.kill()


def http_json(addr, path, timeout=6):
    conn = http.client.HTTPConnection(addr, timeout=timeout)
    try:
        conn.request("GET", path)
        return json.loads(conn.getresponse().read())
    finally:
        conn.close()
