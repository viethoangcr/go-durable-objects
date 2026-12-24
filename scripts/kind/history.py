"""Client attempts for the Go checker in scripts/kind/checkhistory."""
import contextlib
import json
import subprocess
import threading
import time


class History:
    """Attempts of all client threads, on the one monotonic clock of this process."""

    def __init__(self):
        self.attempts = []

    def call(self, actor, key=None):
        """Record a request about to be sent; its result records the response.

        Until then, and without an HTTP status, the outcome is unknown.
        """
        attempt = dict(client=threading.current_thread().name, actor=actor, key=key or "",
                       status=0, value=0, call=time.monotonic_ns())
        attempt["return"] = 0
        self.attempts.append(attempt)

        def returned(status, value=0):
            attempt.update({"return": time.monotonic_ns(), "status": status, "value": value})

        return returned

    @contextlib.contextmanager
    def checked(self, checker):
        """Check the history on exit, even if the test has already failed."""
        try:
            yield
        finally:
            lines = "".join(json.dumps(dict(a)) + "\n" for a in list(self.attempts))
            subprocess.run([checker], input=lines, text=True, check=True, timeout=180)
