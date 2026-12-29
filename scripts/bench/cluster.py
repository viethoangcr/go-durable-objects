"""Kubernetes/kind cluster helpers, HTTP client, port-forwarding, doctl, and profiling."""

from dataclasses import dataclass, field
import http.client
import json
import os
import socket
import sqlite3
import subprocess
import tempfile
import time
import urllib.request

from scripts.bench.metrics import DEFAULT_PRICING


@dataclass
class ClusterEnv:
    """Runtime connection details for a disposable kind benchmark cluster."""

    address: str
    prefix_base: str
    kube_ctx: str
    cluster_name: str
    doctl_bin: str
    ca_crt: str
    r2_key: str
    r2_secret: str
    pricing: dict = field(default_factory=lambda: dict(DEFAULT_PRICING))
    net_profile_name: str = "local"
    net_profile_cfg: dict = field(default_factory=lambda: {"enabled": False})
    net_seed: int = 42
    loadgen_bin: str = ""
    lease_ttl_s: float = 15.0
    idle_close_s: float = 5.0

    def kubectl(self, *args, check=True, timeout=120):
        cmd = ["kubectl", "--context", self.kube_ctx, *args]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        if check and res.returncode != 0:
            raise RuntimeError(
                f"kubectl failed ({res.returncode}): {' '.join(args)}\n{res.stderr}\n{res.stdout}"
            )
        return res.stdout

    def _pod_items(self):
        return json.loads(self.kubectl("get", "pods", "-l", "app=godo", "-o", "json"))["items"]

    def list_pods(self):
        pods = []
        for item in self._pod_items():
            if item["metadata"].get("deletionTimestamp"):
                continue
            conds = {c["type"]: c["status"] for c in item.get("status", {}).get("conditions", [])}
            if conds.get("Ready") == "True":
                pods.append(item["metadata"]["name"])
        return sorted(pods)

    def restart_counts(self):
        """Map each godo pod to its container restarts."""
        return {
            item["metadata"]["name"]: sum(
                cs.get("restartCount", 0) for cs in item.get("status", {}).get("containerStatuses", [])
            )
            for item in self._pod_items()
        }

    def wait_released(self, pf, prefix):
        """Wait until idle eviction has released every actor whose ID starts with prefix."""
        timeout_s = 2 * self.idle_close_s + 60  # static eviction takes twice the idle close
        deadline = time.monotonic() + timeout_s
        while True:
            owners = {
                actor: m["owner"] for actor, m in self.fixture_state(pf)["actors"].items() if actor.startswith(prefix)
            }
            if not owners:
                raise RuntimeError(f"no manifest seen for actors {prefix}*")
            held = sorted(actor for actor, owner in owners.items() if owner.strip("0"))
            if not held:
                return
            if time.monotonic() > deadline:
                raise TimeoutError(f"actors were not evicted within {timeout_s}s: {held}")
            time.sleep(0.5)

    def owner_container(self, pf, actor):
        """Return the pod, kind node and container ID that own an actor, from its stored manifest."""
        state = self.fixture_state(pf)
        owner = state["actors"][actor]["owner"]
        if not owner.strip("0"):
            raise RuntimeError(f"{actor} has no owner")
        pod_ip = state["nodes"][owner]["address"].rsplit(":", 1)[0]
        for item in self._pod_items():
            if item["status"].get("podIP") == pod_ip:
                cid = item["status"]["containerStatuses"][0]["containerID"].split("//")[1]
                return item["metadata"]["name"], item["spec"]["nodeName"], cid
        raise RuntimeError(f"no pod has the address of {actor}'s owner: {pod_ip}")

    def sigkill(self, pod, node, cid):
        """SIGKILL a pod's container and wait for kubelet to restart it.

        A forced pod deletion still sends SIGTERM first.
        """
        before = self.restart_counts()[pod]
        subprocess.run(
            ["docker", "exec", node, "ctr", "-n", "k8s.io", "tasks", "kill", "--signal", "SIGKILL", cid],
            check=True, capture_output=True, text=True, timeout=30,
        )
        # Until kubelet notices, the dead pod still looks Ready.
        deadline = time.monotonic() + 60
        while self.restart_counts().get(pod, 0) <= before:
            if time.monotonic() > deadline:
                raise TimeoutError(f"{pod} did not restart within 60s of SIGKILL")
            time.sleep(0.5)

    def set_mode_env(self, bucket_suffix, env_dict, settle_s=4):
        pairs = [f"BUCKET_URL=r2://proof-bucket/{self.prefix_base}-{bucket_suffix}"]
        for key, val in env_dict.items():
            if val is None:
                pairs.append(f"{key}-")
            else:
                pairs.append(f"{key}={val}")
        print(f"\n=== Rolling deployment/godo to mode={bucket_suffix} ===")
        self.kubectl("set", "env", "deployment/godo", *pairs)
        self.kubectl("rollout", "status", "deployment/godo", "--timeout=180s", timeout=200)
        if settle_s > 0:
            time.sleep(settle_s)

    def invoke(self, actor, method, key=None, timeout=15, retries=6):
        path = f"/v1/actors/counter/{actor}/{method}"
        headers = {"Idempotency-Key": key} if key else {}
        t0 = time.perf_counter()
        last_err = None
        for attempt in range(retries):
            conn = http.client.HTTPConnection(self.address, timeout=timeout)
            try:
                conn.request("POST", path, headers=headers)
                resp = conn.getresponse()
                body = resp.read()
                code = resp.status
                provisional = resp.getheader("X-Actor-Provisional") == "true"
                conn.close()
                if code == 200:
                    ms = (time.perf_counter() - t0) * 1000.0
                    return int(body), ms, provisional
                if code in (429, 503, 504):
                    last_err = (code, body)
                    time.sleep(min(0.5, 0.05 * (2 ** attempt)))
                    continue
                raise RuntimeError(f"{path} -> {code}: {body!r}")
            except (OSError, http.client.HTTPException) as exc:
                last_err = exc
                conn.close()
                time.sleep(min(0.5, 0.05 * (2 ** attempt)))
        raise RuntimeError(f"{path} exhausted retries: {last_err}")

    def run_doctl_export(self, bucket_suffix, actor_id, pf, extra_args, out_file):
        env = os.environ.copy()
        env.update({
            "SSL_CERT_FILE": self.ca_crt,
            "BUCKET_URL": f"r2://proof-bucket/{self.prefix_base}-{bucket_suffix}",
            "R2_ACCESS_KEY_ID": self.r2_key,
            "R2_SECRET_ACCESS_KEY": self.r2_secret,
            "R2_ENDPOINT": f"https://127.0.0.1:{pf.miniflare_port}/cdn-cgi/local/r2/s3/",
        })
        cmd = [self.doctl_bin, "export", "counter", actor_id, *extra_args, "-o", out_file]
        res = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=60)
        if res.returncode != 0:
            raise RuntimeError(f"doctl failed: {' '.join(cmd)}\n{res.stderr}\n{res.stdout}")
        con = sqlite3.connect(out_file)
        try:
            (val,) = con.execute("SELECT n FROM counter").fetchone()
            (integrity,) = con.execute("PRAGMA integrity_check").fetchone()
        finally:
            con.close()
        return {"value": val, "integrity": integrity, "stdout": res.stdout.strip()}

    def collect_pprof(self, pf, label, seconds=8):
        if not pf.pod_ports:
            return {}
        pod, port = sorted(pf.pod_ports.items())[0]
        out = {"pod": pod, "seconds": seconds}
        with tempfile.TemporaryDirectory() as td:
            endpoints = [
                ("cpu", f"http://127.0.0.1:{port}/debug/pprof/profile?seconds={seconds}"),
                ("heap", f"http://127.0.0.1:{port}/debug/pprof/heap"),
                ("goroutine", f"http://127.0.0.1:{port}/debug/pprof/goroutine"),
            ]
            for kind, url in endpoints:
                path = os.path.join(td, f"{label}-{kind}.pb.gz")
                try:
                    with urllib.request.urlopen(url, timeout=max(20, seconds + 15)) as resp:
                        with open(path, "wb") as f:
                            f.write(resp.read())
                    top = subprocess.run(
                        ["go", "tool", "pprof", "-top", "-nodecount=12", path],
                        capture_output=True,
                        text=True,
                        timeout=30,
                    )
                    out[kind] = top.stdout.strip() if top.returncode == 0 else top.stderr.strip()
                    if kind == "heap":
                        alloc_top = subprocess.run(
                            ["go", "tool", "pprof", "-top", "-alloc_space", "-nodecount=12", path],
                            capture_output=True,
                            text=True,
                            timeout=30,
                        )
                        out["alloc_space"] = (
                            alloc_top.stdout.strip() if alloc_top.returncode == 0 else alloc_top.stderr.strip()
                        )
                except Exception as exc:
                    out[kind] = f"error: {exc}"
        return out

    def run_loadgen(
        self,
        rps=1000,
        duration_s=20,
        warmup_s=6,
        actors=5000,
        hot_actors=0,
        dist="zipf",
        zipf_s=1.15,
        prefix="stress",
        read_ratio=0.7,
        concurrency=512,
        verify_sample=16,
        timeout_s=10,
    ):
        if not self.loadgen_bin:
            raise RuntimeError("LOADGEN_BIN is not set")
        cmd = [
            self.loadgen_bin,
            "--target", f"http://{self.address}",
            "--rps", str(rps),
            "--duration", f"{duration_s}s",
            "--warmup", f"{warmup_s}s",
            "--actors", str(actors),
            "--hot-actors", str(hot_actors),
            "--dist", str(dist),
            "--zipf-s", str(zipf_s),
            "--seed", str(self.net_seed),
            "--prefix", prefix,
            "--read-ratio", str(read_ratio),
            "--concurrency", str(concurrency),
            "--verify-sample", str(verify_sample),
            "--timeout", f"{timeout_s}s",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=max(120, int(duration_s + warmup_s + 90)))
        if res.returncode != 0:
            raise RuntimeError(f"loadgen failed ({res.returncode}): {res.stderr}\n{res.stdout}")
        return json.loads(res.stdout.strip())

    def wait_pods_ready(self, min_ready=3, timeout_s=120):
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            try:
                pods = self.list_pods()
                if len(pods) >= min_ready:
                    return pods
            except RuntimeError:
                pass
            time.sleep(1.0)
        raise TimeoutError(f"timed out waiting for {min_ready} ready godo pods")

    def _netem_request(self, pf, method, path, payload=None, timeout=15):
        if not pf.netem_port:
            raise RuntimeError("netem control port is not forwarded")
        data = json.dumps(payload).encode("utf-8") if payload is not None else None
        headers = {"Content-Type": "application/json"} if data is not None else {}
        req = urllib.request.Request(
            f"http://127.0.0.1:{pf.netem_port}{path}",
            data=data,
            headers=headers,
            method=method,
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def fixture_state(self, pf):
        """Return the latest manifests and node heartbeats written through the storage proxy."""
        return self._netem_request(pf, "GET", "/state")

    def set_netem(self, pf, cfg):
        return self._netem_request(pf, "POST", "/netem", cfg)

    def get_netem(self, pf):
        return self._netem_request(pf, "GET", "/netem")

    def reset_netem(self, pf):
        return self._netem_request(pf, "POST", "/netem/reset", {})

    def trigger_blackout(self, pf, mode="hang", duration_ms=5000):
        return self._netem_request(pf, "POST", "/netem/blackout", {"mode": mode, "duration_ms": duration_ms})

    def stop_blackout(self, pf):
        return self._netem_request(pf, "POST", "/netem/blackout", {"stop": True})

    def docker_stats_snapshot(self):
        res = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
            capture_output=True,
            text=True,
            timeout=30,
        )
        rows = []
        if res.returncode == 0:
            for line in res.stdout.splitlines():
                try:
                    obj = json.loads(line)
                    if self.cluster_name in obj.get("Name", ""):
                        rows.append({
                            "name": obj["Name"],
                            "cpu": obj["CPUPerc"],
                            "mem": obj["MemUsage"],
                            "net": obj["NetIO"],
                            "pids": obj["PIDs"],
                        })
                except json.JSONDecodeError:
                    pass
        return rows


def _free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


class PortForwards:
    """Manages kubectl port-forwards for miniflare:8443 and each godo pod's :7001."""

    def __init__(self, env):
        self.env = env
        self.procs = []
        self.pod_ports = {}
        self.miniflare_port = None
        self.netem_port = None

    def start(self, include_miniflare=True):
        self.stop()
        if include_miniflare:
            mp = _free_port()
            p = subprocess.Popen(
                ["kubectl", "--context", self.env.kube_ctx, "port-forward", "pod/miniflare", f"{mp}:8443"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.procs.append(p)
            self.miniflare_port = mp
            np = _free_port()
            p_netem = subprocess.Popen(
                ["kubectl", "--context", self.env.kube_ctx, "port-forward", "pod/miniflare", f"{np}:8888"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.procs.append(p_netem)
            self.netem_port = np
        for pod in self.env.list_pods():
            hp = _free_port()
            p = subprocess.Popen(
                ["kubectl", "--context", self.env.kube_ctx, "port-forward", f"pod/{pod}", f"{hp}:7001"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            self.procs.append(p)
            self.pod_ports[pod] = hp
        deadline = time.monotonic() + 20
        ports = list(self.pod_ports.values())
        if self.miniflare_port:
            ports.append(self.miniflare_port)
        if self.netem_port:
            ports.append(self.netem_port)
        for port in ports:
            while time.monotonic() < deadline:
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=1):
                        break
                except OSError:
                    time.sleep(0.15)
            else:
                raise TimeoutError(f"port-forward did not open port {port}")

    def stop(self):
        for p in self.procs:
            p.terminate()
        for p in self.procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()
        self.procs.clear()
        self.pod_ports.clear()
        self.miniflare_port = None
        self.netem_port = None
