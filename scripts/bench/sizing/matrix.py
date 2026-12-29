#!/usr/bin/env python3
"""Deployment sizing & scaling benchmark matrix runner for godo on kind + gos3mock."""

import argparse
import datetime
import json
import os
import re
import socket
import subprocess
import tempfile
import threading
import time
import urllib.request

METRIC_LINE_RE = re.compile(
    r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+]?[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)$'
)
LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="([^"]*)"')

PRICING = {
    "r2": {"class_a": 4.50, "class_b": 0.36},
    "s3": {"class_a": 5.00, "class_b": 0.40},
    "az": {"class_a": 6.50, "class_b": 0.50},
}

S3_SAME_REGION = {
    "enabled": True,
    "profile": "s3_same_region",
    "seed": 42,
    "ops": {
        "GET": {"p50_ms": 25, "p95_ms": 45, "max_ms": 250},
        "PUT": {"p50_ms": 35, "p95_ms": 95, "max_ms": 400},
        "LIST": {"p50_ms": 55, "p95_ms": 140, "max_ms": 600},
        "DELETE": {"p50_ms": 25, "p95_ms": 60, "max_ms": 300},
        "HEAD": {"p50_ms": 20, "p95_ms": 40, "max_ms": 200},
    },
}

BASE_ENV = {
    "JOURNAL_INLINE": "1",
    "OPEN_FRESH": "1",
    "LEASE_BOUNDED_READS": "1",
    "EVICTION_POLICY": "adaptive",
    "ALARM_SHARDS": "1",
    "ALARM_REPAIR_INTERVAL_S": "3600",
    "ALARMS_ENABLED": "0",
    "GROUP_COMMIT_WINDOW_MS": "10",
    "LEASE_TTL_S": "20",
    "IDLE_DB_CLOSE_DELAY_S": "5",
    "ACTOR_GROWTH_RESERVE_MIB": "2",
    "ACTOR_RESTORE_RESERVE_MIB": "16",
    "MAX_ACTORS_PER_POD": "4096",
    "MAX_OPEN_DBS_PER_POD": "1000",
    "MAX_REQUESTS_PER_ACTOR": "512",
    "MAX_CONCURRENT_UPLOADS": "128",
    "PPROF_ENABLED": "1",
    "COUNTER_SCHEMA": "1",
    "SSL_CERT_FILE": "/trust/ca.crt",
}

TOPOLOGIES = [
    {"name": "3x_micro", "replicas": 3, "cpu": "250m", "cpu_cores": 0.25, "mem": "256Mi", "mem_gib": 0.25, "group": "floor", "env": {}},
    {"name": "1x_tiny", "replicas": 1, "cpu": "500m", "cpu_cores": 0.5, "mem": "512Mi", "mem_gib": 0.5, "group": "starter", "env": {}},
    {"name": "3x_tiny", "replicas": 3, "cpu": "500m", "cpu_cores": 0.5, "mem": "512Mi", "mem_gib": 0.5, "group": "small_ha", "env": {}},
    {"name": "1x_med", "replicas": 1, "cpu": "2", "cpu_cores": 2.0, "mem": "4Gi", "mem_gib": 4.0, "group": "iso_2vcpu", "env": {}},
    {"name": "2x_std", "replicas": 2, "cpu": "1", "cpu_cores": 1.0, "mem": "2Gi", "mem_gib": 2.0, "group": "iso_2vcpu", "env": {}},
    {"name": "4x_small", "replicas": 4, "cpu": "500m", "cpu_cores": 0.5, "mem": "1Gi", "mem_gib": 1.0, "group": "iso_2vcpu", "env": {}},
    {"name": "3x_std", "replicas": 3, "cpu": "1", "cpu_cores": 1.0, "mem": "2Gi", "mem_gib": 2.0, "group": "iso_3vcpu", "env": {}},
    {"name": "6x_small", "replicas": 6, "cpu": "500m", "cpu_cores": 0.5, "mem": "1Gi", "mem_gib": 1.0, "group": "iso_3vcpu", "env": {}},
    {"name": "1x_large", "replicas": 1, "cpu": "4", "cpu_cores": 4.0, "mem": "8Gi", "mem_gib": 8.0, "group": "iso_4vcpu", "env": {}},
    {"name": "2x_med", "replicas": 2, "cpu": "2", "cpu_cores": 2.0, "mem": "4Gi", "mem_gib": 4.0, "group": "iso_4vcpu", "env": {}},
    {"name": "4x_std", "replicas": 4, "cpu": "1", "cpu_cores": 1.0, "mem": "2Gi", "mem_gib": 2.0, "group": "iso_4vcpu", "env": {}},
    {"name": "3x_med", "replicas": 3, "cpu": "2", "cpu_cores": 2.0, "mem": "4Gi", "mem_gib": 4.0, "group": "iso_6vcpu", "env": {}},
    {"name": "6x_std", "replicas": 6, "cpu": "1", "cpu_cores": 1.0, "mem": "2Gi", "mem_gib": 2.0, "group": "iso_6vcpu", "env": {}},
    {
        "name": "1x_large_tuned", "replicas": 1, "cpu": "4", "cpu_cores": 4.0, "mem": "8Gi", "mem_gib": 8.0, "group": "tuned",
        "env": {"MAX_OPEN_DBS_PER_POD": "2500", "MAX_ACTORS_PER_POD": "8192", "MAX_CONCURRENT_UPLOADS": "512"},
    },
    {
        "name": "3x_med_tuned", "replicas": 3, "cpu": "2", "cpu_cores": 2.0, "mem": "4Gi", "mem_gib": 4.0, "group": "tuned",
        "env": {"MAX_OPEN_DBS_PER_POD": "2000", "MAX_ACTORS_PER_POD": "8192", "MAX_CONCURRENT_UPLOADS": "256"},
    },
]

WORKLOADS = [
    {"name": "W1_zipf_steady", "read_ratio": 0.7, "dist": "zipf", "zipf_s": 1.15, "actors": 2000, "hot_actors": 0, "rps": 1000, "concurrency": 512, "warmup_s": 4, "duration_s": 10, "verify_sample": 16},
    {"name": "W2_zipf_sat", "read_ratio": 0.7, "dist": "zipf", "zipf_s": 1.15, "actors": 3000, "hot_actors": 0, "rps": 0, "concurrency": 768, "warmup_s": 5, "duration_s": 12, "verify_sample": 16},
    {"name": "W3_uniform_mixed", "read_ratio": 0.7, "dist": "uniform", "zipf_s": 1.15, "actors": 1500, "hot_actors": 1500, "rps": 0, "concurrency": 1024, "warmup_s": 10, "duration_s": 12, "verify_sample": 16},
    {"name": "W4_uniform_read", "read_ratio": 0.9, "dist": "uniform", "zipf_s": 1.15, "actors": 1500, "hot_actors": 1500, "rps": 0, "concurrency": 1024, "warmup_s": 10, "duration_s": 12, "verify_sample": 16},
    {"name": "W5_write_heavy", "read_ratio": 0.2, "dist": "zipf", "zipf_s": 1.15, "actors": 2000, "hot_actors": 0, "rps": 0, "concurrency": 512, "warmup_s": 4, "duration_s": 12, "verify_sample": 16},
    {"name": "W6_high_card", "read_ratio": 0.7, "dist": "tiered", "zipf_s": 1.15, "actors": 5000, "hot_actors": 0, "rps": 0, "concurrency": 512, "warmup_s": 5, "duration_s": 15, "verify_sample": 16},
]

PPROF_TOPOLOGIES = {
    "1x_tiny", "3x_std", "1x_large", "2x_med", "4x_std",
    "3x_med", "6x_std", "1x_large_tuned", "3x_med_tuned",
}
PPROF_WORKLOADS = {"W2_zipf_sat", "W3_uniform_mixed", "W4_uniform_read"}


def free_port():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_port(port, timeout_s=20):
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return
        except OSError:
            time.sleep(0.1)
    raise TimeoutError(f"port {port} did not open within {timeout_s}s")


def proj_costs(puts_per_op, gets_per_op, lists_per_op=0.0):
    class_a = puts_per_op + lists_per_op
    return {
        "r2_usd_per_m": round(class_a * PRICING["r2"]["class_a"] + gets_per_op * PRICING["r2"]["class_b"], 2),
        "s3_usd_per_m": round(class_a * PRICING["s3"]["class_a"] + gets_per_op * PRICING["s3"]["class_b"], 2),
        "az_usd_per_m": round(class_a * PRICING["az"]["class_a"] + gets_per_op * PRICING["az"]["class_b"], 2),
    }


def empty_pod_metrics():
    return {
        "cpu_s": 0.0,
        "rss_bytes": 0.0,
        "heap_inuse_bytes": 0.0,
        "goroutines": 0.0,
        "open_fds": 0.0,
        "max_fds": 0.0,
        "puts": 0.0,
        "gets": 0.0,
        "lists": 0.0,
        "deletes": 0.0,
        "bytes_out": 0.0,
        "bytes_in": 0.0,
        "by_purpose": {},
        "journal_group_sum": 0.0,
        "journal_group_count": 0.0,
        "journal_seal_sum": 0.0,
        "journal_seal_count": 0.0,
        "pressure": {},
        "eviction_band": 0.0,
        "demotions": {},
        "reopens": {},
    }


def parse_pod_metrics(text):
    m = empty_pod_metrics()
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        match = METRIC_LINE_RE.match(line)
        if not match:
            continue
        name, lbl_str, val_str = match.groups()
        val = float(val_str)
        labels = dict(LABEL_RE.findall(lbl_str)) if lbl_str else {}
        if name == "process_cpu_seconds_total":
            m["cpu_s"] = val
        elif name == "process_resident_memory_bytes":
            m["rss_bytes"] = val
        elif name == "go_memstats_heap_inuse_bytes":
            m["heap_inuse_bytes"] = val
        elif name == "go_goroutines":
            m["goroutines"] = val
        elif name == "process_open_fds":
            m["open_fds"] = val
        elif name == "process_max_fds":
            m["max_fds"] = val
        elif name == "godo_store_requests_total":
            op = labels.get("operation", "")
            purpose = labels.get("purpose", "unknown")
            k = f"{op}:{purpose}"
            m["by_purpose"][k] = m["by_purpose"].get(k, 0.0) + val
            if op in ("put_absent", "put_match", "put_snapshot", "put"):
                m["puts"] += val
            elif op in ("get", "open"):
                m["gets"] += val
            elif op in ("list", "walk"):
                m["lists"] += val
            elif op == "delete":
                m["deletes"] += val
        elif name == "godo_store_bytes_total":
            if labels.get("direction") in ("write", "out", "put"):
                m["bytes_out"] += val
            else:
                m["bytes_in"] += val
        elif name == "godo_journal_group_size_sum":
            m["journal_group_sum"] = val
        elif name == "godo_journal_group_size_count":
            m["journal_group_count"] = val
        elif name == "godo_journal_seal_entries_sum":
            m["journal_seal_sum"] = val
        elif name == "godo_journal_seal_entries_count":
            m["journal_seal_count"] = val
        elif name == "godo_pressure_score":
            dim = labels.get("dimension", "unknown")
            m["pressure"][dim] = val
        elif name == "godo_eviction_band":
            m["eviction_band"] = val
        elif name == "godo_actor_demotions_total":
            tier = labels.get("tier", "unknown")
            m["demotions"][tier] = m["demotions"].get(tier, 0.0) + val
        elif name == "godo_actor_reopens_total":
            tier = labels.get("tier", "unknown")
            m["reopens"][tier] = m["reopens"].get(tier, 0.0) + val
    return m


def aggregate_pods(per_pod):
    agg = empty_pod_metrics()
    for pm in per_pod.values():
        agg["cpu_s"] += pm["cpu_s"]
        agg["rss_bytes"] += pm["rss_bytes"]
        agg["heap_inuse_bytes"] += pm["heap_inuse_bytes"]
        agg["goroutines"] += pm["goroutines"]
        agg["open_fds"] += pm["open_fds"]
        agg["max_fds"] = max(agg["max_fds"], pm["max_fds"])
        agg["puts"] += pm["puts"]
        agg["gets"] += pm["gets"]
        agg["lists"] += pm["lists"]
        agg["deletes"] += pm["deletes"]
        agg["bytes_out"] += pm["bytes_out"]
        agg["bytes_in"] += pm["bytes_in"]
        agg["journal_group_sum"] += pm["journal_group_sum"]
        agg["journal_group_count"] += pm["journal_group_count"]
        agg["journal_seal_sum"] += pm["journal_seal_sum"]
        agg["journal_seal_count"] += pm["journal_seal_count"]
        agg["eviction_band"] = max(agg["eviction_band"], pm["eviction_band"])
        for k, v in pm["by_purpose"].items():
            agg["by_purpose"][k] = agg["by_purpose"].get(k, 0.0) + v
        for d, v in pm["pressure"].items():
            agg["pressure"][d] = max(agg["pressure"].get(d, 0.0), v)
        for t, v in pm["demotions"].items():
            agg["demotions"][t] = agg["demotions"].get(t, 0.0) + v
        for t, v in pm["reopens"].items():
            agg["reopens"][t] = agg["reopens"].get(t, 0.0) + v
    return agg


def diff_agg(b, a):
    out = {
        "cpu_s": round(a["cpu_s"] - b["cpu_s"], 4),
        "puts": round(a["puts"] - b["puts"], 2),
        "gets": round(a["gets"] - b["gets"], 2),
        "lists": round(a["lists"] - b["lists"], 2),
        "deletes": round(a["deletes"] - b["deletes"], 2),
        "bytes_out": round(a["bytes_out"] - b["bytes_out"], 1),
        "bytes_in": round(a["bytes_in"] - b["bytes_in"], 1),
        "demotions": {},
        "reopens": {},
        "by_purpose": {},
    }
    jg_cnt = a["journal_group_count"] - b["journal_group_count"]
    if jg_cnt > 0:
        out["avg_journal_group_size"] = round((a["journal_group_sum"] - b["journal_group_sum"]) / jg_cnt, 2)
    js_cnt = a["journal_seal_count"] - b["journal_seal_count"]
    if js_cnt > 0:
        out["avg_journal_seal_entries"] = round((a["journal_seal_sum"] - b["journal_seal_sum"]) / js_cnt, 2)
    for k in sorted(set(b["by_purpose"]) | set(a["by_purpose"])):
        d = a["by_purpose"].get(k, 0.0) - b["by_purpose"].get(k, 0.0)
        if d > 0:
            out["by_purpose"][k] = round(d, 2)
    for k in sorted(set(b["demotions"]) | set(a["demotions"])):
        d = a["demotions"].get(k, 0.0) - b["demotions"].get(k, 0.0)
        if d > 0:
            out["demotions"][k] = round(d, 2)
    for k in sorted(set(b["reopens"]) | set(a["reopens"])):
        d = a["reopens"].get(k, 0.0) - b["reopens"].get(k, 0.0)
        if d > 0:
            out["reopens"][k] = round(d, 2)
    return out


def render_deployment(topo, bucket_suffix, godo_image):
    env_map = dict(BASE_ENV)
    env_map.update(topo.get("env", {}))
    env_map["BUCKET_URL"] = f"r2://proof-bucket/{bucket_suffix}"
    env_lines = [
        "            - name: POD_IP",
        "              valueFrom:",
        "                fieldRef: {fieldPath: status.podIP}",
    ]
    for k, v in env_map.items():
        escaped = str(v).replace('"', '\\"')
        env_lines.append(f'            - {{name: {k}, value: "{escaped}"}}')
    env_block = "\n".join(env_lines)
    return f"""apiVersion: apps/v1
kind: Deployment
metadata:
  name: godo
spec:
  replicas: {topo['replicas']}
  minReadySeconds: 1
  strategy:
    rollingUpdate: {{maxUnavailable: 0, maxSurge: 1}}
  selector:
    matchLabels: {{app: godo, track: stable}}
  template:
    metadata:
      labels: {{app: godo, track: stable}}
    spec:
      automountServiceAccountToken: false
      terminationGracePeriodSeconds: 10
      topologySpreadConstraints:
        - maxSkew: 1
          topologyKey: kubernetes.io/hostname
          nodeTaintsPolicy: Honor
          whenUnsatisfiable: DoNotSchedule
          labelSelector:
            matchLabels: {{app: godo}}
      securityContext:
        runAsNonRoot: true
        fsGroup: 65532
        seccompProfile: {{type: RuntimeDefault}}
      containers:
        - name: godo
          image: {godo_image}
          imagePullPolicy: Never
          securityContext:
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities: {{drop: [ALL]}}
          envFrom:
            - secretRef: {{name: godo-r2}}
          env:
{env_block}
          ports:
            - {{name: http, containerPort: 8080}}
            - {{name: grpc, containerPort: 9090}}
            - {{name: peer, containerPort: 7000}}
            - {{name: health, containerPort: 7001}}
          readinessProbe:
            httpGet: {{path: /ready, port: health}}
            periodSeconds: 1
            failureThreshold: 1
          resources:
            requests: {{cpu: "{topo['cpu']}", memory: "{topo['mem']}", ephemeral-storage: 10Gi}}
            limits: {{cpu: "{topo['cpu']}", memory: "{topo['mem']}", ephemeral-storage: 11Gi}}
          volumeMounts:
            - {{name: cache, mountPath: /data}}
            - {{name: peer, mountPath: /peer, readOnly: true}}
            - {{name: trust, mountPath: /trust, readOnly: true}}
      volumes:
        - name: cache
          emptyDir: {{sizeLimit: 10Gi}}
        - name: peer
          secret: {{secretName: godo-peer, defaultMode: 0440}}
        - name: trust
          configMap: {{name: fixture-ca}}
"""


class Harness:
    def __init__(self, env_cfg):
        self.kubeconfig = env_cfg["kubeconfig"]
        self.kube_ctx = env_cfg["kube_ctx"]
        self.cluster_name = env_cfg["cluster_name"]
        self.address = env_cfg["address"]
        self.loadgen_bin = env_cfg["loadgen_bin"]
        self.godo_image = env_cfg["godo_image"]
        self.ctrl_proc = None
        self.ctrl_port = None

    def kubectl(self, *args, input_text=None, check=True, timeout=120):
        cmd = ["kubectl", "--kubeconfig", self.kubeconfig, "--context", self.kube_ctx, *args]
        res = subprocess.run(cmd, input=input_text, capture_output=True, text=True, timeout=timeout)
        if check and res.returncode != 0:
            raise RuntimeError(f"kubectl failed ({res.returncode}): {' '.join(args)}\n{res.stderr}\n{res.stdout}")
        return res.stdout

    def ensure_ctrl_pf(self):
        if self.ctrl_proc is not None and self.ctrl_proc.poll() is None and self.ctrl_port:
            return
        self.stop_ctrl_pf()
        port = free_port()
        proc = subprocess.Popen(
            ["kubectl", "--kubeconfig", self.kubeconfig, "--context", self.kube_ctx,
             "port-forward", "pod/miniflare", f"{port}:8888"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        try:
            wait_port(port, timeout_s=20)
        except Exception:
            proc.terminate()
            raise
        self.ctrl_proc = proc
        self.ctrl_port = port

    def stop_ctrl_pf(self):
        if self.ctrl_proc is not None:
            self.ctrl_proc.terminate()
            try:
                self.ctrl_proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                self.ctrl_proc.kill()
        self.ctrl_proc = None
        self.ctrl_port = None

    def ctrl_req(self, method, path, payload=None, timeout=30):
        for attempt in range(3):
            self.ensure_ctrl_pf()
            data = json.dumps(payload).encode("utf-8") if payload is not None else None
            headers = {"Content-Type": "application/json"} if data is not None else {}
            req = urllib.request.Request(f"http://127.0.0.1:{self.ctrl_port}{path}", data=data, headers=headers, method=method)
            try:
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    return json.loads(resp.read().decode("utf-8"))
            except Exception:
                self.stop_ctrl_pf()
                if attempt == 2:
                    raise
                time.sleep(0.5)

    def reset_gos3mock(self):
        self.ctrl_req("POST", "/admin/reset")
        return self.ctrl_req("POST", "/netem", S3_SAME_REGION)

    def list_pods(self):
        raw = self.kubectl("get", "pods", "-l", "app=godo", "-o", "json")
        data = json.loads(raw)
        pods = []
        for item in data.get("items", []):
            if item["metadata"].get("deletionTimestamp"):
                continue
            conds = {c["type"]: c["status"] for c in item.get("status", {}).get("conditions", [])}
            if conds.get("Ready") == "True":
                pods.append(item["metadata"]["name"])
        return sorted(pods)

    def pod_health(self):
        raw = self.kubectl("get", "pods", "-l", "app=godo", "-o", "json", check=False)
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return {"error": raw, "restart_count_total": -1, "oom_kills": -1, "pods": []}
        restarts = 0
        oom_kills = 0
        reasons = []
        pods = []
        for item in data.get("items", []):
            name = item["metadata"]["name"]
            node = item.get("spec", {}).get("nodeName", "")
            c_restarts = 0
            c_oom = 0
            for cs in item.get("status", {}).get("containerStatuses", []):
                c_restarts += cs.get("restartCount", 0)
                for st_key in ("lastState", "state"):
                    term = cs.get(st_key, {}).get("terminated")
                    if term:
                        reason = term.get("reason", "")
                        if reason == "OOMKilled" or term.get("exitCode") == 137:
                            c_oom += 1
                        if reason:
                            reasons.append(f"{name}:{st_key}:{reason}(exit={term.get('exitCode')})")
            restarts += c_restarts
            oom_kills += c_oom
            pods.append({"name": name, "node": node, "restarts": c_restarts, "oom_kills": c_oom})
        return {
            "restart_count_total": restarts,
            "oom_kills": oom_kills,
            "reasons": sorted(set(reasons)),
            "pods": pods,
        }

    def wait_endpoints_ready(self, expected, timeout_s=60):
        deadline = time.monotonic() + timeout_s
        while time.monotonic() < deadline:
            raw = self.kubectl("get", "endpoints", "client", "-o", "json", check=False)
            try:
                ep = json.loads(raw)
                addrs = []
                for sub in ep.get("subsets", []):
                    addrs.extend(sub.get("addresses", []))
                if len(addrs) >= expected:
                    return len(addrs)
            except json.JSONDecodeError:
                pass
            time.sleep(0.5)
        raise TimeoutError(f"endpoints/client did not reach {expected} ready addresses within {timeout_s}s")

    def clean_deploy(self, topo, bucket_suffix):
        self.kubectl("delete", "deployment", "godo", "--ignore-not-found", "--wait=false", check=False)
        self.kubectl("delete", "pods", "-l", "app=godo", "--grace-period=0", "--force", "--ignore-not-found", check=False)
        deadline = time.monotonic() + 45
        while time.monotonic() < deadline:
            raw = self.kubectl("get", "pods", "-l", "app=godo", "-o", "json", check=False)
            try:
                items = json.loads(raw).get("items", [])
            except json.JSONDecodeError:
                items = []
            if not items:
                break
            time.sleep(0.5)
        else:
            raise TimeoutError("old godo pods did not terminate within 45s")
        self.reset_gos3mock()
        manifest = render_deployment(topo, bucket_suffix, self.godo_image)
        self.kubectl("apply", "-f", "-", input_text=manifest)
        self.kubectl("rollout", "status", "deployment/godo", "--timeout=120s", timeout=140)
        self.wait_endpoints_ready(topo["replicas"], timeout_s=60)
        time.sleep(5.0)
        return self.list_pods()

    def start_pod_pfs(self, pods):
        procs = []
        pod_ports = {}
        for pod in pods:
            hp = free_port()
            p = subprocess.Popen(
                ["kubectl", "--kubeconfig", self.kubeconfig, "--context", self.kube_ctx,
                 "port-forward", f"pod/{pod}", f"{hp}:7001"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            procs.append(p)
            pod_ports[pod] = hp
        try:
            for port in pod_ports.values():
                wait_port(port, timeout_s=20)
        except Exception:
            for p in procs:
                p.terminate()
            raise
        return procs, pod_ports

    def stop_pfs(self, procs):
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=5)
            except subprocess.TimeoutExpired:
                p.kill()

    def scrape_pods(self, pod_ports):
        per_pod = {}
        errors = []
        for pod, port in pod_ports.items():
            try:
                with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as resp:
                    text = resp.read().decode("utf-8", errors="replace")
                per_pod[pod] = parse_pod_metrics(text)
            except Exception as exc:
                errors.append(f"{pod}:{exc}")
        return per_pod, errors

    def collect_pprof(self, pod_ports, label, seconds=8):
        if not pod_ports:
            return {}
        pod, port = sorted(pod_ports.items())[0]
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
                        ["go", "tool", "pprof", "-top", "-nodecount=15", path],
                        capture_output=True, text=True, timeout=30,
                    )
                    out[kind] = top.stdout.strip() if top.returncode == 0 else top.stderr.strip()
                    if kind == "heap":
                        alloc_top = subprocess.run(
                            ["go", "tool", "pprof", "-top", "-alloc_space", "-nodecount=15", path],
                            capture_output=True, text=True, timeout=30,
                        )
                        out["alloc_space"] = alloc_top.stdout.strip() if alloc_top.returncode == 0 else alloc_top.stderr.strip()
                        inuse_top = subprocess.run(
                            ["go", "tool", "pprof", "-top", "-inuse_space", "-nodecount=15", path],
                            capture_output=True, text=True, timeout=30,
                        )
                        out["inuse_space"] = inuse_top.stdout.strip() if inuse_top.returncode == 0 else inuse_top.stderr.strip()
                except Exception as exc:
                    out[kind] = f"error: {exc}"
        return out

    def docker_stats_snapshot(self):
        res = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{json .}}"],
            capture_output=True, text=True, timeout=30,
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
        return sorted(rows, key=lambda r: r["name"])

    def run_loadgen(self, wl, prefix):
        cmd = [
            self.loadgen_bin,
            "--target", f"http://{self.address}",
            "--rps", str(wl["rps"]),
            "--duration", f"{wl['duration_s']}s",
            "--warmup", f"{wl['warmup_s']}s",
            "--actors", str(wl["actors"]),
            "--hot-actors", str(wl["hot_actors"]),
            "--dist", wl["dist"],
            "--zipf-s", str(wl["zipf_s"]),
            "--seed", "42",
            "--prefix", prefix,
            "--read-ratio", str(wl["read_ratio"]),
            "--concurrency", str(wl["concurrency"]),
            "--verify-sample", str(wl["verify_sample"]),
            "--timeout", "10s",
        ]
        res = subprocess.run(cmd, capture_output=True, text=True, timeout=max(120, wl["duration_s"] + wl["warmup_s"] + 90))
        if res.returncode != 0:
            raise RuntimeError(f"loadgen failed ({res.returncode}): {res.stderr}\n{res.stdout}")
        return json.loads(res.stdout.strip())


def compute_steady_summary(samples, total_wall_s, duration_s, topo, warmup_elapsed_s=None, measure_elapsed_s=None):
    """Compute steady-state CPU/S3/RSS stats inside loadgen's measurement window.

    Results from a loadgen without phase timings fall back to an estimated window.
    """
    if len(samples) < 2:
        return {}
    if warmup_elapsed_s is not None and measure_elapsed_s is not None:
        t_start = warmup_elapsed_s
        t_end = t_start + measure_elapsed_s
    else:
        t_end = max(0.0, total_wall_s - 0.8)
        t_start = max(0.0, t_end - duration_s)
    win_start = t_start + 1.0
    win_end = t_end - 1.0
    chosen = [s for s in samples if win_start <= s["t"] <= win_end]
    if len(chosen) < 2:
        if measure_elapsed_s is not None:
            return {}  # samples outside the known window are not steady state
        lo = max(0, len(samples) // 4)
        hi = min(len(samples), max(lo + 2, (len(samples) * 3) // 4))
        chosen = samples[lo:hi]
    if len(chosen) < 2:
        chosen = [samples[0], samples[-1]]

    s0, s1 = chosen[0], chosen[-1]
    dt = s1["t"] - s0["t"]
    if dt <= 0:
        return {}
    a0, a1 = s0["agg"], s1["agg"]
    total_cpu_limit = topo["replicas"] * topo["cpu_cores"]
    cpu_cores = (a1["cpu_s"] - a0["cpu_s"]) / dt
    per_pod_cpu_pct = {}
    for pod in sorted(set(s0["per_pod"]) & set(s1["per_pod"])):
        dc = s1["per_pod"][pod]["cpu_s"] - s0["per_pod"][pod]["cpu_s"]
        per_pod_cpu_pct[pod] = round((dc / dt) / topo["cpu_cores"] * 100.0, 2)

    peak_rss_total = max(s["agg"]["rss_bytes"] for s in samples)
    peak_rss_pod = max(
        (pm["rss_bytes"] for s in samples for pm in s["per_pod"].values()),
        default=0.0,
    )
    peak_heap_pod = max(
        (pm["heap_inuse_bytes"] for s in samples for pm in s["per_pod"].values()),
        default=0.0,
    )
    peak_fds_pod = max(
        (pm["open_fds"] for s in samples for pm in s["per_pod"].values()),
        default=0.0,
    )
    peak_goroutines_pod = max(
        (pm["goroutines"] for s in samples for pm in s["per_pod"].values()),
        default=0.0,
    )
    peak_goroutines_total = max(s["agg"]["goroutines"] for s in samples)
    peak_band = max(s["agg"]["eviction_band"] for s in samples)
    peak_pressure = {}
    for s in samples:
        for d, v in s["agg"]["pressure"].items():
            peak_pressure[d] = round(max(peak_pressure.get(d, 0.0), v), 4)

    return {
        "window_start_s": round(s0["t"], 2),
        "window_end_s": round(s1["t"], 2),
        "window_dt_s": round(dt, 2),
        "samples_total": len(samples),
        "cpu_cores": round(cpu_cores, 3),
        "cpu_pct_of_cluster": round(cpu_cores / total_cpu_limit * 100.0, 2) if total_cpu_limit > 0 else 0.0,
        "cpu_pct_per_pod": per_pod_cpu_pct,
        "puts_per_s": round((a1["puts"] - a0["puts"]) / dt, 2),
        "gets_per_s": round((a1["gets"] - a0["gets"]) / dt, 2),
        "lists_per_s": round((a1["lists"] - a0["lists"]) / dt, 2),
        "peak_rss_total_mib": round(peak_rss_total / (1024 * 1024), 1),
        "peak_rss_pod_mib": round(peak_rss_pod / (1024 * 1024), 1),
        "peak_heap_pod_mib": round(peak_heap_pod / (1024 * 1024), 1),
        "peak_fds_pod": round(peak_fds_pod, 0),
        "peak_goroutines_pod": round(peak_goroutines_pod, 0),
        "peak_goroutines_total": round(peak_goroutines_total, 0),
        "peak_eviction_band": int(peak_band),
        "peak_pressure": peak_pressure,
    }


def steady_ops(steady, lg):
    """Return store ops per successful request and cost from steady-state rates, or None."""
    rps = lg.get("achieved_rps", 0)
    if not steady or rps <= 0:
        return None
    puts, gets, lists = (steady[k] / rps for k in ("puts_per_s", "gets_per_s", "lists_per_s"))
    return {
        "puts_per_op": round(puts, 4),
        "gets_per_op": round(gets, 4),
        "lists_per_op": round(lists, 4),
        "projected_cost": proj_costs(puts, gets, lists),
    }


def run_failures(lg, health, wl):
    """List every correctness or health invariant that a finished run broke."""
    failures = []
    if lg.get("verify_ok") is not True:
        failures.append(f"verification failed: {lg.get('verify_errors', [])}")
    if wl["verify_sample"] > 0 and lg.get("verified_actors", 0) <= 0:
        failures.append("no actors verified")
    # pod_health reports -1 when it cannot read the pods.
    for key in ("oom_kills", "restart_count_total"):
        if health.get(key) != 0:
            failures.append(f"{key}={health.get(key)}")
    return failures


def run_one(harness, topo, wl, want_pprof):
    prefix = f"{topo['name']}-{wl['name']}"
    bucket_suffix = prefix.lower().replace("_", "-")
    print(f"\n>>> [{topo['name']} | {wl['name']}] deploying {topo['replicas']}x ({topo['cpu']}/{topo['mem']}) ...")
    pods = harness.clean_deploy(topo, bucket_suffix)
    pfs, pod_ports = harness.start_pod_pfs(pods)
    try:
        before_pods, before_errs = harness.scrape_pods(pod_ports)
        before_agg = aggregate_pods(before_pods)
        samples = [{"t": 0.0, "per_pod": before_pods, "agg": before_agg}]
        scrape_errs = list(before_errs)
        stop_evt = threading.Event()
        mid_holder = {}
        prof_holder = {}
        t_start_wall = time.monotonic()

        def sampler():
            idx = 0
            while not stop_evt.wait(1.0):
                idx += 1
                t_now = time.monotonic() - t_start_wall
                pp, errs = harness.scrape_pods(pod_ports)
                scrape_errs.extend(errs)
                # Counters are summed over pods, so a missing pod would skew every rate.
                if not errs:
                    samples.append({"t": t_now, "per_pod": pp, "agg": aggregate_pods(pp)})
                if idx == max(3, int((wl["warmup_s"] + wl["duration_s"]) * 0.45)) and "docker_stats" not in mid_holder:
                    mid_holder["docker_stats"] = harness.docker_stats_snapshot()
                    try:
                        mid_holder["gos3mock_stats"] = harness.ctrl_req("GET", "/admin/stats")
                    except Exception as exc:
                        mid_holder["gos3mock_stats_err"] = str(exc)

        def bg_pprof():
            if not want_pprof:
                return
            target_cold = wl["actors"] - 100 if wl["hot_actors"] >= wl["actors"] else 0
            deadline = time.monotonic() + (wl["warmup_s"] + 1.5 if target_cold > 0 else 2.5)
            while time.monotonic() < deadline and not stop_evt.is_set():
                if target_cold > 0 and samples:
                    if samples[-1]["agg"]["reopens"].get("from_cold", 0.0) >= target_cold:
                        time.sleep(1.0)
                        break
                time.sleep(0.5)
            if not stop_evt.is_set():
                prof_holder["pprof"] = harness.collect_pprof(pod_ports, prefix, seconds=8)

        st = threading.Thread(target=sampler, daemon=True)
        pt = threading.Thread(target=bg_pprof, daemon=True)
        st.start()
        pt.start()
        try:
            lg = harness.run_loadgen(wl, prefix)
        finally:
            total_wall_s = time.monotonic() - t_start_wall
            stop_evt.set()
            st.join(timeout=10)
            pt.join(timeout=35)

        after_pods, after_errs = harness.scrape_pods(pod_ports)
        after_agg = aggregate_pods(after_pods)
        scrape_errs.extend(after_errs)
        if not after_errs:
            samples.append({"t": total_wall_s, "per_pod": after_pods, "agg": after_agg})
        d = diff_agg(before_agg, after_agg)
        denom = float(lg["ok_200"]) if lg.get("ok_200", 0) > 0 else 1.0
        steady = compute_steady_summary(
            samples, total_wall_s, wl["duration_s"], topo,
            lg.get("warmup_elapsed_s"), lg.get("measure_elapsed_s"),
        )
        ops = steady_ops(steady, lg)
        health = harness.pod_health()
        failures = run_failures(lg, health, wl)
        if ops is None:
            failures.append("no steady-state store rates")
            ops = {"puts_per_op": None, "gets_per_op": None, "lists_per_op": None, "projected_cost": None}
        try:
            final_mock = harness.ctrl_req("GET", "/admin/stats")
        except Exception as exc:
            final_mock = {"error": str(exc)}
        if "docker_stats" not in mid_holder:
            mid_holder["docker_stats"] = harness.docker_stats_snapshot()

        total_cpu = topo["replicas"] * topo["cpu_cores"]
        res = {
            "status": "failed" if failures else "ok",
            "failures": failures,
            "topology": topo["name"],
            "workload": wl["name"],
            "total_cpu": total_cpu,
            "total_mem_gib": round(topo["replicas"] * topo["mem_gib"], 2),
            "loadgen": lg,
            "rps_per_vcpu": round(lg["achieved_rps"] / total_cpu, 2) if total_cpu > 0 else 0.0,
            "total_wall_s": round(total_wall_s, 2),
            **ops,
            # The whole run, including warmup and verification.
            "store_delta": d,
            "whole_wall_projected_cost": proj_costs(d["puts"] / denom, d["gets"] / denom, d["lists"] / denom),
            "steady": steady,
            "health": health,
            "docker_stats": mid_holder.get("docker_stats", []),
            "gos3mock_mid": mid_holder.get("gos3mock_stats", {}),
            "gos3mock_end": final_mock,
            "scrape_errors": scrape_errs,
        }
        if prof_holder.get("pprof"):
            res["pprof"] = prof_holder["pprof"]
        cost = f"${ops['projected_cost']['s3_usd_per_m']:.2f}" if ops["projected_cost"] else "n/a"
        print(
            f"    {'FAILED' if failures else 'OK'}  rps={lg['achieved_rps']:,.1f} ({res['rps_per_vcpu']:,.1f}/vCPU) "
            f"err={lg['error_rate_pct']:.2f}% 429={lg['status_429']} "
            f"r50={lg['read_p50_ms']:.2f}ms w50={lg['write_p50_ms']:.1f}ms p99={lg['p99_ms']:.1f}ms "
            f"cpu={steady.get('cpu_pct_of_cluster', 0):.1f}% rssPod={steady.get('peak_rss_pod_mib', 0):.0f}Mi "
            f"band={steady.get('peak_eviction_band', 0)} put/s={steady.get('puts_per_s', 0):.0f} "
            f"restarts={health['restart_count_total']} oom={health['oom_kills']} verify={lg['verify_ok']} "
            f"$/M={cost}"
        )
        for failure in failures:
            print(f"      - {failure}")
        return res
    finally:
        harness.stop_pfs(pfs)


def save_atomic(path, data):
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(data, f, indent=2)
    os.replace(tmp, path)


def print_listing():
    print("Topologies:")
    for t in TOPOLOGIES:
        tot_cpu = t["replicas"] * t["cpu_cores"]
        tot_mem = t["replicas"] * t["mem_gib"]
        extra = f" env={t['env']}" if t["env"] else ""
        print(f"  - {t['name']:<16} {t['replicas']}x ({t['cpu']}/{t['mem']}) = {tot_cpu:.2f} vCPU / {tot_mem:.2f} GiB [{t['group']}]{extra}")
    print("\nWorkloads:")
    for w in WORKLOADS:
        rps = "sat" if w["rps"] <= 0 else f"{w['rps']} RPS"
        print(f"  - {w['name']:<18} {round(w['read_ratio']*100)}/{round((1-w['read_ratio'])*100)} R/W, {w['dist']}, {w['actors']} actors, {rps}, c={w['concurrency']}, {w['duration_s']}s")


def main(argv=None):
    parser = argparse.ArgumentParser(description="Run godo Kubernetes deployment sizing matrix.")
    parser.add_argument("--cluster-env", help="JSON with cluster_name, kube_ctx, kubeconfig, address, loadgen_bin, godo_image")
    parser.add_argument("--out", help="Output JSON path")
    parser.add_argument("--topologies", default="", help="Comma-separated topology names")
    parser.add_argument("--workloads", default="", help="Comma-separated workload names")
    parser.add_argument("--resume", action="store_true")
    parser.add_argument("--no-pprof", action="store_true")
    parser.add_argument("--list", action="store_true", help="List topologies and workloads and exit")
    args = parser.parse_args(argv)

    if args.list:
        print_listing()
        return 0
    if not args.cluster_env or not args.out:
        parser.error("--cluster-env and --out are required unless --list is set")

    with open(args.cluster_env, "r", encoding="utf-8") as f:
        env_cfg = json.load(f)

    by_topo = {t["name"]: t for t in TOPOLOGIES}
    by_wl = {w["name"]: w for w in WORKLOADS}
    if args.topologies:
        wanted_t = [x.strip() for x in args.topologies.split(",") if x.strip()]
        missing_t = [x for x in wanted_t if x not in by_topo]
        if missing_t:
            raise ValueError(f"unknown topologies: {', '.join(missing_t)}")
        topos = [by_topo[x] for x in wanted_t]
    else:
        topos = list(TOPOLOGIES)

    if args.workloads:
        wanted_w = [x.strip() for x in args.workloads.split(",") if x.strip()]
        missing_w = [x for x in wanted_w if x not in by_wl]
        if missing_w:
            raise ValueError(f"unknown workloads: {', '.join(missing_w)}")
        wls = [by_wl[x] for x in wanted_w]
    else:
        wls = list(WORKLOADS)

    os.makedirs(os.path.dirname(os.path.abspath(args.out)), exist_ok=True)
    if args.resume and os.path.exists(args.out):
        with open(args.out, "r", encoding="utf-8") as f:
            results = json.load(f)
    else:
        results = {
            "meta": {
                "timestamp": datetime.datetime.now(datetime.timezone.utc).isoformat(),
                "commit": env_cfg.get("commit", ""),
                "cluster_name": env_cfg["cluster_name"],
                "net_profile": S3_SAME_REGION,
                "base_env": BASE_ENV,
                "topologies": TOPOLOGIES,
                "workloads": WORKLOADS,
            },
            "runs": {},
        }

    harness = Harness(env_cfg)
    bad = []
    try:
        for topo in topos:
            results["runs"].setdefault(topo["name"], {})
            for wl in wls:
                done = results["runs"][topo["name"]].get(wl["name"], {})
                # Files from before "failures" was recorded marked every run ok.
                if args.resume and done.get("status") == "ok" and "failures" in done:
                    print(f"--- skipping completed {topo['name']}.{wl['name']}")
                    continue
                want_pprof = (not args.no_pprof) and (topo["name"] in PPROF_TOPOLOGIES) and (wl["name"] in PPROF_WORKLOADS)
                try:
                    entry = run_one(harness, topo, wl, want_pprof)
                except Exception as exc:
                    health = harness.pod_health()
                    print(f"    FAIL [{topo['name']} | {wl['name']}]: {exc} health={health}")
                    entry = {
                        "status": "error",
                        "topology": topo["name"],
                        "workload": wl["name"],
                        "error": str(exc),
                        "health": health,
                    }
                if entry["status"] != "ok":
                    reason = entry.get("error") or "; ".join(entry["failures"])
                    bad.append(f"{topo['name']}.{wl['name']} [{entry['status']}]: {reason}")
                results["runs"][topo["name"]][wl["name"]] = entry
                save_atomic(args.out, results)
    finally:
        harness.stop_ctrl_pf()
    print(f"\nSaved results to {args.out}")
    if bad:
        print(f"\n{len(bad)} run(s) did not pass:")
        for line in bad:
            print(f"  - {line}")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
