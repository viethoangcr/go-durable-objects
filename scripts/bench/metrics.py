"""Prometheus metric scraping, diffing, percentiles, and cloud cost projection."""

import math
import re
import urllib.request

METRIC_LINE_RE = re.compile(
    r'^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+]?[0-9]*\.?[0-9]+(?:[eE][-+]?[0-9]+)?)$'
)
LABEL_RE = re.compile(r'([a-zA-Z_][a-zA-Z0-9_]*)="([^"]*)"')

DEFAULT_PRICING = {
    "r2": {"class_a": 4.50, "class_b": 0.36},
    "s3": {"class_a": 5.00, "class_b": 0.40},
    "az": {"class_a": 6.50, "class_b": 0.50},
}


def empty_totals():
    """Return a zero-initialized metrics accumulator."""
    return {
        "puts": 0.0,
        "gets": 0.0,
        "lists": 0.0,
        "deletes": 0.0,
        "other_ops": 0.0,
        "bytes_out": 0.0,
        "bytes_in": 0.0,
        "by_purpose": {},
        "clock_skew_max": 0.0,
        "goroutines": 0.0,
        "open_fds": 0.0,
        "journal_group_sum": 0.0,
        "journal_group_count": 0.0,
        "journal_seal_sum": 0.0,
        "journal_seal_count": 0.0,
        "wb_dirty_actors": 0.0,
        "wb_oldest_unpublished_s": 0.0,
    }


def parse_metrics_text(text, totals=None):
    """Parse Prometheus exposition text into totals (accumulating if provided)."""
    if totals is None:
        totals = empty_totals()
    for line in text.splitlines():
        if not line or line.startswith("#"):
            continue
        m = METRIC_LINE_RE.match(line)
        if not m:
            continue
        name, lbl_str, val_str = m.groups()
        val = float(val_str)
        labels = dict(LABEL_RE.findall(lbl_str)) if lbl_str else {}
        if name == "godo_store_requests_total":
            op = labels.get("operation", "")
            purpose = labels.get("purpose", "unknown")
            key = f"{op}:{purpose}"
            totals["by_purpose"][key] = totals["by_purpose"].get(key, 0.0) + val
            if op in ("put_absent", "put_match", "put_snapshot", "put"):
                totals["puts"] += val
            elif op in ("get", "open"):
                totals["gets"] += val
            elif op in ("list", "walk"):
                totals["lists"] += val
            elif op == "delete":
                totals["deletes"] += val
            else:
                totals["other_ops"] += val
        elif name == "godo_store_bytes_total":
            if labels.get("direction") in ("write", "out", "put"):
                totals["bytes_out"] += val
            else:
                totals["bytes_in"] += val
        elif name == "godo_clock_skew_seconds":
            totals["clock_skew_max"] = max(totals["clock_skew_max"], abs(val))
        elif name == "go_goroutines":
            totals["goroutines"] += val
        elif name == "process_open_fds":
            totals["open_fds"] += val
        elif name == "godo_journal_group_size_sum":
            totals["journal_group_sum"] += val
        elif name == "godo_journal_group_size_count":
            totals["journal_group_count"] += val
        elif name == "godo_journal_seal_entries_sum":
            totals["journal_seal_sum"] += val
        elif name == "godo_journal_seal_entries_count":
            totals["journal_seal_count"] += val
        elif name == "godo_write_behind_dirty_actors":
            totals["wb_dirty_actors"] += val
        elif name == "godo_write_behind_oldest_unpublished_seconds":
            totals["wb_oldest_unpublished_s"] = max(totals["wb_oldest_unpublished_s"], val)
    return totals


def scrape_metrics(pod_ports):
    """Scrape and sum Prometheus /metrics across all forwarded godo pod ports."""
    totals = empty_totals()
    for port in pod_ports.values():
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=10) as resp:
            text = resp.read().decode("utf-8", errors="replace")
        parse_metrics_text(text, totals)
    return totals


def diff_metrics(before, after):
    """Compute counter deltas and histogram averages between two scrapes."""
    out = {
        "puts": round(after["puts"] - before["puts"], 2),
        "gets": round(after["gets"] - before["gets"], 2),
        "lists": round(after["lists"] - before["lists"], 2),
        "deletes": round(after["deletes"] - before["deletes"], 2),
        "bytes_out": round(after["bytes_out"] - before["bytes_out"], 1),
        "bytes_in": round(after["bytes_in"] - before["bytes_in"], 1),
        "by_purpose": {},
    }
    all_keys = set(before["by_purpose"]) | set(after["by_purpose"])
    for key in sorted(all_keys):
        d = after["by_purpose"].get(key, 0.0) - before["by_purpose"].get(key, 0.0)
        if d > 0:
            out["by_purpose"][key] = round(d, 2)
    jg_cnt = after["journal_group_count"] - before["journal_group_count"]
    if jg_cnt > 0:
        out["avg_journal_group_size"] = round(
            (after["journal_group_sum"] - before["journal_group_sum"]) / jg_cnt, 2
        )
    js_cnt = after["journal_seal_count"] - before["journal_seal_count"]
    if js_cnt > 0:
        out["avg_journal_seal_entries"] = round(
            (after["journal_seal_sum"] - before["journal_seal_sum"]) / js_cnt, 2
        )
    return out


def percentile(samples, p):
    """Return nearest-rank percentile p in [0, 1] rounded to 2 decimals."""
    if not samples:
        return 0.0
    s = sorted(samples)
    idx = min(len(s) - 1, max(0, int(math.ceil(p * len(s))) - 1))
    return round(s[idx], 2)


def proj_costs(puts_per_op, gets_per_op, lists_per_op=0.0, pricing=None):
    """Project USD per 1M operations across R2, S3, and Azure Blob."""
    rates = pricing or DEFAULT_PRICING
    class_a = puts_per_op + lists_per_op
    return {
        "r2_usd_per_m": round(class_a * rates["r2"]["class_a"] + gets_per_op * rates["r2"]["class_b"], 2),
        "s3_usd_per_m": round(class_a * rates["s3"]["class_a"] + gets_per_op * rates["s3"]["class_b"], 2),
        "az_usd_per_m": round(class_a * rates["az"]["class_a"] + gets_per_op * rates["az"]["class_b"], 2),
    }
