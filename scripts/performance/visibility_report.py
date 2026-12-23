#!/usr/bin/env python3
"""Summarize node-to-public-query observations without hiding incomplete work.

Input is JSONL from one monotonic clock domain:
  {"kind":"accepted","txid":"...","at_ms":1000}
  {"kind":"visible","txid":"...","at_ms":1500,"verified":true}
  {"kind":"queue","at_ms":1000,"pending":12,"oldest_age_ms":300}
  {"kind":"storage","at_ms":1000,"database_bytes":123,"wal_bytes":456}

Emit visible only after the expected balance/order effects are verified through
the public endpoint. HTTP 200, TX-sync receipts and block timestamps are not
visibility or node-observed acceptance. Reorg/reacceptance runs use a fresh
acceptance cohort; reusing a txid within one cohort is rejected.
"""
import argparse
import json
import math
from pathlib import Path


def number(value, name):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value < 0:
        raise ValueError(f"invalid {name}")
    return value


def percentile(values, fraction):
    if not values:
        return None
    return sorted(values)[math.ceil(len(values) * fraction) - 1]


def report(events, min_duration_ms=3_600_000):
    accepted, visible, queues, storage = {}, {}, [], []
    last = -1
    for event in events:
        at = number(event.get("at_ms"), "at_ms")
        if at < last:
            raise ValueError("observations must use one ordered monotonic clock")
        last = at
        kind = event.get("kind")
        if kind in ("accepted", "visible"):
            txid = event.get("txid")
            if not isinstance(txid, str) or not txid:
                raise ValueError("missing txid")
            if kind == "accepted":
                if txid in accepted:
                    raise ValueError("duplicate acceptance; separate reacceptance cohorts")
                accepted[txid] = at
            else:
                if txid not in accepted:
                    raise ValueError("visibility has no node acceptance observation")
                if event.get("verified") is not True:
                    raise ValueError("visibility requires verified public balance/order effects")
                visible.setdefault(txid, at)
        elif kind == "queue":
            for field in ("pending", "oldest_age_ms"):
                number(event.get(field), field)
            queues.append(event)
        elif kind == "storage":
            for field in ("database_bytes", "wal_bytes"):
                number(event.get(field), field)
            storage.append(event)
        else:
            raise ValueError(f"unknown observation kind: {kind}")
    latencies = [visible[t] - at for t, at in accepted.items() if t in visible]
    unresolved = sorted(set(accepted) - set(visible))
    # Censored observations are infinity for the overall objective. Also show
    # resolved-only timings, but never let their denominator hide missing work.
    all_latencies = latencies + [math.inf] * len(unresolved)
    p95, p99 = (percentile(all_latencies, p) for p in (0.95, 0.99))
    duration = queues[-1]["at_ms"] - queues[0]["at_ms"] if len(queues) > 1 else 0
    last_observation = max((*accepted.values(), *visible.values()), default=0)
    covered = bool(accepted) and len(queues) > 1 and queues[0]["at_ms"] <= min(accepted.values()) and queues[-1]["at_ms"] >= last_observation
    nongrowing = covered and duration >= min_duration_ms and queues[-1]["pending"] <= queues[0]["pending"] and queues[-1]["oldest_age_ms"] <= queues[0]["oldest_age_ms"]
    def finite(value):
        return value if value is not None and math.isfinite(value) else None
    return {
        "accepted": len(accepted), "visible": len(visible), "unresolved": unresolved,
        "p95_ms": finite(p95), "p99_ms": finite(p99),
        "resolved_only_p95_ms": percentile(latencies, 0.95),
        "outliers_over_2s": [{"txid": t, "latency_ms": visible[t] - at}
                             for t, at in accepted.items() if t in visible and visible[t] - at >= 2000],
        "queue_observation_ms": duration,
        "queue_endpoint_gate": nongrowing,
        "storage_first": storage[0] if storage else None,
        "storage_last": storage[-1] if storage else None,
        "latency_and_endpoint_gate": bool(accepted) and not unresolved and p95 < 2000 and nongrowing,
        "qualification": "Additional sustained-queue analysis, workload identity, clock/poll uncertainty and live evidence are required.",
    }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("observations", type=Path)
    args = parser.parse_args()
    with args.observations.open() as stream:
        result = report(json.loads(line) for line in stream if line.strip())
    print(json.dumps(result, indent=2, allow_nan=False))


if __name__ == "__main__":
    main()
