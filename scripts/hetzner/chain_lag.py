#!/usr/bin/env python3
"""Read-only DEV chain lag probe; independent of writer/source-check freshness."""
import argparse
import json
import math
import os
from pathlib import Path
import subprocess
import time
from node_head import observe

SOURCE = os.environ.get('MARKETS_NODE_JSON_RPC', 'ws://65.108.107.30:18210')
SQL = """
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
SET LOCAL lock_timeout = '1s';
SELECT json_build_object(
 'retained_bytes', c.retained_bytes,
 'max_retained_bytes', c.max_retained_bytes,
 'ingestion_score', c.checkpoint_score,
 'ingestion_ms', b.timestamp_ms,
 'serving_score', s.checkpoint_score,
 'serving_ms', s.checkpoint_ms)
FROM shadow_v2.control c
LEFT JOIN blocks b ON b.hash=c.checkpoint_hash AND b.is_chain_block
LEFT JOIN shadow_v2.serving s ON true;
COMMIT;
"""


def number(value):
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise ValueError('missing or invalid chain observation')
    return value


def observations(checkpoints, source, now):
    tip = number(source['score'])
    source_ms = number(source['timestamp_ms'])
    if not -5 <= now - source_ms / 1000 <= 60:
        raise ValueError('node head observation is stale')
    result = []
    for stage in ('ingestion', 'serving'):
        checkpoint_ms = number(checkpoints[stage + '_ms'])
        score = number(checkpoints[stage + '_score'])
        if score > tip:
            raise ValueError('checkpoint is ahead of observed node head')
        if checkpoint_ms / 1000 > now + 5:
            raise ValueError('checkpoint timestamp is in the future')
        result.extend([
            f'markets_chain_lag_seconds{{stage="{stage}"}} {max(0, (source_ms - checkpoint_ms) / 1000)}',
            f'markets_chain_lag_score_steps{{stage="{stage}"}} {max(0, tip - score)}',
        ])
    return result


def collect_checkpoints():
    completed = subprocess.run(
        ['docker', 'exec', '-i', 'markets-postgres', 'psql', '-X', '-qAt', '-v', 'ON_ERROR_STOP=1',
         '-U', 'markets_admin', '-d', 'markets_v2'],
        input=SQL, capture_output=True, text=True, timeout=6, check=True)
    return json.loads(completed.stdout)


def capacity_metrics(checkpoints, now):
    used, maximum = checkpoints['retained_bytes'], checkpoints['max_retained_bytes']
    if type(used) is not int or type(maximum) is not int or maximum <= 0 or not 0 <= used <= maximum:
        raise ValueError('invalid capacity accounting')
    return [f'shadow_retained_evidence_bytes {used}',
            f'shadow_max_retained_evidence_bytes {maximum}',
            f'markets_capacity_probe_checked_at_seconds {int(now)}']


def write_metrics(path, lines):
    path = Path(path)
    temporary = path.with_name(path.name + f'.{os.getpid()}.tmp')
    try:
        temporary.write_text('\n'.join(lines) + '\n')
        temporary.chmod(0o644)
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--metrics-file', required=True)
    args = parser.parse_args()
    # A timeout or process death must not leave the previous success exposed.
    write_metrics(args.metrics_file, [
        'markets_lag_probe_success 0',
        f'markets_lag_probe_checked_at_seconds {int(time.time())}',
    ])
    capacity = []
    try:
        checkpoints = collect_checkpoints()
        capacity = capacity_metrics(checkpoints, time.time())
        # Capacity remains observable during an independent node RPC failure.
        write_metrics(args.metrics_file, [
            'markets_lag_probe_success 0',
            f'markets_lag_probe_checked_at_seconds {int(time.time())}', *capacity])
        lines = observations(checkpoints, observe(SOURCE), time.time())
        success = 1
    except Exception as error:
        # Do not export old lag values or secret-bearing exception messages.
        lines, success = [], 0
        print('Chain lag measurement failed: ' + type(error).__name__, flush=True)
    write_metrics(args.metrics_file, [
        f'markets_lag_probe_success {success}',
        f'markets_lag_probe_checked_at_seconds {int(time.time())}', *capacity, *lines])
    return 0 if success else 1


if __name__ == '__main__':
    raise SystemExit(main())
