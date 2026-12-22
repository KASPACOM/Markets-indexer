#!/usr/bin/env python3
"""Read-only DEV chain lag probe; independent of writer/source-check freshness."""
import argparse
import json
import math
import os
from pathlib import Path
import subprocess
import time
import urllib.request

SOURCE = 'https://tn10-node.kaspa.com/rest/info/health'
SQL = """
BEGIN TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
SET LOCAL lock_timeout = '1s';
SELECT json_build_object(
 'ingestion_score', c.checkpoint_score,
 'ingestion_ms', b.timestamp_ms,
 'serving_score', s.checkpoint_score,
 'serving_ms', s.checkpoint_ms,
 'retained_bytes', c.retained_bytes,
 'max_retained_bytes', c.max_retained_bytes)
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
    servers = [s for s in source['kaspadServers'] if s.get('isSynced') is True]
    tip = max(number(s['blueScore']) for s in servers)
    database = source['database']
    source_score = number(database['blueScore'])
    source_ms = number(database['acceptedTxBlockTime'])
    if database.get('isSynced') is not True or not -5 <= now - source_ms / 1000 <= 60 or not 0 <= tip - source_score <= 100:
        raise ValueError('source chain observation is stale or unsynced')
    result = []
    for stage in ('ingestion', 'serving'):
        checkpoint_ms = number(checkpoints[stage + '_ms'])
        score = number(checkpoints[stage + '_score'])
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


def capacity_metrics(checkpoints):
    retained = checkpoints["retained_bytes"]
    maximum = checkpoints["max_retained_bytes"]
    if type(retained) is not int or type(maximum) is not int or not 0 <= retained <= maximum or maximum <= 0:
        raise ValueError("invalid capacity observation")
    return [f"shadow_retained_evidence_bytes {retained}",
            f"shadow_max_retained_evidence_bytes {maximum}",
            f"markets_capacity_probe_checked_at_seconds {int(time.time())}"]


def collect(checkpoints):
    request = urllib.request.Request(SOURCE, headers={'User-Agent': 'MarketsChainLag/1', 'Accept': 'application/json'})
    with urllib.request.urlopen(request, timeout=8) as response:
        source = json.loads(response.read(65537))
    return observations(checkpoints, source, time.time())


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
        capacity = capacity_metrics(checkpoints)
        # Capacity remains observable even if the external source fails or hangs.
        write_metrics(args.metrics_file, [
            'markets_lag_probe_success 0',
            f'markets_lag_probe_checked_at_seconds {int(time.time())}', *capacity])
        lines = collect(checkpoints)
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
