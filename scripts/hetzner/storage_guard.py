#!/usr/bin/env python3
"""Stop the DEV writer/API on disk pressure; never delete chain evidence."""
import argparse
import json
import os
import time
from pathlib import Path
import shutil
import subprocess
import sys

GIB = 1024 ** 3


def decision(total, free, minimum_free_gib=250, maximum_used_percent=80):
    if total <= 0 or free < 0 or free > total:
        raise ValueError('invalid filesystem observation')
    if minimum_free_gib < 1 or not 1 <= maximum_used_percent <= 95:
        raise ValueError('invalid storage limits')
    return free >= minimum_free_gib * GIB and (total - free) * 100 <= total * maximum_used_percent


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument('--path', default='/srv/markets-indexer/postgres')
    p.add_argument('--minimum-free-gib', type=int, default=250)
    p.add_argument('--maximum-used-percent', type=int, default=80)
    p.add_argument('--enforce', action='store_true')
    p.add_argument('--metrics-file', help='Atomic Prometheus textfile output')
    args = p.parse_args()
    try:
        path = Path(args.path)
        if not path.is_dir():
            raise ValueError('data directory missing')
        usage = shutil.disk_usage(path)
        safe = decision(usage.total, usage.free, args.minimum_free_gib, args.maximum_used_percent)
        result = {'safe': safe, 'free_bytes': usage.free, 'total_bytes': usage.total}
    except (OSError, ValueError) as error:
        safe = False
        result = {'safe': False, 'reason': str(error)}
    if args.metrics_file:
        try:
            metrics = Path(args.metrics_file)
            temporary = metrics.with_name(metrics.name + f'.{os.getpid()}.tmp')
            lines = [f'markets_storage_safe {int(safe)}', f'markets_storage_checked_at_seconds {int(time.time())}']
            for field in ('free_bytes', 'total_bytes'):
                if field in result:
                    lines.append(f'markets_storage_{field} {result[field]}')
            temporary.write_text('\n'.join(lines) + '\n')
            temporary.chmod(0o644)
            temporary.replace(metrics)
        except OSError as error:
            # Telemetry failure must never bypass the storage interlock.
            result['metrics_error'] = str(error)
    print(json.dumps(result), flush=True)
    if not safe and args.enforce:
        # Fixed service names, no shell or caller-supplied command. Stopped units
        # do not restart automatically, even if a later check finds free space.
        subprocess.run(['systemctl', 'stop', 'markets-writer.service', 'markets-api.service'], check=True, timeout=60)
    return 0 if safe else 1


if __name__ == '__main__':
    sys.exit(main())
