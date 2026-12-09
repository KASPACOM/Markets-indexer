#!/usr/bin/env python3
"""Check V2 readiness and progress; Prometheus owns incident paging."""
import json
import sys
import urllib.request
import urllib.error
import time

BASE = 'https://tn10-indexer.kaspa.com'
REST = 'https://tn10-node.kaspa.com/rest/info/health'


def assess(api, source):
    if api.get('ready') is not True:
        raise ValueError('V2 is not ready: ' + str(api.get('reason')))
    age = api.get('sourceAgeSeconds')
    if not isinstance(age, (int, float)) or not -5 <= age <= 60:
        raise ValueError('V2 source validation is stale or missing')
    checkpoint = api.get('checkpointBlueScore')
    if not isinstance(checkpoint, int):
        raise ValueError('V2 checkpoint is missing')
    servers = source.get('kaspadServers') or []
    tip = max(int(s['blueScore']) for s in servers)
    raw_tip = int(source['database']['blueScore'])
    if tip - raw_tip > 3000:
        raise ValueError('TN10 source REST is behind by more than 3000 scores')
    gap = tip - checkpoint
    if gap > 3000:
        raise ValueError(f'V2 checkpoint is behind by {gap} scores')
    return f'TN10_INDEXER_OK generation={api.get("generation")} gapScores={gap} scope={api.get("historySource")}'


def main():
    try:
        def fetch(url):
            for attempt in range(4):
                try:
                    with urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "MarketsIndexerHealth/2", "Accept": "application/json"}), timeout=12) as response:
                        return json.load(response)
                except urllib.error.HTTPError as error:
                    if error.code != 503 or attempt == 3:
                        raise
                    time.sleep(1)
        print(assess(fetch(BASE + '/readyz'), fetch(REST)))
        return 0
    except Exception as error:
        print(f'TN10_INDEXER_DEGRADED {error}', file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
