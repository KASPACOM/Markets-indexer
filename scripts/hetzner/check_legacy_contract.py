#!/usr/bin/env python3
"""Compare declared routes and query shapes; this does not prove data parity."""
import argparse
import hashlib
import json
from pathlib import Path
import re


def inventory(source):
    main = source[source.index('async fn main'):source.index('async fn swagger_redirect')]
    routes = sorted(re.findall(r'\.route\(\s*"([^"\n]+)"\s*,\s*(get|post)\((\w+)', main))
    queries = {name: re.sub(r'\s+', ' ', re.sub(r'//[^\n]*', '', body)).strip()
               for name, body in re.findall(r'struct (\w*(?:Query|Params))\s*\{(.*?)\n\}', source, re.S)}
    return {'routes': routes, 'query_shapes': queries}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--legacy', required=True)
    parser.add_argument('--candidate', default='crates/tn12-indexer-api/src/main.rs')
    parser.add_argument('--output', required=True)
    args = parser.parse_args()
    old, new = Path(args.legacy).read_text(), Path(args.candidate).read_text()
    a, b = inventory(old), inventory(new)
    missing = [r for r in a['routes'] if r not in b['routes']]
    changed = [n for n, body in a['query_shapes'].items() if b['query_shapes'].get(n) != body]
    passed = not missing and not changed
    report = {'passed': passed, 'scope': 'route declarations and query parsing shapes only; middleware, data and performance need separate proof',
              'legacy_sha256': hashlib.sha256(old.encode()).hexdigest(),
              'candidate_sha256': hashlib.sha256(new.encode()).hexdigest(),
              'legacy_route_count': len(a['routes']), 'query_shape_count': len(a['query_shapes']),
              'missing_routes': missing, 'changed_queries': changed, 'inventory': b}
    Path(args.output).write_text(json.dumps(report, indent=2)+'\n')
    print(json.dumps({k:v for k,v in report.items() if k != 'inventory'}))
    return 0 if passed else 1


if __name__ == '__main__': raise SystemExit(main())
