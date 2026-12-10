"""Require explicit review of serving schema and API dependency boundaries."""
import hashlib
import json
from pathlib import Path
import re

ROOT=Path(__file__).resolve().parents[2]


def inventory():
    main=(ROOT/'crates/tn12-indexer-api/src/main.rs').read_text()
    routes=main.split('fn build_router(state: AppState)',1)[1].split('/// Array-valued raw read routes',1)[0]
    coverage=(ROOT/'crates/tn12-indexer-api/src/shadow.rs').read_text().split('fn fresh_dev_read_route',1)[1].split('fn unavailable()',1)[0]
    migrations=hashlib.sha256()
    for path in sorted((ROOT/'crates/tn12-indexer-db/migrations').glob('*.sql')):
        migrations.update(path.name.encode());migrations.update(path.read_bytes())
    return {'public_schema':'all public tables at the recorded migration digest',
            'migration_sha256':migrations.hexdigest(),
            'routes':sorted(set(re.findall(r'\.route\(\s*"([^"]+)"',routes))),
            'coverage_policy_sha256':hashlib.sha256(coverage.encode()).hexdigest(),
            'extra_evidence':{'shadow_v2.acceptance_events':'all acceptance coverage',
                              'shadow_v2.steps':'only retained genesis bodies referenced by covenants'},
            'excluded':['canonical undo','canonical journal','unrelated transport bodies']}


if __name__=='__main__':
    expected=json.loads((ROOT/'docs/architecture/serving-inventory.json').read_text())
    if expected!=inventory():
        raise SystemExit('Serving API/schema boundary changed: review and update serving-inventory.json')
    print('Serving schema, routes and completeness dependency inventory verified')
