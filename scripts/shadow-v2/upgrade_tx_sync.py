"""Explicit queue-only upgrade; requires the exact existing V2 instance identity."""
import argparse
import os
from pathlib import Path
import psycopg


def upgrade(dsn, expected_instance):
    with psycopg.connect(dsn) as db:
        db.execute("SET LOCAL lock_timeout='5s'")
        db.execute("SET LOCAL statement_timeout='30s'")
        identity = db.execute('SELECT network,instance_id::text FROM shadow_v2.identity').fetchone()
        if identity != ('testnet-10', expected_instance):
            raise ValueError('V2 network or instance identity mismatch')
        db.execute('SELECT epoch FROM shadow_v2.control FOR UPDATE')
        path = Path(__file__).resolve().parents[2] / 'crates/tn12-indexer-db/shadow-migrations/003_tx_sync.sql'
        db.execute(path.read_text())


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--instance-id', required=True)
    args = parser.parse_args()
    upgrade(os.environ['SHADOW_DATABASE_URL'], args.instance_id)
    print('V2 transaction sync queue installed; canonical state unchanged')
