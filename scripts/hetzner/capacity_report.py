#!/usr/bin/env python3
"""Read-only evidence capacity and repair inventory; never delete or change jobs."""
import argparse
import json
import os
import time
from pathlib import Path


def trend(current, previous):
    if previous is None:
        return {'status': 'baseline_required'}
    if any(current.get(k) != previous.get(k) for k in ('instance_id','database')):
        return {'status': 'different_dataset'}
    seconds = current['captured_at'] - previous['captured_at']
    if seconds < 600:
        return {'status': 'observation_too_short', 'window_seconds': seconds}
    growth = current['retained_bytes'] - previous['retained_bytes']
    remaining = max(0, current['max_retained_bytes'] - current['retained_bytes'])
    if growth <= 0:
        return {'status': 'no_positive_growth', 'window_seconds': seconds, 'growth_bytes': growth}
    rate = growth / seconds
    return {'status': 'estimated', 'window_seconds': seconds, 'growth_bytes': growth,
            'bytes_per_day': rate * 86400, 'seconds_to_evidence_limit': remaining / rate}


def collect(connection):
    with connection.transaction():
        connection.execute('SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY')
        connection.execute("SET LOCAL statement_timeout='5s'")
        connection.execute("SET LOCAL lock_timeout='1s'")
        row=connection.execute('SELECT current_database(),i.instance_id::text,c.retained_bytes,c.max_retained_bytes FROM shadow_v2.identity i CROSS JOIN shadow_v2.control c WHERE c.singleton').fetchone()
        report=dict(zip(('database','instance_id','retained_bytes','max_retained_bytes'),row))
        report['captured_at']=time.time()
        report['database_bytes']=connection.execute('SELECT pg_database_size(current_database())').fetchone()[0]
        report['relations']=[dict(zip(('schema','table','bytes'),r)) for r in connection.execute('SELECT schemaname,relname,pg_total_relation_size(relid) FROM pg_stat_user_tables ORDER BY pg_total_relation_size(relid) DESC LIMIT 20')]
        report['repair']=[dict(zip(('state','error_kind','jobs','max_attempts','max_consecutive_failures'),r)) for r in connection.execute('SELECT state,error_kind,count(*),max(attempts),max(consecutive_failures) FROM shadow_v2.history_jobs GROUP BY state,error_kind ORDER BY count(*) DESC')]
        report['remaining_evidence_bytes']=max(0,report['max_retained_bytes']-report['retained_bytes'])
        report['evidence_fraction_used']=report['retained_bytes']/report['max_retained_bytes']
        return report


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--previous',type=Path,help='Earlier report from this same dataset, at least ten minutes old')
    args=parser.parse_args()
    import psycopg
    with psycopg.connect(os.environ['SHADOW_DATABASE_URL'],autocommit=True) as connection:
        result=collect(connection)
    result['trend']=trend(result,json.loads(args.previous.read_text()) if args.previous else None)
    print(json.dumps(result,indent=2))

if __name__=='__main__':main()
