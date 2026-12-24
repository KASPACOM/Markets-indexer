"""Hosted disposable database fixture for the actual capture SQL and merger."""
import importlib.util
import json
from pathlib import Path
import subprocess
import sys


def run(container):
    root = Path(__file__).parent
    spec = importlib.util.spec_from_file_location('capture', root / 'capture-preservation.py')
    capture = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(capture)
    from preservation import inventory

    def sql(statement):
        return subprocess.check_output(['docker', 'exec', '-i', container, 'psql', '-XqAt',
                                        '-U', 'postgres', '-v', 'ON_ERROR_STOP=1'],
                                       input=statement, text=True, timeout=30)

    sql("""
CREATE TABLE covenant_utxos(txid bytea,vout int,covenant_id bytea,amount_sompi bigint,
 script_pubkey bytea,address text,state jsonb,status text,created_block bytea);
CREATE TABLE kcc20_token_summaries(token_id bytea,wrapper_id bytea);
CREATE TABLE kcc20_owner_orders(token_id bytea,txid bytea,order_id bigint,status text);
CREATE TABLE covenants(covenant_id bytea,template_name text,constructor_args jsonb);
CREATE TABLE _sqlx_migrations(version bigint,checksum bytea,success boolean);
CREATE SCHEMA shadow_v2;
CREATE TABLE shadow_v2.identity(network text,instance_id uuid);
INSERT INTO shadow_v2.identity VALUES('testnet-10','00000000-0000-0000-0000-000000000001');
INSERT INTO kcc20_token_summaries VALUES(decode(repeat('77',32),'hex'),decode(repeat('88',32),'hex'));
INSERT INTO covenants VALUES(decode(repeat('88',32),'hex'),'KCC20V2V3Wrapper','{"fixture":"retained-opening"}');
""")
    rows = [json.loads(line) for line in sql(capture.SQL + '\nCOMMIT;').splitlines()]
    rows.append({'kind': 'complete', 'data': {'rows': len(rows) - 1}})
    result = inventory([{'source': 'disposable-postgres', 'rows': rows}], {'collections': {}})
    assets = {asset['covenantId']: asset for asset in result['assets']}
    wrapper = assets['88' * 32]
    assert wrapper['outputs'] == [] and wrapper['backendReferences'] == []
    assert wrapper['observedTemplates'] == ['KCC20V2V3Wrapper']
    assert wrapper['referencedBy'][0]['tokenId'] == '77' * 32
    assert wrapper['referencedBy'][0]['pointer'] == '/wrapperId'
    assert any(row['kind'] == 'covenant' and row['data']['record']['constructor_args'] ==
               {'fixture': 'retained-opening'} for row in rows)
    assert not result['liveImportAllowed'] and not wrapper['dependencyClosureVerified']
    print('Native PostgreSQL capture preserves summary-only wrapper and constructor evidence.')


if __name__ == '__main__':
    run(sys.argv[1])
