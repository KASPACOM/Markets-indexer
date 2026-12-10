import argparse
import importlib.util
import json
import os
from pathlib import Path
import tempfile
import concurrent.futures
import time
import sys
import unittest
import uuid
from unittest.mock import patch
import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

HERE=Path(__file__).resolve().parent
spec=importlib.util.spec_from_file_location('snapshot',HERE/'snapshot.py')
snapshot=importlib.util.module_from_spec(spec);spec.loader.exec_module(snapshot)
MIGRATION=(HERE.parents[1]/'crates/tn12-indexer-db/shadow-migrations/001_coordination.sql').read_text()
DSN=os.environ['SHADOW_TEST_ADMIN_DSN']
SCHEMA="""
CREATE TABLE source_identity(network text,genesis_hash bytea,decoder_revision text,source_id text);
CREATE TABLE blocks(hash bytea PRIMARY KEY,blue_score bigint,timestamp_ms bigint,is_chain_block boolean);
CREATE TABLE covenants(id int PRIMARY KEY,script bytea);
CREATE TABLE covenant_utxos(txid bytea,vout int,status text,amount bigint,script bytea,PRIMARY KEY(txid,vout));
CREATE TABLE covenant_actions(id bigserial PRIMARY KEY,payload bytea);
"""
H=bytes([1])*32

class Snapshots(unittest.TestCase):
    def setUp(self):
        self.admin=psycopg.connect(DSN,autocommit=True)
        self.names=[];self.directory=tempfile.TemporaryDirectory(prefix='shadow-snapshot-test-')
        self.source=self.database();self.target=self.database()
        os.environ['SHADOW_TEST_SOURCE']=make_conninfo(DSN,dbname=self.source)
        os.environ['SHADOW_TEST_TARGET']=make_conninfo(DSN,dbname=self.target)
        self.instance=str(uuid.uuid4())
        with psycopg.connect(os.environ['SHADOW_TEST_SOURCE']) as c:
            c.execute(SCHEMA)
            c.execute("INSERT INTO source_identity VALUES('testnet-10',%s,'synthetic-test','synthetic-source')",(bytes.fromhex(snapshot.TN10_GENESIS),))
            c.execute('INSERT INTO blocks VALUES(%s,10,1000,true)',(H,))
            c.execute("INSERT INTO covenants VALUES(1,'\\x01')")
            c.execute("INSERT INTO covenant_utxos VALUES(%s,0,'active',100,'\\x0102')",(H,))
            c.execute("INSERT INTO covenant_actions VALUES(8,'\\x0304')")
        with psycopg.connect(os.environ['SHADOW_TEST_TARGET']) as c:
            c.execute(SCHEMA);c.execute(MIGRATION)
            c.execute("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10',%s)",(self.instance,))
            c.execute('SELECT shadow_v2.install_guards()')
        self.inventory=Path(self.directory.name)/'inventory.json'
        self.inventory.write_text(json.dumps({'network':'testnet-10','decoder_revision':'synthetic-test',
            'source_identity_query':'SELECT network,genesis_hash,decoder_revision,source_id FROM source_identity',
            'checkpoint_query':"SELECT hash,blue_score,timestamp_ms FROM blocks WHERE is_chain_block",
            'evidence_contract':'Synthetic bytes only; verifies transport integrity, not covenant decoding.',
            'assertions':['SELECT count(*)=1 FROM covenant_utxos WHERE status=\'active\''],
            'tables':{table:{'query':'SELECT * FROM '+table,'purpose':'synthetic test','retention':'current-closure' if table in ('blocks','covenant_utxos') else 'full'} for table in ('source_identity','blocks','covenants','covenant_utxos','covenant_actions')}}))
        self.seed=Path(self.directory.name)/'seed'

    def database(self):
        name='shadow_snapshot_test_'+uuid.uuid4().hex;self.names.append(name)
        self.admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(name)));return name

    def tearDown(self):
        for name in self.names:self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))
        self.admin.close();self.directory.cleanup()

    def export(self):
        snapshot.export_seed(argparse.Namespace(source_env='SHADOW_TEST_SOURCE',inventory=str(self.inventory),output=str(self.seed)))
    def import_(self):
        snapshot.import_seed(argparse.Namespace(target_env='SHADOW_TEST_TARGET',instance_id=self.instance,expected_source_id='synthetic-source',input=str(self.seed)))

    def test_seed_import_preserves_evidence_and_sequences(self):
        self.export();self.import_()
        with psycopg.connect(os.environ['SHADOW_TEST_TARGET']) as c:
            self.assertEqual(c.execute('SELECT amount,script FROM covenant_utxos').fetchone(),(100,b'\x01\x02'))
            self.assertEqual(c.execute('SELECT last_value FROM covenant_actions_id_seq').fetchone(),(8,))
            self.assertEqual(c.execute('SELECT ready,checkpoint_hash FROM shadow_v2.control').fetchone(),(False,H))
            with self.assertRaises(psycopg.Error):c.execute("UPDATE covenant_utxos SET amount=1")
        with self.assertRaisesRegex(ValueError,'already seeded'):self.import_()

    def test_checksum_corruption_rejected_before_target_changes(self):
        self.export()
        with (self.seed/'0000.copy').open('ab') as f:f.write(b'corrupt')
        with self.assertRaisesRegex(ValueError,'checksum'):self.import_()
        with psycopg.connect(os.environ['SHADOW_TEST_TARGET']) as c:
            self.assertEqual(c.execute('SELECT count(*) FROM blocks').fetchone(),(0,))

    def test_active_omission_rolls_back_entire_import(self):
        inventory=json.loads(self.inventory.read_text())
        inventory['tables']['covenant_utxos']['query']='SELECT * FROM covenant_utxos WHERE false'
        self.inventory.write_text(json.dumps(inventory));self.export()
        with self.assertRaisesRegex(ValueError,'omits or changes active'):self.import_()
        with psycopg.connect(os.environ['SHADOW_TEST_TARGET']) as c:
            self.assertEqual(c.execute('SELECT count(*) FROM blocks').fetchone(),(0,))
            self.assertEqual(c.execute('SELECT checkpoint_hash FROM shadow_v2.control').fetchone(),(None,))

    def test_missing_state_table_rejected(self):
        inventory=json.loads(self.inventory.read_text());del inventory['tables']['covenant_actions']
        self.inventory.write_text(json.dumps(inventory))
        with self.assertRaisesRegex(ValueError,'every public table'):self.export()

    def test_wrong_source_network_rejected(self):
        with psycopg.connect(os.environ['SHADOW_TEST_SOURCE']) as c:
            c.execute("UPDATE source_identity SET network='mainnet'")
        with self.assertRaisesRegex(ValueError,'source identity mismatch'):self.export()

    def test_wrong_genesis_rejected(self):
        with psycopg.connect(os.environ['SHADOW_TEST_SOURCE']) as c:
            c.execute('UPDATE source_identity SET genesis_hash=%s',(bytes(32),))
        with self.assertRaisesRegex(ValueError,'source identity mismatch'):self.export()

    def test_source_id_must_match_operator_expectation(self):
        self.export()
        with self.assertRaisesRegex(ValueError,'unexpected seed source'):
            snapshot.import_seed(argparse.Namespace(target_env='SHADOW_TEST_TARGET',instance_id=self.instance,
                expected_source_id='another-source',input=str(self.seed)))

    def test_filtered_required_state_rejected_on_import(self):
        inventory=json.loads(self.inventory.read_text())
        inventory['tables']['covenant_actions']['query']='SELECT * FROM covenant_actions WHERE false'
        self.inventory.write_text(json.dumps(inventory));self.export()
        with self.assertRaisesRegex(ValueError,'required state: covenant_actions'):self.import_()
        with psycopg.connect(os.environ['SHADOW_TEST_TARGET']) as c:
            self.assertFalse(c.execute('SELECT ready FROM shadow_v2.control').fetchone()[0])
            self.assertEqual(c.execute('SELECT count(*) FROM covenants').fetchone(),(0,))

    def published_backup(self):
        self.export();self.import_()
        # Synthetic publication, independent of the live node verification test.
        with psycopg.connect(os.environ['SHADOW_TEST_TARGET']) as c:
            c.execute('UPDATE shadow_v2.control SET source_validated=true')
            e=c.execute("SELECT shadow_v2.acquire('test')").fetchone()[0]
            p=c.execute("SELECT shadow_v2.begin_plan(%s,%s,%s,10,ARRAY['ingestor','projection'],'[]')",(e,H,H)).fetchone()[0]
            for consumer in ('ingestor','projection'):c.execute('SELECT shadow_v2.consumer_done(%s,%s,%s)',(e,p,consumer))
            c.execute('SELECT shadow_v2.publish(%s,%s,0)',(e,p))
            c.execute('SELECT shadow_v2.release(%s,%s)',(e,p))
        backup=Path(self.directory.name)/'backup'
        snapshot.backup(argparse.Namespace(source_env='SHADOW_TEST_TARGET',output=str(backup),decoder_revision='synthetic-test'))
        return backup

    def restore_args(self, backup):
        restored=self.database()
        os.environ['SHADOW_TEST_RESTORE']=make_conninfo(DSN,dbname=restored)
        return argparse.Namespace(target_env='SHADOW_TEST_RESTORE',input=str(backup),decoder_revision='synthetic-test')

    def assert_restore_empty(self):
        with psycopg.connect(os.environ['SHADOW_TEST_RESTORE']) as c:
            self.assertFalse(c.execute("SELECT EXISTS(SELECT 1 FROM pg_tables WHERE schemaname IN ('public','shadow_v2'))").fetchone()[0])

    def test_restore_validation_failure_does_not_publish_database(self):
        backup=self.published_backup()
        manifest=json.loads((backup/'manifest.json').read_text())
        manifest['checkpoint']['score']+=1
        (backup/'manifest.json').write_text(json.dumps(manifest))
        args=self.restore_args(backup)
        with self.assertRaises((ValueError, snapshot.subprocess.CalledProcessError)):
            snapshot.restore(args)
        self.assert_restore_empty()

    def test_restore_identity_is_checked_against_manifest(self):
        backup=self.published_backup()
        manifest=json.loads((backup/'manifest.json').read_text())
        manifest['instance_id']=str(uuid.uuid4())
        (backup/'manifest.json').write_text(json.dumps(manifest))
        args=self.restore_args(backup)
        with self.assertRaises((ValueError, snapshot.subprocess.CalledProcessError)):
            snapshot.restore(args)
        self.assert_restore_empty()

    def test_restore_active_rows_checked_before_commit(self):
        backup=self.published_backup()
        path=backup/'active-utxos.copy'
        path.write_bytes(path.read_bytes().replace(b'\t100\t',b'\t101\t'))
        manifest=json.loads((backup/'manifest.json').read_text())
        manifest['active_utxos']['sha256']=snapshot.digest(path)
        (backup/'manifest.json').write_text(json.dumps(manifest))
        args=self.restore_args(backup)
        with self.assertRaises((ValueError, snapshot.subprocess.CalledProcessError)):
            snapshot.restore(args)
        self.assert_restore_empty()

    def test_restore_stream_failure_rolls_back(self):
        backup=self.published_backup()
        args=self.restore_args(backup)
        original=snapshot.shutil.copyfileobj
        def interrupted(source,destination,length):
            original(source,destination,length)
            destination.flush()
            raise RuntimeError('injected stream interruption before verification')
        with patch.object(snapshot.shutil,'copyfileobj',side_effect=interrupted):
            with self.assertRaisesRegex(RuntimeError,'injected stream interruption'):
                snapshot.restore(args)
        self.assert_restore_empty()

    def test_restore_parent_death_sends_eof_without_commit(self):
        backup=self.published_backup()
        args=self.restore_args(backup)
        # os._exit bypasses Python cleanup. psql survives its parent and sees
        # EOF, which must roll back rather than implicitly commit the dump.
        child = """
import argparse, os, sys
import snapshot
original=snapshot.shutil.copyfileobj
def exit_after_dump(source,destination,length):
    original(source,destination,length)
    destination.flush()
    os._exit(73)
snapshot.shutil.copyfileobj=exit_after_dump
snapshot.restore(argparse.Namespace(target_env='SHADOW_TEST_RESTORE',input=sys.argv[1],decoder_revision='synthetic-test'))
"""
        result=snapshot.subprocess.run([sys.executable,'-c',child,str(backup)],cwd=HERE,
                                       capture_output=True,timeout=20)
        self.assertEqual(result.returncode,73,result.stderr.decode())
        with psycopg.connect(os.environ['SHADOW_TEST_RESTORE'],autocommit=True) as observer:
            deadline=time.monotonic()+10
            while observer.execute("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid() AND backend_type='client backend')").fetchone()[0]:
                if time.monotonic()>deadline:self.fail('orphaned restore connection did not exit after EOF')
                time.sleep(0.01)
        self.assert_restore_empty()

    def test_restore_not_visible_before_verification(self):
        backup=self.published_backup()
        args=self.restore_args(backup)
        original=snapshot.shutil.copyfileobj
        calls=0
        lock=87123901
        with psycopg.connect(os.environ['SHADOW_TEST_RESTORE'],autocommit=True) as observer:
            observer.execute('SELECT pg_advisory_lock(%s)',(lock,))
            def pause_after_dump(source,destination,length):
                nonlocal calls
                calls+=1
                original(source,destination,length)
                if calls==1:
                    destination.write(f'\nSELECT pg_advisory_lock({lock}); SELECT pg_advisory_unlock({lock});\n'.encode())
                    destination.flush()
            with patch.object(snapshot.shutil,'copyfileobj',side_effect=pause_after_dump):
                with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
                    future=pool.submit(snapshot.restore,args)
                    try:
                        deadline=time.monotonic()+10
                        while not observer.execute("SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE datname=current_database() AND wait_event='advisory')").fetchone()[0]:
                            if future.done():future.result();self.fail('restore skipped synchronization barrier')
                            if time.monotonic()>deadline:self.fail('restore did not reach synchronization barrier')
                            time.sleep(0.01)
                        self.assert_restore_empty()
                    finally:
                        observer.execute('SELECT pg_advisory_unlock(%s)',(lock,))
                    future.result(timeout=10)
        with psycopg.connect(os.environ['SHADOW_TEST_RESTORE']) as c:
            self.assertTrue(c.execute('SELECT ready FROM shadow_v2.control').fetchone()[0])

    def test_backup_rejects_decoder_relabel(self):
        self.published_backup()
        with self.assertRaisesRegex(ValueError,'decoder'):
            snapshot.backup(argparse.Namespace(source_env='SHADOW_TEST_TARGET',
                output=str(Path(self.directory.name)/'wrong-decoder'),decoder_revision='wrong'))

    def test_full_backup_preserves_ahead_obligations_and_restore_fences_reads(self):
        self.published_backup()
        migrations=HERE.parents[1]/'crates/tn12-indexer-db/shadow-migrations'
        with psycopg.connect(os.environ['SHADOW_TEST_TARGET']) as c:
            for name in ('003_tx_sync.sql','004_direct_sync.sql'):c.execute((migrations/name).read_text())
            epoch=c.execute("SELECT shadow_v2.acquire('direct')").fetchone()[0]
            plan=c.execute("SELECT shadow_v2.begin_plan(%s,%s,%s,10,ARRAY['ingestor','projection'],'[]')",(epoch,H,H)).fetchone()[0]
            c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
            c.execute("INSERT INTO shadow_v2.direct_sync(txid,block_hash,score,identity,decoder,plan_id) VALUES(%s,%s,100,'{}','synthetic-test',%s)",(H,H,plan))
            for consumer in ('ingestor','projection'):c.execute('SELECT shadow_v2.consumer_done(%s,%s,%s)',(epoch,plan,consumer))
            c.execute('SELECT shadow_v2.publish(%s,%s,0)',(epoch,plan))
            c.execute('SELECT shadow_v2.release(%s,%s)',(epoch,plan))
        with self.assertRaisesRegex(ValueError,'ahead acceptance obligations'):
            snapshot.export_seed(argparse.Namespace(source_env='SHADOW_TEST_TARGET',inventory=str(self.inventory),output=str(Path(self.directory.name)/'incomplete-seed')))
        backup=Path(self.directory.name)/'direct-backup'
        snapshot.backup(argparse.Namespace(source_env='SHADOW_TEST_TARGET',output=str(backup),decoder_revision='synthetic-test'))
        snapshot.restore(self.restore_args(backup))
        with psycopg.connect(os.environ['SHADOW_TEST_RESTORE']) as c:
            self.assertEqual(c.execute('SELECT txid,block_hash,score FROM shadow_v2.direct_sync').fetchone(),(H,H,100))
            self.assertEqual(c.execute('SELECT ready,source_checked_at,direct_sync_verified FROM shadow_v2.control').fetchone(),(False,None,False))

    def test_backup_restore_without_source(self):
        backup=self.published_backup()
        # Remove both source databases: restore cannot fall back to either one.
        for name in (self.source,self.target):
            self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))
            self.names.remove(name)
        restored=self.database();os.environ['SHADOW_TEST_RESTORE']=make_conninfo(DSN,dbname=restored)
        snapshot.restore(argparse.Namespace(target_env='SHADOW_TEST_RESTORE',input=str(backup),decoder_revision='synthetic-test'))
        with psycopg.connect(os.environ['SHADOW_TEST_RESTORE']) as c:
            self.assertEqual(c.execute('SELECT amount,script FROM covenant_utxos').fetchone(),(100,b'\x01\x02'))
            self.assertTrue(c.execute('SELECT ready FROM shadow_v2.control').fetchone()[0])

if __name__=='__main__':unittest.main(verbosity=2)
