import importlib.util
import json
import os
from pathlib import Path
import tempfile
import subprocess
from psycopg.conninfo import make_conninfo
import unittest
import uuid
import sys
import time
from unittest.mock import patch
import psycopg
from psycopg import sql

ROOT=Path(__file__).resolve().parents[2]
sys.path.insert(0,str(ROOT/'scripts/shadow-v2'))
spec=importlib.util.spec_from_file_location('adoption', ROOT/'scripts/shadow-v2/adopt_clone.py')
a=importlib.util.module_from_spec(spec);spec.loader.exec_module(a)
DSN=os.environ['SHADOW_TEST_ADMIN_DSN']
H='01'*32

class Adoption(unittest.TestCase):
 def setUp(self):
  self.admin=psycopg.connect(DSN,autocommit=True)
  self.name='markets_v2_test_'+uuid.uuid4().hex
  self.admin.execute(sql.SQL('CREATE DATABASE {}').format(sql.Identifier(self.name)))
  self.c=psycopg.connect(DSN,dbname=self.name)
  command=['psql','-X','-q','-v','ON_ERROR_STOP=1','-d',make_conninfo(DSN,dbname=self.name)]
  for path in sorted((ROOT/'crates/tn12-indexer-db/migrations').glob('*.sql')): command.extend(['-f',str(path)])
  run=subprocess.run(command,capture_output=True,text=True)
  if run.returncode: raise RuntimeError(run.stderr[-2000:])
  self.c.execute('CREATE TABLE _sqlx_migrations(version bigint, checksum bytea, success boolean)')
  for version,checksum in a.expected_migrations():
   self.c.execute('INSERT INTO _sqlx_migrations VALUES(%s,%s,true)',(version,bytes.fromhex(checksum)))
  self.instance=str(uuid.uuid4())
  self.meta={'instance_id':self.instance,'database':self.name,'network':'testnet-10',
   'source_id':'canonical-5388','source_revision':'5388eae95f439ba74cd91c30a40c9c1876e2fee0',
   'decoder_revision':(ROOT/'decoder-compatibility.txt').read_text().strip(),
   'genesis_hash':a.TN10_GENESIS,'source_volume':'vol-source','clone_volume':'vol-clone',
   'snapshot_id':'snap-test','recovered_lsn':'0/1'}
  self.c.execute('CREATE SCHEMA seed_bootstrap; CREATE TABLE seed_bootstrap.identity(singleton bool PRIMARY KEY CHECK(singleton), metadata jsonb NOT NULL)')
  self.c.execute('INSERT INTO seed_bootstrap.identity VALUES(true,%s)',(json.dumps(self.meta),))
  self.c.execute("INSERT INTO indexer_state VALUES('chain_wrpc_live_cursor','{\"blue_score\":10}',1000)")
  self.c.execute('INSERT INTO blocks VALUES(%s,10,10,ARRAY[]::bytea[],1000,true,1000)',(bytes.fromhex(H),))
  self.c.execute("INSERT INTO covenant_utxos(txid,vout,address,amount_sompi,script_pubkey,created_block,status) VALUES(%s,0,'test',5,'\\x01',%s,'active')",(bytes.fromhex(H),bytes.fromhex(H)))
  self.c.commit()
  self.tmp=tempfile.TemporaryDirectory();self.work=Path(self.tmp.name)
  key=self.work/'key';pub=self.work/'pub'
  subprocess.run(['openssl','genpkey','-algorithm','ED25519','-out',str(key)],check=True,capture_output=True)
  subprocess.run(['openssl','pkey','-in',str(key),'-pubout','-out',str(pub)],check=True,capture_output=True)
  self.topologypatch=patch.object(a.clone_provenance,'live_topology');self.topologypatch.start()
  self.keypatch=patch.object(a.clone_provenance,'TRUSTED_KEY',pub);self.keypatch.start()
  self.record=self.work/'attestation.json';self.sig=self.work/'attestation.sig'
  self.record.write_text(json.dumps({'format':'markets-clone-attestation/1','identity':self.meta,'pod_uid':self.instance,'account':'009160070963','observed_at':time.time(),'postgres_system_id':str(self.c.execute('SELECT system_identifier FROM pg_control_system()').fetchone()[0])}))
  self.c.commit()
  subprocess.run(['openssl','pkeyutl','-sign','-inkey',str(key),'-rawin','-in',str(self.record),'-out',str(self.sig)],check=True,capture_output=True)
  self.env=patch.dict(os.environ,SHADOW_CLONE_ATTESTATION=str(self.record),SHADOW_CLONE_SIGNATURE=str(self.sig),SHADOW_POD_UID=self.instance);self.env.start()
 def tearDown(self):
  self.topologypatch.stop();self.keypatch.stop();self.env.stop();self.c.close();self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.name)));self.admin.close();self.tmp.cleanup()
 def inspect(self):return a.inspect(self.c,self.meta,self.work)
 def test_adoption_preserves_data_and_fences(self):
  m=self.inspect(); a.adopt(self.c,m,self.meta,self.work)
  self.assertEqual(self.c.execute('SELECT ready,source_validated,checkpoint_score FROM shadow_v2.control').fetchone(),(False,False,10))
  self.assertEqual(self.c.execute('SELECT amount_sompi FROM covenant_utxos').fetchone(),(5,))
  self.c.commit()
  with self.assertRaises(psycopg.Error):self.c.execute('UPDATE covenant_utxos SET amount_sompi=1')
 def test_changed_rows_rejected(self):
  m=self.inspect();self.c.execute('UPDATE covenant_utxos SET amount_sompi=7');self.c.commit()
  with self.assertRaisesRegex(ValueError,'proof'): a.adopt(self.c,m,self.meta,self.work)
 def test_pending_intent_rejected(self):
  self.c.execute("INSERT INTO indexer_state VALUES('live_write_intent:testnet-10:x','{}',1000)");self.c.commit()
  with self.assertRaisesRegex(ValueError,'recovery'):self.inspect()
 def test_missing_exact_anchor_rejected(self):
  self.c.execute("UPDATE indexer_state SET value='{\"blue_score\":11}'");self.c.commit()
  with self.assertRaisesRegex(ValueError,'checkpoint'):self.inspect()
 def test_state_ahead_rejected(self):
  self.c.execute('INSERT INTO blocks VALUES(%s,11,11,ARRAY[]::bytea[],1001,true,1001)',(bytes([2])*32,));self.c.commit()
  with self.assertRaisesRegex(ValueError,'ahead'):self.inspect()
 def test_wrong_identity_rejected(self):
  wrong=dict(self.meta,instance_id=str(uuid.uuid4()))
  with self.assertRaisesRegex(ValueError,'identity'):a.inspect(self.c,wrong,self.work)
 def test_source_database_refused(self):
  with self.assertRaisesRegex(ValueError,'dedicated'):a.validate_identity('tn10_indexer_dev',self.meta,self.meta)
 def test_wrong_migration_rejected(self):
  self.c.execute("UPDATE _sqlx_migrations SET checksum='\\x00'");self.c.commit()
  with self.assertRaisesRegex(ValueError,'migration'):self.inspect()
 def test_repeated_adoption_rejected(self):
  m=self.inspect();a.adopt(self.c,m,self.meta,self.work)
  with self.assertRaisesRegex(ValueError,'already'):a.adopt(self.c,m,self.meta,self.work)
 def test_failure_rolls_back_guards_and_identity(self):
  m=self.inspect()
  with patch.object(a,'verify_installed',side_effect=ValueError('injected crash')):
   with self.assertRaisesRegex(ValueError,'injected'):a.adopt(self.c,m,self.meta,self.work)
  self.assertIsNone(self.c.execute("SELECT to_regnamespace('shadow_v2')").fetchone()[0])
 def test_digest_order_and_duplicates(self):
  self.c.execute('CREATE TABLE fixture(n int); INSERT INTO fixture VALUES(2),(1),(1)');self.c.commit()
  one=a.table_proof(self.c,'fixture',self.work)
  self.c.execute('DELETE FROM fixture; INSERT INTO fixture VALUES(1),(2),(1)');self.c.commit()
  self.assertEqual(one,a.table_proof(self.c,'fixture',self.work))
  self.c.execute('DELETE FROM fixture WHERE ctid=(SELECT ctid FROM fixture WHERE n=1 LIMIT 1)');self.c.commit()
  self.assertNotEqual(one,a.table_proof(self.c,'fixture',self.work))
 def large_audit_row(self):
  proof,old,txid,target=(bytes([n])*32 for n in (2,3,4,5))
  self.c.execute('INSERT INTO historical_acceptance_map_sources VALUES(%s,%s)',(old,proof))
  self.c.execute('INSERT INTO historical_acceptance_map_entries VALUES(%s,%s,%s,%s,100,1000)',(proof,old,txid,target))
  self.c.execute("INSERT INTO historical_acceptance_maps(proof_hash,source_tip,window_start,window_end,cohort_digest,window_digest,window_evidence,cohort_evidence,evidence) VALUES(%s,2000,0,1000,%s,%s,convert_to(repeat('x',15*1024*1024),'UTF8'),decode('01','hex'),'{}')",(proof,proof,proof))
  self.c.commit()
 def test_large_grouped_audit_row_preserves_exact_digest(self):
  import hashlib
  self.large_audit_row()
  expected=self.c.execute("SELECT encode(sha256(convert_to(to_jsonb(t)::text,'UTF8')),'hex') FROM historical_acceptance_maps t").fetchone()[0]
  self.assertEqual(a.table_proof(self.c,'historical_acceptance_maps',self.work)['sha256'],hashlib.sha256((expected+'\n').encode()).hexdigest())
 def test_grouped_audit_row_still_has_hard_bound(self):
  self.large_audit_row()
  with patch.dict(a.TABLE_ROW_LIMITS,{'historical_acceptance_maps':16*1024*1024}):
   with self.assertRaisesRegex(ValueError,r'table=historical_acceptance_maps row=1 bytes=.* limit=16777216'):
    a.table_proof(self.c,'historical_acceptance_maps',self.work)
 def test_other_tables_keep_eight_mib_bound(self):
  self.c.execute("CREATE TABLE oversized_fixture(payload bytea); INSERT INTO oversized_fixture VALUES(convert_to(repeat('x',5*1024*1024),'UTF8'))");self.c.commit()
  with self.assertRaisesRegex(ValueError,r'table=oversized_fixture.*limit=8388608'):
   a.table_proof(self.c,'oversized_fixture',self.work)
 def test_small_tables_proved_before_large_tables(self):
  self.c.execute('CREATE TABLE small_fixture(n int); INSERT INTO small_fixture VALUES(1); CREATE TABLE large_fixture(n int); INSERT INTO large_fixture SELECT generate_series(1,100000)');self.c.commit()
  calls=[]
  def proof(c,table,work,active=False):calls.append((table,active));return {'fixture':True}
  with patch.object(a,'table_proof',side_effect=proof):state,active=a.proofs(self.c,self.work)
  self.assertLess(calls.index(('small_fixture',False)),calls.index(('large_fixture',False)))
  self.assertEqual(set(state),set(a.tables(self.c)))
  self.assertEqual(calls[-1],('covenant_utxos',True))
 def test_progress_logs_metadata_without_row_payload(self):
  import io,contextlib
  self.c.execute("CREATE TABLE log_fixture(value text); INSERT INTO log_fixture VALUES('private_fixture_payload')");self.c.commit()
  logs=io.StringIO()
  with contextlib.redirect_stderr(logs):a.table_proof(self.c,'log_fixture',self.work)
  events=[json.loads(x) for x in logs.getvalue().splitlines()]
  self.assertEqual([x['event'] for x in events],['proof_started','proof_complete'])
  self.assertEqual(events[-1]['rows'],1)
  self.assertNotIn('private_fixture_payload',logs.getvalue())
 def test_forged_provenance_rejected(self):
  record=json.loads(self.record.read_text());record['identity']['snapshot_id']='snap-forged';self.record.write_text(json.dumps(record))
  with self.assertRaisesRegex(ValueError,'signature'):self.inspect()
 def test_other_pod_rejected(self):
  with patch.object(a.clone_provenance,'live_topology',side_effect=ValueError('workload provenance mismatch')):
   with self.assertRaisesRegex(ValueError,'provenance'):self.inspect()
 def test_pending_deferred_rejected(self):
  self.c.execute("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) VALUES(%s,%s,10,ARRAY[]::bytea[],'{}','test','pending')",(bytes.fromhex(H),bytes.fromhex(H)));self.c.commit()
  with self.assertRaisesRegex(ValueError,'recovery'):self.inspect()
 def test_deferred_accounting_rejected(self):
  self.c.execute('UPDATE indexer_deferred_decode_capacity SET retained_bytes=1');self.c.commit()
  with self.assertRaisesRegex(ValueError,'accounting'):self.inspect()
 def test_bad_anchor_timestamp_rejected(self):
  self.c.execute('UPDATE blocks SET timestamp_ms=-1');self.c.commit()
  with self.assertRaisesRegex(ValueError,'malformed checkpoint'):self.inspect()
 def test_manifest_identity_tamper_rejected(self):
  m=self.inspect();m['source_identity']['source_id']='forged'
  with self.assertRaisesRegex(ValueError,'source identity'):a.adopt(self.c,m,self.meta,self.work)
 def test_record_swap_after_verification_uses_captured_bytes(self):
  original=a.clone_provenance.subprocess.run
  def swap(*args,**kwargs):
   result=original(*args,**kwargs)
   self.record.write_text('{"unsigned":"replacement"}')
   return result
  with patch.object(a.clone_provenance.subprocess,'run',side_effect=swap):
   verified=a.clone_provenance.verify(self.c,self.meta)
  self.assertEqual(verified['identity'],self.meta)
 def test_symlink_record_rejected(self):
  target=self.work/'other';target.write_bytes(self.record.read_bytes());self.record.unlink();self.record.symlink_to(target)
  with self.assertRaises(OSError):self.inspect()
 def test_hash_disk_quota(self):
  with patch.object(a,'MAX_HASH_BYTES',1):
   with self.assertRaisesRegex(ValueError,'quota'):self.inspect()

if __name__=='__main__':unittest.main()
