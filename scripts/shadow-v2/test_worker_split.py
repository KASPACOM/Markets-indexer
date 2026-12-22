"""Disposable PostgreSQL contract tests for the opt-in split runtime."""
import os
import hashlib
from pathlib import Path
import unittest
import uuid

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb
from psycopg.rows import dict_row
from psycopg.conninfo import make_conninfo, conninfo_to_dict
from urllib.parse import quote, urlencode
from serving import reverse_projection, verify_constraints, seed, build_once, migrate, transfer_proofs, GENESIS_MATCH

ROOT = Path(__file__).resolve().parents[2]
H0, H1 = bytes(32), bytes([1]) * 32


class WorkerSplit(unittest.TestCase):
    def setUp(self):
        self.dsn = os.environ['SHADOW_TEST_ADMIN_DSN']
        self.name = 'split_test_' + uuid.uuid4().hex
        self.admin = psycopg.connect(self.dsn, autocommit=True)
        self.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(self.name)))
        self.c = psycopg.connect(self.dsn, dbname=self.name, autocommit=True)
        self.addCleanup(self.cleanup)
        self.c.execute((ROOT / 'crates/tn12-indexer-db/shadow-migrations/001_coordination.sql').read_text())
        self.c.execute("INSERT INTO shadow_v2.identity(network,instance_id) VALUES('testnet-10',%s)", (uuid.uuid4(),))
        self.c.execute("UPDATE shadow_v2.control SET checkpoint_hash=%s,checkpoint_score=10,source_validated=true,seed_manifest=%s", (H0, Jsonb({'decoder_revision': 'fixture'})))
        self.c.execute('CREATE TABLE public.fixture(id integer PRIMARY KEY, value text)')
        self.c.execute('SELECT shadow_v2.install_guards()')
        with self.c.transaction():
            self.c.execute((ROOT / 'crates/tn12-indexer-db/shadow-migrations/003_worker_split.sql').read_text())

    def cleanup(self):
        self.c.close()
        self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.name)))
        self.admin.close()

    def scalar(self, query, args=()):
        return self.c.execute(query, args).fetchone()[0]

    def begin(self, steps=None):
        epoch = self.scalar("SELECT shadow_v2.acquire('test')")
        plan = self.scalar("SELECT shadow_v2.begin_canonical(%s,%s,%s,20,%s)", (epoch, H0, H1, Jsonb(steps or [])))
        return epoch, plan

    def finish(self, epoch, plan):
        self.c.execute("SELECT shadow_v2.consumer_done(%s,%s,'ingestor')", (epoch, plan))
        rev = self.scalar('SELECT revision FROM shadow_v2.control')
        self.c.execute('SELECT shadow_v2.complete_canonical(%s,%s,%s)', (epoch, plan, rev))

    def install_direct(self):
        for file in ('003_tx_sync.sql','004_direct_sync.sql','008_split_direct.sql'):
            with self.c.transaction():
                self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations'/file).read_text())

    def test_split_direct_migration_is_additive_repeatable_and_keeps_history(self):
        self.install_direct()
        self.install_direct()
        self.assertEqual(self.scalar('SELECT format_version FROM shadow_v2.identity'),2)
        self.assertEqual(self.scalar('SELECT checkpoint_score FROM shadow_v2.control'),10)
        self.assertIsNone(self.scalar('SELECT direct_verified_at FROM shadow_v2.control'))
        self.assertFalse(self.scalar('SELECT ready FROM shadow_v2.serving'))

    def test_split_direct_migration_refuses_an_active_writer(self):
        self.install_direct()
        self.begin()
        with self.assertRaisesRegex(psycopg.Error,'idle format-2'):
            self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/008_split_direct.sql').read_text())

    def test_split_direct_ledger_uses_fence_and_completion_without_moving_history(self):
        self.install_direct()
        epoch=self.scalar("SELECT shadow_v2.acquire('direct')")
        plan=self.scalar("SELECT shadow_v2.begin_canonical(%s,%s,%s,10,'[]')",(epoch,H0,H0))
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
            self.c.execute("INSERT INTO shadow_v2.direct_sync(txid,block_hash,score,identity,decoder,plan_id) VALUES(%s,%s,100,'{}','fixture',%s)",(H1,H1,plan))
        self.finish(epoch,plan)
        self.assertEqual(self.scalar('SELECT checkpoint_score FROM shadow_v2.control'),10)
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.completions'),1)
        self.assertFalse(self.scalar('SELECT ready FROM shadow_v2.serving'))
        with self.assertRaises(psycopg.Error):
            with self.c.transaction():
                self.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
                self.c.execute('DELETE FROM shadow_v2.direct_sync')
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.direct_sync'),1)

    def test_split_action_publication_survives_absorption_and_requires_owned_plan(self):
        self.install_direct()
        epoch=self.scalar("SELECT shadow_v2.acquire('direct')")
        plan=self.scalar("SELECT shadow_v2.begin_canonical(%s,%s,%s,10,'[]')",(epoch,H0,H0))
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
            self.c.execute("INSERT INTO shadow_v2.direct_sync(txid,block_hash,score,identity,decoder,plan_id) VALUES(%s,%s,100,'{}','fixture',%s)",(H1,H1,plan))
            self.c.execute("INSERT INTO shadow_v2.direct_publications(txid,block_hash,plan_id,actions) VALUES(%s,%s,%s,'[]')",(H1,H1,plan))
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.completions'),0)
        self.finish(epoch,plan)
        with self.assertRaises(psycopg.Error):
            self.c.execute('DELETE FROM shadow_v2.direct_publications')
        epoch=self.scalar("SELECT shadow_v2.acquire('history')")
        plan=self.scalar("SELECT shadow_v2.begin_canonical(%s,%s,%s,10,'[]')",(epoch,H0,H0))
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
            self.c.execute('DELETE FROM shadow_v2.direct_sync')
        self.finish(epoch,plan)
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.direct_publications'),1)

    def test_publication_capacity_evicts_only_oldest_absorbed_snapshot(self):
        self.install_direct()
        epoch=self.scalar("SELECT shadow_v2.acquire('direct')")
        plan=self.scalar("SELECT shadow_v2.begin_canonical(%s,%s,%s,10,'[]')",(epoch,H0,H0))
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
            for n in range(1025):
                txid=n.to_bytes(32,'big')
                self.c.execute("INSERT INTO shadow_v2.direct_sync(txid,block_hash,score,identity,decoder,plan_id) VALUES(%s,%s,100,'{}','fixture',%s)",(txid,H1,plan))
                self.c.execute("SELECT shadow_v2.publish_direct_actions(%s,%s,%s,'[]')",(txid,H1,plan))
                if n != 1: # Keep one old ahead proof pinned through eviction.
                    self.c.execute('DELETE FROM shadow_v2.direct_sync WHERE txid=%s',(txid,))
            # Replacing the pinned existing proof at full capacity neither
            # inserts another row nor evicts an unrelated absorbed receipt.
            self.c.execute("SELECT shadow_v2.publish_direct_actions(%s,%s,%s,%s)",((1).to_bytes(32,'big'),H1,plan,Jsonb([{'updated':True}])))
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.direct_publications'),1024)
        self.assertFalse(self.scalar('SELECT EXISTS(SELECT 1 FROM shadow_v2.direct_publications WHERE txid=%s)',(bytes(32),)))
        self.assertTrue(self.scalar('SELECT EXISTS(SELECT 1 FROM shadow_v2.direct_publications WHERE txid=%s)',((1).to_bytes(32,'big'),)))
        self.assertTrue(self.scalar('SELECT EXISTS(SELECT 1 FROM shadow_v2.direct_publications WHERE txid=%s)',((2).to_bytes(32,'big'),)))

    def test_publication_budget_measures_postgres_jsonb_bytes(self):
        self.install_direct()
        epoch=self.scalar("SELECT shadow_v2.acquire('direct')")
        plan=self.scalar("SELECT shadow_v2.begin_canonical(%s,%s,%s,10,'[]')",(epoch,H0,H0))
        actions=[{'x':'x'*262134}]
        import json
        self.assertEqual(len(json.dumps(actions,separators=(',',':')).encode()),262144)
        self.assertGreater(self.scalar('SELECT octet_length(%s::jsonb::text)',(Jsonb(actions),)),262144)
        with self.assertRaisesRegex(psycopg.Error,'byte budget exceeded'):
            with self.c.transaction():
                self.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
                self.c.execute("SELECT shadow_v2.publish_direct_actions(%s,%s,%s,%s)",(H1,H1,plan,Jsonb(actions)))
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.direct_publications'),0)

    def test_completion_never_publishes_api_readiness(self):
        epoch, plan = self.begin()
        self.finish(epoch, plan)
        self.assertEqual(self.c.execute('SELECT active_plan,ready,checkpoint_hash FROM shadow_v2.control').fetchone(), (None, False, H1))
        self.assertEqual(self.c.execute('SELECT plan_id,target_hash,decoder_revision FROM shadow_v2.completions').fetchone(), (plan, H1, 'fixture'))
        self.assertFalse(self.scalar('SELECT ready FROM shadow_v2.serving'))

    def test_legacy_publication_is_rejected(self):
        epoch, plan = self.begin()
        with self.assertRaisesRegex(psycopg.Error, 'canonical completion'):
            self.c.execute('SELECT shadow_v2.publish(%s,%s,0)', (epoch, plan))
        with self.assertRaisesRegex(psycopg.Error, 'canonical completion'):
            self.c.execute('SELECT shadow_v2.release(%s,%s)', (epoch, plan))

    def test_effects_undo_and_completion_rollback_together(self):
        epoch, plan = self.begin([{'kind': 'anchor', 'evidence': {}}])
        with self.assertRaisesRegex(RuntimeError, 'crash'):
            with self.c.transaction():
                self.c.execute('SELECT shadow_v2.fence(%s,%s)', (epoch, plan))
                self.c.execute("INSERT INTO fixture VALUES(1,'first')")
                self.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)', (epoch, plan))
                self.finish(epoch, plan)
                raise RuntimeError('crash')
        self.assertEqual(self.scalar('SELECT count(*) FROM fixture'), 0)
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.undo'), 0)
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.completions'), 0)
        self.assertEqual(self.scalar('SELECT cursor FROM shadow_v2.plans'), 0)

    def test_pool_connection_cannot_reuse_transaction_authority(self):
        epoch, plan = self.begin()
        with self.c.transaction():
            self.c.execute('SELECT shadow_v2.fence(%s,%s)', (epoch, plan))
            self.c.execute("INSERT INTO fixture VALUES(1,'first')")
        with self.assertRaisesRegex(psycopg.Error, 'stale owner'):
            self.c.execute("INSERT INTO fixture VALUES(2,'leaked')")

    def test_reorg_invalidates_serving_before_effects(self):
        self.c.execute('UPDATE shadow_v2.serving SET ready=true')
        epoch, plan = self.begin([{'kind': 'remove', 'evidence': {'hash': H0.hex()}}])
        self.assertFalse(self.scalar('SELECT ready FROM shadow_v2.serving'))
        self.assertEqual(self.scalar('SELECT reorg_epoch FROM shadow_v2.serving'), 1)
        self.assertEqual(self.scalar('SELECT count(*) FROM shadow_v2.undo'), 0)

    def test_completion_requires_exact_revision_and_ingestor(self):
        epoch, plan = self.begin()
        with self.assertRaisesRegex(psycopg.Error, 'consumer'):
            self.c.execute('SELECT shadow_v2.complete_canonical(%s,%s,0)', (epoch, plan))
        self.c.execute("SELECT shadow_v2.consumer_done(%s,%s,'ingestor')", (epoch, plan))
        with self.assertRaisesRegex(psycopg.Error, 'revision'):
            self.c.execute('SELECT shadow_v2.complete_canonical(%s,%s,999)', (epoch, plan))
        self.finish(epoch, plan)
        with self.assertRaises(psycopg.Error):
            self.finish(epoch, plan)

    def test_older_prepared_window_cannot_clear_later_source_invalidation(self):
        epoch,plan=self.begin()
        self.c.execute('UPDATE shadow_v2.serving SET ready=false,reorg_epoch=1,invalidation_pending=true')
        self.finish(epoch,plan)
        self.assertTrue(self.scalar('SELECT invalidation_pending FROM shadow_v2.serving'))
        self.assertEqual(self.scalar('SELECT reorg_epoch FROM shadow_v2.completions'),0)
        epoch=self.scalar("SELECT shadow_v2.acquire('next')")
        plan=self.scalar('SELECT shadow_v2.begin_canonical(%s,%s,%s,20,\'[]\',1)',(epoch,H1,H1))
        self.finish(epoch,plan)
        self.assertFalse(self.scalar('SELECT invalidation_pending FROM shadow_v2.serving'))
        self.assertFalse(self.scalar('SELECT ready FROM shadow_v2.serving'))

    def test_pending_obligation_requeues_completed_repair_but_not_active_plan(self):
        self.c.execute('SELECT shadow_v2.queue_repair(%s)',(H1,))
        epoch,plan=self.begin()
        self.c.execute("UPDATE shadow_v2.repair_queue SET state='admitted',plan_id=%s",(plan,))
        self.c.execute('SELECT shadow_v2.queue_repair(%s)',(H1,))
        self.assertEqual(self.scalar('SELECT state FROM shadow_v2.repair_queue'),'admitted')
        self.finish(epoch,plan)
        self.assertEqual(self.scalar('SELECT state FROM shadow_v2.repair_queue'),'complete')
        self.c.execute('SELECT shadow_v2.queue_repair(%s)',(H1,))
        self.assertEqual(self.c.execute('SELECT state,plan_id FROM shadow_v2.repair_queue').fetchone(),('pending',None))

    def test_api_pin_blocks_reorg_but_not_ordinary_completion(self):
        with psycopg.connect(self.dsn,dbname=self.name,autocommit=True) as reader:
            reader.execute('BEGIN')
            reader.execute('SELECT pg_advisory_xact_lock_shared(73421001)')
            epoch,plan=self.begin()
            self.finish(epoch,plan)
            self.c.execute("SET lock_timeout='100ms'")
            epoch=self.scalar("SELECT shadow_v2.acquire('next')")
            with self.assertRaises(psycopg.errors.LockNotAvailable):
                self.c.execute('SELECT shadow_v2.begin_canonical(%s,%s,%s,10,%s)',
                    (epoch,H1,H0,Jsonb([{'kind':'remove','evidence':{'hash':H1.hex()}}])))
            reader.execute('ROLLBACK')
            self.c.execute('SELECT shadow_v2.begin_canonical(%s,%s,%s,10,%s)',
                (epoch,H1,H0,Jsonb([{'kind':'remove','evidence':{'hash':H1.hex()}}])))

    def test_seed_two_banks_from_one_checkpoint(self):
        self.c.execute('CREATE TABLE public.covenants(covenant_id bytea PRIMARY KEY,genesis_txid bytea)')
        self.c.execute('SELECT shadow_v2.install_guards()')
        names=[]
        keys=['SPLIT_TEST_SOURCE','SPLIT_TEST_A','SPLIT_TEST_B']
        old={key:os.environ.get(key) for key in keys}
        try:
            os.environ[keys[0]]=make_conninfo(self.dsn,dbname=self.name)
            for key in keys[1:]:
                name='split_seed_'+uuid.uuid4().hex;names.append(name)
                self.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
                os.environ[key]=make_conninfo(self.dsn,dbname=name)
            seed(keys[0],keys[1:])
            for label,name in zip(('a','b'),names):
                with psycopg.connect(self.dsn,dbname=name,autocommit=True) as bank:
                    self.assertEqual(bank.execute('SELECT bank,sequence,building,verified FROM serving_v2.bank').fetchone(),(label,0,False,True))
                    self.assertFalse(bank.execute('SELECT ready FROM shadow_v2.control').fetchone()[0])
                    self.assertEqual(bank.execute('SELECT to_regclass(\'shadow_v2.undo\')').fetchone()[0],None)
                    self.assertIsNotNone(bank.execute("SELECT to_regclass('shadow_v2.direct_sync_removals')").fetchone()[0])
                    # Emulate an existing bank, then upgrade without reseeding it.
                    bank.execute('DROP INDEX shadow_v2.direct_sync_removals')
                    bank.execute("INSERT INTO shadow_v2.acceptance_events VALUES(1,0,'removed',NULL,%s)",(H1,))
            migrate(keys[0],keys[1:])
            migrate(keys[0],keys[1:])
            for name in names:
                with psycopg.connect(self.dsn,dbname=name,autocommit=True) as bank:
                    self.assertIsNotNone(bank.execute("SELECT to_regclass('shadow_v2.direct_sync_removals')").fetchone()[0])
                    self.assertEqual(bank.execute('SELECT block_hash FROM shadow_v2.acceptance_events').fetchall(),[(H1,)])
                    self.assertEqual(bank.execute('SELECT sequence,building,verified FROM serving_v2.bank').fetchone(),(0,False,True))
                    self.assertFalse(bank.execute('SELECT ready FROM shadow_v2.control').fetchone()[0])
        finally:
            for key,value in old.items():
                if value is None: os.environ.pop(key,None)
                else: os.environ[key]=value
            for name in names:
                self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))

    @unittest.skipUnless(os.environ.get('SHADOW_SPLIT_TEST_BINARY'), 'requires the built Rust projector')
    def test_full_schema_seed_project_publish_and_second_cycle(self):
        self.full_schema_projection_case(publication_race=False)

    @unittest.skipUnless(os.environ.get('SHADOW_SPLIT_TEST_BINARY'), 'requires the built Rust projector')
    def test_reorg_during_projection_rejects_stale_publication(self):
        self.full_schema_projection_case(publication_race=True)

    def full_schema_projection_case(self, publication_race):
        import test_database_safety
        import serving
        from unittest.mock import patch
        fixture=test_database_safety.DatabaseSafety('runTest')
        banks=[]
        keys=['SPLIT_FULL_SOURCE','SPLIT_FULL_A','SPLIT_FULL_B']
        old={key:os.environ.get(key) for key in keys}
        try:
            fixture.setUp()
            decoder=(ROOT/'decoder-compatibility.txt').read_text().strip()
            manifest={'decoder_revision':decoder,'source_identity':{'decoder_revision':decoder,
                'genesis_hash':'f896a3034873be1739fc4359236899fd3d65d2bc94f9780df0d0da3eb1cc4370'}}
            fixture.c.execute('UPDATE shadow_v2.control SET seed_manifest=%s',(Jsonb(manifest),))
            fixture.c.execute('CREATE TABLE _sqlx_migrations(version bigint PRIMARY KEY,description text NOT NULL,installed_on timestamptz NOT NULL DEFAULT now(),success boolean NOT NULL,checksum bytea NOT NULL,execution_time bigint NOT NULL)')
            for path in sorted((ROOT/'crates/tn12-indexer-db/migrations').glob('*.sql')):
                fixture.c.execute('INSERT INTO _sqlx_migrations(version,description,success,checksum,execution_time) VALUES(%s,%s,true,%s,0)',
                    (int(path.name.split('_')[0]),path.stem,hashlib.sha384(path.read_bytes()).digest()))
            with fixture.c.transaction():
                fixture.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/003_worker_split.sql').read_text())
                fixture.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/026_keyed_canonical_control.sql').read_text())
            os.environ[keys[0]]=make_conninfo(self.dsn,dbname=fixture.name)
            for key in keys[1:]:
                name='split_full_'+uuid.uuid4().hex;banks.append(name)
                self.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(name)))
                # The Rust projector accepts PostgreSQL URLs, not libpq keyword DSNs.
                parameters=conninfo_to_dict(self.dsn)
                parameters.pop('dbname',None)
                user=quote(parameters.pop('user','postgres'),safe='')
                password=parameters.pop('password',None)
                credentials=user+(':'+quote(password,safe='') if password is not None else '')
                os.environ[key]='postgresql://'+credentials+'@localhost/'+quote(name,safe='')+'?'+urlencode(parameters)
            seed(keys[0],keys[1:])
            with psycopg.connect(os.environ[keys[0]],autocommit=True,row_factory=dict_row) as source:
                projected=None
                header_projection=None
                old_header,new_header=bytes([91])*32,bytes([92])*32
                for cycle in ((1,2) if publication_race else (1,2,3,4,5,6,7)):
                    epoch=fixture.scalar("SELECT shadow_v2.acquire('full-schema')")
                    plan=fixture.scalar("SELECT shadow_v2.begin_canonical(%s,%s,%s,%s,%s)",
                        (epoch,new_header if cycle>=6 else H0,new_header if cycle>=5 else H0,11 if cycle>=5 else 10,
                         Jsonb([{'kind':'remove' if cycle in (5,7) else 'anchor','evidence':{'hash':(old_header if cycle==5 else H0).hex()}}])))
                    with fixture.c.transaction():
                        fixture.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
                        if cycle == 1:
                            fixture.c.execute("INSERT INTO covenants(covenant_id,address,script_version,script_hash,template_name,genesis_txid,genesis_vout,genesis_block,created_at_ms) VALUES(%s,'kaspatest:projection-fixture',0,%s,'KCC20',%s,0,%s,1000)",
                                              (bytes([49])*32,bytes([81])*32,H1,H0))
                            fixture.c.execute("INSERT INTO kcc20_holders(covenant_id,owner_identifier,identifier_type,amount_total,utxo_count,is_minter,last_change_ms) VALUES(%s,%s,0,25,1,false,1000)",
                                              (bytes([49])*32,bytes([17])*32))
                            fixture.c.execute('INSERT INTO blocks VALUES(%s,9,9,ARRAY[]::bytea[],900,true,900)',(old_header,))
                            fixture.c.execute("INSERT INTO covenant_actions(covenant_id,txid,block_hash,block_time_ms,action,entrypoint,decoded_args) VALUES(%s,%s,%s,1000,'spend','fillAskPartial',%s)",
                                              (bytes([49])*32,H1,H0,Jsonb({'canonicalTokenId':(bytes([49])*32).hex(),'fillAmount':'2','unitPriceSompi':'5'})))
                        elif cycle < 4:
                            fixture.c.execute('UPDATE kcc20_holders SET amount_total=%s',(24+min(cycle,3),))
                        if cycle < 3:
                            fixture.c.execute('UPDATE covenant_utxos SET amount_sompi=%s WHERE txid=%s',(5+cycle,H1))
                        elif cycle == 3:
                            fixture.c.execute('UPDATE blocks SET timestamp_ms=timestamp_ms+1 WHERE hash=%s',(H0,))
                        if cycle == 5:
                            fixture.c.execute('DELETE FROM blocks WHERE hash=%s',(old_header,))
                            fixture.c.execute('INSERT INTO blocks VALUES(%s,11,11,ARRAY[]::bytea[],86402000,true,86402000)',(new_header,))
                            fixture.c.execute('INSERT INTO rest_replay_removed_blocks VALUES(%s,1,86402000)',(old_header,))
                            fixture.c.execute('UPDATE snapshot_claim_history_revision SET revision=revision+1')
                        elif cycle == 7:
                            # A header delete that cascades into protocol state
                            # must never qualify as a header-only transition.
                            fixture.c.execute('DELETE FROM blocks WHERE hash=%s',(H0,))
                        fixture.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)',(epoch,plan))
                    fixture.c.execute("SELECT shadow_v2.consumer_done(%s,%s,'ingestor')",(epoch,plan))
                    revision=fixture.scalar('SELECT revision FROM shadow_v2.control')
                    fixture.c.execute('SELECT shadow_v2.complete_canonical(%s,%s,%s)',(epoch,plan,revision))
                    native_verify=serving.verify_constraints
                    proofs=[]
                    def verify_both(bank,impact=None):
                        proofs.append(impact)
                        native_verify(bank,impact)
                        # The exact real-projector output must also pass the
                        # original full validator, including retained overlays.
                        native_verify(bank)
                    with patch.object(serving,'can_keep_projection',side_effect=serving.can_keep_projection if cycle not in (4,6) else lambda *args:False), patch.object(serving,'reverse_projection',wraps=serving.reverse_projection) as reverse, patch.object(serving,'verify_constraints',side_effect=verify_both):
                        self.assertTrue(build_once(source,keys[1:],os.environ['SHADOW_SPLIT_TEST_BINARY']))
                        if cycle in (3,5):
                            reverse.assert_not_called()
                            self.assertIsNotNone(proofs[0])
                            self.assertTrue(proofs[0].complete)
                        if cycle in (4,6,7):
                            reverse.assert_called_once()
                            self.assertIsNone(proofs[0])
                    self.assertEqual(source.execute('SELECT bank,sequence,ready FROM shadow_v2.serving').fetchone(),
                        {'bank':'a' if cycle%2 else 'b','sequence':cycle,'ready':True})
                    with psycopg.connect(os.environ[keys[1 if cycle%2 else 2]]) as bank:
                        if cycle == 7:
                            self.assertEqual(bank.execute('SELECT count(*) FROM covenant_utxos WHERE txid=%s',(H1,)).fetchone()[0],0)
                            changed={r[0] for r in fixture.c.execute('SELECT DISTINCT table_name FROM shadow_v2.undo WHERE plan_id=%s',(plan,))}
                            self.assertIn('covenant_utxos',changed)
                            continue
                        self.assertEqual(bank.execute('SELECT amount_sompi FROM covenant_utxos WHERE txid=%s',(H1,)).fetchone()[0],5+min(cycle,2))
                        self.assertEqual(bank.execute('SELECT total_balance::text FROM kcc20_owner_portfolio_assets WHERE owner_identifier=%s AND canonical_token_id=%s',
                                                      (bytes([17])*32,bytes([49])*32)).fetchone()[0],str(24+min(cycle,3)))
                        derived=(bank.execute("SELECT to_jsonb(p)-'refreshed_at_ms' FROM kcc20_owner_portfolio_assets p ORDER BY owner_identifier,canonical_token_id").fetchall(),
                                 bank.execute('SELECT name,last_dirty_id FROM kcc20_projection_state ORDER BY name').fetchall())
                        if cycle == 3:
                            projected=derived
                        if cycle == 4:
                            self.assertEqual(derived,projected,'retained projection differs from full rebuild')
                        market=bank.execute('SELECT volume_24h_sompi::text,volume_7d_sompi::text,source_blue_score FROM kcc20_market_summaries WHERE token_id=%s',(bytes([49])*32,)).fetchone()
                        self.assertEqual(market,('10','10',10) if cycle<5 else ('0','10',11))
                        if cycle>=5:
                            self.assertEqual(bank.execute('SELECT revision,removed_at_ms FROM rest_replay_removed_blocks WHERE block_hash=%s',(old_header,)).fetchone(),(1,86402000))
                            self.assertEqual(bank.execute('SELECT epoch,revision FROM snapshot_claim_history_revision').fetchone(),fixture.c.execute('SELECT epoch,revision FROM snapshot_claim_history_revision').fetchone())
                            # Compare every derived table touched by the real
                            # projector, not just one balance or row count.
                            tables=[r[0] for r in bank.execute('SELECT DISTINCT table_name FROM serving_v2.projection_undo ORDER BY table_name')]
                            snapshot={table:bank.execute(sql.SQL("SELECT coalesce(jsonb_agg(v ORDER BY v::text),'[]'::jsonb) FROM (SELECT to_jsonb(p)-'refreshed_at_ms'-'updated_at_ms' AS v FROM {} p) q").format(sql.Identifier(table))).fetchone()[0] for table in tables}
                            if cycle==5:
                                header_projection=snapshot
                            else:
                                self.assertEqual(snapshot,header_projection,'header-only retained projection differs from forced reversal')
                if publication_race:
                    # Build a third completion, then commit a newer reorg after the
                    # real projector finishes but before its selector publication.
                    from concurrent.futures import ThreadPoolExecutor
                    from threading import Event
                    from unittest.mock import patch
                    import serving
                    epoch=fixture.scalar("SELECT shadow_v2.acquire('before-reorg')")
                    plan=fixture.scalar("SELECT shadow_v2.begin_canonical(%s,%s,%s,10,%s)",
                        (epoch,H0,H0,Jsonb([{'kind':'anchor','evidence':{'hash':H0.hex()}}])))
                    with fixture.c.transaction():
                        fixture.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
                        fixture.c.execute('UPDATE covenant_utxos SET amount_sompi=99 WHERE txid=%s',(H1,))
                        fixture.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)',(epoch,plan))
                    fixture.c.execute("SELECT shadow_v2.consumer_done(%s,%s,'ingestor')",(epoch,plan))
                    fixture.c.execute('SELECT shadow_v2.complete_canonical(%s,%s,%s)',
                        (epoch,plan,fixture.scalar('SELECT revision FROM shadow_v2.control')))
                    projected,continue_publication=Event(),Event()
                    real_run=serving.subprocess.run
                    def pause_after_projection(*args,**kwargs):
                        result=real_run(*args,**kwargs)
                        projected.set()
                        if not continue_publication.wait(30):
                            raise AssertionError('publication synchronization timed out')
                        return result
                    def build_old_target():
                        with psycopg.connect(os.environ[keys[0]],autocommit=True,row_factory=dict_row) as concurrent_source:
                            return build_once(concurrent_source,keys[1:],os.environ['SHADOW_SPLIT_TEST_BINARY'])
                    with ThreadPoolExecutor(max_workers=1) as executor:
                        with patch.object(serving.subprocess,'run',side_effect=pause_after_projection):
                            pending=executor.submit(build_old_target)
                            try:
                                self.assertTrue(projected.wait(60),'projector never reached publication boundary')
                                epoch=fixture.scalar("SELECT shadow_v2.acquire('reorg')")
                                plan=fixture.scalar("SELECT shadow_v2.begin_canonical(%s,%s,%s,10,%s)",
                                    (epoch,H0,H0,Jsonb([{'kind':'remove','evidence':{'hash':H1.hex()}}])))
                                self.assertFalse(fixture.scalar('SELECT ready FROM shadow_v2.serving'))
                                # Canonical effects are fixture writes under real
                                # fencing. Rust regressions cover domain reversal.
                                with fixture.c.transaction():
                                    fixture.c.execute('SELECT shadow_v2.fence(%s,%s)',(epoch,plan))
                                    fixture.c.execute('UPDATE covenant_utxos SET amount_sompi=5 WHERE txid=%s',(H1,))
                                    fixture.c.execute('SELECT shadow_v2.finish_step(%s,%s,0)',(epoch,plan))
                                fixture.c.execute("SELECT shadow_v2.consumer_done(%s,%s,'ingestor')",(epoch,plan))
                                fixture.c.execute('SELECT shadow_v2.complete_canonical(%s,%s,%s)',
                                    (epoch,plan,fixture.scalar('SELECT revision FROM shadow_v2.control')))
                            finally:
                                continue_publication.set()
                            self.assertFalse(pending.result(timeout=30),'superseded projection must remain unpublished')
                    self.assertEqual(source.execute('SELECT bank,sequence,ready,reorg_epoch FROM shadow_v2.serving').fetchone(),
                        {'bank':'b','sequence':2,'ready':False,'reorg_epoch':1})
                    self.assertTrue(build_once(source,keys[1:],os.environ['SHADOW_SPLIT_TEST_BINARY']))
                    self.assertEqual(source.execute('SELECT bank,sequence,ready,reorg_epoch FROM shadow_v2.serving').fetchone(),
                        {'bank':'a','sequence':4,'ready':True,'reorg_epoch':1})
                    with psycopg.connect(os.environ[keys[1]]) as bank:
                        self.assertEqual(bank.execute('SELECT amount_sompi FROM covenant_utxos WHERE txid=%s',(H1,)).fetchone()[0],5)
        finally:
            for key,value in old.items():
                if value is None: os.environ.pop(key,None)
                else: os.environ[key]=value
            for name in banks:
                self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(name)))
            fixture.doCleanups()


class ServingBank(unittest.TestCase):
    def setUp(self):
        self.dsn=os.environ['SHADOW_TEST_ADMIN_DSN']
        self.name='split_bank_test_'+uuid.uuid4().hex
        self.admin=psycopg.connect(self.dsn,autocommit=True)
        self.admin.execute(sql.SQL("CREATE DATABASE {} TEMPLATE template0 ENCODING 'UTF8'").format(sql.Identifier(self.name)))
        self.c=psycopg.connect(self.dsn,dbname=self.name,autocommit=True,row_factory=dict_row)
        self.addCleanup(self.cleanup)
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/004_serving_bank.sql').read_text())
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/005_serving_pages.sql').read_text())
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/006_serving_metadata.sql').read_text())
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/007_serving_indexed_keys.sql').read_text())
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/008_serving_replay_role.sql').read_text())
        self.c.execute('SELECT serving_v2.prepare_metadata()')
        self.c.execute("INSERT INTO serving_v2.bank(bank,instance_id,network,decoder_revision,checkpoint_hash) VALUES('a',%s,'testnet-10','fixture',%s)",(uuid.uuid4(),H0))
        self.c.execute("SET serving_v2.epoch='0'")
        self.c.execute('CREATE TABLE parent(id integer PRIMARY KEY,value text); CREATE TABLE child(id integer PRIMARY KEY,parent_id integer REFERENCES parent(id) ON DELETE CASCADE)')
        for table in ('parent','child'):
            self.c.execute(sql.SQL('CREATE TRIGGER shadow_v2_guard BEFORE INSERT OR UPDATE OR DELETE ON {} FOR EACH STATEMENT EXECUTE FUNCTION shadow_v2.guard_statement()').format(sql.Identifier(table)))
            self.c.execute(sql.SQL('CREATE TRIGGER shadow_v2_write AFTER INSERT OR UPDATE OR DELETE ON {} FOR EACH ROW EXECUTE FUNCTION shadow_v2.guard_write()').format(sql.Identifier(table)))

    def cleanup(self):
        self.c.close()
        self.admin.execute(sql.SQL('DROP DATABASE {} WITH (FORCE)').format(sql.Identifier(self.name)))
        self.admin.close()

    def delta(self,seq,table,before,after):
        self.c.execute('SELECT serving_v2.apply_delta(%s,%s,%s,%s)',
            (seq,table,Jsonb(before) if before is not None else None,Jsonb(after) if after is not None else None))

    def test_removed_receipt_lookup_uses_block_index(self):
        # A receipt for an old TX must not scan unrelated later removals.
        self.c.execute("INSERT INTO shadow_v2.acceptance_events SELECT n,0,'removed',NULL,decode(md5(n::text),'hex') FROM generate_series(1,10000) n")
        self.c.execute("INSERT INTO shadow_v2.acceptance_events VALUES(10001,0,'removed',NULL,%s)",(H1,))
        self.c.execute('ANALYZE shadow_v2.acceptance_events')
        query="SELECT EXISTS(SELECT 1 FROM shadow_v2.acceptance_events WHERE kind='removed' AND block_hash=%s AND (plan_id,cursor)>(%s,%s))"
        self.assertTrue(self.c.execute(query,(H1,1,0)).fetchone()['exists'])
        self.assertFalse(self.c.execute(query,(H1,10001,0)).fetchone()['exists'])
        plan=self.c.execute('EXPLAIN (FORMAT JSON) '+query,(H1,1,0)).fetchone()['QUERY PLAN']
        def indexes(node):
            return [node.get('Index Name')]+[name for child in node.get('Plans',[]) for name in indexes(child)]
        self.assertIn('direct_sync_removals',indexes(plan[0]['Plan']))

    def page(self, rows):
        return self.c.execute('SELECT serving_v2.apply_page(%s)', (Jsonb(rows),)).fetchone()

    def test_page_repeated_mutations_retry_and_rollback(self):
        a={'id':1,'value':'a'};b={'id':1,'value':'b'}
        rows=[dict(id=1,table_name='parent',before_row=None,after_row=a),
              dict(id=2,table_name='parent',before_row=a,after_row=b)]
        self.page(rows)
        self.page(rows)  # Lost response: a whole-page retry cannot apply twice.
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),b)
        with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):
            self.page([dict(id=3,table_name='parent',before_row=b,after_row=a),
                       dict(id=4,table_name='parent',before_row=b,after_row=None)])
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),b)
        self.assertEqual(self.c.execute('SELECT delta_cursor FROM serving_v2.bank').fetchone()['delta_cursor'],2)

    def test_metadata_cache_expires_at_commit_and_observes_schema_changes(self):
        a={'id':1,'value':'a'}
        with self.c.transaction():
            self.page([dict(id=1,table_name='parent',before_row=None,after_row=a)])
            self.assertEqual(self.c.execute('SELECT count(*) AS n FROM pg_temp.serving_page_metadata').fetchone()['n'],1)
        self.assertEqual(self.c.execute('SELECT count(*) AS n FROM pg_temp.serving_page_metadata').fetchone()['n'],0)
        self.c.execute('ALTER TABLE parent ADD COLUMN extra text')
        before={**a,'extra':None};after={**a,'extra':'new column'}
        self.page([dict(id=2,table_name='parent',before_row=before,after_row=after)])
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),after)

    def test_metadata_cache_protects_definition_until_page_commits(self):
        with psycopg.connect(self.dsn,dbname=self.name,autocommit=True) as other:
            other.execute("SET lock_timeout='100ms'")
            with self.c.transaction():
                self.page([dict(id=1,table_name='parent',before_row=None,after_row={'id':1,'value':'a'})])
                with self.assertRaises(psycopg.errors.LockNotAvailable):
                    other.execute('ALTER TABLE parent ADD COLUMN extra text')
            other.execute('ALTER TABLE parent ADD COLUMN extra text')

    def test_old_worker_without_metadata_cache_remains_compatible(self):
        self.c.execute('DROP TABLE pg_temp.serving_page_metadata')
        self.delta(1,'parent',None,{'id':1,'value':'a'})
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),{'id':1,'value':'a'})

    def test_metadata_migration_preserves_acl_and_failed_page_cache_rolls_back(self):
        before=self.c.execute('SELECT * FROM serving_v2.bank').fetchone()
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/006_serving_metadata.sql').read_text())
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/007_serving_indexed_keys.sql').read_text())
        self.assertEqual(self.c.execute('SELECT * FROM serving_v2.bank').fetchone(),before)
        self.assertFalse(self.c.execute("SELECT EXISTS(SELECT 1 FROM pg_proc p CROSS JOIN LATERAL aclexplode(p.proacl) a WHERE p.oid IN ('serving_v2.apply_row(text,jsonb,jsonb)'::regprocedure,'serving_v2.prepare_metadata()'::regprocedure) AND a.grantee=0 AND a.privilege_type='EXECUTE') AS granted").fetchone()['granted'])
        a={'id':1,'value':'a'}
        with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):
            self.page([dict(id=1,table_name='parent',before_row=None,after_row=a),
                       dict(id=2,table_name='parent',before_row={**a,'value':'wrong'},after_row=None)])
        self.assertEqual(self.c.execute('SELECT count(*) AS n FROM pg_temp.serving_page_metadata').fetchone()['n'],0)
        self.assertEqual(self.c.execute('SELECT count(*) AS n FROM parent').fetchone()['n'],0)

    def test_replay_primary_key_lookup_uses_index_on_large_family(self):
        self.c.execute('CREATE TABLE large_family(id bigint PRIMARY KEY,value text)')
        self.c.execute("INSERT INTO large_family SELECT n,'payload' FROM generate_series(1,500000) n")
        self.c.execute('ANALYZE large_family')
        before={'id':1,'value':'payload'}
        with self.c.transaction():
            self.delta(1,'large_family',before,{**before,'value':None})
            predicate=self.c.execute("SELECT pk_predicate FROM pg_temp.serving_page_metadata WHERE table_name='large_family'").fetchone()['pk_predicate']
            plan=self.c.execute(sql.SQL('EXPLAIN (FORMAT JSON) SELECT to_jsonb(t) FROM large_family t,jsonb_populate_record(NULL::large_family,%s) k WHERE {}').format(sql.SQL(predicate)),(Jsonb(before),)).fetchone()['QUERY PLAN']
            self.assertIn('large_family_pkey',str(plan))
            self.assertIn('Index Cond',str(plan))
        self.delta(2,'large_family',{**before,'value':None},None)
        self.assertIsNone(self.c.execute('SELECT * FROM large_family WHERE id=1').fetchone())

    def test_primary_key_include_nullable_column_is_not_a_key(self):
        self.c.execute('CREATE TABLE covered_pk(id integer,note text,PRIMARY KEY(id) INCLUDE(note))')
        before={'id':1,'note':None};after={'id':1,'note':'updated'}
        self.delta(1,'covered_pk',None,before)
        self.delta(2,'covered_pk',before,after)
        self.assertEqual(self.c.execute('SELECT * FROM covered_pk').fetchone(),after)
        self.delta(3,'covered_pk',after,None)
        self.assertIsNone(self.c.execute('SELECT * FROM covered_pk').fetchone())

    def test_composite_key_change_null_values_and_null_key_rollback(self):
        self.c.execute('CREATE TABLE composite_key(a integer,b text,value text,PRIMARY KEY(a,b))')
        before={'a':1,'b':'old','value':None};after={'a':2,'b':'new','value':None}
        self.delta(1,'composite_key',None,before)
        self.delta(2,'composite_key',before,after)
        self.assertEqual(self.c.execute('SELECT * FROM composite_key').fetchone(),after)
        with self.assertRaises(psycopg.errors.NotNullViolation):
            self.delta(3,'composite_key',after,{**after,'a':None})
        self.assertEqual(self.c.execute('SELECT * FROM composite_key').fetchone(),after)
        self.assertEqual(self.c.execute('SELECT delta_cursor FROM serving_v2.bank').fetchone()['delta_cursor'],2)
        self.delta(3,'composite_key',after,None)
        self.assertIsNone(self.c.execute('SELECT * FROM composite_key').fetchone())

    def test_genesis_lookup_uses_index_and_preserves_exact_hex_matching(self):
        self.c.execute('CREATE TABLE covenants(genesis_txid bytea)')
        self.c.execute("INSERT INTO covenants SELECT decode(lpad(to_hex(n),64,'0'),'hex') FROM generate_series(1,60000) n")
        self.c.execute('INSERT INTO covenants VALUES(%s),(%s)',(bytes.fromhex('ab'*32),b''))
        self.c.execute('CREATE INDEX genesis_lookup ON covenants(genesis_txid) WHERE genesis_txid IS NOT NULL; ANALYZE covenants')
        evidence=[{'transaction_id':v} for v in ['ab'*32,'AB'*32,'not-hex','a','',None]]+[{}]
        with self.c.cursor() as writer:
            writer.executemany("INSERT INTO shadow_v2.steps VALUES(7,%s,'apply',%s)",[(i,Jsonb(v)) for i,v in enumerate(evidence)])
        self.c.execute('ANALYZE shadow_v2.steps')
        old="encode(c.genesis_txid,'hex')=s.evidence->>'transaction_id'"
        query="SELECT s.ordinal FROM shadow_v2.steps s WHERE s.plan_id=7 AND EXISTS(SELECT 1 FROM covenants c WHERE {}) ORDER BY s.ordinal"
        self.assertEqual(self.c.execute(query.format(GENESIS_MATCH)).fetchall(),self.c.execute(query.format(old)).fetchall())
        self.assertEqual(self.c.execute(query.format(GENESIS_MATCH)).fetchall(),[{'ordinal':0},{'ordinal':4}])
        plan=self.c.execute('EXPLAIN (FORMAT JSON) '+query.format(GENESIS_MATCH)).fetchone()['QUERY PLAN']
        self.assertIn('genesis_lookup',str(plan))
        self.assertIn('Index Cond',str(plan))

    def test_paged_proof_transfer_retry_and_late_error_rollback(self):
        source=ServingBank()
        source.setUp()
        try:
            source.c.execute('CREATE TABLE public.covenants(genesis_txid bytea)')
            with source.c.cursor() as writer:
                writer.executemany('INSERT INTO shadow_v2.acceptance_events VALUES(7,%s,%s,%s,%s)',
                    [(n*2,'accepted',n.to_bytes(32,'big'),H1) for n in range(300)])
                writer.executemany('INSERT INTO public.covenants VALUES(%s)',[(n.to_bytes(32,'big'),) for n in range(300)])
                writer.executemany("INSERT INTO shadow_v2.steps VALUES(7,%s,'apply',%s)",
                    [(n*3,Jsonb({'transaction_id':n.to_bytes(32,'big').hex()})) for n in range(300)])
            self.c.execute('ALTER TABLE shadow_v2.steps ADD CONSTRAINT late_failure CHECK(ordinal<897)')
            with self.assertRaises(psycopg.errors.CheckViolation):
                with self.c.transaction(): transfer_proofs(source.c,self.c,7)
            self.assertEqual(self.c.execute('SELECT count(*) AS n FROM shadow_v2.acceptance_events').fetchone()['n'],0)
            self.assertEqual(self.c.execute('SELECT count(*) AS n FROM shadow_v2.steps').fetchone()['n'],0)
            self.c.execute('ALTER TABLE shadow_v2.steps DROP CONSTRAINT late_failure')
            for _ in range(2):
                with self.c.transaction(): transfer_proofs(source.c,self.c,7)
            self.assertEqual(self.c.execute('SELECT count(*) AS n FROM shadow_v2.acceptance_events').fetchone()['n'],300)
            self.assertEqual(self.c.execute('SELECT count(*) AS n FROM shadow_v2.steps').fetchone()['n'],300)
            self.assertEqual(self.c.execute('SELECT evidence FROM shadow_v2.steps WHERE ordinal=897').fetchone()['evidence'],{'transaction_id':(299).to_bytes(32,'big').hex()})
            self.c.execute('DELETE FROM shadow_v2.acceptance_events; DELETE FROM shadow_v2.steps')
            source.c.execute("UPDATE shadow_v2.steps SET evidence=evidence || jsonb_build_object('payload',repeat('x',16777216)) WHERE ordinal=897")
            with self.assertRaisesRegex(ValueError,'genesis proof exceeds page byte budget'):
                with self.c.transaction(): transfer_proofs(source.c,self.c,7)
            self.assertEqual(self.c.execute('SELECT count(*) AS n FROM shadow_v2.acceptance_events').fetchone()['n'],0)
            self.assertEqual(self.c.execute('SELECT count(*) AS n FROM shadow_v2.steps').fetchone()['n'],0)
        finally:
            source.doCleanups()

    def test_page_limits_order_and_epoch(self):
        row=dict(id=1,table_name='parent',before_row=None,after_row={'id':1,'value':'a'})
        for rows in ([row]*129, [row,row], [{**row,'id':2},row], [{**row,'id':0}],
                     [{**row,'after_row':{'id':1,'value':'a'*16777216}}]):
            with self.assertRaises(psycopg.Error): self.page(rows)
            self.assertEqual(self.c.execute('SELECT count(*) AS n FROM parent').fetchone()['n'],0)
        self.c.execute('UPDATE serving_v2.bank SET build_epoch=1')
        with self.assertRaises(psycopg.Error): self.page([row])

    def test_reverse_page_is_bounded_and_resumable(self):
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute("INSERT INTO parent SELECT n,'projected' FROM generate_series(1,130) n")
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        self.assertEqual(self.c.execute('SELECT serving_v2.reverse_page() AS n').fetchone()['n'],128)
        self.assertEqual(self.c.execute('SELECT count(*) AS n FROM parent').fetchone()['n'],2)
        reverse_projection(self.c)
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()['projection_bytes'],0)

    def test_page_migration_rerun_preserves_old_writer_and_checkpoint(self):
        self.delta(1,'parent',None,{'id':1,'value':'a'})
        before=self.c.execute('SELECT * FROM serving_v2.bank').fetchone()
        self.c.execute((ROOT/'crates/tn12-indexer-db/shadow-migrations/005_serving_pages.sql').read_text())
        self.assertEqual(self.c.execute('SELECT * FROM serving_v2.bank').fetchone(),before)
        self.delta(2,'parent',{'id':1,'value':'a'},{'id':1,'value':'b'})
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),{'id':1,'value':'b'})

    def test_reverse_page_failure_rolls_back_rows_and_journal(self):
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute("INSERT INTO parent VALUES(1,'a'),(2,'b')")
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        self.c.execute("UPDATE parent SET value='wrong' WHERE id=1")
        before=self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone()
        with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):
            self.c.execute('SELECT serving_v2.reverse_page()')
        self.assertEqual(self.c.execute('SELECT count(*) AS n FROM parent').fetchone()['n'],2)
        self.assertEqual(self.c.execute('SELECT count(*) AS n FROM serving_v2.projection_undo').fetchone()['n'],2)
        self.assertEqual(self.c.execute('SELECT projection_bytes FROM serving_v2.bank').fetchone(),before)

    def test_insert_update_delete_idempotent_and_atomic_cursor(self):
        a={'id':1,'value':'a'};b={'id':1,'value':'b'}
        self.delta(1,'parent',None,a)
        self.delta(1,'parent',None,a)
        with self.assertRaises(RuntimeError):
            with self.c.transaction():
                self.delta(2,'parent',a,b)
                raise RuntimeError('crash')
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),a)
        self.assertEqual(self.c.execute('SELECT delta_cursor FROM serving_v2.bank').fetchone()['delta_cursor'],1)
        self.delta(2,'parent',a,b)
        self.delta(3,'parent',b,None)
        self.assertEqual(self.c.execute('SELECT count(*) AS n FROM parent').fetchone()['n'],0)

    def test_preimage_mismatch_and_sealed_bank_rejected(self):
        self.delta(1,'parent',None,{'id':1,'value':'a'})
        with self.assertRaisesRegex(psycopg.Error,'preimage mismatch'):
            self.delta(2,'parent',{'id':1,'value':'wrong'},None)
        self.c.execute('UPDATE serving_v2.bank SET building=false')
        with self.assertRaises(psycopg.Error): self.delta(2,'parent',{'id':1,'value':'a'},None)
        with self.assertRaisesRegex(psycopg.Error,'sealed'):
            self.c.execute("UPDATE parent SET value='unpublished'")

    def test_projection_cascades_are_reversed_before_next_delta(self):
        self.delta(1,'parent',None,{'id':1,'value':'canonical'})
        self.delta(2,'child',None,{'id':1,'parent_id':1})
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=true')
        self.c.execute("UPDATE parent SET value='projected'")
        self.c.execute('DELETE FROM parent')
        self.c.execute('UPDATE serving_v2.bank SET capture_projection=false')
        reverse_projection(self.c)
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),{'id':1,'value':'canonical'})
        self.assertEqual(self.c.execute('SELECT * FROM child').fetchone(),{'id':1,'parent_id':1})
        self.assertEqual(self.c.execute('SELECT projection_bytes,delta_cursor FROM serving_v2.bank').fetchone(),{'projection_bytes':0,'delta_cursor':2})
        self.delta(3,'parent',{'id':1,'value':'canonical'},{'id':1,'value':'next'})
        verify_constraints(self.c)

    def test_fk_validation_rejects_incomplete_effect_stream(self):
        self.delta(1,'child',None,{'id':1,'parent_id':999})
        with self.assertRaises(psycopg.errors.ForeignKeyViolation): verify_constraints(self.c)

    def test_old_builder_and_projector_are_fenced_after_takeover(self):
        self.delta(1,'parent',None,{'id':1,'value':'a'})
        self.c.execute('UPDATE serving_v2.bank SET build_epoch=1')
        with self.assertRaises(psycopg.Error): self.delta(2,'parent',{'id':1,'value':'a'},None)
        with self.assertRaises(psycopg.Error): self.c.execute("UPDATE parent SET value='stale'")
        self.assertEqual(self.c.execute('SELECT * FROM parent').fetchone(),{'id':1,'value':'a'})


if __name__ == '__main__':
    unittest.main()
