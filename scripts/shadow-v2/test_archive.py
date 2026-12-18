"""Archive integrity and replay dispatch tests; Rust tests execute the decoder."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import unittest
from unittest.mock import patch

import psycopg
import archive
import test_snapshot as snapshot_tests
H=snapshot_tests.H


class Archives(unittest.TestCase):
    def setUp(self):
        self.fixture=snapshot_tests.Snapshots();self.fixture.setUp()
        self.fixture.export();self.fixture.import_()
        self.environment=patch.dict(os.environ,{
            'SHADOW_DATABASE_URL':os.environ['SHADOW_TEST_TARGET'],
            'SHADOW_INSTANCE_ID':self.fixture.instance})
        self.environment.start()
        with psycopg.connect(os.environ['SHADOW_DATABASE_URL']) as c:
            c.execute('UPDATE shadow_v2.control SET source_validated=true')
            e=c.execute("SELECT shadow_v2.acquire('archive-test')").fetchone()[0]
            self.plan=c.execute("SELECT shadow_v2.begin_plan(%s,%s,%s,10,ARRAY['ingestor','projection'],'[]')",(e,H,H)).fetchone()[0]
            for consumer in ('ingestor','projection'):
                c.execute('SELECT shadow_v2.consumer_done(%s,%s,%s)',(e,self.plan,consumer))
            c.execute('SELECT shadow_v2.publish(%s,%s,0)',(e,self.plan))
            c.execute('SELECT shadow_v2.release(%s,%s)',(e,self.plan))
        self.directory=Path(self.fixture.directory.name)/'archive'
        archive.export(argparse.Namespace(source_env='SHADOW_DATABASE_URL',after_plan=0,limit=100,
            output=str(self.directory),decoder_revision='synthetic-test'))
        self.args=argparse.Namespace(input=str(self.directory),decoder_revision='synthetic-test',binary='pinned-test-binary')

    def tearDown(self):
        self.environment.stop();self.fixture.tearDown()

    def manifest(self):return json.loads((self.directory/'manifest.json').read_text())

    def test_export_preserves_identity_and_validated_dispatch(self):
        m=self.manifest()
        self.assertEqual(m['instance_id'],self.fixture.instance)
        self.assertEqual(len(m['plans']),1)
        plan=json.loads((self.directory/m['plans'][0]['file']).read_text())
        self.assertEqual(plan['base_hash'],H.hex())
        self.assertEqual(plan['decoder_revision'],'synthetic-test')
        with patch.object(archive.subprocess,'run') as run:
            archive.replay(self.args)
            self.assertEqual(run.call_count,1)
            self.assertEqual(run.call_args.args[0][:3],['pinned-test-binary','replay','--plan'])

    def test_corrupt_evidence_stops_before_binary(self):
        m=self.manifest()
        with (self.directory/m['plans'][0]['file']).open('ab') as f:f.write(b'corrupt')
        with patch.object(archive.subprocess,'run') as run:
            with self.assertRaisesRegex(ValueError,'checksum'):archive.replay(self.args)
            run.assert_not_called()

    def test_wrong_snapshot_instance_stops_before_binary(self):
        m=self.manifest();m['instance_id']='wrong-instance'
        (self.directory/'manifest.json').write_text(json.dumps(m))
        with patch.object(archive.subprocess,'run') as run:
            with self.assertRaisesRegex(ValueError,'snapshot instance mismatch'):archive.replay(self.args)
            run.assert_not_called()

    def test_export_rejects_decoder_relabel(self):
        with self.assertRaisesRegex(ValueError,'decoder'):
            archive.export(argparse.Namespace(source_env='SHADOW_DATABASE_URL',after_plan=0,limit=100,
                output=str(self.directory.parent/'wrong-decoder'),decoder_revision='wrong'))

    def test_export_rejects_retired_range(self):
        with psycopg.connect(os.environ['SHADOW_DATABASE_URL']) as c:
            c.execute('CREATE TABLE shadow_v2.retention_floor(plan_id bigint)')
            c.execute('INSERT INTO shadow_v2.retention_floor VALUES(%s)',(self.plan,))
        with self.assertRaisesRegex(ValueError,'retained recovery boundary'):
            archive.export(argparse.Namespace(source_env='SHADOW_DATABASE_URL',after_plan=0,limit=100,
                output=str(self.directory.parent/'retired-range'),decoder_revision='synthetic-test'))

    def test_large_plan_export_and_replay_dispatch_streams_beyond_64_mib(self):
        root=Path(__file__).resolve().parents[2]
        with psycopg.connect(os.environ['SHADOW_DATABASE_URL']) as c:
            c.execute((root/'crates/tn12-indexer-db/shadow-migrations/017_paged_preparation.sql').read_text())
            epoch=c.execute("SELECT shadow_v2.acquire('large-archive')").fetchone()[0]
            plan=c.execute("SELECT shadow_v2.begin_paged(%s,%s,%s,10,'[]',300,75000000,NULL,false)",(epoch,H,H)).fetchone()[0]
            c.execute("INSERT INTO shadow_v2.steps(plan_id,ordinal,kind,evidence) SELECT %s,n,'apply',jsonb_build_object('ordinal',n,'payload',repeat('a',240000)) FROM generate_series(0,299) n",(plan,))
            for ordinal in range(300):
                c.execute('SELECT shadow_v2.finish_step(%s,%s,%s)',(epoch,plan,ordinal))
            for consumer in ('ingestor','projection'):
                c.execute('SELECT shadow_v2.consumer_done(%s,%s,%s)',(epoch,plan,consumer))
            revision=c.execute('SELECT revision FROM shadow_v2.control').fetchone()[0]
            c.execute('SELECT shadow_v2.publish(%s,%s,%s)',(epoch,plan,revision))
            c.execute('SELECT shadow_v2.release(%s,%s)',(epoch,plan))
        directory=self.directory.parent/'large-archive'
        archive.export(argparse.Namespace(source_env='SHADOW_DATABASE_URL',after_plan=self.plan,limit=100,output=str(directory),decoder_revision='synthetic-test'))
        m=json.loads((directory/'manifest.json').read_text())
        path=directory/m['plans'][0]['file']
        self.assertGreater(path.stat().st_size,64*1024*1024)
        # Parse one exported record at a time; order and identity must survive export.
        with path.open() as f:
            buffer = ''
            while ',"steps":[' not in buffer:
                chunk=f.read(65536);self.assertTrue(chunk)
                buffer += chunk
            buffer=buffer.split(',"steps":[',1)[1]
            decoder=json.JSONDecoder()
            for ordinal in range(300):
                buffer=buffer.lstrip()
                if ordinal:
                    self.assertTrue(buffer.startswith(','));buffer=buffer[1:].lstrip()
                while True:
                    try:
                        step,end=decoder.raw_decode(buffer)
                        break
                    except json.JSONDecodeError:
                        chunk=f.read(65536);self.assertTrue(chunk)
                        buffer+=chunk
                self.assertEqual(step,{'kind':'apply','evidence':{'ordinal':ordinal,'payload':'a'*240000}})
                buffer=buffer[end:]
            self.assertEqual((buffer+f.read()).strip(),']}')
        # The receipt matches the historical hash without loading the file.
        expected=hashlib.blake2b(digest_size=32)
        with path.open('rb') as f:
            for chunk in iter(lambda:f.read(65536),b''):expected.update(chunk)
        self.assertEqual(archive.archive_receipt(path),expected.digest())
        with patch.object(archive.subprocess,'run') as run:
            archive.replay(argparse.Namespace(input=str(directory),decoder_revision='synthetic-test',binary='pinned-test-binary'))
            self.assertEqual(run.call_count,1)

    def test_exact_completed_receipt_skips_replay(self):
        m=self.manifest();data=(self.directory/m['plans'][0]['file']).read_bytes()
        with psycopg.connect(os.environ['SHADOW_DATABASE_URL']) as c:
            c.execute('UPDATE shadow_v2.plans SET archive_digest=%s WHERE id=%s',
                (hashlib.blake2b(data,digest_size=32).digest(),self.plan))
        with patch.object(archive.subprocess,'run') as run:
            archive.replay(self.args);run.assert_not_called()


if __name__=='__main__':unittest.main(verbosity=2)
