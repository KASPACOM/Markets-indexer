"""Owned disposable Docker fixture, with no published database port."""
import os
from pathlib import Path
import subprocess
import tempfile
import time
import unittest
import uuid

ROOT=Path(__file__).resolve().parents[2]
IMAGE=os.environ.get('SHADOW_BOOTSTRAP_IMAGE','postgres:16-bookworm')
MAJOR=os.environ.get('SHADOW_BOOTSTRAP_MAJOR','16')

class Bootstrap(unittest.TestCase):
 def test_private_bootstrap_credentials_identity_and_restart(self):
  self.bootstrap_fixture()

 def test_shutdown_failure_keeps_incomplete_marker_and_runs_cleanup(self):
  self.bootstrap_fixture(shutdown_failure=True)

 def bootstrap_fixture(self, shutdown_failure=False):
  name='markets-bootstrap-test-'+uuid.uuid4().hex
  instance=str(uuid.uuid4())
  with tempfile.TemporaryDirectory() as directory:
   password=Path(directory)/'password';password.write_text('a'*64);password.chmod(0o444)
   def run(args,ok=True):
    p=subprocess.run(['docker',*args],capture_output=True,text=True,timeout=90)
    if ok:self.assertEqual(p.returncode,0,p.stderr[-2000:])
    return p
   try:
    run(['run','--detach','--name',name,'-e','POSTGRES_PASSWORD=disposable_test_only','-e','POSTGRES_DB=tn10_indexer_dev','-e','PGDATA=/var/lib/postgresql/data/pgdata',IMAGE])
    deadline=time.monotonic()+45
    while run(['exec',name,'pg_isready','-U','postgres'],ok=False).returncode:
     if time.monotonic()>deadline:self.fail('fixture startup timeout')
     time.sleep(.25)
    run(['stop',name])
    command=['run','--rm','--user','999:999','--volumes-from',name,
     '--mount',f'type=bind,src={ROOT}/scripts/dev/bootstrap_clone.sh,dst=/bootstrap.sh,readonly',
     '--mount',f'type=bind,src={password},dst=/admin-password,readonly']
    env={'PGDATA':'/var/lib/postgresql/data/pgdata','SOURCE_VOLUME_ID':'vol-source','CLONE_VOLUME_ID':'vol-copy',
     'INSTANCE_ID':instance,'SOURCE_REVISION':'5388eae95f439ba74cd91c30a40c9c1876e2fee0',
     'DECODER_REVISION':'2306f23cd3bacff4ead8d78477563697579a6057','SNAPSHOT_ID':'snap-test',
     'ADMIN_PASSWORD_FILE':'/admin-password','EXPECTED_PG_MAJOR':MAJOR,'POSTGRES_SHARED_BUFFERS':'32MB'}
    if shutdown_failure:
     # Fail only the normal stop; the EXIT trap must retry the real shutdown.
     wrapper=Path(directory)/'pg_ctl'
     wrapper.write_text('''#!/bin/bash
set -eu
if [[ "${!#}" == stop && ! -e "$PGDATA/test-stop-failed" ]]; then
  touch "$PGDATA/test-stop-failed"
  exit 37
fi
exec /usr/lib/postgresql/'''+MAJOR+'''/bin/pg_ctl "$@"
''')
     wrapper.chmod(0o555)
     command+=['--mount',f'type=bind,src={wrapper},dst=/test-bin/pg_ctl,readonly']
     env['PATH']=f'/test-bin:/usr/lib/postgresql/{MAJOR}/bin:/usr/local/bin:/usr/bin:/bin'
    for k,v in env.items():command+=['-e',k+'='+v]
    command+=['--entrypoint','bash',IMAGE,'/bootstrap.sh']
    if shutdown_failure:
     self.assertEqual(run(command,ok=False).returncode,37)
     run(['run','--rm','--user','999:999','--volumes-from',name,'--entrypoint','bash',IMAGE,'-euc',
      'd=/var/lib/postgresql/data/pgdata; test -f "$d/markets-v2-bootstrap-started"; '
      'test ! -e "$d/markets-v2-bootstrap-complete"; test ! -e "$d/postmaster.pid"'])
     retry=run(command,ok=False)
     self.assertNotEqual(retry.returncode,0)
     self.assertIn('Incomplete clone bootstrap',retry.stderr)
     return
    run(command);run(command) # completed bootstrap is idempotent
    run(['start',name])
    deadline=time.monotonic()+30
    while run(['exec',name,'pg_isready'],ok=False).returncode:
     if time.monotonic()>deadline:self.fail('copy startup timeout')
     time.sleep(.25)
    result=run(['exec',name,'psql','-X','-At','-U','markets_seed_admin','-d','markets_v2_dev','-c',
      "SHOW listen_addresses; SELECT rolname FROM pg_roles WHERE rolcanlogin; SELECT metadata->>'instance_id' FROM seed_bootstrap.identity;"])
    self.assertEqual(result.stdout.splitlines(),['127.0.0.1','markets_seed_admin',instance])
    denied=run(['exec','-e','PGPASSWORD=disposable_test_only',name,'psql','-X','-h','127.0.0.1','-U','postgres','-d','postgres','-c','SELECT 1'],ok=False)
    self.assertNotEqual(denied.returncode,0)
    wrong=command.copy();wrong[wrong.index('INSTANCE_ID='+instance)]='INSTANCE_ID='+str(uuid.uuid4())
    self.assertNotEqual(run(wrong,ok=False).returncode,0)
   finally:
    run(['container','remove','--force','--volumes',name],ok=False)

if __name__=='__main__':unittest.main()
