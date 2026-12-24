#!/usr/bin/env python3
"""Read-only DEV inventory capture. Writes only new private evidence files.

Each PostgreSQL file is a separate repeatable-read observation, not a common
chain snapshot. This command never stops services, signs, imports or changes DBs.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import resource
import subprocess
import time
from preservation import BACKEND_FILE_LIMIT, ID_ARRAY_KEYS, ID_KEYS, NETWORK_KEYS, SOURCE_FILE_LIMIT, write_private

DATABASES = ('markets_v2', 'markets_serving_a', 'markets_serving_b')
COMPLETION_RESERVE_BYTES = 128
HOST = re.compile(r'^[a-zA-Z0-9][a-zA-Z0-9_.-]*$')
SQL = """
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout='30s';
SET LOCAL idle_in_transaction_session_timeout='60s';
SET LOCAL timezone='UTC';
SELECT jsonb_build_object('kind','observation','data',jsonb_build_object(
 'database',current_database(),'observedAt',clock_timestamp(),'repeatableRead',true,
 'databaseSnapshot',pg_current_snapshot()::text));
SELECT jsonb_build_object('kind','counts','data',jsonb_build_object(
 'activeOutputs',(SELECT count(*) FROM covenant_utxos WHERE status='active'),
 'tokenSummaries',(SELECT count(*) FROM kcc20_token_summaries),
 'openOrders',(SELECT count(*) FROM kcc20_owner_orders WHERE status='open')));
SELECT jsonb_build_object('kind','output','data',jsonb_build_object(
 'txid',encode(txid,'hex'),'vout',vout,'covenantId',encode(covenant_id,'hex'),
 'amount',amount_sompi::text,'scriptPublicKey',encode(script_pubkey,'hex'),
 'address',address,'state',state,'status',status,'createdBlock',encode(created_block,'hex')))
 FROM covenant_utxos WHERE status='active' ORDER BY txid,vout;
SELECT jsonb_build_object('kind','covenant','data',jsonb_build_object(
 'covenantId',encode(c.covenant_id,'hex'),'record',to_jsonb(c)))
 FROM covenants c WHERE c.covenant_id IN (
 SELECT covenant_id FROM covenant_utxos WHERE status='active' AND covenant_id IS NOT NULL
 UNION SELECT token_id FROM kcc20_token_summaries
 UNION SELECT wrapper_id FROM kcc20_token_summaries WHERE wrapper_id IS NOT NULL
 UNION SELECT token_id FROM kcc20_owner_orders WHERE status='open') ORDER BY c.covenant_id;
SELECT jsonb_build_object('kind','token','data',
 (to_jsonb(t)-'token_id'-'wrapper_id')||jsonb_build_object(
 'tokenId',encode(token_id,'hex'),'wrapperId',encode(wrapper_id,'hex')))
 FROM kcc20_token_summaries t ORDER BY token_id;
SELECT jsonb_build_object('kind','order','data',
 (to_jsonb(t)-'token_id'-'txid')||jsonb_build_object('tokenId',encode(token_id,'hex'),
 'txid',encode(txid,'hex'))) FROM kcc20_owner_orders t WHERE status='open' ORDER BY order_id;
SELECT jsonb_build_object('kind','migrations','data',jsonb_build_object('version',version::text,
 'checksum',encode(checksum,'hex'),'success',success)) FROM _sqlx_migrations ORDER BY version;
SELECT jsonb_build_object('kind','identity','data',to_jsonb(t)) FROM shadow_v2.identity t;
"""
CANONICAL = """
SELECT jsonb_build_object('kind','control','data',to_jsonb(t)) FROM shadow_v2.control t;
SELECT jsonb_build_object('kind','serving','data',to_jsonb(t)) FROM shadow_v2.serving t;
"""

BACKEND = 'const identityFields=' + json.dumps({key: 1 for key in sorted(ID_KEYS | ID_ARRAY_KEYS | set(NETWORK_KEYS))}) + ';\n' + r'''
const {MongoClient,BSON}=require('mongodb');
function networkFields(prefixes){
 return Object.fromEntries(prefixes.flatMap(prefix=>
  ['network','networkId','network_id'].map(key=>[prefix+'.'+key,1])));
}
(async()=>{
 const client=new MongoClient(process.env.MONGO_URI,{serverSelectionTimeoutMS:10000,socketTimeoutMS:30000});
 const startedAt=new Date().toISOString();
 try {
  await client.connect(); const db=client.db();
  const names=(await db.listCollections({},{nameOnly:true}).toArray()).map(x=>x.name).filter(n=>
   /^(fee_ticket_roots|wrapper_lifecycle_jobs|wrapper_market_overrides|kcom_campaign_drafts|kcom_vesting_positions|snapshot_migrations|snapshot_migration_governance_|kcc20_fee_wrapper_deploy_intents|wallet_operation_submissions|app_kcc20_token_actions|app_kcc20_fee_ticket_actions|dev_reset_archive_manifest)/.test(n)).sort();
  const collections={},counts={},deferredCollections={}; let bytes=0;
  const boundedFields={...identityFields,...networkFields(['feeSetup','feeSetup.transactions']),
   _id:1,key:1,rootId:1,rootOwner:1,utilityTokenId:1,utilityTokenAmount:1,
   discountBps:1,enabled:1,supportedMarketIds:1,canonicalCovenantId:1,canonicalTokenId:1,
   wrapperId:1,marketId:1,wrapperAddress:1,status:1,'feeSetup.status':1,
   'feeSetup.transactions.step':1,'feeSetup.transactions.txid':1,
   'feeSetup.transactions.outputHints':1,txidHex:1,wrapperDeployTxidHex:1,
   campaignId:1,revision:1,payload:1,artifactIds:1,slug:1,network:1,deploymentProtocol:1,state:1,
   sourceTicker:1,targetTicker:1,targetCheckpointDaaScore:1,tradingFeeSetup:1,deploymentStages:1,
   readiness:1,wrapperReadiness:1,artifacts:1,source:1,snapshotTarget:1,contract:1,owner:1,
   walletAddress:1,action:1,operation:1,tokenIdentity:1,covenantIdHex:1,tokenIdHex:1,createdAt:1,updatedAt:1};
  for(const name of names){
   counts[name]=await db.collection(name).estimatedDocumentCount({maxTimeMS:5000});
   if(/audit_events|command_receipts|wallet_builds|claim_projections|app_kcc20|governance|leases/.test(name)){
    deferredCollections[name]='Full historical collection retained in source; requires the full backend backup';continue;
   }
   const archived=name.includes('__pre_hetzner_');
   const projection=archived?{...identityFields,...networkFields([
    'feeSetup','feeSetup.transactions','feeSetup.transactions.outputHints',
    'feeSetup.transactions.outputHints.contractOutputs','tokenIdentity']),
    _id:1,canonicalCovenantId:1,canonicalTokenId:1,wrapperId:1,marketId:1,
    'feeSetup.transactions.outputHints.contractOutputs.covenantIdHex':1,
    'tokenIdentity.canonicalCovenantId':1,'tokenIdentity.canonicalTokenId':1,
    'tokenIdentity.network':1,'tokenIdentity.networkId':1,'tokenIdentity.network_id':1,
    wrapperAddress:1,status:1,txidHex:1,wrapperDeployTxidHex:1,slug:1,network:1,state:1,
    sourceTicker:1,targetTicker:1,createdAt:1,updatedAt:1}:boundedFields;
   if(archived)deferredCollections[name]='Only identity references captured; full archived documents require backup';
   const cursor=db.collection(name).find({},{projection}).sort({_id:1}).batchSize(50).maxTimeMS(15000);
   const encoded=[];let collectionBytes=0;
   try{for await(const row of cursor){
    const document=BSON.EJSON.serialize(row,{relaxed:false});const size=Buffer.byteLength(JSON.stringify(document));
    if(encoded.length===20000||collectionBytes+size>32*1024*1024||bytes+size>128*1024*1024){
     deferredCollections[name]='Projected candidate records exceed capture budget; remaining records require backup';break;
    }
    encoded.push(document);collectionBytes+=size;bytes+=size;
   }}finally{await cursor.close();}
   collections[name]=encoded;
   console.error(JSON.stringify({collection:name,candidateRecords:encoded.length,bytes:collectionBytes}));
  }
  process.stdout.write(JSON.stringify({format:'tn10-backend-observation/1',database:db.databaseName,
   startedAt,finishedAt:new Date().toISOString(),atomicSnapshot:false,workersPaused:false,fullBackup:false,
   signedTransactionBodiesCaptured:false,projection:boundedFields,counts,deferredCollections,collections})+'\n');
 }finally{await client.close();}
})().catch(error=>{console.error(error.name+': evidence capture failed');process.exit(1)});
'''

RUNTIME = r'''
import datetime,json,shutil,subprocess
def run(args):return subprocess.check_output(args,text=True)
result={'observedAt':datetime.datetime.now(datetime.timezone.utc).isoformat(),'containers':[]}
present=set(run(['docker','ps','-a','--format','{{.Names}}']).splitlines())
for name in ['markets-api','markets-writer','markets-repair','markets-postgres']:
 if name not in present:
  result['containers'].append({'name':name,'absent':True});continue
 try:c=json.loads(run(['docker','inspect',name]))[0]
 except subprocess.CalledProcessError:
  if name not in set(run(['docker','ps','-a','--format','{{.Names}}']).splitlines()):
   result['containers'].append({'name':name,'absent':True,'disappearedDuringCapture':True});continue
  raise
 result['containers'].append({'name':c['Name'],'imageId':c['Image'],'imageReference':c['Config']['Image'],
  'labels':c['Config'].get('Labels'),'state':{k:c['State'].get(k) for k in ['Status','Running','StartedAt']},
  'mounts':c['Mounts'],'networkMode':c['HostConfig']['NetworkMode'],'ports':c['HostConfig']['PortBindings'],
  'environmentNames':sorted(v.split('=',1)[0] for v in c['Config'].get('Env',[]))})
result['disk']=dict(zip(['total','used','free'],shutil.disk_usage('/')))
result['services']=run(['systemctl','show','markets-writer','markets-api','markets-repair','markets-projector',
 'markets-finish-capacity-handoff-v3-20261223','--property=Id,ActiveState,SubState,MainPID'])
result['listeners']=run(['ss','-lntH'])
print(json.dumps(result))
'''


def capture(args, output, input_text=None, timeout=180, maximum=512*1024*1024):
    # Never overwrite successful or partial evidence. Stdout can contain private
    # backend records; stderr is retained privately and never echoed on failure.
    path = Path(output)
    partial = path.with_suffix(path.suffix + '.partial')
    error = path.with_suffix(path.suffix + '.stderr')
    if path.exists():
        raise FileExistsError(path)
    with partial.open('xb') as stream, error.open('xb') as errors:
        os.chmod(partial, 0o600); os.chmod(error, 0o600)
        def limit_output():
            resource.setrlimit(resource.RLIMIT_FSIZE, (maximum, maximum))
        try:
            completed = subprocess.run(args, input=input_text.encode() if input_text else None,
                                       stdout=stream, stderr=errors, timeout=timeout, check=False,
                                       preexec_fn=limit_output)
        except subprocess.TimeoutExpired:
            raise RuntimeError('capture timed out; partial evidence retained: ' + partial.name) from None
    if completed.returncode:
        raise RuntimeError('capture failed; inspect private stderr file: ' + error.name)
    if partial.stat().st_size > maximum:
        raise ValueError('capture exceeds byte budget; partial evidence retained')
    partial.rename(path)


def seal_jsonl(path):
    count = 0
    with path.open() as stream:
        for line in stream:
            value = json.loads(line)
            if count == 0 and value.get('kind') != 'observation':
                raise ValueError('missing observation header')
            count += 1
    if count < 2:
        raise ValueError('incomplete database capture')
    trailer = json.dumps({'kind': 'complete', 'data': {'rows': count - 1}}) + '\n'
    if path.stat().st_size + len(trailer.encode()) > SOURCE_FILE_LIMIT:
        raise ValueError('completed source exceeds inventory byte budget')
    with path.open('a') as stream:
        stream.write(trailer)
        stream.flush(); os.fsync(stream.fileno())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--host', default='markets-hetzner')
    parser.add_argument('--output', required=True)
    parser.add_argument('--backend-only', action='store_true', help='Capture backend and runtime in a new directory without repeating database observations')
    args = parser.parse_args()
    if not HOST.fullmatch(args.host):
        raise ValueError('SSH alias required')
    os.umask(0o077)
    root = Path(args.output)
    root.mkdir(mode=0o700, parents=True, exist_ok=False)
    ssh = ['ssh', '-o', 'BatchMode=yes', '-o', 'ConnectTimeout=10', args.host]
    started = time.time()
    for db in (() if args.backend_only else DATABASES):
        query = SQL + (CANONICAL if db == 'markets_v2' else '') + '\nROLLBACK;\n'
        command = 'docker exec -i -u postgres markets-postgres psql -X -qAt -v ON_ERROR_STOP=1 -U markets_admin -d ' + db
        file = root / (db + '.jsonl')
        capture(ssh + [command], file, query, maximum=SOURCE_FILE_LIMIT - COMPLETION_RESERVE_BYTES)
        seal_jsonl(file)
    capture(['kubectl', '--context', 'dev', '-n', 'kaspa', 'exec', 'deploy/kcc20-backend', '--',
             'node', '-e', BACKEND], root / 'backend.json', timeout=300, maximum=BACKEND_FILE_LIMIT)
    capture(ssh + ['python3 -'], root / 'runtime.json', RUNTIME, timeout=30)
    files = []
    for path in sorted(root.iterdir()):
        if path.suffix not in ('.json', '.jsonl'):
            continue
        digest = hashlib.sha256()
        with path.open('rb') as stream:
            for block in iter(lambda: stream.read(1024*1024), b''):
                digest.update(block)
        files.append({'file': path.name, 'bytes': path.stat().st_size, 'sha256': digest.hexdigest()})
    write_private(root / 'capture.json', {'format': 'tn10-preservation-capture/1', 'startedAtUnix': started,
                  'finishedAtUnix': time.time(), 'atomicAcrossSources': False,
                  'liveImportAllowed': False, 'files': files})
    print(json.dumps({'output': str(root), 'files': len(files), 'liveImportAllowed': False}))


if __name__ == '__main__':
    main()
