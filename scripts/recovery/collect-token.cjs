#!/usr/bin/env node
'use strict';
// Read-only evidence collection. Run beside the backend's installed Mongo driver
// and Kaspa SDK. No transaction submission or database mutation is performed.
const fs = require('node:fs');
const path = require('node:path');
const crypto = require('node:crypto');
const {createRequire} = require('node:module');
const localRequire = createRequire(path.join(process.cwd(), 'package.json'));
const HEX = /^[0-9a-f]{64}$/;
const MAX_TX = 128, MAX_BYTES = 32 * 1024 * 1024, MAX_ADDRESSES = 512;
const json = value => JSON.stringify(value, (_, v) => typeof v === 'bigint' ? v.toString() : v);
const sha = value => crypto.createHash('sha256').update(value).digest('hex');
function limited(value) {
  if (Buffer.byteLength(json(value)) > MAX_BYTES) throw new Error('bundle exceeds byte budget');
}
async function getJson(base, route) {
  let response;
  for (let attempt=0;attempt<3;attempt++) {
    response = await fetch(base.href.replace(/\/$/, '') + route, {signal: AbortSignal.timeout(10000), redirect: 'error'});
    if (response.status < 500 || attempt === 2) break;
    await response.body?.cancel();
    await new Promise(resolve=>setTimeout(resolve,500*(attempt+1)));
  }
  if (response.status === 404) return null;
  if (!response.ok) throw new Error(`REST HTTP ${response.status}`);
  const chunks = []; let size = 0;
  for await (const chunk of response.body) {
    size += chunk.length;
    if (size > 2 * 1024 * 1024) throw new Error('REST response exceeds byte budget');
    chunks.push(chunk);
  }
  return JSON.parse(Buffer.concat(chunks).toString());
}
async function collect(tokenId) {
  if (!HEX.test(tokenId || '')) throw new Error('one lowercase 32-byte token ID is required');
  const {MongoClient} = localRequire('mongodb');
  const sdkPath = path.resolve(process.env.RECOVERY_KASPA_SDK || 'wallet-lab/vendor/kaspa-wasm');
  const kaspa = localRequire(sdkPath);
  const sdkDirectory = path.dirname(localRequire.resolve(sdkPath));
  const sdkFiles = fs.readdirSync(sdkDirectory).filter(name => /\.(?:js|wasm)$/.test(name));
  const sdkHashes = Object.fromEntries(sdkFiles.map(name => [name, sha(fs.readFileSync(path.join(sdkDirectory, name)))]));
  const mongo = new MongoClient(process.env.MONGO_URI, {serverSelectionTimeoutMS:10000});
  const rpc = new kaspa.RpcClient({url:process.env.KASPA_WRPC_URL, networkId:'testnet-10'});
  // WASM RPC calls do not provide a per-call timeout. Bound the entire read job.
  const watchdog = setTimeout(() => { console.error('collection deadline exceeded'); process.exit(2); }, 180000);
  try {
    await mongo.connect(); await rpc.connect();
    const info = await rpc.getServerInfo();
    if (info.networkId !== 'testnet-10' || !info.isSynced || !info.hasUtxoIndex) throw new Error('requires a synced UTXO-indexed TN10 node');
    const before = await rpc.getBlockDagInfo();
    const db = mongo.db();
    const roots = await db.collection('fee_ticket_roots').find({utilityTokenId:tokenId}, {projection:{_id:0,key:1,rootId:1,rootOwner:1,utilityTokenId:1,utilityTokenAmount:1,discountBps:1,enabled:1}}).limit(10).maxTimeMS(10000).toArray();
    const jobs = [];
    for (const collection of ['wrapper_lifecycle_jobs','wrapper_lifecycle_jobs__pre_hetzner_20261209']) {
      const rows = await db.collection(collection).find({canonicalCovenantId:tokenId}, {projection:{_id:0,canonicalCovenantId:1,wrapperId:1,marketId:1,wrapperAddress:1,status:1,feeSetup:1,txidHex:1,wrapperDeployTxidHex:1}}).limit(10).maxTimeMS(10000).toArray();
      jobs.push(...rows.map(row => ({collection, row})));
    }
    const covenantIds = new Set([tokenId, ...roots.map(r=>r.rootId)]);
    const transactions = new Map(), queue = new Set(), addresses = new Set();
    function address(value) {
      if (typeof value === 'string' && value.startsWith('kaspatest:')) addresses.add(value);
      if (addresses.size > MAX_ADDRESSES) throw new Error('address budget exceeded');
    }
    function enqueue(id) { if (typeof id === 'string' && HEX.test(id)) queue.add(id); }
    for (const {row} of jobs) {
      if (HEX.test(row.wrapperId || '')) covenantIds.add(row.wrapperId);
      address(row.wrapperAddress);
      for (const transaction of row.feeSetup?.transactions || []) {
        if (Buffer.byteLength(transaction.signedTransactionJson) > 2 * 1024 * 1024) throw new Error('stored transaction exceeds byte budget');
        const tx = kaspa.Transaction.deserializeFromSafeJSON(transaction.signedTransactionJson);
        try { if (String(tx.finalize()) !== transaction.txid) throw new Error('stored transaction ID mismatch'); } finally { tx.free(); }
        transactions.set(transaction.txid, {source:'backend-signed', step:transaction.step, safeJson:transaction.signedTransactionJson});
        enqueue(transaction.txid);
        for (const output of transaction.outputHints?.contractOutputs || []) {
          if (HEX.test(output.covenantIdHex || '')) covenantIds.add(output.covenantIdHex);
          address(output.address);
        }
      }
    }
    const ids = [...covenantIds];
    const actions = [];
    for (const collection of ['app_kcc20_token_actions','app_kcc20_fee_ticket_actions']) {
      const rows = await db.collection(collection).find({$or:[{tokenIdHex:{$in:ids}},{covenantIdHex:{$in:ids}}]}, {projection:{_id:0,action:1,operation:1,txidHex:1,tokenIdHex:1,covenantIdHex:1,status:1}}).limit(MAX_TX+1).maxTimeMS(10000).toArray();
      if (rows.length > MAX_TX) throw new Error('action budget exceeded');
      actions.push(...rows); rows.forEach(row=>enqueue(row.txidHex));
    }
    const receipts = await db.collection('wallet_operation_submissions').find({'tokenIdentity.canonicalCovenantId':{$in:ids}}, {projection:{_id:0,txidHex:1,tokenIdentity:1}}).limit(MAX_TX+1).maxTimeMS(10000).toArray();
    if (receipts.length > MAX_TX) throw new Error('receipt budget exceeded');
    for (const row of receipts) { enqueue(row.txidHex); address(row.tokenIdentity?.contractAddress); }
    const missing = [], failures = [], seen = new Set();
    const rest = new URL(process.env.KASPA_REST_URL);
    if (!['http:','https:'].includes(rest.protocol) || rest.username || rest.password || rest.search || rest.hash) throw new Error('invalid REST endpoint');
    for (const id of queue) {
      if (seen.size >= MAX_TX) throw new Error('transaction walk budget exceeded');
      seen.add(id);
      let raw;
      try { raw = await getJson(rest, `/transactions/${id}`); }
      catch (error) {
        if (!/REST HTTP 5\d\d/.test(error.message) && error.name !== 'TimeoutError') throw error;
        failures.push({txid:id,reason:error.name==='TimeoutError'?'timeout':error.message});
        continue;
      }
      if (!raw) { missing.push(id); continue; }
      if (raw.transaction_id !== id || raw.is_accepted !== true) throw new Error('REST transaction identity/acceptance mismatch');
      transactions.set(id, {...transactions.get(id), source:transactions.has(id)?'backend-signed+rest':'rest', rest:raw});
      for (const output of raw.outputs || []) if (covenantIds.has(output.covenant_id)) address(output.script_public_key_address);
      // Follow protocol ancestry only. Unrelated funding history is not needed
      // to enumerate candidates and must not turn this into an unbounded crawl.
      for (const input of raw.inputs || []) if (covenantIds.has(input.covenant_id)) enqueue(input.previous_outpoint_hash);
      limited([...transactions]);
    }
    const observed = [];
    const addressList = [...addresses].sort();
    for (let offset=0;offset<addressList.length;offset+=32) {
      const {entries} = await rpc.getUtxosByAddresses({addresses:addressList.slice(offset,offset+32)});
      for (const entry of entries) observed.push({address:entry.address.toString(), outpoint:entry.outpoint, amount:entry.amount.toString(), scriptPublicKey:JSON.parse(entry.scriptPublicKey.toString()), blockDaaScore:entry.blockDaaScore.toString()});
      if (observed.length > 4096) throw new Error('UTXO budget exceeded');
    }
    const after = await rpc.getBlockDagInfo();
    const bundle = {format:'kcc20-recovery-candidates/1', network:'testnet-10', tokenId, capturedAt:new Date().toISOString(), database:db.databaseName,
      collectorSha256:sha(fs.readFileSync(__filename)), sdkSha256:sha(fs.readFileSync(localRequire.resolve(path.resolve(process.env.RECOVERY_KASPA_SDK || 'wallet-lab/vendor/kaspa-wasm')))),
      sdkFilesSha256:sdkHashes,
      source:{restEndpoint:rest.origin+rest.pathname,serverVersion:info.serverVersion,observationBefore:before,observationAfter:after},
      coverage:{currentStateComplete:false,historyComplete:false,atomicSnapshot:false,liveImportAllowed:false},
      covenantIds:[...covenantIds].sort(),roots,jobs,actions,receipts,transactions:[...transactions].map(([txid,evidence])=>({txid,...evidence})),missingTransactions:missing,lookupFailures:failures,searchedAddresses:addressList,currentOutputs:observed};
    limited(bundle);
    return bundle;
  } finally { await rpc.disconnect(); await mongo.close(); clearTimeout(watchdog); }
}
module.exports = {getJson, collect};
if (require.main === module) collect(process.argv[2]).then(bundle=>process.stdout.write(json(bundle)+'\n')).catch(error=>{console.error(error.name+': '+String(error.message).replace(/(?:postgres|mongodb|https?|wss?):\/\/\S+/g,'[endpoint]'));process.exit(1);});
