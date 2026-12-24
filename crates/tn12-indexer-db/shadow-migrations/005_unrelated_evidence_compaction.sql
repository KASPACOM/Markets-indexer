-- Optional isolated-DEV eligibility sampler. Normal ingestion never invokes
-- this migration's function. It touches shadow_v2 only; public guards remain
-- installed and active throughout.
--
-- This is deliberately non-destructive. A compact receipt is not a replay
-- archive: it cannot restore a removed step, its block undo, or its header.
-- Until a verified external restore path exists, every source row stays put.
BEGIN;
SET LOCAL lock_timeout='5s';

-- Reserved for a future archive-backed representation. This sampler never
-- inserts a row here, and no deletion authorization is installed.
CREATE TABLE IF NOT EXISTS shadow_v2.unrelated_evidence_compactions (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    plan_id bigint NOT NULL REFERENCES shadow_v2.plans,
    ordinal bigint NOT NULL CHECK (ordinal >= 0),
    txid bytea NOT NULL CHECK (octet_length(txid) = 32),
    acceptance_block_hash bytea NOT NULL CHECK (octet_length(acceptance_block_hash) = 32),
    evidence_digest bytea NOT NULL CHECK (octet_length(evidence_digest) = 32),
    recovery_record jsonb NOT NULL CHECK (octet_length(recovery_record::text) <= 1048576),
    record_digest bytea NOT NULL CHECK (
        octet_length(record_digest) = 32
        AND record_digest = pg_catalog.sha256(convert_to(recovery_record::text, 'UTF8'))
    ),
    source_evidence_bytes bigint NOT NULL CHECK (source_evidence_bytes > 0),
    source_undo_bytes bigint NOT NULL CHECK (source_undo_bytes >= 0),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    UNIQUE(plan_id, ordinal),
    UNIQUE(txid, acceptance_block_hash, evidence_digest)
);
CREATE INDEX IF NOT EXISTS shadow_unrelated_evidence_compactions_block
    ON shadow_v2.unrelated_evidence_compactions(acceptance_block_hash);

-- Repeat the transport predicate in the database. Fact rows are durable proof
-- that the fast path admitted this exact body, but a direct SQL inserter must
-- not be able to turn P2PK-looking outputs into a sampler candidate.
CREATE OR REPLACE FUNCTION shadow_v2.proven_plain_transport(body jsonb) RETURNS boolean
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE item jsonb; pk text := '^(0000)?(20[0-9a-f]{64}ac|21[0-9a-f]{66}ab)$';
BEGIN
    IF body->'version' IS DISTINCT FROM '0'::jsonb
       OR jsonb_typeof(body->'outputs') IS DISTINCT FROM 'array'
       OR jsonb_typeof(body->'inputs') IS DISTINCT FROM 'array'
       OR jsonb_array_length(body->'outputs')=0 THEN
        RETURN false;
    END IF;
    FOR item IN SELECT value FROM jsonb_array_elements(body->'outputs') LOOP
        IF jsonb_typeof(item) IS DISTINCT FROM 'object'
           OR (item->'covenant' IS NOT NULL AND item->'covenant'<>'null'::jsonb)
           OR (item->'covenant_id' IS NOT NULL AND item->'covenant_id'<>'null'::jsonb)
           OR coalesce(item->>'script_public_key','') !~ pk THEN
            RETURN false;
        END IF;
    END LOOP;
    IF body->>'subnetwork_id'='0100000000000000000000000000000000000000' THEN
        RETURN jsonb_array_length(body->'inputs')=0;
    END IF;
    IF body->>'subnetwork_id' IS DISTINCT FROM '0000000000000000000000000000000000000000'
       OR coalesce(body->>'payload','')<>'' OR jsonb_array_length(body->'inputs')=0 THEN
        RETURN false;
    END IF;
    FOR item IN SELECT value FROM jsonb_array_elements(body->'inputs') LOOP
        IF jsonb_typeof(item) IS DISTINCT FROM 'object'
           OR coalesce(item->>'previous_outpoint_script','') !~ pk THEN
            RETURN false;
        END IF;
    END LOOP;
    RETURN true;
END $$;

-- This is a bounded *sample*, not a complete candidate sweep. Bound cheap
-- completed-plan selection first; only those rows pay the canonical, repair,
-- deferred, fact, and JSON predicates below. There is intentionally no cursor
-- or destructive action attached to this sample.
CREATE OR REPLACE FUNCTION shadow_v2.unrelated_evidence_compaction_candidates(p_scan integer DEFAULT 128)
RETURNS TABLE(
    plan_id bigint,
    ordinal bigint,
    txid bytea,
    acceptance_block_hash bytea,
    evidence_digest bytea,
    recovery_record jsonb,
    source_evidence_bytes bigint,
    source_undo_bytes bigint
) LANGUAGE sql STABLE AS $$
WITH scan AS (
    SELECT s.plan_id,s.ordinal
      FROM shadow_v2.steps s
      JOIN shadow_v2.plans p ON p.id=s.plan_id
     WHERE s.kind='apply' AND p.status='completed' AND p.cursor=p.step_count
     ORDER BY s.plan_id,s.ordinal
     LIMIT LEAST(GREATEST(p_scan,1),128)
), base AS (
    SELECT s.plan_id,s.ordinal,s.evidence,a.txid,a.block_hash,
           pg_catalog.sha256(convert_to(s.evidence::text,'UTF8')) AS digest,
           octet_length(s.evidence::text)::bigint AS evidence_bytes
      FROM scan sampled
      JOIN shadow_v2.steps s ON (s.plan_id,s.ordinal)=(sampled.plan_id,sampled.ordinal)
      JOIN shadow_v2.acceptance_events a
        ON a.plan_id=s.plan_id AND a.cursor=s.ordinal AND a.kind='accepted'
      JOIN public.blocks b ON b.hash=a.block_hash AND b.is_chain_block
      CROSS JOIN shadow_v2.control c
     WHERE c.owner_id IS NULL AND c.active_plan IS NULL AND c.source_validated
       AND shadow_v2.proven_plain_transport(s.evidence)
       AND lower(coalesce(s.evidence->>'transaction_id',''))=encode(a.txid,'hex')
       AND NOT EXISTS (
           SELECT 1 FROM shadow_v2.acceptance_events newer
           JOIN public.blocks newer_block ON newer_block.hash=newer.block_hash
                                        AND newer_block.is_chain_block
            WHERE newer.kind='accepted' AND newer.txid=a.txid
              AND (newer.plan_id,newer.cursor)>(a.plan_id,a.cursor)
       )
       AND NOT EXISTS (
           SELECT 1 FROM shadow_v2.undo u
            WHERE u.plan_id=s.plan_id AND u.cursor=s.ordinal AND u.table_name<>'blocks'
       )
       AND NOT EXISTS (
           SELECT 1 FROM public.indexer_deferred_decodes d
            WHERE d.status='pending'
              AND jsonb_path_exists(d.raw_transaction,
                  '$.inputs[*] ? (@.previous_outpoint_hash == $parent)',
                  jsonb_build_object('parent',to_jsonb(encode(a.txid,'hex'))))
       )
       AND NOT EXISTS (
           SELECT 1 FROM shadow_v2.identity_repair_schedule schedule
            WHERE schedule.pruned_at_ms IS NULL
              AND jsonb_path_exists(schedule.evidence,
                  '$.inputs[*] ? (@.previous_outpoint_hash == $parent)',
                  jsonb_build_object('parent',to_jsonb(encode(a.txid,'hex'))))
       )
       AND NOT EXISTS (
           SELECT 1 FROM shadow_v2.steps repair
            WHERE repair.kind='funding_repair'
              AND jsonb_path_exists(repair.evidence,
                  '$.parents[*] ? (@.transaction_id == $parent)',
                  jsonb_build_object('parent',to_jsonb(encode(a.txid,'hex'))))
       )
), proven AS (
    SELECT base.*,facts.outputs
      FROM base
      JOIN LATERAL (
          SELECT jsonb_agg(jsonb_build_object(
                     'vout',f.vout,
                     'amountSompi',f.amount_sompi,
                     'scriptPubkey',encode(f.script_pubkey,'hex'),
                     'scriptPublicKeyAddress',f.script_public_key_address,
                     'evidenceDigest',encode(f.evidence_digest,'hex')
                 ) ORDER BY f.vout) AS outputs,
                 count(*)::integer AS output_count
            FROM shadow_v2.authenticated_plain_outputs f
            JOIN shadow_v2.identity i ON i.network=f.network
           WHERE f.txid=base.txid
             AND f.acceptance_plan_id=base.plan_id
             AND f.acceptance_cursor=base.ordinal
             AND f.acceptance_block_hash=base.block_hash
             AND f.evidence_digest=base.digest
      ) facts ON facts.output_count=jsonb_array_length(base.evidence->'outputs')
), materialized AS (
    SELECT proven.*,
           COALESCE((SELECT sum(
               COALESCE(octet_length(u.before_row::text),0)
               + COALESCE(octet_length(u.after_row::text),0) + 256
           ) FROM shadow_v2.undo u
             WHERE u.plan_id=proven.plan_id AND u.cursor=proven.ordinal
               AND u.table_name='blocks'),0)::bigint AS undo_bytes
      FROM proven
)
SELECT plan_id,ordinal,txid,block_hash,digest,
       jsonb_build_object(
           'format','shadow-v2/unrelated-evidence-recovery/1',
           'network',(SELECT network FROM shadow_v2.identity),
           'planId',plan_id,
           'ordinal',ordinal,
           'transactionId',encode(txid,'hex'),
           'acceptanceBlockHash',encode(block_hash,'hex'),
           'evidenceDigest',encode(digest,'hex'),
           'authenticatedOutputs',outputs,
           'reorgDisposition','not-a-restore-record'
       ),
       evidence_bytes,undo_bytes
  FROM materialized
 WHERE octet_length(jsonb_build_object(
           'format','shadow-v2/unrelated-evidence-recovery/1',
           'network',(SELECT network FROM shadow_v2.identity),
           'planId',plan_id,
           'ordinal',ordinal,
           'transactionId',encode(txid,'hex'),
           'acceptanceBlockHash',encode(block_hash,'hex'),
           'evidenceDigest',encode(digest,'hex'),
           'authenticatedOutputs',outputs,
           'reorgDisposition','not-a-restore-record'
       )::text) < evidence_bytes
 ORDER BY plan_id,ordinal
$$;

-- Repair deployments which evaluated an earlier 005: reinstate the original
-- append-only guard and remove the reorg/funding-repair rejection trigger.
-- The old authorization table is deliberately left intact; no migration here
-- deletes data. It is no longer referenced by any executable path.
CREATE OR REPLACE FUNCTION shadow_v2.immutable_record() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'shadow evidence is append only';
END $$;
DROP TRIGGER IF EXISTS reject_compacted_evidence_reference ON shadow_v2.steps;
DROP FUNCTION IF EXISTS shadow_v2.reject_compacted_evidence_reference();

CREATE OR REPLACE FUNCTION shadow_v2.compact_unrelated_evidence(
    p_limit integer DEFAULT 16,
    p_apply boolean DEFAULT false
) RETURNS jsonb LANGUAGE plpgsql SECURITY INVOKER
SET search_path = pg_catalog, shadow_v2 AS $$
DECLARE c shadow_v2.control; candidate record;
        v_selected integer:=0; v_logical bigint:=0; v_archive bigint:=0;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 16 THEN
        RAISE EXCEPTION 'compaction limit must be 1..16';
    END IF;
    IF p_apply THEN
        RAISE EXCEPTION 'unrelated evidence compaction apply is hard-disabled: no verified restore path';
    END IF;
    -- Preserve bounded lock/statement behavior even for read-only sampling.
    PERFORM set_config('lock_timeout','1s',true);
    PERFORM set_config('statement_timeout','5s',true);
    SELECT * INTO STRICT c FROM shadow_v2.control FOR UPDATE;
    IF c.owner_id IS NOT NULL OR c.active_plan IS NOT NULL THEN
        RETURN jsonb_build_object('status','busy','apply',false,'limit',p_limit,
                                  'scanLimit',128,
                                  'eligible',0,'retired',0,'logicalBytes',0,
                                  'archiveBytes',0,'estimatedReclaimableBytes',0);
    END IF;
    FOR candidate IN
        SELECT * FROM shadow_v2.unrelated_evidence_compaction_candidates(128) LIMIT p_limit
    LOOP
        v_selected:=v_selected+1;
        v_logical:=v_logical+candidate.source_evidence_bytes+candidate.source_undo_bytes;
        v_archive:=v_archive+octet_length(candidate.recovery_record::text);
    END LOOP;
    RETURN jsonb_build_object(
        'status','dry_run','apply',false,'limit',p_limit,'scanLimit',128,
        'eligible',v_selected,'retired',0,
        'logicalBytes',v_logical,'archiveBytes',v_archive,
        'estimatedReclaimableBytes',GREATEST(v_logical-v_archive,0)
    );
END $$;
REVOKE ALL ON FUNCTION shadow_v2.compact_unrelated_evidence(integer,boolean) FROM PUBLIC;
COMMIT;
