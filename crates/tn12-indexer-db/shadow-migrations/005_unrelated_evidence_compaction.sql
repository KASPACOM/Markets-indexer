-- Optional isolated-DEV compaction. Nothing calls this migration or its apply
-- function by default. It touches shadow_v2 only; public-table guards remain
-- installed and active throughout.
BEGIN;
SET LOCAL lock_timeout='5s';

-- This is deliberately a compact recovery receipt, not a replacement body.
-- The exact digest, canonical acceptance and authenticated output facts remain
-- enough for a later relevant P2PK funding input. Full historical replay across
-- a retired block is forbidden below and requires restoring an external archive.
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

-- A delete permit is deliberately ephemeral and backend-bound.  A session GUC
-- would be forgeable by any role that can issue arbitrary SQL, so the immutable
-- trigger below accepts only this private, transaction-local authorization.
-- The SECURITY DEFINER compactor creates and consumes it in one transaction.
CREATE TABLE IF NOT EXISTS shadow_v2.unrelated_evidence_compaction_authorizations (
    archive_id bigint PRIMARY KEY REFERENCES shadow_v2.unrelated_evidence_compactions(id),
    plan_id bigint NOT NULL,
    ordinal bigint NOT NULL,
    backend_pid integer NOT NULL CHECK (backend_pid > 0),
    UNIQUE(plan_id, ordinal)
);
REVOKE ALL ON shadow_v2.unrelated_evidence_compaction_authorizations FROM PUBLIC;

-- Repeat the transport predicate in the database. Fact rows are durable proof
-- that the fast path admitted this exact body, but a direct SQL inserter must
-- not be able to turn P2PK-looking outputs into a compaction permission.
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

-- Bounded, read-only candidate materialization. A caller must hold control's
-- row lock before acting on it; the function also rejects active ownership so
-- a plain SELECT cannot be mistaken for a compaction lease.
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
WITH base AS (
    SELECT s.plan_id,s.ordinal,s.evidence,a.txid,a.block_hash,
           pg_catalog.sha256(convert_to(s.evidence::text,'UTF8')) AS digest,
           octet_length(s.evidence::text)::bigint AS evidence_bytes
      FROM shadow_v2.steps s
      JOIN shadow_v2.plans p ON p.id=s.plan_id AND p.archive_digest IS NOT NULL
      JOIN shadow_v2.acceptance_events a
        ON a.plan_id=s.plan_id AND a.cursor=s.ordinal AND a.kind='accepted'
      JOIN public.blocks b ON b.hash=a.block_hash AND b.is_chain_block
      CROSS JOIN shadow_v2.control c
     WHERE s.kind='apply' AND p.status='completed' AND p.cursor=p.step_count
       AND c.owner_id IS NULL AND c.active_plan IS NULL AND c.source_validated
       AND shadow_v2.proven_plain_transport(s.evidence)
       AND lower(coalesce(s.evidence->>'transaction_id',''))=encode(a.txid,'hex')
       AND NOT EXISTS (
           SELECT 1 FROM shadow_v2.unrelated_evidence_compactions archived
            WHERE archived.plan_id=s.plan_id AND archived.ordinal=s.ordinal
       )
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
              AND jsonb_path_exists(
                  d.raw_transaction,
                  '$.inputs[*] ? (@.previous_outpoint_hash == $parent)',
                  jsonb_build_object('parent',to_jsonb(encode(a.txid,'hex')))
              )
       )
       AND NOT EXISTS (
           SELECT 1 FROM shadow_v2.identity_repair_schedule schedule
            WHERE schedule.pruned_at_ms IS NULL
              AND jsonb_path_exists(
                  schedule.evidence,
                  '$.inputs[*] ? (@.previous_outpoint_hash == $parent)',
                  jsonb_build_object('parent',to_jsonb(encode(a.txid,'hex')))
              )
       )
       AND NOT EXISTS (
           SELECT 1 FROM shadow_v2.steps repair
            WHERE repair.kind='funding_repair'
              AND jsonb_path_exists(
                  repair.evidence,
                  '$.parents[*] ? (@.transaction_id == $parent)',
                  jsonb_build_object('parent',to_jsonb(encode(a.txid,'hex')))
              )
       )
     ORDER BY s.plan_id,s.ordinal
     LIMIT LEAST(GREATEST(p_scan,1),128)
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
           'reorgDisposition','restore_external_archive_before_crossing_boundary'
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
           'reorgDisposition','restore_external_archive_before_crossing_boundary'
       )::text) < evidence_bytes
 ORDER BY plan_id,ordinal
$$;

-- An archive receipt must exist before the immutable source rows can be
-- retired. The compactor's private authorization is inserted and consumed in
-- the same backend transaction; this never disables a guard.
CREATE OR REPLACE FUNCTION shadow_v2.immutable_record() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='DELETE' THEN
        IF TG_TABLE_SCHEMA='shadow_v2' AND TG_TABLE_NAME='steps' AND EXISTS (
            SELECT 1
              FROM shadow_v2.unrelated_evidence_compaction_authorizations permit
              JOIN shadow_v2.unrelated_evidence_compactions archived
                ON archived.id=permit.archive_id
             WHERE permit.plan_id=OLD.plan_id AND permit.ordinal=OLD.ordinal
               AND permit.backend_pid=pg_backend_pid()
               AND archived.plan_id=OLD.plan_id AND archived.ordinal=OLD.ordinal
        ) THEN
            RETURN OLD;
        END IF;
        IF TG_TABLE_SCHEMA='shadow_v2' AND TG_TABLE_NAME='undo' AND OLD.table_name='blocks'
           AND EXISTS (
            SELECT 1
              FROM shadow_v2.unrelated_evidence_compaction_authorizations permit
              JOIN shadow_v2.unrelated_evidence_compactions archived
                ON archived.id=permit.archive_id
             WHERE permit.plan_id=OLD.plan_id AND permit.ordinal=OLD.cursor
               AND permit.backend_pid=pg_backend_pid()
               AND archived.plan_id=OLD.plan_id AND archived.ordinal=OLD.cursor
        ) THEN
            RETURN OLD;
        END IF;
    END IF;
    RAISE EXCEPTION 'shadow evidence is append only';
END $$;

DROP TRIGGER IF EXISTS immutable_unrelated_evidence_compactions
    ON shadow_v2.unrelated_evidence_compactions;
CREATE TRIGGER immutable_unrelated_evidence_compactions
    BEFORE UPDATE OR DELETE ON shadow_v2.unrelated_evidence_compactions
    FOR EACH ROW EXECUTE FUNCTION shadow_v2.immutable_record();

-- A compact receipt intentionally cannot reconstruct a historical block. Fail
-- closed before creating a plan that would need that body or its block undo.
CREATE OR REPLACE FUNCTION shadow_v2.reject_compacted_evidence_reference()
RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.kind='remove'
       AND coalesce(NEW.evidence->>'hash','') ~ '^[0-9a-fA-F]{64}$'
       AND EXISTS (
           SELECT 1 FROM shadow_v2.unrelated_evidence_compactions archived
            WHERE archived.acceptance_block_hash=decode(NEW.evidence->>'hash','hex')
       ) THEN
        RAISE EXCEPTION 'compacted evidence requires external archive restore before reorg';
    END IF;
    IF NEW.kind='funding_repair' AND EXISTS (
        SELECT 1 FROM shadow_v2.unrelated_evidence_compactions archived
         WHERE jsonb_path_exists(
             NEW.evidence,
             '$.parents[*] ? (@.transaction_id == $parent)',
             jsonb_build_object('parent',to_jsonb(encode(archived.txid,'hex')))
         )
    ) THEN
        RAISE EXCEPTION 'funding repair references compacted evidence';
    END IF;
    RETURN NEW;
END $$;
DROP TRIGGER IF EXISTS reject_compacted_evidence_reference ON shadow_v2.steps;
CREATE TRIGGER reject_compacted_evidence_reference
    BEFORE INSERT ON shadow_v2.steps
    FOR EACH ROW EXECUTE FUNCTION shadow_v2.reject_compacted_evidence_reference();

CREATE OR REPLACE FUNCTION shadow_v2.compact_unrelated_evidence(
    p_limit integer DEFAULT 16,
    p_apply boolean DEFAULT false
) RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, shadow_v2 AS $$
DECLARE c shadow_v2.control; candidate record; archived_id bigint;
        v_selected integer:=0; v_logical bigint:=0; v_archive bigint:=0;
        v_retired integer:=0; v_undo bigint:=0;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 16 THEN
        RAISE EXCEPTION 'compaction limit must be 1..16';
    END IF;
    PERFORM set_config('lock_timeout','1s',true);
    PERFORM set_config('statement_timeout','5s',true);
    SELECT * INTO STRICT c FROM shadow_v2.control FOR UPDATE;
    IF c.owner_id IS NOT NULL OR c.active_plan IS NOT NULL THEN
        RETURN jsonb_build_object('status','busy','apply',p_apply,'limit',p_limit,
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
        IF p_apply THEN
            IF current_setting('shadow_v2.enable_unrelated_evidence_compaction',true) IS DISTINCT FROM '1' THEN
                RAISE EXCEPTION 'unrelated evidence compaction is disabled';
            END IF;
            INSERT INTO shadow_v2.unrelated_evidence_compactions(
                plan_id,ordinal,txid,acceptance_block_hash,evidence_digest,recovery_record,
                record_digest,source_evidence_bytes,source_undo_bytes
            ) VALUES (
                candidate.plan_id,candidate.ordinal,candidate.txid,candidate.acceptance_block_hash,
                candidate.evidence_digest,candidate.recovery_record,
                pg_catalog.sha256(convert_to(candidate.recovery_record::text,'UTF8')),
                candidate.source_evidence_bytes,candidate.source_undo_bytes
            ) RETURNING id INTO archived_id;
            INSERT INTO shadow_v2.unrelated_evidence_compaction_authorizations(
                archive_id,plan_id,ordinal,backend_pid
            ) VALUES (archived_id,candidate.plan_id,candidate.ordinal,pg_backend_pid());
            DELETE FROM shadow_v2.undo
             WHERE plan_id=candidate.plan_id AND cursor=candidate.ordinal
               AND table_name='blocks';
            GET DIAGNOSTICS v_undo = ROW_COUNT;
            DELETE FROM shadow_v2.steps
             WHERE plan_id=candidate.plan_id AND ordinal=candidate.ordinal;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'compaction candidate changed before retirement';
            END IF;
            DELETE FROM shadow_v2.unrelated_evidence_compaction_authorizations
             WHERE archive_id=archived_id AND backend_pid=pg_backend_pid();
            v_retired:=v_retired+1;
        END IF;
    END LOOP;
    RETURN jsonb_build_object(
        'status',CASE WHEN p_apply THEN 'retired' ELSE 'dry_run' END,
        'apply',p_apply,'limit',p_limit,'scanLimit',128,
        'eligible',v_selected,'retired',v_retired,
        'logicalBytes',v_logical,'archiveBytes',v_archive,
        'estimatedReclaimableBytes',GREATEST(v_logical-v_archive,0)
    );
END $$;
REVOKE ALL ON FUNCTION shadow_v2.compact_unrelated_evidence(integer,boolean) FROM PUBLIC;
COMMIT;
