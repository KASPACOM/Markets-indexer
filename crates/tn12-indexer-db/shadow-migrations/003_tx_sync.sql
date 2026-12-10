-- Operational hints only. These rows never certify acceptance or alter the
-- canonical checkpoint, journal, projections, or ownership epoch.
CREATE TABLE IF NOT EXISTS shadow_v2.tx_sync_requests (
    txid BYTEA PRIMARY KEY CHECK (octet_length(txid)=32),
    requested_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()+interval '2 minutes'
);

CREATE OR REPLACE FUNCTION shadow_v2.request_tx_sync(p_txid BYTEA)
RETURNS TIMESTAMPTZ LANGUAGE plpgsql AS $$
DECLARE v_expiry TIMESTAMPTZ;
BEGIN
    IF p_txid IS NULL OR octet_length(p_txid)<>32 THEN
        RAISE EXCEPTION 'invalid sync transaction id';
    END IF;
    -- Serialize capacity admission, including competing API replicas.
    PERFORM pg_advisory_xact_lock(1415074642,1);
    DELETE FROM shadow_v2.tx_sync_requests WHERE expires_at<=clock_timestamp();
    SELECT expires_at INTO v_expiry FROM shadow_v2.tx_sync_requests WHERE txid=p_txid;
    IF FOUND THEN RETURN v_expiry; END IF;
    IF (SELECT count(*) FROM shadow_v2.tx_sync_requests)>=1024 THEN
        RAISE EXCEPTION 'sync queue full' USING ERRCODE='54000';
    END IF;
    INSERT INTO shadow_v2.tx_sync_requests(txid) VALUES(p_txid) RETURNING expires_at INTO v_expiry;
    PERFORM pg_notify('shadow_v2_tx_sync','pending');
    RETURN v_expiry;
END;
$$;
