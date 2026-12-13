#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn locator_pages_unrecognized_native_evidence_without_claiming_coverage(pool: PgPool) {
    let family = vec![0xaa_u8; 32];
    // More than one bounded prefix of unrelated observations must not hide a match.
    sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) SELECT decode(lpad(to_hex(n),64,'0'),'hex'),decode(repeat('bb',32),'hex'),123,ARRAY[]::bytea[],'{}','unsupported_test','pending' FROM generate_series(1,140) n").execute(&pool).await.unwrap();
    for i in 1..=6_u8 {
        sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) VALUES($1,$2,123,ARRAY[$3]::bytea[],'{}','unsupported_test',$4)")
            .bind(vec![i;32]).bind(vec![0xbb_u8;32]).bind(&family)
            .bind(if i==6 {"resolved"} else {"pending"}).execute(&pool).await.unwrap();
    }
    let state = test_state(
        Some(pool.clone()),
        api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 777),
    );
    let app = Router::new()
        .route("/covenants/{id}/evidence", get(covenant_evidence::lookup))
        .with_state(state);
    let path = format!("/covenants/{}/evidence", hex::encode(&family));
    let mut after = None::<String>;
    let mut found = Vec::new();
    let mut empty_pages = 0;
    for _ in 0..10 {
        let uri = after
            .as_ref()
            .map(|a| format!("{path}?after={a}"))
            .unwrap_or_else(|| path.clone());
        let response = app
            .clone()
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body: serde_json::Value =
            serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
        let rows = body["transactions"].as_array().unwrap();
        assert!(rows.len() <= 4);
        if rows.is_empty() {
            empty_pages += 1;
        }
        found.extend(rows.iter().map(|r| r["txid"].as_str().unwrap().to_owned()));
        assert_eq!(body["historyComplete"], false);
        assert_eq!(body["activeEvidenceComplete"], false);
        assert_eq!(body["requiresSourceVerification"], true);
        assert_eq!(body["covenantId"], hex::encode(&family));
        let next = body["nextAfter"].as_str().map(str::to_owned);
        if next.is_none() {
            break;
        }
        assert_ne!(after, next);
        after = next;
    }
    assert!(empty_pages >= 2);
    assert_eq!(
        found,
        (1..=5_u8)
            .map(|i| hex::encode(vec![i; 32]))
            .collect::<Vec<_>>()
    );
    let response = app
        .oneshot(
            Request::builder()
                .uri(format!("{path}?after=bad"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    sqlx::query("INSERT INTO indexer_deferred_decodes(txid,block_hash,blue_score,covenant_ids,raw_transaction,reason,status) SELECT decode(lpad(to_hex(n),64,'0'),'hex'),decode(repeat('bb',32),'hex'),123,ARRAY[]::bytea[],'{}','unsupported_test','pending' FROM generate_series(141,10140) n").execute(&pool).await.unwrap();
    sqlx::query("ANALYZE indexer_deferred_decodes")
        .execute(&pool)
        .await
        .unwrap();
    let plan:Vec<String>=sqlx::query_scalar("EXPLAIN (COSTS OFF) SELECT sequence,txid,covenant_ids FROM indexer_deferred_decodes WHERE sequence>1 ORDER BY sequence LIMIT 129").fetch_all(&pool).await.unwrap();
    assert!(plan.join(" ").contains("Index Scan"), "{plan:?}");
    assert!(!plan.join(" ").contains("Sort"), "{plan:?}");
}

#[sqlx::test(migrations = "../tn12-indexer-db/migrations")]
async fn locator_current_observation_respects_recovery_fence_without_template_recognition(
    pool: PgPool,
) {
    let family = insert_fomo_round(&pool).await;
    sqlx::query("UPDATE covenants SET template_name=NULL,classification_status='unmatched' WHERE covenant_id=decode($1,'hex')").bind(&family).execute(&pool).await.unwrap();
    sqlx::raw_sql(tn12_indexer_db::shadow::MIGRATION)
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query("UPDATE shadow_v2.control SET ready=true,source_checked_at=clock_timestamp(),source_validated=true,checkpoint_hash=$1,checkpoint_score=10,history_start_score=10,history_start_ms=1000").bind(vec![0u8;32]).execute(&pool).await.unwrap();
    sqlx::query("SELECT shadow_v2.install_guards()")
        .execute(&pool)
        .await
        .unwrap();
    let state = test_state(
        Some(pool.clone()),
        api_payments::ApiPaymentPolicyCatalog::new(false, "testnet-10", 0),
    );
    let app = Router::new()
        .route("/covenants/{id}/evidence", get(covenant_evidence::lookup))
        .with_state(state)
        .layer(middleware::from_fn_with_state(
            shadow::ShadowApi::new(pool.clone()).unwrap(),
            shadow::fence,
        ));
    let path = format!("/covenants/{family}/evidence");
    let response = app
        .clone()
        .oneshot(Request::builder().uri(&path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-shadow-generation"], "0");
    let body: serde_json::Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 8192).await.unwrap()).unwrap();
    assert_eq!(body["transactions"][0]["txid"], "74".repeat(32));
    assert_eq!(body["historyComplete"], false);
    assert_eq!(body["activeEvidenceComplete"], false);
    sqlx::query("UPDATE shadow_v2.control SET ready=false")
        .execute(&pool)
        .await
        .unwrap();
    let response = app
        .oneshot(Request::builder().uri(&path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}
