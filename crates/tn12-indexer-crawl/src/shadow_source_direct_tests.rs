mod direct_tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    async fn fixtures(
        accepted: bool,
        canonical: bool,
    ) -> (
        String,
        crate::RestClient,
        String,
        tokio::task::JoinHandle<()>,
        tokio::task::JoinHandle<()>,
    ) {
        fixtures_with_parent(accepted, canonical, None, 404).await
    }

    async fn fixtures_with_parent(
        accepted: bool,
        canonical: bool,
        parent_txid: Option<String>,
        parent_status: u16,
    ) -> (
        String,
        crate::RestClient,
        String,
        tokio::task::JoinHandle<()>,
        tokio::task::JoinHandle<()>,
    ) {
        let rpc = RpcTransaction {
            version: if parent_txid.is_some() { 1 } else { 0 },
            inputs: parent_txid
                .as_ref()
                .map(|id| kaspa_rpc_core::RpcTransactionInput {
                    previous_outpoint: kaspa_rpc_core::RpcTransactionOutpoint {
                        transaction_id: id.parse().unwrap(),
                        index: 4,
                    },
                    signature_script: vec![],
                    sequence: 0,
                    sig_op_count: 0,
                    compute_budget: 30,
                    verbose_data: None,
                })
                .into_iter()
                .collect(),
            outputs: vec![],
            lock_time: 0,
            subnetwork_id: Default::default(),
            gas: 0,
            payload: vec![1, 2, 3],
            storage_mass: 0,
            verbose_data: None,
        };
        let txid = crate::wrpc::rpc_transaction_to_rest(&rpc, &block(1), Prefix::Testnet)
            .unwrap()
            .transaction_id;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let id_for_node: RpcHash = txid.parse().unwrap();
        let node = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Binary(bytes))) = socket.next().await {
                let mut wire = bytes.as_slice();
                let header = BorshReqHeader::<RpcApiOps, u64>::deserialize(&mut wire).unwrap();
                let id = header.id.unwrap();
                let op = header.op;
                let bytes = match op {
                    RpcApiOps::GetServerInfo => response(id, op, Serializable(info("testnet-10"))),
                    RpcApiOps::GetSinkBlueScore => {
                        response(id, op, Serializable(GetSinkBlueScoreResponse::new(4)))
                    }
                    RpcApiOps::GetBlock => {
                        let request =
                            Serializable::<GetBlockRequest>::try_from_slice(wire).unwrap();
                        let n = (0..=4).find(|n| hash(*n) == request.0.hash).unwrap();
                        let mut b = block(n);
                        if n == 1 {
                            b.transactions.push(rpc.clone());
                        }
                        if n == 2 {
                            b.verbose_data.as_mut().unwrap().is_chain_block = canonical;
                        }
                        response(id, op, Serializable(GetBlockResponse { block: b }))
                    }
                    RpcApiOps::GetVirtualChainFromBlock => {
                        let request =
                            Serializable::<GetVirtualChainFromBlockRequest>::try_from_slice(wire)
                                .unwrap();
                        assert_eq!(request.0.start_hash,hash(1),"direct sync must start beside the requested acceptance, not at the historical cursor");
                        response(
                            id,
                            op,
                            Serializable(GetVirtualChainFromBlockResponse::new(
                                vec![],
                                vec![hash(2), hash(3), hash(4)],
                                (2..=4)
                                    .filter(|_| request.0.include_accepted_transaction_ids)
                                    .map(|n| RpcAcceptedTransactionIds {
                                        accepting_block_hash: hash(n),
                                        accepted_transaction_ids: if accepted && n == 2 {
                                            vec![id_for_node]
                                        } else {
                                            vec![]
                                        },
                                    })
                                    .collect(),
                            )),
                        )
                    }
                    _ => panic!("unexpected direct-source operation {op:?}"),
                };
                socket.send(Message::Binary(bytes)).await.unwrap();
            }
        });
        let http = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let rest =
            crate::RestClient::new(format!("http://{}", http.local_addr().unwrap())).unwrap();
        let locator=serde_json::json!({"transaction_id":txid,"is_accepted":true,"accepting_block_hash":hash(2).to_string(),"accepting_block_blue_score":2,"payload":"ffff","inputs":[],"outputs":[]}).to_string();
        let request_count = if parent_txid.is_some() && accepted && canonical && parent_status != 0 {
            2
        } else {
            1
        };
        let http_task = tokio::spawn(async move {
            for _ in 0..request_count {
                let (mut stream, _) = http.accept().await.unwrap();
                let mut buf = [0; 8192];
                let len = stream.read(&mut buf).await.unwrap();
                let request = std::str::from_utf8(&buf[..len]).unwrap();
                let is_parent = parent_txid
                    .as_ref()
                    .is_some_and(|id| request.starts_with(&format!("GET /transactions/{id}?")));
                assert!(!is_parent || parent_status != 0, "retained input unexpectedly fetched its parent");
                // Public REST implementations can reject unknown parameters.
                let (status, content) = if request.contains("source_observation=") {
                    (400, "Unknown query parameter: source_observation".to_owned())
                } else if is_parent {
                    (
                        parent_status,
                        serde_json::json!({"transaction_id":parent_txid,"is_accepted":false})
                            .to_string(),
                    )
                } else {
                    (200, locator.clone())
                };
                let response=format!("HTTP/1.1 {status} Test\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",content.len(),content);
                // A cached locator is only a hint. Every test still requires
                // independent current node acceptance and canonical membership.
                let response = response.replacen("\r\n", "\r\nAge: 3600\r\nCF-Cache-Status: HIT\r\n", 1);
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        (url, rest, txid, node, http_task)
    }

    #[tokio::test]
    async fn direct_sync_uses_node_body_and_acceptance_without_historical_cursor() {
        let (url, rest, txid, node, http) = fixtures(true, true).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let (body, anchor) = source.direct_transaction(&rest, &txid, 0).await.unwrap();
        assert_eq!(body.transaction_id, txid);
        assert_eq!(
            body.payload.as_deref(),
            Some("010203"),
            "REST must not supply authoritative transaction bytes"
        );
        assert_eq!(anchor["hash"], hash(2).to_string());
        assert!(body.is_accepted);
        drop(source);
        node.await.unwrap();
        http.await.unwrap();
    }
    #[tokio::test]
    async fn direct_sync_rejects_rest_acceptance_absent_from_node_group() {
        let (url, rest, txid, node, http) = fixtures(false, true).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let error = source
            .direct_transaction(&rest, &txid, 0)
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("missing from node acceptance group"));
        drop(source);
        node.await.unwrap();
        http.await.unwrap();
    }
    #[tokio::test]
    async fn direct_sync_rejects_orphan_locator() {
        let (url, rest, txid, node, http) = fixtures(true, false).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let error = source
            .direct_transaction(&rest, &txid, 0)
            .await
            .unwrap_err();
        assert!(format!("{error:#}").contains("not canonical"));
        drop(source);
        node.await.unwrap();
        http.await.unwrap();
    }
    #[tokio::test]
    async fn accepted_child_uses_pruned_plain_parent_archive_without_parent_membership() {
        let parent: serde_json::Value =
            serde_json::from_str(include_str!("../tests/fixtures/pruned_funding_parent.json"))
                .unwrap();
        let id = parent["transaction_id"].as_str().unwrap().to_owned();
        let path = std::env::temp_dir().join(format!(
            "direct-parent-{}-{}.json",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::write(&path,serde_json::to_vec(&serde_json::json!({"schema":"markets-prevout-archive/v1","network":"testnet-10","transactions":[parent]})).unwrap()).unwrap();
        for status in [404, 200, 503] {
            let (url, rest, txid, node, http) =
                fixtures_with_parent(true, true, Some(id.clone()), status).await;
            let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
            let result = source
                .direct_transaction_with_archive(&rest, &txid, 0, Some(&path))
                .await;
            if status == 404 {
                let (body, anchor) = result.unwrap();
                assert_eq!(body.inputs[0].previous_outpoint_amount, Some(1_685_564_100));
                assert!(body.inputs[0]
                    .previous_outpoint_script
                    .as_ref()
                    .unwrap()
                    .ends_with("ac"));
                assert!(body.inputs[0].previous_outpoint_address.is_none());
                assert_eq!(
                    anchor["direct_prevout_archives"][0]["kind"],
                    "txid-authenticated-plain-prevout"
                );
                assert_eq!(anchor["direct_parent_evidence"], serde_json::json!([]));
            } else {
                assert!(
                    result.is_err(),
                    "contradiction/transport status {status} must never select archive"
                );
            }
            drop(source);
            node.await.unwrap();
            http.await.unwrap();
        }
        // A missing archive configuration retains the original error.
        let (url, rest, txid, node, http) = fixtures_with_parent(true, true, Some(id), 404).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        assert!(source.direct_transaction(&rest, &txid, 0).await.is_err());
        drop(source);
        node.await.unwrap();
        http.await.unwrap();
        std::fs::remove_file(path).unwrap();
    }

    #[sqlx::test(migrations = false)]
    async fn stored_direct_input_is_a_hint_and_never_replaces_child_node_proof(pool: sqlx::PgPool) {
        sqlx::raw_sql("CREATE TABLE blocks(hash bytea PRIMARY KEY,is_chain_block boolean); \
            CREATE TABLE covenant_utxos(txid bytea,vout int,created_block bytea,covenant_id bytea, \
            amount_sompi bigint,script_pubkey bytea,address text,status text,spent_block bytea,spent_by_txid bytea,PRIMARY KEY(txid,vout));")
            .execute(&pool).await.unwrap();
        let parent = "91".repeat(32);
        let script = format!("aa20{}87", "71".repeat(32));
        sqlx::query("INSERT INTO blocks VALUES($1,true)").bind(vec![1u8;32]).execute(&pool).await.unwrap();
        sqlx::query("INSERT INTO covenant_utxos VALUES($1,4,$2,$3,123,$4,'stored-address','active',NULL,NULL)")
            .bind(hex::decode(&parent).unwrap()).bind(vec![1u8;32]).bind(vec![2u8;32])
            .bind(hex::decode(&script).unwrap()).execute(&pool).await.unwrap();
        for (accepted, canonical, stored, chain) in [
            (true,true,true,true),(false,true,true,true),(true,false,true,true),
            (true,true,false,true),(true,true,true,false),
        ] {
            sqlx::query("UPDATE covenant_utxos SET status=$1").bind(if stored {"active"} else {"spent"}).execute(&pool).await.unwrap();
            sqlx::query("UPDATE blocks SET is_chain_block=$1").bind(chain).execute(&pool).await.unwrap();
            let success = accepted && canonical && stored && chain;
            let (url, rest, txid, node, http) = fixtures_with_parent(
                accepted, canonical, Some(parent.clone()), if stored && chain {0} else {404}).await;
            let mut source = ShadowSource::connect(&url,"testnet-10").await.unwrap();
            source.use_retained_direct_inputs(pool.clone());
            let result = source.direct_transaction(&rest,&txid,0).await;
            if success {
                let (body,anchor) = result.unwrap();
                assert_eq!(body.inputs[0].previous_outpoint_script.as_deref(),Some(script.as_str()));
                assert_eq!(body.inputs[0].previous_outpoint_amount,Some(123));
                assert_eq!(anchor["direct_stored_prevouts"][0]["txid"],parent);
                assert_eq!(anchor["direct_stored_prevouts"][0]["covenant_id"],"02".repeat(32));
                assert_eq!(anchor["direct_parent_evidence"],serde_json::json!([]));
            } else {
                assert!(result.is_err(),"unverified child or unavailable retained input accepted");
            }
            drop(source);
            node.await.unwrap();
            http.await.unwrap();
        }
    }
}
