#[tokio::test]
async fn dense_single_block_spools_beyond_cache_and_effect_limits_in_node_order() {
    dense_spool_fixture(16000, 800, 1200, 64 * 1024 * 1024, 32 * 1024 * 1024).await;
}
#[tokio::test]
async fn effects_only_overflow_uses_spool_without_cache_eviction() {
    // Fit the normal cache while exceeding the independent aggregate effect allowance.
    let payload = crate::durable_join::JOIN_EFFECT_BYTES / 600 + 5000;
    dense_spool_fixture(
        300,
        2,
        payload,
        JOIN_CACHE_BYTES,
        crate::durable_join::JOIN_EFFECT_BYTES,
    )
    .await;
}
async fn dense_spool_fixture(
    count: usize,
    per_body: usize,
    payload_bytes: usize,
    cache_bytes: usize,
    min_effect_bytes: usize,
) {
    let last_body = 2 + u8::try_from(count.div_ceil(per_body)).unwrap();
    fn transaction_id(n: usize) -> RpcHash {
        format!("{:064x}", 1_000_000 - n).parse().unwrap()
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Binary(bytes))) = socket.next().await {
            let mut wire = bytes.as_slice();
            let h = BorshReqHeader::<RpcApiOps, u64>::deserialize(&mut wire).unwrap();
            let id = h.id.unwrap();
            let op = h.op;
            let reply = match op {
                RpcApiOps::GetServerInfo => response(id, op, Serializable(info("testnet-10"))),
                RpcApiOps::GetSinkBlueScore => {
                    response(id, op, Serializable(GetSinkBlueScoreResponse::new(100)))
                }
                RpcApiOps::GetVirtualChainFromBlock => {
                    let r = Serializable::<GetVirtualChainFromBlockRequest>::try_from_slice(wire)
                        .unwrap()
                        .0;
                    response(
                        id,
                        op,
                        Serializable(GetVirtualChainFromBlockResponse::new(
                            vec![],
                            vec![hash(2)],
                            if r.include_accepted_transaction_ids {
                                vec![RpcAcceptedTransactionIds {
                                    accepting_block_hash: hash(2),
                                    accepted_transaction_ids: (0..count)
                                        .map(transaction_id)
                                        .collect(),
                                }]
                            } else {
                                vec![]
                            },
                        )),
                    )
                }
                RpcApiOps::GetBlock => {
                    let r = Serializable::<GetBlockRequest>::try_from_slice(wire)
                        .unwrap()
                        .0;
                    let n = (1..=last_body).find(|n| hash(*n) == r.hash).unwrap();
                    let mut b = block(n);
                    if n == 2 {
                        b.verbose_data.as_mut().unwrap().merge_set_blues_hashes =
                            (3..=last_body).map(hash).collect();
                    }
                    if n >= 3 && r.include_transactions {
                        for k in (0..per_body).rev() {
                            let txid = transaction_id((n as usize - 3) * per_body + k);
                            b.transactions.push(RpcTransaction {
                                version: 1,
                                inputs: vec![],
                                outputs: vec![],
                                lock_time: 0,
                                subnetwork_id: Default::default(),
                                gas: 0,
                                payload: vec![0xab; payload_bytes],
                                storage_mass: 0,
                                verbose_data: Some(RpcTransactionVerboseData {
                                    transaction_id: txid,
                                    hash: txid,
                                    compute_mass: 0,
                                    block_hash: hash(n),
                                    block_time: 1000,
                                }),
                            });
                        }
                    }
                    response(id, op, Serializable(GetBlockResponse { block: b }))
                }
                _ => panic!("unexpected RPC"),
            };
            if socket.send(Message::Binary(reply)).await.is_err() {
                break;
            }
        }
    });
    let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
    let anchor = ChainAnchor {
        network: "testnet-10".into(),
        block_hash: hash(1).to_string(),
        blue_score: 1,
    };
    let plan = source
        .prepare_with_cache_budget(&anchor, 10, 1, cache_bytes)
        .await
        .unwrap()
        .unwrap();
    assert!(plan.spooled.is_some());
    assert_eq!(plan.step_count(), count + 1);
    assert_eq!(plan.target.block_hash, hash(2).to_string());
    assert_eq!(plan.steps.as_array().unwrap().len(), 1);
    let mut seen = 0;
    let mut total = 0;
    for page in plan.spooled.as_ref().unwrap().pages() {
        let page = page.unwrap();
        total += serde_json::to_vec(&page).unwrap().len();
        for step in page.as_array().unwrap() {
            assert_eq!(
                step["evidence"]["transaction_id"],
                transaction_id(seen).to_string()
            );
            assert_eq!(
                step["evidence"]["accepting_block_hash"],
                hash(2).to_string()
            );
            assert_eq!(step["kind"],"apply");
            assert_eq!(step["evidence"]["payload"],"ab".repeat(payload_bytes));
            assert_eq!(step["evidence"]["is_accepted"], true);
            assert_eq!(step["evidence"]["accepting_block_blue_score"], 2);
            assert_eq!(step["evidence"]["accepting_block_time"], 2000);
            seen += 1;
        }
    }
    assert_eq!(seen, count);
    assert!(total > min_effect_bytes);
    drop(source);
    task.await.unwrap();
}

#[test]
fn serialized_preparation_budget_uses_adaptive_fallback() {
    assert!(preparation_overflow(&anyhow::anyhow!("live recovery intent exceeds serialized byte budget")));
    assert!(preparation_overflow(&anyhow::anyhow!("live recovery intent exceeds 32 MiB")));
    assert!(!preparation_overflow(&anyhow::anyhow!("invalid canonical acceptance evidence")));
}

#[test]
fn conflict_visitor_stops_at_first_matching_spooled_step() {
    let mut spool=crate::preparation_spool::StepSpool::new().unwrap();
    for ordinal in 0..300 {spool.push(&serde_json::json!({"kind":"apply","evidence":{"ordinal":ordinal}})).unwrap();}
    let plan=ShadowPlan {target:ChainAnchor{network:"testnet-10".into(),block_hash:"00".repeat(32),blue_score:0},steps:serde_json::json!([]),spooled:Some(spool)};
    let mut visited=0;
    assert!(plan.any_step(|step| {visited+=1;assert_eq!(step["evidence"]["ordinal"],0);Ok(true)}).unwrap());
    assert_eq!(visited,1);
}

#[tokio::test]
async fn work_budget_shrinks_rpc_prefix_and_resumes_at_complete_block() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let task = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Binary(bytes))) = socket.next().await {
            let mut wire = bytes.as_slice();
            let header = BorshReqHeader::<RpcApiOps, u64>::deserialize(&mut wire).unwrap();
            let id = header.id.unwrap();
            let op = header.op;
            let reply = match op {
                RpcApiOps::GetServerInfo => response(id, op, Serializable(info("testnet-10"))),
                RpcApiOps::GetSinkBlueScore => response(id, op, Serializable(GetSinkBlueScoreResponse::new(100))),
                RpcApiOps::GetVirtualChainFromBlock => {
                    let r = Serializable::<GetVirtualChainFromBlockRequest>::try_from_slice(wire).unwrap().0;
                    let start = (1..=3).find(|n| hash(*n) == r.start_hash).unwrap();
                    response(id, op, Serializable(GetVirtualChainFromBlockResponse::new(
                        vec![], (start+1..=3).map(hash).collect(),
                        (start+1..=3).filter(|_| r.include_accepted_transaction_ids).map(|n| RpcAcceptedTransactionIds {
                            accepting_block_hash: hash(n), accepted_transaction_ids: vec![hash(n+50)],
                        }).collect(),
                    )))
                }
                RpcApiOps::GetBlock => {
                    let r = Serializable::<GetBlockRequest>::try_from_slice(wire).unwrap().0;
                    let n = [1,2,3,12,13].into_iter().find(|n| hash(*n) == r.hash).unwrap();
                    let mut b = block(n);
                    if n == 2 || n == 3 {
                        b.verbose_data.as_mut().unwrap().merge_set_blues_hashes = vec![hash(n+10)];
                    }
                    if n >= 12 && r.include_transactions {
                        b.transactions.push(RpcTransaction {
                            version: 1, inputs: vec![], outputs: vec![], lock_time: 0,
                            subnetwork_id: Default::default(), gas: 0, payload: vec![0xab;150*1024],
                            storage_mass: 0,
                            verbose_data: Some(RpcTransactionVerboseData {
                                transaction_id: hash(n+40), hash: hash(n+40), compute_mass: 1,
                                block_hash: hash(n), block_time: 1000,
                            }),
                        });
                    }
                    response(id, op, Serializable(GetBlockResponse { block: b }))
                }
                _ => panic!("unexpected RPC"),
            };
            socket.send(Message::Binary(reply)).await.unwrap();
        }
    });
    let anchor = ChainAnchor { network: "testnet-10".into(), block_hash: hash(1).to_string(), blue_score: 1 };
    let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
    let mut hint = ShadowBatchHint::new(2).unwrap();
    let first = source.prepare_adaptive(&anchor, 0, &mut hint).await.unwrap().unwrap();
    assert_eq!(first.target.block_hash, hash(2).to_string());
    assert_eq!(hint.next, 1);
    let second = source.prepare_adaptive(&first.target, 0, &mut hint).await.unwrap().unwrap();
    assert_eq!(second.target.block_hash, hash(3).to_string());
    for (plan, id) in [(&first,52),(&second,53)] {
        let steps = plan.steps.as_array().unwrap();
        assert_eq!(steps.len(), 2);
        assert_eq!(steps[0]["kind"], "anchor");
        assert_eq!(steps[1]["kind"], "apply");
        assert_eq!(steps[1]["evidence"]["transaction_id"], hash(id).to_string());
    }
    assert!(source.prepare_adaptive(&second.target,0,&mut hint).await.unwrap().is_none());
    drop(source);
    task.await.unwrap();
}
