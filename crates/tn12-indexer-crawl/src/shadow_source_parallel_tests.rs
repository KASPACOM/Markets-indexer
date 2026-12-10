async fn rolling_fixture(cache_budget: usize, expected: u8, duplicate: bool) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("ws://{}", listener.local_addr().unwrap());
    let next_requested = Arc::new(tokio::sync::Notify::new());
    let signal = next_requested.clone();
    let released = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let server = tokio::spawn(async move {
        let mut tasks = tokio::task::JoinSet::new();
        loop {
            let (stream, _) = listener.accept().await.unwrap();
            let signal = signal.clone();
            let released = released.clone();
            tasks.spawn(async move {
                let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
                while let Some(Ok(Message::Binary(bytes))) = socket.next().await {
                    let mut wire = bytes.as_slice();
                    let h = BorshReqHeader::<RpcApiOps, u64>::deserialize(&mut wire).unwrap();
                    let id = h.id.unwrap();
                    let op = h.op;
                    let bytes = match op {
                        RpcApiOps::GetServerInfo => {
                            response(id, op, Serializable(info("testnet-10")))
                        }
                        RpcApiOps::GetSinkBlueScore => {
                            response(id, op, Serializable(GetSinkBlueScoreResponse::new(100)))
                        }
                        RpcApiOps::GetVirtualChainFromBlock => {
                            let r =
                                Serializable::<GetVirtualChainFromBlockRequest>::try_from_slice(
                                    wire,
                                )
                                .unwrap()
                                .0;
                            let hashes: Vec<_> = (2..=7).map(hash).collect();
                            let groups = if r.include_accepted_transaction_ids {
                                hashes
                                    .iter()
                                    .map(|h| RpcAcceptedTransactionIds {
                                        accepting_block_hash: *h,
                                        accepted_transaction_ids: if duplicate && *h == hash(7) {
                                            vec![hash(200)]
                                        } else {
                                            vec![]
                                        },
                                    })
                                    .collect()
                            } else {
                                vec![]
                            };
                            response(
                                id,
                                op,
                                Serializable(GetVirtualChainFromBlockResponse::new(
                                    vec![],
                                    hashes,
                                    groups,
                                )),
                            )
                        }
                        RpcApiOps::GetBlock => {
                            let r = Serializable::<GetBlockRequest>::try_from_slice(wire)
                                .unwrap()
                                .0;
                            let n = (1..=7).find(|n| hash(*n) == r.hash).unwrap();
                            if r.include_transactions && n == 2 && !released.load(Ordering::SeqCst)
                            {
                                signal.notified().await;
                            }
                            if r.include_transactions && n == 6 {
                                released.store(true, Ordering::SeqCst);
                                signal.notify_one();
                            }
                            let mut body = block(n);
                            if duplicate && (n == 2 || n == 3) && r.include_transactions {
                                body.transactions.push(RpcTransaction {
                                    version: 1,
                                    inputs: vec![],
                                    outputs: vec![],
                                    lock_time: 0,
                                    subnetwork_id: Default::default(),
                                    gas: 0,
                                    payload: vec![],
                                    storage_mass: 0,
                                    verbose_data: Some(RpcTransactionVerboseData {
                                        transaction_id: hash(200),
                                        hash: hash(200),
                                        compute_mass: 0,
                                        block_hash: hash(n),
                                        block_time: u64::from(n) * 1000,
                                    }),
                                });
                            }
                            response(id, op, Serializable(GetBlockResponse { block: body }))
                        }
                        _ => panic!("unexpected RPC"),
                    };
                    if socket.send(Message::Binary(bytes)).await.is_err() {
                        break;
                    }
                }
            });
        }
    });
    let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
    source.enable_parallel_fetch(&url).await.unwrap();
    let anchor = ChainAnchor {
        network: "testnet-10".into(),
        block_hash: hash(1).to_string(),
        blue_score: 1,
    };
    let result = tokio::time::timeout(
        Duration::from_secs(3),
        source.prepare_with_cache_budget(&anchor, 0, 6, cache_budget),
    )
    .await;
    server.abort();
    let plan = result
        .expect("four-request barrier deadlocked behind the slow block")
        .unwrap()
        .unwrap();
    assert_eq!(plan.target.blue_score, u64::from(expected));
    let hashes: Vec<_> = plan
        .steps
        .as_array()
        .unwrap()
        .iter()
        .filter(|s| s["kind"] == "anchor")
        .map(|s| s["evidence"]["hash"].as_str().unwrap().to_owned())
        .collect();
    assert_eq!(
        hashes,
        (2..=expected)
            .map(|n| hash(n).to_string())
            .collect::<Vec<_>>()
    );
    assert_eq!(source.body_sources.len(), 4);
    if duplicate {
        let tx = &plan.steps.as_array().unwrap().last().unwrap()["evidence"];
        assert_eq!(tx["transaction_id"], hash(200).to_string());
        assert_eq!(tx["block_hash"], json!([hash(2).to_string()]));
        assert_eq!(tx["block_time"], 2000);
        assert_eq!(tx["accepting_block_hash"], hash(7).to_string());
        assert_eq!(tx["accepting_block_time"], 7000);
    }
}

#[tokio::test]
async fn shadow_rolling_fetch_starts_next_body_before_slow_peer_finishes() {
    rolling_fixture(JOIN_CACHE_BYTES, 7, false).await;
}

#[tokio::test]
async fn shadow_rolling_eviction_drains_sockets_before_retrying_smaller_prefix() {
    rolling_fixture(8192, 4, false).await;
}

#[tokio::test]
async fn shadow_rolling_duplicate_body_keeps_dispatch_order_provenance() {
    rolling_fixture(JOIN_CACHE_BYTES, 7, true).await;
}
