#[tokio::test]
async fn dense_single_block_spools_beyond_cache_and_effect_limits_in_node_order() {
    const COUNT: usize = 16000;
    fn transaction_id(n: usize) -> RpcHash {
        format!("{:064x}", n + 10000).parse().unwrap()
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
                                    accepted_transaction_ids: (0..COUNT)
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
                    let n = (1..=22).find(|n| hash(*n) == r.hash).unwrap();
                    let mut b = block(n);
                    if n == 2 {
                        b.verbose_data.as_mut().unwrap().merge_set_blues_hashes =
                            (3..=22).map(hash).collect();
                    }
                    if n >= 3 && r.include_transactions {
                        for k in (0..800).rev() {
                            let txid = transaction_id((n as usize - 3) * 800 + k);
                            b.transactions.push(RpcTransaction {
                                version: 1,
                                inputs: vec![],
                                outputs: vec![],
                                lock_time: 0,
                                subnetwork_id: Default::default(),
                                gas: 0,
                                payload: vec![0xab; 1200],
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
    let plan = source.prepare(&anchor, 10, 1).await.unwrap().unwrap();
    assert!(plan.spooled.is_some());
    assert_eq!(plan.step_count(), COUNT + 1);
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
            assert_eq!(step["evidence"]["is_accepted"], true);
            seen += 1;
        }
    }
    assert_eq!(seen, COUNT);
    assert!(total > 32 * 1024 * 1024);
    drop(source);
    task.await.unwrap();
}
