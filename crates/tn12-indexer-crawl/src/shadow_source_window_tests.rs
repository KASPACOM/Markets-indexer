mod adaptive {
    use super::*;

    #[derive(Clone, Copy)]
    enum Case {
        Busy,
        Reorg,
        WrongLink,
        MissingBody,
        Oversized,
        BodyBudget,
        SingleBodyBudget,
    }

    async fn busy_node(case: Case) -> (String, tokio::task::JoinHandle<Vec<u8>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut anchors = Vec::new();
            while let Some(Ok(Message::Binary(bytes))) = socket.next().await {
                let mut wire = bytes.as_slice();
                let header = BorshReqHeader::<RpcApiOps, u64>::deserialize(&mut wire).unwrap();
                let id = header.id.unwrap();
                let op = header.op;
                let bytes = match op {
                    RpcApiOps::GetServerInfo => response(id, op, Serializable(info("testnet-10"))),
                    RpcApiOps::GetSinkBlueScore => {
                        response(id, op, Serializable(GetSinkBlueScoreResponse::new(100)))
                    }
                    RpcApiOps::GetVirtualChainFromBlock => {
                        let request =
                            Serializable::<GetVirtualChainFromBlockRequest>::try_from_slice(wire)
                                .unwrap();
                        let start = (0..=18).find(|n| hash(*n) == request.0.start_hash).unwrap();
                        if request.0.include_accepted_transaction_ids {
                            anchors.push(start);
                        }
                        response(
                            id,
                            op,
                            Serializable(GetVirtualChainFromBlockResponse::new(
                                if matches!(case, Case::Reorg) && start == 2 {
                                    vec![hash(2), hash(1)]
                                } else {
                                    vec![]
                                },
                                (start + 1..=18).map(hash).collect(),
                                (start + 1..=18)
                                    .filter(|_| request.0.include_accepted_transaction_ids)
                                    .map(|n| RpcAcceptedTransactionIds {
                                        accepting_block_hash: hash(n),
                                        accepted_transaction_ids: if matches!(
                                            case,
                                            Case::MissingBody
                                        ) && n == start + 1
                                        {
                                            vec![hash(99)]
                                        } else {
                                            vec![]
                                        },
                                    })
                                    .collect(),
                            )),
                        )
                    }
                    RpcApiOps::GetBlock => {
                        let request =
                            Serializable::<GetBlockRequest>::try_from_slice(wire).unwrap();
                        let n = (0..=23).find(|n| hash(*n) == request.0.hash);
                        let mut b = block(n.unwrap_or(20));
                        b.header.hash = request.0.hash;
                        b.verbose_data.as_mut().unwrap().hash = request.0.hash;
                        let n = n.unwrap_or(20);
                        if matches!(case, Case::BodyBudget) && (n == 2 || n == 3) {
                            b.verbose_data.as_mut().unwrap().merge_set_blues_hashes =
                                (0..(FETCH_BLOCKS / 2 + 2) as u16)
                                    .map(|i| body_hash(u16::from(n) * 10000 + i)).collect();
                        }
                        if matches!(case, Case::SingleBodyBudget) && n == 2 {
                            b.verbose_data.as_mut().unwrap().merge_set_blues_hashes =
                                (0..FETCH_BLOCKS as u16).map(body_hash).collect();
                        }
                        if (matches!(case, Case::Reorg) && n == 3)
                            || (matches!(case, Case::WrongLink) && n == 2)
                        {
                            b.header.parents_by_level = vec![vec![hash(0)]];
                            b.verbose_data.as_mut().unwrap().selected_parent_hash = hash(0);
                        }
                        if matches!(case, Case::Oversized) && n == 2 {
                            b.verbose_data.as_mut().unwrap().merge_set_blues_hashes =
                                (20..=23).map(hash).collect();
                        }
                        response(id, op, Serializable(GetBlockResponse { block: b }))
                    }
                    _ => panic!("unexpected RPC"),
                };
                socket.send(Message::Binary(bytes)).await.unwrap();
            }
            anchors
        });
        (url, task)
    }

    fn body_hash(n: u16) -> RpcHash {
        let mut bytes = [0xa5; 32];
        bytes[..2].copy_from_slice(&n.to_le_bytes());
        hex::encode(bytes).parse().unwrap()
    }

    #[tokio::test]
    async fn body_budget_shrinks_without_skipping_the_next_canonical_block() {
        let (url, server) = busy_node(Case::BodyBudget).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let (first, used) = source
            .prepare_sized_with_cache_budget(&anchor(1), 0, 16, JOIN_CACHE_BYTES)
            .await
            .unwrap();
        let first = first.unwrap();
        assert_eq!(used, 1);
        assert_eq!(first.target, anchor(2));
        assert_eq!(first.steps.as_array().unwrap().len(), 1);
        let second = source
            .prepare_with_cache_budget(&first.target, 0, 1, JOIN_CACHE_BYTES)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.target, anchor(3));
        assert_eq!(second.steps.as_array().unwrap().len(), 1);
        drop(source);
        assert_eq!(server.await.unwrap(), vec![1, 1, 1, 1, 1, 2]);
    }

    #[tokio::test]
    async fn one_block_body_overflow_spools_without_skipping() {
        let (url, server) = busy_node(Case::SingleBodyBudget).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let plan = source
            .prepare_with_cache_budget(&anchor(1), 0, 16, JOIN_CACHE_BYTES)
            .await
            .unwrap()
            .expect("disk-backed single block should fit");
        assert_eq!(plan.target, anchor(2));
        assert!(plan.spooled.is_some());
        assert_eq!(plan.steps.as_array().unwrap().len(), 1);
        drop(source);
        assert_eq!(server.await.unwrap(), vec![1; 6]);
    }

    fn anchor(n: u8) -> ChainAnchor {
        ChainAnchor {
            network: "testnet-10".into(),
            block_hash: hash(n).to_string(),
            blue_score: n.into(),
        }
    }

    #[tokio::test]
    async fn busy_prefix_shrinks_then_continues_from_exact_committed_target() {
        let (url, server) = busy_node(Case::Busy).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let first = source
            .prepare_with_cache_budget(&anchor(1), 0, 16, 8192)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.target, anchor(3));
        assert_eq!(first.steps.as_array().unwrap().len(), 2);
        let second = source
            .prepare_with_cache_budget(&first.target, 0, 16, 8192)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.target, anchor(5));
        let hashes: Vec<_> = first
            .steps
            .as_array()
            .unwrap()
            .iter()
            .chain(second.steps.as_array().unwrap())
            .map(|s| s["evidence"]["hash"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(
            hashes,
            (2..=5).map(|n| hash(n).to_string()).collect::<Vec<_>>()
        );
        drop(source);
        assert_eq!(server.await.unwrap(), vec![1, 1, 1, 1, 3, 3, 3, 3]);
    }

    #[tokio::test]
    async fn shrinking_preserves_all_removals_before_any_additions() {
        let (url, server) = busy_node(Case::Reorg).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let plan = source
            .prepare_with_cache_budget(&anchor(2), 0, 16, 8192)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(plan.target, anchor(3));
        assert_eq!(
            plan.steps[0],
            json!({"kind":"remove","evidence":{"hash":hash(2).to_string()}})
        );
        assert_eq!(
            plan.steps[1],
            json!({"kind":"remove","evidence":{"hash":hash(1).to_string()}})
        );
        assert_eq!(plan.steps[2]["kind"], "anchor");
        assert_eq!(plan.steps.as_array().unwrap().len(), 3);
        drop(source);
        assert_eq!(server.await.unwrap(), vec![2; 5]);
    }

    #[tokio::test]
    async fn invalid_path_and_missing_body_do_not_trigger_smaller_prefix_retries() {
        for case in [Case::WrongLink, Case::MissingBody] {
            let (url, server) = busy_node(case).await;
            let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
            let error = source
                .prepare_with_cache_budget(&anchor(1), 0, 2, 32768)
                .await
                .err()
                .unwrap();
            assert!(error
                .to_string()
                .contains("continuous selected-parent path"));
            assert!(!error.is::<WindowCacheEvicted>());
            drop(source);
            assert_eq!(server.await.unwrap(), vec![1]);
        }
    }

    #[tokio::test]
    async fn metadata_that_exceeds_even_spool_index_budget_stays_unapplied() {
        let (url, server) = busy_node(Case::Oversized).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let error = source
            .prepare_with_cache_budget(&anchor(1), 0, 16, 8192)
            .await
            .err()
            .unwrap();
        assert!(
            error.is::<WindowCacheEvicted>() || error.is::<WindowBodyBudgetExceeded>(),
            "{error:#}"
        );
        drop(source);
        assert_eq!(server.await.unwrap(), vec![1; 6]);
    }
    #[test]
    fn sizing_hint_retains_success_and_probes_growth_within_the_ceiling() {
        assert!(ShadowBatchHint::new(0).is_err());
        assert!(ShadowBatchHint::new(17).is_err());
        let mut hint = ShadowBatchHint::new(16).unwrap();
        hint.observed(4);
        assert_eq!(hint.next, 4);
        for _ in 0..63 {
            hint.observed(4);
            assert_eq!(hint.next, 4);
        }
        hint.observed(4);
        assert_eq!(hint.next, 8);
        // Failed growth lands on the smaller successful prefix and resets age.
        hint.observed(4);
        assert_eq!(hint.next, 4);
        assert_eq!(hint.successes, 0);
        for _ in 0..64 {
            hint.observed(4);
        }
        for _ in 0..64 {
            hint.observed(8);
        }
        assert_eq!(hint.next, 16);
        for _ in 0..1000 {
            hint.observed(16);
        }
        assert_eq!(hint.next, 16);
        let mut odd = ShadowBatchHint::new(7).unwrap();
        odd.observed(3);
        for _ in 0..64 {
            odd.observed(3);
        }
        assert_eq!(odd.next, 6);
        for _ in 0..64 {
            odd.observed(6);
        }
        assert_eq!(odd.next, 7);
    }

    #[tokio::test]
    async fn successful_prefix_hint_avoids_repeating_failed_windows() {
        let (url, server) = busy_node(Case::Busy).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let mut hint = ShadowBatchHint::new(16).unwrap();
        let (first, used) = source
            .prepare_sized_with_cache_budget(&anchor(1), 0, hint.next, 8192)
            .await
            .unwrap();
        let first = first.unwrap();
        assert_eq!(used, 2);
        hint.observed(used);
        let (second, used) = source
            .prepare_sized_with_cache_budget(&first.target, 0, hint.next, 8192)
            .await
            .unwrap();
        assert_eq!(used, 2);
        assert_eq!(second.unwrap().target, anchor(5));
        drop(source);
        // First prefix discovers the limit; the next goes directly to it.
        assert_eq!(server.await.unwrap(), vec![1, 1, 1, 1, 3]);
    }

    #[tokio::test]
    async fn failed_adaptive_preparation_does_not_count_as_success() {
        let (url, server) = busy_node(Case::WrongLink).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let mut hint = ShadowBatchHint::new(16).unwrap();
        hint.observed(2);
        hint.successes = 63;
        assert!(source
            .prepare_adaptive(&anchor(1), 0, &mut hint)
            .await
            .is_err());
        assert_eq!(hint.next, 2);
        assert_eq!(hint.successes, 63);
        drop(source);
        server.await.unwrap();
    }
}
