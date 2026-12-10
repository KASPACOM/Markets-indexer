mod paging {
    use super::*;

    #[derive(Clone, Copy)]
    enum Case {
        Stable,
        Advance,
        Retreat,
        Reorg,
        Empty,
        Removal,
        MissingGroup,
        Reordered,
        WrongHeader,
    }

    async fn node(case: Case) -> (String, tokio::task::JoinHandle<Vec<(bool, u64)>>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("ws://{}", listener.local_addr().unwrap());
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut socket = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut requests = Vec::new();
            while let Some(Ok(Message::Binary(bytes))) = socket.next().await {
                let mut wire = bytes.as_slice();
                let h = BorshReqHeader::<RpcApiOps, u64>::deserialize(&mut wire).unwrap();
                let id = h.id.unwrap();
                let op = h.op;
                let bytes = match op {
                    RpcApiOps::GetServerInfo => response(id, op, Serializable(info("testnet-10"))),
                    RpcApiOps::GetSinkBlueScore => {
                        response(id, op, Serializable(GetSinkBlueScoreResponse::new(100)))
                    }
                    RpcApiOps::GetVirtualChainFromBlock => {
                        let r =
                            Serializable::<GetVirtualChainFromBlockRequest>::try_from_slice(wire)
                                .unwrap()
                                .0;
                        assert_eq!(r.start_hash, hash(1));
                        let accepted = r.include_accepted_transaction_ids;
                        let cutoff = r.min_confirmation_count.unwrap();
                        requests.push((accepted, cutoff));
                        // The old call would fetch IDs for the entire suffix. This
                        // fixture refuses that request before constructing its payload.
                        if accepted {
                            assert_eq!(cutoff, 82);
                        } else {
                            assert_eq!(cutoff, 10);
                        }
                        let end = if !accepted {
                            90
                        } else {
                            match case {
                                Case::Advance => 20,
                                Case::Retreat => 15,
                                _ => 17,
                            }
                        };
                        let added: Vec<_> = if matches!(case, Case::Empty | Case::Removal) {
                            vec![]
                        } else {
                            (2..=end).map(hash).collect()
                        };
                        let removed = match (case, accepted) {
                            (Case::Removal, _) | (Case::Reorg, true) => vec![hash(1)],
                            _ => vec![],
                        };
                        let mut groups: Vec<_> = if accepted {
                            added
                                .iter()
                                .map(|h| RpcAcceptedTransactionIds {
                                    accepting_block_hash: *h,
                                    accepted_transaction_ids: vec![],
                                })
                                .collect()
                        } else {
                            vec![]
                        };
                        if accepted && matches!(case, Case::MissingGroup) {
                            groups.pop();
                        }
                        if accepted && matches!(case, Case::Reordered) {
                            groups.swap(0, 1);
                        }
                        response(
                            id,
                            op,
                            Serializable(GetVirtualChainFromBlockResponse::new(
                                removed, added, groups,
                            )),
                        )
                    }
                    RpcApiOps::GetBlock => {
                        let r = Serializable::<GetBlockRequest>::try_from_slice(wire)
                            .unwrap()
                            .0;
                        let n = (0..=90).find(|n| hash(*n) == r.hash).unwrap();
                        if !r.include_transactions {
                            assert_eq!(n, 17);
                        }
                        let mut b = block(n);
                        if !r.include_transactions && matches!(case, Case::WrongHeader) {
                            b.header.hash = hash(18);
                        }
                        if matches!(case, Case::Reorg) && n == 2 {
                            b.header.parents_by_level = vec![vec![hash(0)]];
                            b.verbose_data.as_mut().unwrap().selected_parent_hash = hash(0);
                        }
                        response(id, op, Serializable(GetBlockResponse { block: b }))
                    }
                    _ => panic!("unexpected RPC"),
                };
                socket.send(Message::Binary(bytes)).await.unwrap();
            }
            requests
        });
        (url, task)
    }

    fn anchor() -> ChainAnchor {
        ChainAnchor {
            network: "testnet-10".into(),
            block_hash: hash(1).to_string(),
            blue_score: 1,
        }
    }

    #[test]
    fn cutoff_keeps_configured_floor_and_strict_node_boundary() {
        assert_eq!(prefix_confirmations(10, 100, 17), 82);
        assert!(100 - 17 > prefix_confirmations(10, 100, 17));
        assert!(100 - 18 <= prefix_confirmations(10, 100, 17));
        assert_eq!(prefix_confirmations(10, 20, 17), 10);
        assert_eq!(prefix_confirmations(0, 16, 17), 0);
        assert_eq!(prefix_confirmations(0, 17, 17), 0);
        assert_eq!(prefix_confirmations(0, u64::MAX, 0), u64::MAX - 1);
    }

    #[tokio::test]
    async fn bounded_request_and_moving_tip_preserve_a_contiguous_prefix() {
        for (case, target) in [(Case::Stable, 17), (Case::Advance, 17), (Case::Retreat, 15)] {
            let (url, server) = node(case).await;
            let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
            let plan = source.prepare(&anchor(), 10, 16).await.unwrap().unwrap();
            assert_eq!(plan.target.block_hash, hash(target).to_string());
            assert_eq!(
                plan.steps.as_array().unwrap().len(),
                usize::from(target - 1)
            );
            for (i, step) in plan.steps.as_array().unwrap().iter().enumerate() {
                assert_eq!(step["evidence"]["hash"], hash(i as u8 + 2).to_string());
            }
            drop(source);
            assert_eq!(server.await.unwrap(), vec![(false, 10), (true, 82)]);
        }
    }

    #[tokio::test]
    async fn final_response_reorg_supplies_removals_missing_from_discovery() {
        let (url, server) = node(Case::Reorg).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let plan = source.prepare(&anchor(), 10, 16).await.unwrap().unwrap();
        assert_eq!(
            plan.steps[0],
            json!({"kind":"remove","evidence":{"hash":hash(1).to_string()}})
        );
        assert_eq!(plan.target.block_hash, hash(17).to_string());
        drop(source);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn empty_and_removal_only_pages_need_no_acceptance_suffix() {
        for case in [Case::Empty, Case::Removal] {
            let (url, server) = node(case).await;
            let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
            let plan = source.prepare(&anchor(), 10, 16).await.unwrap();
            if matches!(case, Case::Empty) {
                assert!(plan.is_none());
            } else {
                let plan = plan.unwrap();
                assert_eq!(plan.steps.as_array().unwrap().len(), 1);
                assert_eq!(plan.steps[0]["kind"], "remove");
                assert_eq!(plan.target.block_hash, hash(0).to_string());
            }
            drop(source);
            assert_eq!(server.await.unwrap(), vec![(false, 10)]);
        }
    }

    #[tokio::test]
    async fn missing_reordered_groups_and_wrong_hint_header_fail_closed() {
        for case in [Case::MissingGroup, Case::Reordered, Case::WrongHeader] {
            let (url, server) = node(case).await;
            let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
            let error = source.prepare(&anchor(), 10, 16).await.err().unwrap();
            let expected = if matches!(case, Case::WrongHeader) {
                "another prefix header"
            } else {
                "acceptance groups missing or unordered"
            };
            assert!(error.to_string().contains(expected), "{error}");
            drop(source);
            server.await.unwrap();
        }
    }

    #[test]
    fn sink_score_reply_requires_exact_pinned_wire_shape() {
        let op = RpcApiOps::GetSinkBlueScore;
        let payload = borsh::to_vec(&Ok::<_, workflow_rpc::error::ServerError>(Serializable(
            GetSinkBlueScoreResponse::new(100),
        )))
        .unwrap();
        crate::bounded_notification::validate_shadow_response(op, &payload).unwrap();
        for end in 0..payload.len() {
            assert!(
                crate::bounded_notification::validate_shadow_response(op, &payload[..end]).is_err()
            );
        }
        let mut extra = payload;
        extra.push(0);
        assert!(crate::bounded_notification::validate_shadow_response(op, &extra).is_err());
    }
    #[tokio::test]
    async fn empty_adaptive_reply_does_not_probe_growth() {
        let (url, server) = node(Case::Empty).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let mut hint = ShadowBatchHint::new(16).unwrap();
        hint.observed(4);
        hint.successes = 63;
        assert!(source
            .prepare_adaptive(&anchor(), 10, &mut hint)
            .await
            .unwrap()
            .is_none());
        assert_eq!(hint.next, 4);
        assert_eq!(hint.successes, 63);
        drop(source);
        assert_eq!(server.await.unwrap(), vec![(false, 10)]);
    }
}
