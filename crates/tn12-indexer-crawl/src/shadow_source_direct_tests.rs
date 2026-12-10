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
        let rpc = RpcTransaction {
            version: 0,
            inputs: vec![],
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
        let http_task = tokio::spawn(async move {
            let (mut stream, _) = http.accept().await.unwrap();
            let mut buf = [0; 8192];
            stream.read(&mut buf).await.unwrap();
            let response=format!("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",locator.len(),locator);
            let response = crate::source_observation::fresh_test_response(response);
            stream.write_all(response.as_bytes()).await.unwrap();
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
}
