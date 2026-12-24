mod chain_frames {
    use super::*;

    async fn node(hash_count: usize, forged_count: bool) -> (String, tokio::task::JoinHandle<()>) {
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
                let bytes = match op {
                    RpcApiOps::GetServerInfo => response(id, op, Serializable(info("testnet-10"))),
                    RpcApiOps::GetVirtualChainFromBlock => {
                        let body = Serializable(GetVirtualChainFromBlockResponse::new(
                            vec![],
                            vec![hash(2)],
                            vec![RpcAcceptedTransactionIds {
                                accepting_block_hash: hash(2),
                                accepted_transaction_ids: vec![hash(3); hash_count],
                            }],
                        ));
                        let mut bytes = response(id, op, body);
                        if forged_count {
                            let reply: BorshServerMessage<RpcApiOps, u64> =
                                bytes.as_slice().try_into().unwrap();
                            // Result tag + payload length + version, then removed-hash count.
                            let offset = bytes.len() - reply.payload.len() + 7;
                            bytes[offset..offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
                        }
                        bytes
                    }
                    _ => panic!("unexpected RPC"),
                };
                if socket.send(Message::Binary(bytes)).await.is_err() {
                    break;
                }
            }
        });
        (url, task)
    }

    async fn chain(source: &mut ShadowSource) -> Result<GetVirtualChainFromBlockResponse> {
        let response: Serializable<GetVirtualChainFromBlockResponse> = source
            .call(
                RpcApiOps::GetVirtualChainFromBlock,
                Serializable(GetVirtualChainFromBlockRequest::new(
                    hash(1),
                    true,
                    Some(10),
                )),
            )
            .await?;
        Ok(response.0)
    }

    #[tokio::test]
    async fn chain_reply_above_eight_mib_passes_transport_preflight_and_sdk_decode() {
        let count = 270_000;
        let (url, task) = node(count, false).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        let reply = chain(&mut source).await.unwrap();
        assert_eq!(
            reply.accepted_transaction_ids[0]
                .accepted_transaction_ids
                .len(),
            count
        );
        assert!(source.bytes > 8 * 1024 * 1024);
        assert!(source.bytes < FRAME_BYTES);
        let payload = borsh::to_vec(
            &std::result::Result::<_, workflow_rpc::error::ServerError>::Ok(Serializable(reply)),
        )
        .unwrap();
        assert!(crate::bounded_notification::validate_shadow_response(
            RpcApiOps::GetBlock,
            &payload
        )
        .unwrap_err()
        .to_string()
        .contains("frame limit"));
        drop(source);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn chain_reply_above_sixteen_mib_is_rejected_by_transport() {
        let (url, task) = node(530_000, false).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        assert!(format!("{:#}", chain(&mut source).await.unwrap_err()).contains("Message too long"));
        drop(source);
        task.await.unwrap();
    }

    #[tokio::test]
    async fn chain_reply_forged_hash_count_is_rejected_before_sdk_allocation() {
        let (url, task) = node(1, true).await;
        let mut source = ShadowSource::connect(&url, "testnet-10").await.unwrap();
        assert!(format!("{:#}", chain(&mut source).await.unwrap_err())
            .contains("decode budget exceeded"));
        drop(source);
        task.await.unwrap();
    }
}
