# Direct transaction locator compatibility

The DEV source at `tn10-node.kaspa.com/rest` stopped publishing transactions after its database ran out of disk. A second TN10 REST service returned the accepted wrap `dc148440c3e78b457379017123dee1482ecd32e5fc7abde47af9b5354aad1467`, but the current client received HTTP 400 because that service rejects the extra `source_observation` query parameter. It also caches transaction responses.

Direct sync uses REST to locate an accepting block. It obtains transaction bytes, chain membership, ordering and confirmations from the configured node, then rechecks publication evidence while fenced. The locator does not authorize a state change.

Add a dedicated, bounded REST locator method that sends only supported transaction query parameters. Cached locators are permitted in this method because the direct source must independently validate the indicated block and transaction against the node. Missing acceptance fields, wrong transaction IDs, HTTP errors and oversized responses still fail. Historical reconciliation continues to require its existing fresh REST observations, including cache rejection and the nonce parameter.

Validation must exercise a strict REST server that rejects unknown parameters, cached positive hints with valid node evidence, and cached hints contradicted by the node. Verify that historical recovery still requests and requires fresh observations. Run the existing direct-sync and transaction-sync regressions, then repeat the already-submitted wrap through the backend without signing or rebroadcasting it.

DEV rollout changes only the direct-sync locator endpoint. Historical ingestion keeps the same node, checkpoint and evidence rules. Record the image and endpoint, observe resumed canonical progress and publication, and restore the old configuration if the candidate fails. This work does not resolve historical throughput or repair the stopped source database.
