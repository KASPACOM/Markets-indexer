# Bound accepted-transaction replies before decoding

A dense historical suffix produced a 16,974,111-byte reply, exceeding the shadow pull frame cap before local prefix truncation. Increasing that cap cannot establish a stable batch size.

First request chain hashes without transaction IDs. Read the chosen prefix endpoint header and current sink blue score, then raise the request's minimum confirmation count to exclude the distant suffix. The pinned node trims additions by this score distance before collecting transaction IDs. A live read-only probe at the blocked checkpoint returned the same first 16 hashes and 50 accepted IDs.

Treat the score cutoff as a fetch hint. The final accepted-ID response remains authoritative and must pass existing removal, ordering, continuity and body checks. A moving or retreating sink can change the returned prefix; no hinted hash becomes a checkpoint. Preserve every removal in the final response and retain all current frame, decoded-memory, total-fetch and cache bounds. Header-only discovery must never supply transaction evidence.

Test exact cutoff arithmetic, minimum confirmation preservation, moving-tip responses, removal preservation and an oversized unrequested suffix through a Borsh test server. Deploy only the reviewed, tested image, then measure live checkpoint progress and API usability.
