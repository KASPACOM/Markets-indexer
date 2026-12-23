# Transaction protocol identifier, version 1

Status: reader-first rollout proposal. Agent 3 owns this contract and builder
implementation. Agent 1 owns deployment, baseline qualification and funded proof.
Agent 2 may consume these hints but must retain independent marker-free filtering.

## Wire contract

The transaction payload remains UTF-8 JSON. Add a top-level sibling:

```json
{"kaspacom":{"v":1,"protocols":["kaspacom:kcc20","kaspacom:fee-ticket"]},"tn12":{"v":1,"tmpl":"KCC20","args":[]}}
```

Emission sorts and deduplicates identifiers. The eight family names are `kcc20`,
`kcc20wrapper`, `kcc20orderbook`, `fee-ticket`, `kcc20fee`, `kcom-claim`,
`kcom-vesting` and `kcc20-snapshot`, each prefixed with `kaspacom:`.
These are decoder-family hints, not a token identity, contract version, network,
platform registration, acceptance receipt or proof. A transaction can suggest
multiple families. Lists may conservatively include companion families; a reader
must still discover components omitted by the sender.

Readers accept version 1 and at most 16 distinct ASCII identifiers, each at most
64 bytes. Unknown identifiers do not prevent known families being considered.
Duplicate identifiers, duplicate `kaspacom` keys, wrong types and unsupported
versions invalidate the hint only. Read at most 64 KiB of payload for hinting;
larger payloads continue through existing processing. Empty and non-JSON payloads
have no hint. Never infer unrelatedness from an absent or invalid hint.

Existing `tn10`, `tn12`, `op`, `args`, metadata and unknown fields retain their
values. Construction inserts the sibling without reserializing existing members,
so large JSON integers and opaque metadata retain their original bytes. Opaque
non-object payloads and conflicting existing identifiers remain unchanged.
Existing matching v1 identifiers can be combined idempotently.

## Construction and compatibility

The shared builder option `protocolIdentifier: "v1" | "off"` defaults to `"v1"`.
Standalone transaction helpers expose the same option. `off` returns original
payload bytes. Add the field before constructing transactions, estimating mass,
adjusting funding, producing signing intents or signing. Never retrofit a signed
transaction. Existing contract scripts and commitments do not change.

| Producer / reader | Required behavior |
| --- | --- |
| Old builder / old reader | Unchanged |
| Old builder / new reader | Existing recognition, no hint required |
| New builder / original pinned reader | Existing JSON claims remain readable |
| New builder / new reader | Hinted candidate selection with full validation and fallback |
| Malformed or misleading hint / new reader | Existing recognition and validation; no state from hint alone |

The provisional legacy candidate is `73797ff85aee6b83b8912fe1064c34959a8a7f79`;
Markets is `73903e0be7583343f34334d917e7a47bb987c9d1`. Their claim parsers ignore
unknown sibling fields. This source inspection is not live qualification.

## Delivery and rollout

1. Publish this contract and identical JSON fixtures with the TypeScript and Rust
   readers. Agent 2 can use the reader without changing its admission rules.
2. Agent 1 qualifies reader patches against its selected versions and fixtures.
   Keep the unchanged baseline image available for comparison.
3. Qualify marked/unmarked transactions, original claim parsing, balances, orders,
   fees, reorg/replay, signature validity and payload mass on both installations.
4. Release automatic builder emission only after Agent 1 records reader success.
   Then update backend/frontend package pins and compatibility manifests together.
5. Disable emission with `off` or restore the previous package to roll back.
   Retain readers for already accepted marked transactions.

Funded acceptance requires a marked and an unmarked transaction discovered from
normal chain ingestion without TX-sync or platform trading registration, followed
by independently reconciled public balances/orders. Record acceptance and query
times separately. No live performance claim follows from codec tests.

No database resets, historical rewrites, contract changes or customer upgrade
requirement are part of this feature. Report code, CI, deployment, correctness and
measured performance separately.
