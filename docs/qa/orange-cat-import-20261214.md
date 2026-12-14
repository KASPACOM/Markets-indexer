# Orange Cat external import continuation

Canonical covenant: `0fd11e84e1fddc94a45b45462ec441f0f1b362a28654dcb6c7c950c2ed568707`.
The originally supplied `7efa96af757d56d75e371daa53520b431e96ca53e7a4c4ce93ea758d47071072` identifies a transfer transaction, not the covenant.

## Recovery defect

`decode_outputs` authenticated the Argent reference profile, then required a KaspaCom native metadata extension for every KCC20 output. The external profile explicitly has `nativeExtensions: false`. Reproduction failed with `native current output needs its extension opening`.

Require and authenticate an extension only for profiles declaring native extensions. Reject supplied extensions for other profiles. Keep exact script matching, node verification, seed boundaries, family exclusion and recovery fencing unchanged. Do not invent token metadata or historical completeness.

## Evidence and gates

- PASS: owned synced TN10 node independently verified all four surviving outputs, their covenant, script, KAS amount and DAA score on December 14. They total 1,000,000 raw tokens.
- PASS: deployed backend revision `5e508b943e551d4641587a5200466c12683fd4c9` includes the import recovery fixes and reports healthy Mongo/Redis.
- PASS: authenticated public DEV import request for the corrected covenant persisted on December 14 at 20:20:47 UTC.
- PENDING: import remains `needs_verification`, reason `TOKEN_CHAIN_EVIDENCE_MISSING`; HTTP 200 does not establish completed import.
- PASS: targeted local PostgreSQL current-import suite, 16 tests, including external profile persistence, native extension enforcement, rollback and existing transfer/reorg coverage.
- PENDING: hosted CI, review, runtime image and deployment of this fix.
- PENDING: isolated live-source recovery rehearsal, backup and guarded current-state import.
- BLOCKED: funded wrap/trade/unwrap require tokens in the authorized test wallet. The four existing outputs belong to other owners. Token transfer requested; no spending attempt made.
- UNTESTED: funded market activation, wrap, trade and unwrap, and resulting chain/indexer/backend balance parity.

Private operational evidence is under `/root/work/evidence/kcc20-external-import-20261213/`: `orange-cat-proof.json` in `external-discovery`, the before/after test logs, and `report-0e25cbc0-99c3-46b6-a33e-4e8c3ead5698.json`. No private key or session credential belongs in this checklist.
