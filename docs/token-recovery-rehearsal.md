# Token evidence recovery rehearsal

This workflow tests how much token state can be decoded from surviving evidence.
It is an operator tool for TN10. It does not activate a V2 seed, repair live
balances, submit transactions, or register a market for trading.

## Collect and prepare

Run `scripts/recovery/collect-token.cjs TOKEN_ID` beside the backend's installed
MongoDB driver and Kaspa SDK. It reads `MONGO_URI`, `KASPA_WRPC_URL` and
`KASPA_REST_URL` from the process environment. `RECOVERY_KASPA_SDK` can override
the default `wallet-lab/vendor/kaspa-wasm` directory. Use a synced TN10 node with
its UTXO index enabled. Use a private output directory and restrictive umask.

```bash
umask 077
node /path/to/collect-token.cjs TOKEN_ID > /private/bundle.json
sha256sum /private/bundle.json
python3 scripts/recovery/prepare.py /private/bundle.json /private/rehearsal \
  --sha256 CHECKED_BUNDLE_SHA256
```

The collector reads the active lifecycle collection and the named pre-Hetzner
archive, fee-ticket roots, application action records and wallet receipts. It
walks only known covenant ancestry. It caps collection at 128 transaction
lookups, 512 addresses, 4,096 observed outputs, 32 MiB and three minutes. A 404
is recorded separately from timeout/server failure. Required REST prefixes such
as `/rest` are preserved.

The collection is not an atomic MongoDB/node snapshot. Signed transaction IDs
are recomputed with the installed SDK. REST transaction identity and acceptance
fields are checked, but this is not independent consensus verification. SDK
JavaScript and WASM hashes are recorded by the current collector. Discovered
addresses do not include every holder that may ever have received the token.

Preparation verifies the supplied bundle checksum and structural consistency,
then emits dependency-ordered fixtures with checksums. Stored signed bytes
without REST acceptance remain evidence; they do not become replay fixtures.
`observations.json` and its manifest digest preserve the observed UTXOs for
comparison. Missing transactions and lookup failures remain in the manifest.

Keep the bundle and reports private. They contain backend records and signed
transaction evidence. They are never public test fixtures or Git artifacts.

## Rehearse in isolation

Use full content IDs of locally available API and PostgreSQL images:

```bash
python3 scripts/recovery/rehearse.py /private/rehearsal /private/result.json \
  --api-image sha256:API_IMAGE_CONTENT_ID \
  --postgres-image sha256:POSTGRES_IMAGE_CONTENT_ID
```

The runner creates a unique internal Docker network, a 1 GiB RAM-backed
PostgreSQL database, and a read-only API container with a 2 GiB memory cap. It
publishes no ports and passes no node, MongoDB or live PostgreSQL credentials.
The disposable database uses trust authentication only inside that network.
Only the prepared fixture directory is mounted. Images are pinned by content ID.

The API uses its existing fixture ingestion path, which finishes before the
HTTP listener starts. This exercises the deployed decoder and persistence code.
It does **not** exercise V2 seed admission, canonical replay, recovery fencing or
live import. The report keeps `liveImportAllowed` and completeness false.

The runner captures both log streams, SQL inventory and fixed API responses.
It compares active replay outputs with the collected node observations by
outpoint, amount and script. Missing and additional outputs are reported;
matching outputs alone never establish complete balances. Unexpected SQL/HTTP
errors, output mismatches, startup failure or incomplete cleanup exit nonzero.
Every cleanup operation is attempted even if another times out; inspect the
report's resource names if Docker cannot remove one.

## KCOMV3 result, 2026-12-09

A read-only collection from DEV produced eight transaction records: three with
retained accepted REST records and five with backend signed bytes only. The
checked source lacked 29 referenced transactions. There were no transient lookup
failures. Sixteen discovered addresses returned 11 observed unspent outputs.

Bundle SHA-256:
`eadebd63ef48b6d42c4b1036993e8b504cf9338740fdee47dbc70a8fb3860dc9`.
This capture predates the collector's added per-file SDK hash inventory.

The rehearsal used the deployed API image
`sha256:8f4a7de12f5dd1be36ce1b22373dd52f30a326462619dd9652f67782f6eaaac3`
and PostgreSQL image
`sha256:76500a7555b1f245546af93974bb208366013cf537fa3038f0bdd493efe0c612`.
It ingested all three fixtures and produced:

| Check | Observed result |
|---|---|
| KCOMV3 contract | `KCC20`, matched |
| Fee wrapper | `KCC20WrapperFeeV2`, matched |
| Fee-ticket root | Unrevealed, template not decoded |
| Persisted rows | 3 covenants, 11 historical outputs, 3 holder rows |
| Pending decodes in this fixture database | 0 |
| Active outputs matching node observations | 9, with no amount/script mismatch |
| Observed outputs absent from replay | 2: protocol account and market root |
| Replay active outputs absent from observations | 0 |
| Token, fee-market and discovery queries | HTTP 200 in the isolated API |
| Temporary containers and network | Removed successfully |

The fee-market response linked the recovered wrapper to the stored canonical
token and fee-ticket ID and returned the saved wrapper address. Its `enabled`
field describes that partial replay, not permission to trade on the live service.
Holder rows likewise are partial decoder results, not certified wallet balances.
The two missing outputs have signed bytes but lack retained REST acceptance.

This confirms that surviving records can recover useful token and market
information. It does not establish exhaustive holders, the current fee-ticket
root or complete supply. The running API, writer and database were not modified.
Follow-up work is listed in the [recovery proposal](../openspec/changes/token-evidence-rehearsal/proposal.md).

## Tool tests

```bash
python3 -m unittest discover -s scripts/recovery -p 'test_*.py'
node --test scripts/recovery/test_collect.cjs
```

These tests use synthetic records and mocked Docker commands. The live rehearsal
above is separate evidence that the actual deployed binary ingested the retained
transactions in an isolated database.
