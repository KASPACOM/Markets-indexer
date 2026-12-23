# Direct sync with retained covenant inputs

The accepted DEV wrap `dc148440c3e78b457379017123dee1482ecd32e5fc7abde47af9b5354aad1467` is located and verified by the node, but direct preparation requests old parent acceptance again. Public REST has pruned the parents. Private REST retains their bodies, while the node no longer has the old accepting header. Both covenant input outpoints are already active in canonical `covenant_utxos`.

Preparation may use a bounded lookup of an existing active covenant output whose creation block is canonical. Treat this as a preparation hint: retain its exact outpoint, creation block, covenant ID, amount and script with the direct plan. Do not insert or reconstruct parent state. Unknown inputs retain the existing node/archive path; the archive remains restricted to immutable plain funding outputs.

Admission must recheck every retained-input hint against the canonical row while ownership and the writer lock are held, before creating a plan. The hint must identify an input of the node-verified child and match the child's hydrated amount/script. Missing, spent, moved, noncanonical or changed rows reject admission. Normal covenant dependency checks, decoder validation, atomic undo, ahead-conflict checks and publication fencing remain required.

Validation covers absent REST parents with valid retained inputs, unknown inputs, noncanonical/spent rows, mismatched hints and state changes between preparation and admission. Rejected admission must leave no active plan or partial effects. Repeat the original wrap without signing or rebroadcasting it; a passing locator check alone does not establish backend completion.

This changes input authentication for already-retained state. It does not import historical parents, establish exhaustive holder coverage or fix dense historical throughput.
