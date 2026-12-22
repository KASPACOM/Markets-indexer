# Direct sync blocked by retained funding history

On DEV TN10, external reference genesis `68f0eb8e99206a2c27383f47491971c414e7e4dc97a61e133fea65b6268653a1` spends plain output zero of `de46f821923ae3f863d93587f52fb9403f1c0ca83756857eaa8e823971ea25ae`.

The node still serves both transaction blocks. A fresh node acceptance query proves the genesis and its reveal. Replaying the funding parent's historical acceptance fails with `the queried hash does not have retention root on its chain`. The writer hid that detail as `node returned RPC error`. The reveal then waits on its genesis covenant dependency.

The source adapter now checks a retained parent body using the existing consensus transaction-ID verifier and plain-prevout archive normalization. Only the exact referenced, unbound P2PK/P2PK-ECDSA output can use this path. The child's accepted input commits to that parent ID and output index. Amounts, scripts, output order and native bindings must reconstruct the exact consensus ID. No REST-provided address, acceptance claim, witness or unrelated current balance is imported.

The child still requires canonical node acceptance. Covenant parents and unsupported reconstructions still require the existing historical node proof. Explicit parent rejection, identity mismatch, unavailable REST, and missing evidence remain failures. Existing explicit-404 archive handling is preserved.

The regression fixture makes the old parent block unavailable in the RPC server. Success must use authenticated funding bytes without asking for that historical block. Existing archive tampering and covenant-output tests cover the shared verifier.

Validation status: live read-only reproduction captured; hosted regression validation required. This change is not deployed and does not complete the external import journey. After approved deployment, record a fresh backend sync hint for the existing transaction IDs, verify indexed results, then resume the existing frontend import. Do not rebroadcast transactions or create a replacement token to hide this failure.
