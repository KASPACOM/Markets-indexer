# TN10 confirmation-prefix qualification

Base node: kaspanet/rusty-kaspa v2.1.0, commit
`01b532e8b553523216471682649693af92f0fd16`, matching the deployed TN10 node.

The indexer's bounded acceptance request uses a confirmation cutoff to request
a short prefix. The node builds up to 2,480 selected-chain hashes, then loads
full blocks while removing the unwanted suffix. A four-block prefix can cause
about 2,476 discarded block loads on every request. On December 10 the source
host was reading roughly 100-120 MiB/s while the indexer prepared a small window
in about one second. The code establishes redundant work; before/after RPC
measurements must establish its share of elapsed time.

`confirmed-prefix.patch` preserves the deployed revision and both RPC response
contracts. It reads headers and finds the cutoff by binary search. Blue score
increases along the selected-parent chain (see upstream
`consensus/src/processes/ghostdag/protocol.rs`). The same captured sink score,
strict `distance > confirmations` condition, removals and acceptance conversion
remain in place. A fully confirmed page still needs just one header read.
Header failures propagate before changing the returned chain path.

CI applies the patch to the pinned source, runs the equivalence and bound tests,
compiles the RPC service and builds the release node. No consensus, storage
format, retention or peer settings change.

## DEV rollout

1. Capture repeated source preparation and exact acceptance evidence for the
   same retained window from both the indexer host and node localhost. Record
   node synchronization, disk reads, CPU and memory over the same interval.
2. Verify hosted CI and patch SHA against the artifact. Retain the current
   kaspad executable and service configuration. CI uses Ubuntu 22.04's older
   glibc floor for the Debian 12 target. Run `ldd` and `--version` on the candidate
   on the node before stopping anything. Confirm disk reserve and the
   indexer durable checkpoint before stopping the node once.
3. Use a systemd override pointing only ExecStart at the new pinned binary,
   preserving every existing argument. Restart the TN10 node once. Do not
   restart the REST database, clear caches or discard any indexer state.
4. Confirm network identity, sync, peer connectivity, wRPC, REST publication
   and resumed canonical progress. Compare the captured acceptance response
   and repeat the same-window timings. Restore the prior executable if parity,
   synchronization or publication fails.
5. Continue measuring gap and actual serving age. Passing the RPC benchmark
   alone does not establish sub-two-second live indexing or history completion.

This targets DEV TN10 only. Keep the upstream patch and provenance with the
release; a later upstream upgrade must explicitly incorporate or retire it.
