# Bound large selected-chain RPC replies

During DEV catch-up on December 10, 2026, the TN10 node returned an 8,416,139-byte wRPC message. The pull adapter rejected it at its 8 MiB transport cap before it could truncate the accepted chain window. Retrying or shrinking the hydration window repeats the same failure.

Raise the pull adapter's frame/message cap to 16 MiB and the chain-reply preflight decode allowance to 64 MiB. Other operations retain their 8 MiB payload and 32 MiB decode limits. Preflight still validates declared lengths before SDK allocation. Keep the 64 MiB total fetch allowance, 32 MiB join cache, 16-block prefix, prepared-plan limit, source deadlines and all continuity/acceptance checks. Notification intake retains its separate existing limit. A response above 16 MiB still fails with the durable checkpoint unchanged.

The deployed writer has an 8 GiB container limit. This change is a bounded compatibility correction for an observed valid RPC response, not proof of the separate 128 MiB application-envelope target or sustained catch-up throughput. Larger responses require a separate paging design or measured bound change.

Regression tests send actual Borsh replies through a local WebSocket server: a response above 8 MiB must reach decoding, and a response above 16 MiB must be rejected. Release requires hosted CI, image verification and renewed live checkpoint progress.
