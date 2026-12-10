# December 10 qualification

Implementation review found no blocker. Local PostgreSQL tests: 21 cases,
20 passed and one binary-dependent case skipped. Hosted CI separately passed
Rust regressions and full-schema two-bank publication at c1ae260 and 9eed762.
Every later revision still requires its own CI result.

The 4,096-row isolated serving benchmark used the same schema and 128-row
transactions. Client row calls took 4.576s and 4.351s. Database pages took 3.608s
and 3.724s, about 18 percent less elapsed time. This is a local synthetic result.

## Source qualification, old node and new source preparer

Five repetitions per case used identical retained windows. Their serialized
plans matched across four sockets, eight sockets and node localhost.

| Window | Four sockets, remote | Eight sockets, remote | Four sockets, localhost |
| --- | ---: | ---: | ---: |
| Light, 9 blue scores | 105.248 ms | 87.084 ms | 97.455 ms |
| Dense, 12 blue scores | 1268.963 ms | 1230.176 ms | 1345.622 ms |

Dense anchor: `4bd0c2ba4329d93c69fc70f8f46bd4d8f4b6e63fe02c9ff8d5a9f813df8dcf67`,
score 634187650. Its exact serialized plan SHA256 was
`7374c5b833db94ee6a50f4c145e0bb5f46d7d7f95bbcf2d01c4767d3051c80ea`.
A representative preparation logged 971ms chain discovery, 100ms hydration,
2,052,454 wire bytes and 31,284,738 charged cache bytes.

Eight sockets improved dense preparation only about three percent, so keep
four. Localhost did not remove the delay. The node confirmation cutoff loads
full blocks while stripping an unwanted suffix. PR #74 addresses that work;
repeat these windows after the node change before claiming the bottleneck fixed.

No live latency or history-completion gate has passed yet.
