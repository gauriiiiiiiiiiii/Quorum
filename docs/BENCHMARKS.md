# Measurements

Every number here comes from a command that was run. Re-measure when the code
changes.

## Milestone 1 (2026-12-15)

Apple M1 Pro, 10 cores, Go 1.25.14.

| What | Command | Result |
|---|---|---|
| Sweep, 10 parallel | `quorum sweep --seeds 10000` | 0 failed; 103,108,532 events; 200,000 simulated seconds in 10.22 to 13.11 s (3 runs) |
| Sweep, 1 at a time | `quorum sweep --seeds 1000 --parallel 1` | 0 failed; 10,284,078 events; 20,000 simulated seconds in 2.72 s (1 run) |

Ten workers give only about 2 to 3 times the speed of one. The cause has not
been investigated; see [IDEAS.md](IDEAS.md).

### Planted bugs

| Bug | Caught by | First failing seed | Failing seeds |
|---|---|---|---|
| `reset-vote-same-term` | `one-vote-per-term` | 9 | 19 of the first 200; 114 of the first 1,000 |
