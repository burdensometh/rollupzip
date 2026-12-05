# Line protocol

Tokens are separated by spaces. Double quotes preserve spaces and backslash escapes the next character. Responses start with `OK` or `ERR`; values containing arbitrary text are quoted.

| Command | Meaning |
| --- | --- |
| `CREATE partition generation k weight [key=value ...]` | Open a new mutable generation. Generations are positive and strictly increase per partition; `k` is 8–65536 and weight is positive. |
| `ADD partition generation v1,v2,...` | Append signed 64-bit observations to a mutable generation. |
| `SEAL partition generation` | Freeze the sketch and create canonical checksummed v2 bytes. |
| `PUBLISH partition generation` | Atomically make sealed bytes and metadata current, superseding the prior generation. |
| `QUANTILE fraction [key=value ...]` | Compose current published sketches that match all selectors. `partition-prefix=x` is reserved for partition prefix matching. |
| `CDF value [key=value ...]` | Estimate the weighted count less than or equal to a value. |
| `COMPARE QUANTILE fraction [selectors]` | Independently sort exact rows and classify the published rank contract. |
| `COMPARE CDF value [selectors]` | Compare the exact count with the published CDF interval. |
| `ROLLUP BALANCED|LEFT partition generation ...` | Merge at least two sealed generations, recording a tree fingerprint and negotiated capacity. |
| `SNAPSHOT path` | Write an engine snapshot through a same-directory temporary file and atomic rename. |
| `OPEN path` | Verify and replay a snapshot before replacing live state. |
| `INSPECT partition generation` | Show state, retained levels, compaction epochs and dimensions. |
| `QUIT` | End the process. |

## Rollup precision and error contract

A rollup negotiates one capacity for the whole tree, not per pair: the target
`k` of every node is the minimum `k` across **all** participating generations.
A purely local minimum would let a low-`k` tenant sitting behind an unpaired
balanced-tree leaf be silently upgraded to the precision of its neighbours;
the global floor is computed once while planning and threaded through every
step. Each node receipt reports `target_k` together with the `left_k`/`right_k`
it was negotiated from, so the adopted precision of every node is auditable.

Two error figures travel with every node. `raw_error` is the unclamped
accumulated budget: each compaction contributes `pairs * 2^level`, each merge
adds both child budgets before its own compactions, and a parent's raw error is
never below the children's actual combined contribution (`child_error`).
`error` is the same budget clamped to the node's population for query
intervals. Sealed v2 bytes persist the raw budget, so it survives snapshots and
re-opens instead of being truncated to the clamped bound.

Row counts and retained sample weights (`value * 2^level`) are conserved at
every node under either tree shape. Inputs are sorted by identity before
planning, so shuffling the command arguments changes neither the canonical v2
bytes, the plan id, nor the tree fingerprint.

Quantile and CDF receipts expose `effective_k`, the minimum capacity among the
matched published generations, and list each source as `id:k=...:w=...`.

An empty query distinguishes no matching partition, a matching but unpublished generation, and a published generation with no rows. Corrupt bytes, invalid transitions, missing objects, overflow and interruption have separate error kinds.

