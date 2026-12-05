# Line protocol

Tokens are separated by spaces. Double quotes preserve spaces and backslash escapes the next character. Responses start with `OK` or `ERR`; values containing arbitrary text are quoted.

| Command | Meaning |
| --- | --- |
| `CREATE partition generation k weight [key=value ...]` | Open a new mutable generation. Generations are positive and strictly increase per partition; `k` is 8–65536 and weight is positive. |
| `ADD partition generation v1,v2,...` | Append signed 64-bit observations to a mutable generation. |
| `SEAL partition generation` | Freeze the sketch and create canonical checksummed v2 bytes. |
| `PUBLISH partition generation` | Atomically make sealed bytes and metadata current, superseding the prior generation. |
| `CORRECT partition generation removals inserts [partition generation removals inserts ...]` | Atomically correct one or more partitions and republish each as a new generation. Each group is four tokens; `removals` is a comma-separated list of `value:count` pairs and `inserts` is a comma-separated list of precise observations, either of which may be `none`. |
| `QUANTILE fraction [key=value ...]` | Compose current published sketches that match all selectors. `partition-prefix=x` is reserved for partition prefix matching. |
| `CDF value [key=value ...]` | Estimate the weighted count less than or equal to a value. |
| `COMPARE QUANTILE fraction [selectors]` | Independently sort exact rows and classify the published rank contract. |
| `COMPARE CDF value [selectors]` | Compare the exact count with the published CDF interval. |
| `ROLLUP BALANCED|LEFT partition generation ...` | Merge at least two sealed generations, recording a tree fingerprint and negotiated capacity. |
| `SNAPSHOT path` | Write an engine snapshot through a same-directory temporary file and atomic rename. |
| `OPEN path` | Verify and replay a snapshot before replacing live state. |
| `INSPECT partition generation` | Show state, retained levels, compaction epochs and dimensions. |
| `QUIT` | End the process. |

An empty query distinguishes no matching partition, a matching but unpublished generation, and a published generation with no rows. Corrupt bytes, invalid transitions, missing objects, overflow and interruption have separate error kinds.

## Corrections

A publishing generation may have missed observations. `CORRECT` batches precise fixes for the affected partitions and republishes every one of them under a new generation in a single atomic operation.

- The `generation` in each group is the source generation the caller believes is current. If the partition is missing, that generation is no longer the current one, or a requested removal exceeds the copies actually held, the whole batch is rejected before any mutation and no state changes.
- Removals follow multiset counting. `value:count` moves exactly `count` copies of `value`; repeated entries for the same value have their counts summed. A value with fewer held copies than requested makes the entire correction fail, even when another group in the batch is valid.
- Inserts append precise signed 64-bit observations. A group must remove or insert at least one row.
- Each replacement generation keeps the source partition's capacity `k`, weight, and dimensions. The compactor sketch and the independent exact store are rebuilt together from the corrected population, so population, quantile, CDF, and exact comparison receipts always describe the same rows.
- The replacement takes the next unused generation number for the partition. The source generation becomes superseded but stays addressable: existing query receipts can still be checked against the original generation and its weight through explicit rollups and inspection, while new queries bind the replacement.
- Removing every row is allowed; the replacement is a published generation with an empty population and queries report the matching-empty-population outcome.

Example that removes two copies of `1` and inserts `30,31` for `west`, and removes one copy of `102` from `east`:

```text
CORRECT west 1 1:2 30,31 east 1 102:1 none
```


