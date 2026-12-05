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

An empty query distinguishes no matching partition, a matching but unpublished generation, and a published generation with no rows. Corrupt bytes, invalid transitions, missing objects, overflow and interruption have separate error kinds.

## Quantile rank contract

Ranks are always 1-based and endpoint-inclusive, the same convention used by both `target_rank` and every returned interval. `target_rank` is the rank the requested fraction maps to in the weighted population, and it always lies inside the returned closed interval.

The returned `rank=low..high` interval is anchored to the chosen **value**, not to the target rank. Its lower edge is the represented weighted mass strictly below the value minus the conservative rank-error budget; its upper edge is the represented mass up to and including the value plus that budget, clamped to `1..=population`. Because a value that repeats occupies a whole block of exact ranks (`count of values < v + 1` through `count of values <= v`), the interval covers every legal rank the returned value can have in the exact data, even when duplicates are dense and the error budget is zero. `COMPARE QUANTILE` reports `satisfied` only when the exact endpoint-inclusive rank block is entirely contained in the published interval; mere overlap is a contract failure.


