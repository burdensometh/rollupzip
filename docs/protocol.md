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
| `RATIO threshold target budget [key=value ...]` | Decide whether at least the `target` proportion of weighted observations does not exceed `threshold`. `target` is a decimal (`0.99`) or ratio (`99/100`); `budget` caps how many sources may be re-read exactly. |
| `COMPARE QUANTILE fraction [selectors]` | Independently sort exact rows and classify the published rank contract. |
| `COMPARE CDF value [selectors]` | Compare the exact count with the published CDF interval. |
| `ROLLUP BALANCED|LEFT partition generation ...` | Merge at least two sealed generations, recording a tree fingerprint and negotiated capacity. |
| `SNAPSHOT path` | Write an engine snapshot through a same-directory temporary file and atomic rename. |
| `OPEN path` | Verify and replay a snapshot before replacing live state. |
| `INSPECT partition generation` | Show state, retained levels, compaction epochs and dimensions. |
| `QUIT` | End the process. |

An empty query distinguishes no matching partition, a matching but unpublished generation, and a published generation with no rows. Corrupt bytes, invalid transitions, missing objects, overflow and interruption have separate error kinds.

The ratio query composes the published CDF intervals first. When every count inside the composed interval proves the target met or missed, no raw rows are read (`reads=0`). When the interval straddles the required count, sources are re-read exactly — widest interval first, each source at most once — until the outcome is decided or the budget is spent; unexamined sources keep their approximate intervals and a spent budget reports `verdict=uncertain`. Values equal to the threshold count toward the included population. All evidence comes from the published generations of a single catalog revision, each source contributes exactly once, and a population overflow is an error rather than a verdict.

