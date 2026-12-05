# Line protocol

Tokens are separated by spaces. Double quotes preserve spaces and backslash escapes the next character. Responses start with `OK` or `ERR`; values containing arbitrary text are quoted.

| Command | Meaning |
| --- | --- |
| `CREATE partition generation k weight [key=value ...]` | Open a new mutable generation. Generations are positive and strictly increase per partition; `k` is 8–65536 and weight is positive. |
| `ADD partition generation v1,v2,...` | Append signed 64-bit observations to a mutable generation. |
| `SEAL partition generation` | Freeze the sketch and create canonical checksummed v2 bytes. |
| `PUBLISH partition generation` | Atomically make sealed bytes and metadata current, superseding the prior generation. |
| `PLAN name [key=value ...]` | Plan a **selection snapshot** under `name`: resolve the selectors once against the current published generations and freeze the catalog revision, the exact `partition@generation` codes, and per-generation weight/dimensions/row-count/content-checksum. |
| `SELECTION LIST` | List planned snapshot names with their deterministic `sel-xxxxxxxx` id and bound revision. |
| `SELECTION INSPECT name` | Show the snapshot's bound revision, selector and every frozen source (`id:weight:rows:checksum`). |
| `SELECTION QUANTILE name fraction [reproduce\|strict]` | Quantile composed only from the snapshot's frozen exact generations and frozen weights. Default policy is `reproduce`. |
| `SELECTION CDF name value [reproduce\|strict]` | CDF over the snapshot's frozen source set. |
| `SELECTION COMPARE QUANTILE name fraction [reproduce\|strict]` | Approximate quantile vs independently sorted exact rows, using the **same frozen source set** for both sides. |
| `SELECTION COMPARE CDF name value [reproduce\|strict]` | CDF contract check with the exact count from the same frozen source set. |
| `QUANTILE fraction [key=value ...]` | Compose current published sketches that match all selectors. `partition-prefix=x` is reserved for partition prefix matching. |
| `CDF value [key=value ...]` | Estimate the weighted count less than or equal to a value. |
| `COMPARE QUANTILE fraction [selectors]` | Independently sort exact rows and classify the published rank contract. |
| `COMPARE CDF value [selectors]` | Compare the exact count with the published CDF interval. |
| `ROLLUP BALANCED|LEFT partition generation ...` | Merge at least two sealed generations, recording a tree fingerprint and negotiated capacity. |
| `SNAPSHOT path` | Write an engine snapshot through a same-directory temporary file and atomic rename. |
| `OPEN path` | Verify and replay a snapshot before replacing live state. |
| `INSPECT partition generation` | Show state, retained levels, compaction epochs and dimensions. |
| `QUIT` | End the process. |

The ordinary query commands also accept the reserved routing tokens `snapshot=name` and `snapshot-policy=reproduce|strict` among their selector pairs (`selection=name` and `selection-policy=...`, and the top-level `SELECT name ...` command, are aliases). When `snapshot=name` is present, `QUANTILE`, `CDF` and `COMPARE` execute against that planned selection snapshot instead of re-resolving the predicates; the tokens are never treated as dimension predicates.

## Selection snapshots and revision binding

A selector is a predicate evaluated at execution time.  Between planning a selection and executing it, a new `PUBLISH` can replace a partition's current generation — and even its dimensions — so resolving the same predicate by partition name afterwards can compose generations from two catalog revisions (a half-new, half-old source set).  A selection snapshot removes that window:

1. **Planning (`PLAN`)** resolves the selector exactly once against the published generations at catalog revision `R`.  The receipt records `snapshot=sel-xxxxxxxx revision=R sources=... weights=...`.  Each frozen source binds the exact `GenerationId` (`partition@generation`), the partition weight, the dimension map, the row count and a CRC32 of the canonical v2 envelope bytes.  The snapshot id is a deterministic CRC over the canonical encoding of the revision, selector and all bindings.
2. **Execution (`SELECTION ...` or `snapshot=`)** looks every bound code up by exact identity (never via the partition's current pointer or a fresh selector match), verifies the whole set — existence, frozen weight, frozen dimensions and content checksum — before computing any result, and aggregates with the **frozen weights**.  Receipts report `revision=R` (the bound source revision) plus `bound_revision=R live_revision=<current>` and `freshness=...`.
3. **Expiry policy.** A snapshot is `fresh` when the catalog is still at `R` and every bound code is still current; otherwise it is `reproducible` if every binding is retained and verifies (superseded generations remain addressable), or `unverified` if a binding is missing or tampered.
   * `reproduce` (default): an expired but fully verifiable snapshot **completely reproduces the planned result** — the same sketches, frozen weights, ranks and sources — even at a newer catalog revision.
   * `strict`: any revision drift or non-current binding is rejected with `ERR kind=state-conflict` ("selection snapshot … expired: bound revision R but current revision S").
   In both policies a missing code (`not-found`), weight/dimension drift (`state-conflict`) or checksum mismatch (`corrupt-data`) rejects execution; there is no fallback to name-based resolution and no partial result.
4. **Exact reconciliation.** `SELECTION COMPARE ...` (and `COMPARE ... snapshot=`) runs the independent exact store over the same `FrozenSource` list with the same frozen weights.  Approximate and exact receipts therefore share one source collection; comparing a receipt produced from a drifted live set against the snapshot's exact collection yields `status=source-set-mismatch` (or `population-mismatch`), never a silently mixed verdict.

The replayable end-to-end scenario is [`samples/selection-snapshot.rz`](../samples/selection-snapshot.rz); it plans `west-latency` at revision 2, replaces `west-a@1` with `west-a@2` (new batch, weight 9, dimension `class=size`), and shows the ordinary query drifting while the snapshot reproduces the old result and `strict` rejects.

An empty query distinguishes no matching partition, a matching but unpublished generation, and a published generation with no rows; a planned empty snapshot carries that reason and reproduces it under `reproduce`. Corrupt bytes, invalid transitions, missing objects, overflow and interruption have separate error kinds; expired or tampered selection bindings use `state-conflict`, `not-found` and `corrupt-data` respectively.

