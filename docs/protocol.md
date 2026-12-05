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
| `MATERIALIZE BALANCED|LEFT root-partition root-generation partition generation ... [key=value ...]` | Commit a verified rollup root as a new published materialized partition with durable leaf provenance. All inputs must have the same weight. |
| `SNAPSHOT path` | Write an engine snapshot through a same-directory temporary file and atomic rename. |
| `OPEN path` | Verify and replay a snapshot before replacing live state. |
| `INSPECT partition generation` | Show state, retained levels, compaction epochs, dimensions and (for materialized partitions) provenance leaves and the original revision. |
| `QUIT` | End the process. |

An empty query distinguishes no matching partition, a matching but unpublished generation, and a published generation with no rows. Corrupt bytes, invalid transitions, missing objects, overflow and interruption have separate error kinds.

## Materialized partitions and the once-per-generation rule

A materialized partition is a rollup root that participates in queries like any
published partition, but it carries provenance: the flattened set of raw
generations (leaves) whose rows it represents, their uniform weight, the merge
tree fingerprint and the catalog revision at which it was created.

When a selector matches both a materialized partition and some of its raw
leaves, the query planner builds a deterministic covering plan:

1. A materialized root whose leaves have since been replaced by a newer
   generation is stale. A head query or reconciliation rejects it with
   `stale-materialization`; it remains valid only inside a snapshot replaying
   its original revision.
2. Each candidate is expanded to its leaf closure through provenance.
3. A candidate whose closure is fully contained in another candidate's closure
   is dropped (the rollup already covers those leaves); identical closures are
   deduplicated toward the smaller generation identity.
4. The surviving closures must be pairwise disjoint. Any overlap that cannot be
   proven disjoint is rejected with `overlapping-sources` rather than
   double-counting a raw generation.

Approximate queries (`QUANTILE`, `CDF`) and exact reconciliation (`COMPARE`)
expand the same plan, so they always use the same leaves, integer weights and
error-bearing sources. The provenance is persisted in snapshot version 2
(version 1 snapshots remain readable) and rebuilt deterministically on `OPEN`,
with the tree fingerprint re-verified, making the covering traceable after a
restart.

