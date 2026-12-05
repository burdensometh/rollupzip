# Line protocol

Tokens are separated by spaces. Double quotes preserve spaces and backslash escapes the next character. Responses start with `OK` or `ERR`; values containing arbitrary text are quoted.

| Command | Meaning |
| --- | --- |
| `CREATE partition generation k weight [key=value ...]` | Open a new mutable generation. Generations are positive and strictly increase per partition; `k` is 8–65536 and weight is positive. |
| `ADD partition generation v1,v2,...` | Append signed 64-bit observations to a mutable generation. |
| `SEAL partition generation` | Freeze the sketch and create canonical checksummed v2 bytes. |
| `PUBLISH partition generation` | Atomically make sealed bytes and metadata current, superseding the prior generation. |
| `MIGRATE partition generation weight hex-record [key=value ...]` | Import a persisted v1/v2 record as a sealed generation, re-encoded as canonical v2. Legacy v1 records keep their recovered rows in the exact store; corrupt or truncated records fail without touching state. |
| `QUANTILE fraction [key=value ...]` | Compose current published sketches that match all selectors. `partition-prefix=x` is reserved for partition prefix matching. |
| `CDF value [key=value ...]` | Estimate the weighted count less than or equal to a value. |
| `COMPARE QUANTILE fraction [selectors]` | Independently sort exact rows and classify the published rank contract. |
| `COMPARE CDF value [selectors]` | Compare the exact count with the published CDF interval. |
| `ROLLUP BALANCED|LEFT partition generation ...` | Merge at least two sealed generations, recording a tree fingerprint and negotiated capacity. The `migrated=` field lists inputs that arrived through legacy migration. |
| `SNAPSHOT path` | Write an engine snapshot through a same-directory temporary file and atomic rename. |
| `OPEN path` | Verify and replay a snapshot before replacing live state. |
| `INSPECT partition generation` | Show state, retained levels, compaction epochs and dimensions. |
| `QUIT` | End the process. |

An empty query distinguishes no matching partition, a matching but unpublished generation, and a published generation with no rows. Corrupt bytes, invalid transitions, missing objects, overflow and interruption have separate error kinds.

## Record migration

`SEAL` writes canonical v2 records (`RZP2`): compactor levels, compaction epochs, the accumulated rank-error budget, and a CRC-32 checksum. Legacy v1 records (`RZP1`) hold only raw observations. Both formats decode through the same path; `MIGRATE` imports either and always stores canonical v2 bytes, so downstream readers only ever meet one format.

Migrating a v1 record replays its observations through the compactor, which preserves the represented rows, the retained level weights, and the resulting error budget exactly — a migrated generation answers queries identically to a native one built from the same rows, and its exact reference rows keep `COMPARE` meaningful. The generation remembers the source format as provenance: query and rollup receipts mark migrated sources, and `ROLLUP` prints them under `migrated=`. A record that is already v2 needs no migration and is rejected at import rather than downgraded to a sample-only exact reference.

Migration is per-record transactional. A corrupt or truncated record is quarantined with a `corrupt-data` error, leaves no catalog or exact-store state, and does not affect other records in the batch.

