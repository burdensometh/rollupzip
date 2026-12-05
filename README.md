# RollupZip

RollupZip is an embeddable Rust statistics store for deterministic, mergeable quantile sketches. It records a conservative rank-error interval, negotiates heterogeneous capacities during rollups, composes category-filtered partitions with integer weights, persists checksummed v1/v2 records, keeps an independent exact store for contract checks, and can materialize a verified rollup root as a queryable partition with durable leaf provenance.

The project has no third-party dependencies. Build and test it with a stable Rust toolchain:

```sh
cargo test --all-targets
cargo run --bin rollupzip
```

The process reads one command per line and writes one receipt per command. This creates two weighted partitions, queries their combined median, compares it with exact sorting, and builds a balanced rollup:

```text
CREATE west 1 32 1 region=west class=latency
ADD west 1 10,11,12,13,14,15
SEAL west 1
PUBLISH west 1
CREATE east 1 16 3 region=east class=latency
ADD east 1 100,101,102,103,104,105
SEAL east 1
PUBLISH east 1
QUANTILE 0.5 class=latency
COMPARE QUANTILE 0.5 class=latency
ROLLUP BALANCED west 1 east 1
QUIT
```

## Error contract

Each retained sample at compactor level `L` represents `2^L` rows. Compaction adds a conservative rank-error contribution. Quantile receipts contain the target rank and a closed interval; CDF receipts contain an estimated count and a closed interval. Partition weights multiply represented rows and the corresponding error contribution. This is a deterministic bound, not a probabilistic confidence percentage.

Only published generations participate in queries. Mutable and sealed generations remain invisible, superseded generations remain addressable for explicit rollups, and selectors bind the current catalog revision. A snapshot replays publication generations and verifies its checksum before becoming visible.

A materialized partition is a rollup root with provenance: the flattened raw leaves it covers, their uniform weight, the tree fingerprint and the originating catalog revision. When a selector matches both the root and some leaves, the planner drops contained candidates and requires the surviving leaf closures to be pairwise disjoint; if disjointness cannot be proven, the query is refused instead of double-counting a raw generation. Replacing a leaf makes the old root stale for head queries, while the root stays valid inside a snapshot at its original revision. Approximate queries and exact comparison expand the same leaf plan, weights and error sources, and the provenance survives snapshot reopen.

See [docs/protocol.md](docs/protocol.md) for the complete protocol and [samples/demo.rz](samples/demo.rz) for a replayable scenario.

