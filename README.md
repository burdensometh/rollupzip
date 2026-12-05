# RollupZip

RollupZip is an embeddable Rust statistics store for deterministic, mergeable quantile sketches. It records a conservative rank-error interval, negotiates heterogeneous capacities during rollups, composes category-filtered partitions with integer weights, persists checksummed v1/v2 records, and keeps an independent exact store for contract checks.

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

Only published generations participate in queries. Mutable and sealed generations remain invisible, superseded generations remain addressable for explicit rollups, and ordinary selectors resolve the current catalog revision at execution time. The durable `SNAPSHOT`/`OPEN` file replays publication generations and verifies its checksum before becoming visible.

## Selection snapshots

A query plan that selects partitions must not silently follow a later release: after planning, a new `PUBLISH` can replace a partition's current generation and its dimensions, so reading by partition name would mix two batches. `PLAN name [selectors]` freezes a **selection snapshot** bound to the catalog revision and to exact `partition@generation` codes, together with each generation's frozen weight, dimensions and canonical-sketch checksum. `SELECTION QUANTILE|CDF|COMPARE name ...` executes only that frozen set — verified as a whole before computation — with weights frozen per generation.

An expired snapshot has exactly two safe outcomes, chosen by policy:

- `reproduce` (default): the bound generations are retained as superseded and their checksums verify, so the snapshot reproduces the original result byte-for-byte at the newer revision;
- `strict`: drift is rejected with a typed `state-conflict` error instead of returning a half-new, half-old answer.

`SELECTION COMPARE` reconciles the approximate sketch against the independent exact store using the **same frozen source set**, so contract checks never compare two different collections. The end-to-end drift scenario is [samples/selection-snapshot.rz](samples/selection-snapshot.rz); the library entry points are `rollupzip::query::snapshot::SelectionSnapshot::plan` and `quantile_snapshot`/`cdf_snapshot` (with `_strict` variants).

See [docs/protocol.md](docs/protocol.md) for the complete protocol and [samples/demo.rz](samples/demo.rz) for the basic replayable scenario.

