//! End-to-end coverage for selection snapshots: the library binding guarantees
//! and the line-protocol workflow shipped in `samples/selection-snapshot.rz`.

use std::io::Write;
use std::process::{Command, Stdio};

use rollupzip::catalog::{Dimensions, GenerationId};
use rollupzip::query::snapshot::{SelectionSnapshot, SnapshotPolicy};
use rollupzip::query::{QueryOutcome, Selector};
use rollupzip::reference::ContractStatus;
use rollupzip::service::Engine;

fn dims(region: &str, class: &str) -> Dimensions {
    let mut dimensions = Dimensions::new();
    dimensions.insert("region".into(), region.into());
    dimensions.insert("class".into(), class.into());
    dimensions
}

fn publish(
    engine: &mut Engine,
    partition: &str,
    generation: u64,
    values: &[i64],
    weight: u32,
    dimensions: Dimensions,
    k: usize,
) {
    let id = GenerationId::new(partition, generation).unwrap();
    engine
        .create_partition(id.clone(), k, dimensions, weight)
        .unwrap();
    engine.ingest(&id, values).unwrap();
    engine.seal(&id).unwrap();
    engine.publish(&id).unwrap();
}

#[test]
fn public_api_snapshot_pins_exact_codes_and_reconciles_same_set() {
    let mut engine = Engine::new();
    publish(
        &mut engine,
        "west-a",
        1,
        &(0..100).collect::<Vec<_>>(),
        1,
        dims("west", "latency"),
        16,
    );
    publish(
        &mut engine,
        "west-b",
        1,
        &(1_000..1_100).collect::<Vec<_>>(),
        4,
        dims("west", "latency"),
        16,
    );

    let selector = Selector::new()
        .with_equal("region", "west")
        .unwrap()
        .with_equal("class", "latency")
        .unwrap();
    let snapshot = SelectionSnapshot::plan(engine.catalog(), selector.clone()).unwrap();
    assert_eq!(snapshot.revision, 2);
    assert_eq!(
        snapshot
            .sources
            .iter()
            .map(|source| source.id.display())
            .collect::<Vec<_>>(),
        vec!["west-a@1", "west-b@1"]
    );

    // The Engine registry plans the same deterministic binding under a name.
    let named = engine
        .plan_selection_snapshot("west", selector.clone())
        .unwrap();
    assert_eq!(named, snapshot);

    let old_receipt = match rollupzip::query::quantile(engine.catalog(), &selector, 0.5).unwrap() {
        QueryOutcome::Value(receipt) => receipt,
        other => panic!("expected value, got {other:?}"),
    };

    // A missing named snapshot is a typed not-found error.
    assert!(matches!(
        engine.quantile_selection_snapshot("missing", 0.5, SnapshotPolicy::Reproduce),
        Err(rollupzip::Error::NotFound(_))
    ));

    // Replacement release: same selector dimensions, new batch and weight.
    publish(
        &mut engine,
        "west-a",
        2,
        &(5_000..5_100).collect::<Vec<_>>(),
        7,
        dims("west", "latency"),
        32,
    );

    // Reproduce policy returns the old receipt verbatim from exact codes and
    // frozen weights, even though the catalog revision moved to 3.
    let pinned =
        rollupzip::query::snapshot::quantile_snapshot(engine.catalog(), &snapshot, 0.5).unwrap();
    let QueryOutcome::Value(pinned_receipt) = pinned else {
        panic!("pinned query should be a value");
    };
    assert_eq!(pinned_receipt, old_receipt);
    assert_eq!(pinned_receipt.catalog_revision, 2);
    assert_eq!(pinned_receipt.sources[0].partition_weight, 1);
    assert_eq!(pinned_receipt.sources[1].partition_weight, 4);

    // Strict policy rejects the drift explicitly.
    let strict =
        rollupzip::query::snapshot::quantile_snapshot_strict(engine.catalog(), &snapshot, 0.5);
    assert!(matches!(strict, Err(rollupzip::Error::StateConflict(_))));

    // Snapshot reconciliation through the engine uses the identical frozen
    // source collection and reports the contract satisfied.
    let compared = engine
        .compare_quantile_selection_snapshot("west", 0.5, SnapshotPolicy::Reproduce)
        .unwrap();
    assert_eq!(compared.comparison.status, ContractStatus::Satisfied);
    assert_eq!(compared.approximate.sources, pinned_receipt.sources);
    let cdf = engine
        .compare_cdf_selection_snapshot("west", 100, SnapshotPolicy::Reproduce)
        .unwrap();
    assert_eq!(cdf.status, ContractStatus::Satisfied);
    assert_eq!(cdf.exact_count, 100);

    // Strict snapshot comparison rejects the drift as well.
    assert!(matches!(
        engine.compare_cdf_selection_snapshot("west", 100, SnapshotPolicy::RequireFresh),
        Err(rollupzip::Error::StateConflict(_))
    ));
}

#[test]
fn binary_runs_selection_sample_with_pin_and_rejection() {
    let script = include_str!("../samples/selection-snapshot.rz");
    let mut child = Command::new(env!("CARGO_BIN_EXE_rollupzip"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn rollupzip binary");
    {
        let stdin = child.stdin.as_mut().expect("stdin pipe");
        stdin
            .write_all(script.as_bytes())
            .expect("write scenario script");
    }
    let output = child.wait_with_output().expect("run rollupzip binary");
    assert!(output.status.success(), "binary exited non-zero");
    let stdout = String::from_utf8_lossy(&output.stdout);

    assert!(stdout.contains("action=plan-selection name=west-latency"));
    assert!(stdout.contains("revision=2"));
    assert!(stdout.contains("sources=west-a@1,west-b@1"));
    assert!(stdout.contains("weights=1,4"));

    // Fresh snapshot comparison before the drift.
    assert!(stdout.contains(
        "action=selection-compare kind=quantile name=west-latency \
         snapshot=sel-9930acae policy=reproduce freshness=fresh \
         bound_revision=2 live_revision=2 status=satisfied"
    ));

    // After the replacement publication the ordinary selector query drifts
    // to the single current generation that still matches the dimensions.
    assert!(stdout.contains(
        "action=quantile outcome=value value=84 target_rank=20 rank=20..20 \
         population=40 error=0 sources=west-b@1 revision=3"
    ));

    // The snapshot reproduces the original collection and reconciles it.
    assert!(stdout.contains(
        "action=selection-quantile name=west-latency snapshot=sel-9930acae \
         policy=reproduce freshness=reproducible bound_revision=2 live_revision=3 \
         outcome=value value=83 target_rank=25 rank=25..25 population=50 error=0 \
         sources=west-a@1,west-b@1 revision=2"
    ));
    assert!(stdout.contains(
        "action=selection-compare kind=quantile name=west-latency snapshot=sel-9930acae \
         policy=reproduce freshness=reproducible bound_revision=2 live_revision=3 \
         status=satisfied approximate=83 exact=83"
    ));
    assert!(stdout.contains(
        "action=selection-compare kind=cdf name=west-latency snapshot=sel-9930acae \
         policy=reproduce freshness=reproducible bound_revision=2 live_revision=3 \
         status=satisfied approximate=34 interval=34..34 exact=34 population=50 \
         sources=west-a@1,west-b@1 revision=2"
    ));

    // Strict policy explicitly rejects the expired snapshot.
    assert!(stdout.contains("ERR kind=state-conflict"));
    assert!(stdout.contains("selection snapshot sel-9930acae expired"));
    assert!(stdout.contains("bound revision 2 but current revision 3"));
    assert!(stdout.contains("OK bye=true"));
}
