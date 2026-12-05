//! Contract tests for heterogeneous-k rollups.
//!
//! Covers the five merge guarantees:
//! 1. every parent negotiates down to the minimum child k;
//! 2. row counts and sample weights are conserved for every tree shape;
//! 3. a parent's raw rank error never understates the children's actual
//!    contribution, and the full budget survives canonical bytes;
//! 4. canonical bytes and tree fingerprints are independent of input order;
//! 5. receipts state the precision adopted by every node.

use rollupzip::codec::{decode, encode_v2};
use rollupzip::merge::{
    execute, plan, InputId, MergeInput, MergeReceipt, NoopObserver, TreeShape,
};
use rollupzip::sketch::Sketch;

fn input(name: &str, k: usize, start: i64, n: i64) -> MergeInput {
    MergeInput {
        id: InputId::new(name, 1).unwrap(),
        sketch: Sketch::from_values(k, start..start + n).unwrap(),
        sealed: true,
        source_format: 2,
    }
}

fn run(inputs: &[MergeInput], shape: TreeShape) -> MergeReceipt {
    let plan = plan(inputs, shape).unwrap();
    execute(&plan, inputs, &mut NoopObserver).unwrap()
}

fn represented_rows(sketch: &Sketch) -> u64 {
    sketch
        .weighted_samples()
        .unwrap()
        .iter()
        .map(|sample| sample.1)
        .sum()
}

#[test]
fn every_parent_negotiates_down_to_minimum_k() {
    let inputs = vec![
        input("west", 32, 0, 2_000),
        input("east", 16, 10_000, 2_000),
        input("north", 64, 20_000, 2_000),
        input("south", 8, 30_000, 2_000),
        input("central", 24, 40_000, 2_000),
    ];
    for shape in [TreeShape::Balanced, TreeShape::LeftDeep] {
        let receipt = run(&inputs, shape);
        // The least precise tenant (south, k=8) dictates every root path.
        assert_eq!(receipt.sketch.k(), 8, "{shape:?} root must adopt minimum k");
        for node in &receipt.nodes {
            assert_eq!(node.target_k, node.left_k.min(node.right_k).min(8));
            assert!(node.target_k <= node.left_k);
            assert!(node.target_k <= node.right_k);
        }
    }
}

#[test]
fn rows_and_sample_weights_are_conserved_for_every_shape() {
    let inputs = vec![
        input("west", 32, 0, 1_500),
        input("east", 16, 10_000, 1_500),
        input("north", 64, 20_000, 1_500),
        input("south", 8, 30_000, 1_500),
    ];
    let total: u64 = inputs.iter().map(|i| i.sketch.count()).sum();
    for shape in [TreeShape::Balanced, TreeShape::LeftDeep] {
        let receipt = run(&inputs, shape);
        assert_eq!(receipt.sketch.count(), total, "{shape:?} row count");
        assert_eq!(
            represented_rows(&receipt.sketch),
            total,
            "{shape:?} weighted sample conservation"
        );
        // Every internal node conserves the rows of its two inputs, whether
        // those inputs are original tenants or previously built nodes.
        let input_rows: std::collections::BTreeMap<_, _> = inputs
            .iter()
            .map(|i| (i.id.stable_name(), i.sketch.count()))
            .collect();
        let mut node_rows = input_rows;
        for node in &receipt.nodes {
            let expected = node_rows[&node.left] + node_rows[&node.right];
            assert_eq!(node.population, expected, "node {} row conservation", node.output);
            node_rows.insert(node.output.clone(), node.population);
        }
        assert_eq!(node_rows[&receipt.root], total);
    }
}

#[test]
fn parent_raw_error_never_understates_child_contributions() {
    let inputs: Vec<_> = [8usize, 16, 32, 64, 8, 16, 24]
        .iter()
        .enumerate()
        .map(|(i, k)| input(&format!("tenant-{i}"), *k, (i as i64) * 3_000, 3_000))
        .collect();
    let receipt = run(&inputs, TreeShape::LeftDeep);
    for node in &receipt.nodes {
        assert!(
            node.raw_rank_error >= node.child_rank_error,
            "node {} raw error {} below child contribution {}",
            node.output,
            node.raw_rank_error,
            node.child_rank_error
        );
        // The clamped query bound never exceeds the raw accumulated budget.
        assert!(node.rank_error <= node.raw_rank_error);
    }
    // And the root raw budget covers every original tenant's contribution.
    let tenant_budget: u64 = inputs.iter().map(|i| i.sketch.raw_rank_error()).sum();
    assert!(receipt.sketch.raw_rank_error() >= tenant_budget);
}

#[test]
fn raw_error_budget_survives_canonical_bytes() {
    let inputs: Vec<_> = (0..50)
        .map(|i| input(&format!("t-{i:02}"), 8, (i as i64) * 1_000, 1_000))
        .collect();
    let receipt = run(&inputs, TreeShape::Balanced);
    assert!(receipt.sketch.raw_rank_error() > receipt.sketch.count());
    let bytes = encode_v2(&receipt.sketch).unwrap();
    let decoded = decode(&bytes).unwrap();
    assert_eq!(
        decoded.sketch.raw_rank_error(),
        receipt.sketch.raw_rank_error(),
        "sealed bytes must preserve the unclamped budget"
    );
    assert_eq!(decoded.sketch.count(), receipt.sketch.count());
    assert_eq!(encode_v2(&decoded.sketch).unwrap(), bytes);
}

#[test]
fn canonical_bytes_are_independent_of_input_order() {
    let base = vec![
        input("west", 32, 0, 2_500),
        input("east", 16, 10_000, 2_500),
        input("north", 64, 20_000, 2_500),
        input("south", 8, 30_000, 2_500),
        input("central", 24, 40_000, 2_500),
    ];
    let mut shuffled = base.clone();
    shuffled.reverse();
    let mut rotated = base.clone();
    rotated.rotate_left(2);

    for shape in [TreeShape::Balanced, TreeShape::LeftDeep] {
        let first = run(&base, shape);
        for alternative in [&shuffled, &rotated] {
            let other = run(alternative, shape);
            assert_eq!(
                encode_v2(&first.sketch).unwrap(),
                encode_v2(&other.sketch).unwrap(),
                "{shape:?}: input order changed canonical bytes"
            );
            assert_eq!(first.tree_fingerprint, other.tree_fingerprint);
            assert_eq!(first.plan_id, other.plan_id);
            assert_eq!(first.nodes, other.nodes);
        }
    }
}

#[test]
fn receipts_state_precision_of_every_node() {
    let inputs = vec![
        input("west", 32, 0, 1_000),
        input("east", 16, 5_000, 1_000),
        input("north", 64, 10_000, 1_000),
    ];
    let receipt = run(&inputs, TreeShape::Balanced);
    assert_eq!(receipt.nodes.len(), 2);
    for node in &receipt.nodes {
        // Every precision field needed to audit the negotiation is populated.
        assert!(node.target_k >= 8);
        assert!(node.left_k >= node.target_k);
        assert!(node.right_k >= node.target_k);
        assert!(node.population > 0);
    }
    let root = receipt.nodes.last().unwrap();
    assert_eq!(root.target_k, 16);
    assert_eq!(root.left_k, 16);
}
