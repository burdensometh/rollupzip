//! Rollup planning and execution.
//!
//! Plans bind immutable input identities.  Execution records a binary tree,
//! negotiates the least precise capacity at every parent, and invokes an
//! observer before and after externally meaningful boundaries.  The observer is
//! a normal injection point used by applications for cancellation or durable
//! publication and by author-side tests for deterministic interruption.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::codec::{crc32, encode_v2};
use crate::error::{Error, Result};
use crate::sketch::Sketch;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct InputId {
    pub partition: String,
    pub generation: u64,
}

impl InputId {
    pub fn new(partition: impl Into<String>, generation: u64) -> Result<Self> {
        let partition = partition.into();
        if partition.trim().is_empty() || partition.contains('\n') {
            return Err(Error::InvalidInput("invalid partition identity".into()));
        }
        if generation == 0 {
            return Err(Error::InvalidInput("generation must be positive".into()));
        }
        Ok(Self {
            partition,
            generation,
        })
    }

    pub fn stable_name(&self) -> String {
        format!("{}@{}", self.partition, self.generation)
    }
}

#[derive(Debug, Clone)]
pub struct MergeInput {
    pub id: InputId,
    pub sketch: Sketch,
    pub sealed: bool,
    pub source_format: u16,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TreeShape {
    Balanced,
    LeftDeep,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanStep {
    pub ordinal: usize,
    pub left: String,
    pub right: String,
    pub output: String,
    pub target_k: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergePlan {
    pub plan_id: String,
    pub inputs: Vec<InputId>,
    pub shape: TreeShape,
    pub steps: Vec<PlanStep>,
    pub root: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeNodeReceipt {
    pub output: String,
    pub left: String,
    pub right: String,
    /// Capacity negotiated for this node: the minimum k of its two inputs.
    pub target_k: usize,
    /// Capacity the left input held before negotiation.
    pub left_k: usize,
    /// Capacity the right input held before negotiation.
    pub right_k: usize,
    pub population: u64,
    /// Clamped rank-error bound, as used by query intervals.
    pub rank_error: u64,
    /// Full unclamped budget retained across the merge.
    pub raw_rank_error: u64,
    /// Raw budgets the two children actually contributed to this node.
    pub child_rank_error: u64,
    pub encoded_checksum: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeReceipt {
    pub plan_id: String,
    pub root: String,
    pub tree_fingerprint: String,
    pub input_ids: Vec<InputId>,
    pub nodes: Vec<MergeNodeReceipt>,
    pub sketch: Sketch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergeEvent<'a> {
    PlanStarted {
        plan_id: &'a str,
        input_count: usize,
    },
    BeforeNode {
        ordinal: usize,
        output: &'a str,
    },
    AfterNode {
        ordinal: usize,
        output: &'a str,
        population: u64,
    },
    BeforePublish {
        root: &'a str,
    },
    Published {
        root: &'a str,
    },
}

pub trait MergeObserver {
    fn observe(&mut self, event: MergeEvent<'_>) -> Result<()>;
}

#[derive(Default)]
pub struct NoopObserver;

impl MergeObserver for NoopObserver {
    fn observe(&mut self, _event: MergeEvent<'_>) -> Result<()> {
        Ok(())
    }
}

pub fn plan(inputs: &[MergeInput], shape: TreeShape) -> Result<MergePlan> {
    if inputs.len() < 2 {
        return Err(Error::InvalidInput(
            "a rollup needs at least two inputs".into(),
        ));
    }
    let mut identities = BTreeSet::new();
    for input in inputs {
        if !input.sealed {
            return Err(Error::StateConflict(format!(
                "merge input {} is not sealed",
                input.id.stable_name()
            )));
        }
        if !identities.insert(input.id.clone()) {
            return Err(Error::StateConflict(format!(
                "duplicate merge input {}",
                input.id.stable_name()
            )));
        }
    }

    let mut ordered: Vec<_> = inputs.iter().collect();
    ordered.sort_by(|left, right| left.id.cmp(&right.id));
    let input_ids: Vec<_> = ordered.iter().map(|input| input.id.clone()).collect();
    // The least precise participating tenant dictates every parent.  A purely
    // local min would miss a low-k input that sits behind an unpaired leaf in a
    // balanced tree, so the floor is computed once and threaded through every
    // step instead of rediscovered per pair.
    let global_min_k = ordered
        .iter()
        .map(|input| input.sketch.k())
        .min()
        .ok_or_else(|| Error::InvalidInput("a rollup needs at least two inputs".into()))?;
    let capacities: BTreeMap<String, usize> = ordered
        .iter()
        .map(|input| (input.id.stable_name(), input.sketch.k()))
        .collect();
    let plan_id = plan_identity(&input_ids, shape);
    let (steps, root) = match shape {
        TreeShape::Balanced => balanced_steps(&input_ids, capacities, global_min_k)?,
        TreeShape::LeftDeep => left_deep_steps(&input_ids, capacities, global_min_k)?,
    };
    Ok(MergePlan {
        plan_id,
        inputs: input_ids,
        shape,
        steps,
        root,
    })
}

pub fn execute(
    plan: &MergePlan,
    inputs: &[MergeInput],
    observer: &mut dyn MergeObserver,
) -> Result<MergeReceipt> {
    let input_map: BTreeMap<_, _> = inputs
        .iter()
        .map(|input| (input.id.stable_name(), input))
        .collect();
    if input_map.len() != plan.inputs.len() {
        return Err(Error::StateConflict(
            "execution input set differs from plan".into(),
        ));
    }
    for id in &plan.inputs {
        let input = input_map.get(&id.stable_name()).ok_or_else(|| {
            Error::StateConflict(format!("missing planned input {}", id.stable_name()))
        })?;
        if !input.sealed {
            return Err(Error::StateConflict(format!(
                "input {} became mutable",
                id.stable_name()
            )));
        }
    }

    observer.observe(MergeEvent::PlanStarted {
        plan_id: &plan.plan_id,
        input_count: plan.inputs.len(),
    })?;

    let mut values: BTreeMap<String, Sketch> = input_map
        .iter()
        .map(|(name, input)| (name.clone(), input.sketch.clone()))
        .collect();
    let mut receipts = Vec::with_capacity(plan.steps.len());
    for step in &plan.steps {
        observer.observe(MergeEvent::BeforeNode {
            ordinal: step.ordinal,
            output: &step.output,
        })?;
        let left = values
            .get(&step.left)
            .cloned()
            .ok_or_else(|| Error::StateConflict(format!("missing left node {}", step.left)))?;
        let right = values
            .get(&step.right)
            .cloned()
            .ok_or_else(|| Error::StateConflict(format!("missing right node {}", step.right)))?;
        let child_rank_error = left
            .raw_rank_error()
            .checked_add(right.raw_rank_error())
            .ok_or(Error::Overflow("merged rank error"))?;
        let child_population = left
            .count()
            .checked_add(right.count())
            .ok_or(Error::Overflow("merged row count"))?;
        let merged = left.merge_at(step.target_k, &right)?;
        if merged.k() != step.target_k {
            return Err(Error::StateConflict(format!(
                "planned capacity {} differs from executed {}",
                step.target_k,
                merged.k()
            )));
        }
        // Tree-wide conservation and the parent/child error ordering are part
        // of the merge contract, so they are checked while receipts exist.
        if merged.count() != child_population {
            return Err(Error::StateConflict(format!(
                "node {} lost rows: parent {} vs children {child_population}",
                step.output,
                merged.count()
            )));
        }
        if merged.raw_rank_error() < child_rank_error {
            return Err(Error::StateConflict(format!(
                "node {} rank error {} below child contributions {child_rank_error}",
                step.output,
                merged.raw_rank_error()
            )));
        }
        let encoded = encode_v2(&merged)?;
        let checksum = u32::from_le_bytes(encoded[encoded.len() - 4..].try_into().unwrap());
        receipts.push(MergeNodeReceipt {
            output: step.output.clone(),
            left: step.left.clone(),
            right: step.right.clone(),
            target_k: step.target_k,
            left_k: left.k(),
            right_k: right.k(),
            population: merged.count(),
            rank_error: merged.rank_error(),
            raw_rank_error: merged.raw_rank_error(),
            child_rank_error,
            encoded_checksum: checksum,
        });
        values.insert(step.output.clone(), merged.clone());
        observer.observe(MergeEvent::AfterNode {
            ordinal: step.ordinal,
            output: &step.output,
            population: merged.count(),
        })?;
    }

    observer.observe(MergeEvent::BeforePublish { root: &plan.root })?;
    let sketch = values
        .remove(&plan.root)
        .ok_or_else(|| Error::StateConflict("merge root was not produced".into()))?;
    let tree_fingerprint = tree_fingerprint(plan, &receipts);
    observer.observe(MergeEvent::Published { root: &plan.root })?;
    Ok(MergeReceipt {
        plan_id: plan.plan_id.clone(),
        root: plan.root.clone(),
        tree_fingerprint,
        input_ids: plan.inputs.clone(),
        nodes: receipts,
        sketch,
    })
}

fn balanced_steps(
    ids: &[InputId],
    mut capacities: BTreeMap<String, usize>,
    global_min_k: usize,
) -> Result<(Vec<PlanStep>, String)> {
    let mut queue: VecDeque<String> = ids.iter().map(InputId::stable_name).collect();
    let mut steps = Vec::new();
    let mut ordinal = 0usize;
    while queue.len() > 1 {
        let mut next = VecDeque::new();
        while let Some(left) = queue.pop_front() {
            if let Some(right) = queue.pop_front() {
                let output = format!("node-{ordinal:04}");
                // Never above the local minimum, never above the global floor.
                let target_k = capacities[&left]
                    .min(capacities[&right])
                    .min(global_min_k);
                capacities.insert(output.clone(), target_k);
                steps.push(PlanStep {
                    ordinal,
                    left,
                    right,
                    output: output.clone(),
                    target_k,
                });
                next.push_back(output);
                ordinal += 1;
            } else {
                next.push_back(left);
            }
        }
        queue = next;
    }
    let root = queue
        .pop_front()
        .ok_or_else(|| Error::StateConflict("empty merge queue".into()))?;
    Ok((steps, root))
}

fn left_deep_steps(
    ids: &[InputId],
    mut capacities: BTreeMap<String, usize>,
    global_min_k: usize,
) -> Result<(Vec<PlanStep>, String)> {
    let mut names = ids.iter().map(InputId::stable_name);
    let mut left = names
        .next()
        .ok_or_else(|| Error::StateConflict("empty merge plan".into()))?;
    let mut steps = Vec::new();
    for (ordinal, right) in names.enumerate() {
        let output = format!("node-{ordinal:04}");
        let target_k = capacities[&left]
            .min(capacities[&right])
            .min(global_min_k);
        capacities.insert(output.clone(), target_k);
        steps.push(PlanStep {
            ordinal,
            left,
            right,
            output: output.clone(),
            target_k,
        });
        left = output;
    }
    Ok((steps, left))
}

fn plan_identity(ids: &[InputId], shape: TreeShape) -> String {
    let mut bytes = Vec::new();
    let shape_bytes: &[u8] = match shape {
        TreeShape::Balanced => b"balanced".as_slice(),
        TreeShape::LeftDeep => b"left-deep".as_slice(),
    };
    bytes.extend_from_slice(shape_bytes);
    for id in ids {
        bytes.extend_from_slice(id.stable_name().as_bytes());
        bytes.push(0);
    }
    format!("plan-{:08x}", crc32(&bytes))
}

fn tree_fingerprint(plan: &MergePlan, receipts: &[MergeNodeReceipt]) -> String {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(plan.plan_id.as_bytes());
    for receipt in receipts {
        bytes.extend_from_slice(receipt.left.as_bytes());
        bytes.push(0xff);
        bytes.extend_from_slice(receipt.right.as_bytes());
        bytes.extend_from_slice(&receipt.encoded_checksum.to_le_bytes());
    }
    format!("tree-{:08x}", crc32(&bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn input(name: &str, generation: u64, k: usize, values: std::ops::Range<i64>) -> MergeInput {
        MergeInput {
            id: InputId::new(name, generation).unwrap(),
            sketch: Sketch::from_values(k, values).unwrap(),
            sealed: true,
            source_format: 2,
        }
    }

    #[test]
    fn balanced_plan_is_stable_and_conserves_rows() {
        let inputs = vec![
            input("west", 1, 32, 0..100),
            input("east", 2, 16, 100..200),
            input("north", 1, 64, 200..300),
        ];
        let plan = plan(&inputs, TreeShape::Balanced).unwrap();
        let receipt = execute(&plan, &inputs, &mut NoopObserver).unwrap();
        assert_eq!(receipt.sketch.count(), 300);
        assert_eq!(receipt.sketch.k(), 16);
        assert_eq!(receipt.nodes.len(), 2);
    }

    #[test]
    fn unpaired_low_k_leaf_still_sets_the_global_floor() {
        // Five inputs: the sorted last leaf (south, k=8) sits unpaired in the
        // first balanced round.  Every produced node must still land on k=8.
        let inputs = vec![
            input("alpha", 1, 64, 0..500),
            input("bravo", 1, 64, 500..1_000),
            input("charlie", 1, 64, 1_000..1_500),
            input("delta", 1, 32, 1_500..2_000),
            input("south", 1, 8, 2_000..2_500),
        ];
        let plan = plan(&inputs, TreeShape::Balanced).unwrap();
        assert!(plan.steps.iter().all(|step| step.target_k == 8));
        let receipt = execute(&plan, &inputs, &mut NoopObserver).unwrap();
        assert_eq!(receipt.sketch.k(), 8);
        assert_eq!(receipt.sketch.count(), 2_500);
        let represented: u64 = receipt
            .sketch
            .weighted_samples()
            .unwrap()
            .iter()
            .map(|sample| sample.1)
            .sum();
        assert_eq!(represented, 2_500);
        for node in &receipt.nodes {
            assert_eq!(node.target_k, 8);
            assert!(node.raw_rank_error >= node.child_rank_error);
        }
    }

    #[test]
    fn shuffled_inputs_produce_identical_plans_and_bytes() {
        let inputs = vec![
            input("a", 1, 32, 0..800),
            input("b", 1, 16, 800..1_600),
            input("c", 1, 64, 1_600..2_400),
            input("d", 1, 8, 2_400..3_200),
        ];
        let mut reversed = inputs.clone();
        reversed.reverse();
        for shape in [TreeShape::Balanced, TreeShape::LeftDeep] {
            let first = {
                let plan = plan(&inputs, shape).unwrap();
                execute(&plan, &inputs, &mut NoopObserver).unwrap()
            };
            let second = {
                let plan = plan(&reversed, shape).unwrap();
                execute(&plan, &reversed, &mut NoopObserver).unwrap()
            };
            assert_eq!(first.plan_id, second.plan_id);
            assert_eq!(first.tree_fingerprint, second.tree_fingerprint);
            assert_eq!(first.nodes, second.nodes);
            assert_eq!(
                crate::codec::encode_v2(&first.sketch).unwrap(),
                crate::codec::encode_v2(&second.sketch).unwrap()
            );
        }
    }

    #[test]
    fn duplicate_identity_is_rejected() {
        let first = input("west", 1, 16, 0..10);
        let mut second = input("east", 1, 16, 10..20);
        second.id = first.id.clone();
        assert!(matches!(
            plan(&[first, second], TreeShape::Balanced),
            Err(Error::StateConflict(_))
        ));
    }

    struct StopBeforePublish;

    impl MergeObserver for StopBeforePublish {
        fn observe(&mut self, event: MergeEvent<'_>) -> Result<()> {
            if matches!(event, MergeEvent::BeforePublish { .. }) {
                Err(Error::Interrupted("author-controlled stop".into()))
            } else {
                Ok(())
            }
        }
    }

    #[test]
    fn publication_boundary_can_be_interrupted() {
        let inputs = vec![input("a", 1, 8, 0..10), input("b", 1, 8, 10..20)];
        let plan = plan(&inputs, TreeShape::LeftDeep).unwrap();
        assert!(matches!(
            execute(&plan, &inputs, &mut StopBeforePublish),
            Err(Error::Interrupted(_))
        ));
    }
}
