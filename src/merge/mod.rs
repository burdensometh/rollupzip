//! Rollup planning and execution.
//!
//! Plans bind immutable input identities.  Execution records a binary tree,
//! negotiates the least precise capacity at every parent, and invokes an
//! observer before and after externally meaningful boundaries.  The observer is
//! a normal injection point used by applications for cancellation or durable
//! publication and by author-side tests for deterministic interruption.
//!
//! [`execute_resumable`] additionally seals every finished node into a
//! [`ResumeStore`].  A later run with the same plan and the same input
//! contents reuses each confirmed node after checking its bytes, capacity,
//! error budget, and leaf set against the plan, so an interrupted rollup
//! finishes with the identical root receipt.  Changing any input invalidates
//! exactly the nodes whose subtree contains it, and a corrupted node is
//! recomputed from its intact children without touching independent subtrees.

pub mod resume;

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::codec::{crc32, encode_v2};
use crate::error::{Error, Result};
use crate::sketch::Sketch;

pub use resume::{LeafBinding, NodeRejection, ResumeStore, SealedNode};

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
    pub target_k: usize,
    pub population: u64,
    pub rank_error: u64,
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
    NodeResumed {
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
    let capacities: BTreeMap<String, usize> = ordered
        .iter()
        .map(|input| (input.id.stable_name(), input.sketch.k()))
        .collect();
    let plan_id = plan_identity(&input_ids, shape);
    let (steps, root) = match shape {
        TreeShape::Balanced => balanced_steps(&input_ids, capacities)?,
        TreeShape::LeftDeep => left_deep_steps(&input_ids, capacities)?,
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
    let mut store = ResumeStore::new();
    execute_resumable(plan, inputs, &mut store, observer)
}

/// Execute a plan, reusing every confirmed node already sealed in `store`
/// and sealing each newly computed node immediately.  An interruption
/// therefore never loses a finished subtree: the next call with the same
/// plan and the same input contents resumes those nodes and produces the
/// identical receipt as an uninterrupted [`execute`].
pub fn execute_resumable(
    plan: &MergePlan,
    inputs: &[MergeInput],
    store: &mut ResumeStore,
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

    let mut values: BTreeMap<String, Sketch> = BTreeMap::new();
    let mut leaf_checksums: BTreeMap<String, u32> = BTreeMap::new();
    let mut leaf_sets: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (name, input) in &input_map {
        let encoded = encode_v2(&input.sketch)?;
        leaf_checksums.insert(name.clone(), envelope_checksum(&encoded));
        leaf_sets.insert(name.clone(), BTreeSet::from([name.clone()]));
        values.insert(name.clone(), input.sketch.clone());
    }

    let mut receipts = Vec::with_capacity(plan.steps.len());
    for step in &plan.steps {
        observer.observe(MergeEvent::BeforeNode {
            ordinal: step.ordinal,
            output: &step.output,
        })?;
        let left_leaves = leaf_sets
            .get(&step.left)
            .ok_or_else(|| Error::StateConflict(format!("missing left node {}", step.left)))?;
        let right_leaves = leaf_sets
            .get(&step.right)
            .ok_or_else(|| Error::StateConflict(format!("missing right node {}", step.right)))?;
        let leaves: BTreeSet<String> = left_leaves.union(right_leaves).cloned().collect();
        let mut bindings: Vec<LeafBinding> = leaves
            .iter()
            .map(|name| {
                let input = input_map[name];
                LeafBinding {
                    id: input.id.clone(),
                    content_checksum: leaf_checksums[name],
                }
            })
            .collect();
        bindings.sort();

        let reused = match store.get(&plan.plan_id, &step.output) {
            Some(node) => match node.validate(&plan.plan_id, step, &bindings) {
                Ok(sketch) => Some((sketch, node.encoded.clone())),
                Err(_) => None,
            },
            None => None,
        };

        let (value, encoded) = match reused {
            Some((sketch, encoded)) => {
                observer.observe(MergeEvent::NodeResumed {
                    ordinal: step.ordinal,
                    output: &step.output,
                    population: sketch.count(),
                })?;
                (sketch, encoded)
            }
            None => {
                let left = values
                    .get(&step.left)
                    .cloned()
                    .ok_or_else(|| Error::StateConflict(format!("missing left node {}", step.left)))?;
                let right = values
                    .get(&step.right)
                    .cloned()
                    .ok_or_else(|| Error::StateConflict(format!("missing right node {}", step.right)))?;
                let mut merged = left.merge(&right)?;
                if merged.k() != step.target_k {
                    return Err(Error::StateConflict(format!(
                        "planned capacity {} differs from executed {}",
                        step.target_k,
                        merged.k()
                    )));
                }
                let encoded = encode_v2(&merged)?;
                // Normalize level order so a later resumed run holds a
                // structurally identical sketch and receipt.
                merged.canonicalize_levels();
                store.insert(SealedNode {
                    plan_id: plan.plan_id.clone(),
                    output: step.output.clone(),
                    left: step.left.clone(),
                    right: step.right.clone(),
                    target_k: step.target_k,
                    population: merged.count(),
                    rank_error: merged.raw_rank_error(),
                    leaves: bindings,
                    encoded: encoded.clone(),
                });
                observer.observe(MergeEvent::AfterNode {
                    ordinal: step.ordinal,
                    output: &step.output,
                    population: merged.count(),
                })?;
                (merged, encoded)
            }
        };
        receipts.push(MergeNodeReceipt {
            output: step.output.clone(),
            left: step.left.clone(),
            right: step.right.clone(),
            target_k: step.target_k,
            population: value.count(),
            rank_error: value.rank_error(),
            encoded_checksum: envelope_checksum(&encoded),
        });
        leaf_sets.insert(step.output.clone(), leaves);
        values.insert(step.output.clone(), value);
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

fn envelope_checksum(encoded: &[u8]) -> u32 {
    u32::from_le_bytes(encoded[encoded.len() - 4..].try_into().unwrap())
}

fn balanced_steps(
    ids: &[InputId],
    mut capacities: BTreeMap<String, usize>,
) -> Result<(Vec<PlanStep>, String)> {
    let mut queue: VecDeque<String> = ids.iter().map(InputId::stable_name).collect();
    let mut steps = Vec::new();
    let mut ordinal = 0usize;
    while queue.len() > 1 {
        let mut next = VecDeque::new();
        while let Some(left) = queue.pop_front() {
            if let Some(right) = queue.pop_front() {
                let output = format!("node-{ordinal:04}");
                let target_k = capacities[&left].min(capacities[&right]);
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
) -> Result<(Vec<PlanStep>, String)> {
    let mut names = ids.iter().map(InputId::stable_name);
    let mut left = names
        .next()
        .ok_or_else(|| Error::StateConflict("empty merge plan".into()))?;
    let mut steps = Vec::new();
    for (ordinal, right) in names.enumerate() {
        let output = format!("node-{ordinal:04}");
        let target_k = capacities[&left].min(capacities[&right]);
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

    fn four_inputs() -> Vec<MergeInput> {
        vec![
            input("a", 1, 16, 0..500),
            input("b", 1, 16, 1_000..1_500),
            input("c", 1, 16, 2_000..2_500),
            input("d", 1, 16, 3_000..3_500),
        ]
    }

    struct StopBeforeOrdinal(usize);

    impl MergeObserver for StopBeforeOrdinal {
        fn observe(&mut self, event: MergeEvent<'_>) -> Result<()> {
            if matches!(event, MergeEvent::BeforeNode { ordinal, .. } if ordinal == self.0) {
                return Err(Error::Interrupted("author-controlled stop".into()));
            }
            Ok(())
        }
    }

    #[derive(Default)]
    struct Recorder {
        computed: Vec<String>,
        resumed: Vec<String>,
    }

    impl MergeObserver for Recorder {
        fn observe(&mut self, event: MergeEvent<'_>) -> Result<()> {
            match event {
                MergeEvent::AfterNode { output, .. } => self.computed.push(output.to_string()),
                MergeEvent::NodeResumed { output, .. } => self.resumed.push(output.to_string()),
                _ => {}
            }
            Ok(())
        }
    }

    #[test]
    fn interrupted_rollup_resumes_with_identical_receipt() {
        let inputs = four_inputs();
        let plan = plan(&inputs, TreeShape::Balanced).unwrap();
        let mut store = ResumeStore::new();
        assert!(matches!(
            execute_resumable(&plan, &inputs, &mut store, &mut StopBeforeOrdinal(2)),
            Err(Error::Interrupted(_))
        ));
        // The two completed subtrees are sealed even though the plan aborted.
        assert_eq!(store.len(), 2);

        let mut recorder = Recorder::default();
        let resumed = execute_resumable(&plan, &inputs, &mut store, &mut recorder).unwrap();
        assert_eq!(recorder.resumed, vec!["node-0000", "node-0001"]);
        assert_eq!(recorder.computed, vec!["node-0002"]);
        assert_eq!(store.len(), 3);

        let uninterrupted = execute(&plan, &inputs, &mut NoopObserver).unwrap();
        assert_eq!(resumed, uninterrupted);
    }

    #[test]
    fn changed_input_invalidates_only_dependent_subtrees() {
        let inputs = four_inputs();
        let original_plan = plan(&inputs, TreeShape::Balanced).unwrap();
        let mut store = ResumeStore::new();
        execute_resumable(&original_plan, &inputs, &mut store, &mut NoopObserver).unwrap();

        // Same identity, different content: the plan identity is unchanged,
        // so only content binding stops the old markers from being reused.
        let mut changed = inputs.clone();
        changed[1] = input("b", 1, 16, 10_000..10_500);
        let changed_plan = plan(&changed, TreeShape::Balanced).unwrap();
        assert_eq!(changed_plan.plan_id, original_plan.plan_id);

        let mut recorder = Recorder::default();
        let receipt =
            execute_resumable(&changed_plan, &changed, &mut store, &mut recorder).unwrap();
        // node-0000 sees b, node-0001 does not, the root sees everything.
        assert_eq!(recorder.computed, vec!["node-0000", "node-0002"]);
        assert_eq!(recorder.resumed, vec!["node-0001"]);
        assert_eq!(
            receipt,
            execute(&changed_plan, &changed, &mut NoopObserver).unwrap()
        );
    }

    #[test]
    fn corrupted_checkpoint_recomputes_only_that_node() {
        let inputs = four_inputs();
        let plan = plan(&inputs, TreeShape::Balanced).unwrap();
        let mut store = ResumeStore::new();
        execute_resumable(&plan, &inputs, &mut store, &mut NoopObserver).unwrap();

        let mut broken = store.get(&plan.plan_id, "node-0001").unwrap().clone();
        broken.encoded[20] ^= 0x01;
        store.insert(broken);

        let mut recorder = Recorder::default();
        let receipt = execute_resumable(&plan, &inputs, &mut store, &mut recorder).unwrap();
        // The corrupted node is recomputed from its intact leaves; every
        // other node, including the root that depends on it, is untouched
        // because deterministic recomputation restores the same bytes.
        assert_eq!(recorder.computed, vec!["node-0001"]);
        assert_eq!(recorder.resumed, vec!["node-0000", "node-0002"]);
        assert_eq!(receipt, execute(&plan, &inputs, &mut NoopObserver).unwrap());
    }

    #[test]
    fn different_shape_does_not_share_checkpoints() {
        let inputs = four_inputs();
        let balanced = plan(&inputs, TreeShape::Balanced).unwrap();
        let left_deep = plan(&inputs, TreeShape::LeftDeep).unwrap();
        assert_ne!(balanced.plan_id, left_deep.plan_id);

        let mut store = ResumeStore::new();
        execute_resumable(&balanced, &inputs, &mut store, &mut NoopObserver).unwrap();
        let mut recorder = Recorder::default();
        let receipt =
            execute_resumable(&left_deep, &inputs, &mut store, &mut recorder).unwrap();
        assert_eq!(recorder.computed.len(), 3);
        assert!(recorder.resumed.is_empty());
        assert_eq!(store.len(), 6);
        assert_eq!(
            receipt,
            execute(&left_deep, &inputs, &mut NoopObserver).unwrap()
        );
    }
}
