//! Rollup planning and execution.
//!
//! Plans bind immutable input identities.  Execution records a binary tree,
//! negotiates the least precise capacity at every parent, and invokes an
//! observer before and after externally meaningful boundaries.  The observer is
//! a normal injection point used by applications for cancellation or durable
//! publication and by author-side tests for deterministic interruption.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use crate::codec::{crc32, encode_v2, Format};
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
    pub source_format: Format,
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

/// Provenance of one merge input: which record format it was loaded from and
/// whether it reached the catalog through legacy migration.  Mixed-format
/// rollups keep this visible instead of silently treating every input as
/// native v2.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeSource {
    pub id: InputId,
    pub source_format: Format,
    pub migrated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeReceipt {
    pub plan_id: String,
    pub root: String,
    pub tree_fingerprint: String,
    pub input_ids: Vec<InputId>,
    pub sources: Vec<MergeSource>,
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
        let merged = left.merge(&right)?;
        if merged.k() != step.target_k {
            return Err(Error::StateConflict(format!(
                "planned capacity {} differs from executed {}",
                step.target_k,
                merged.k()
            )));
        }
        let encoded = encode_v2(&merged)?;
        let checksum = u32::from_le_bytes(encoded[encoded.len() - 4..].try_into().unwrap());
        receipts.push(MergeNodeReceipt {
            output: step.output.clone(),
            left: step.left.clone(),
            right: step.right.clone(),
            target_k: step.target_k,
            population: merged.count(),
            rank_error: merged.rank_error(),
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
    let sources = plan
        .inputs
        .iter()
        .map(|id| {
            let input = input_map[&id.stable_name()];
            MergeSource {
                id: id.clone(),
                source_format: input.source_format,
                migrated: input.source_format == Format::V1,
            }
        })
        .collect();
    Ok(MergeReceipt {
        plan_id: plan.plan_id.clone(),
        root: plan.root.clone(),
        tree_fingerprint,
        input_ids: plan.inputs.clone(),
        sources,
        nodes: receipts,
        sketch,
    })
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
            source_format: Format::V2,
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
        assert!(receipt.sources.iter().all(|source| !source.migrated));
    }

    #[test]
    fn mixed_format_inputs_keep_migration_visible_in_sources() {
        let mut legacy = input("west", 1, 32, 0..100);
        legacy.source_format = Format::V1;
        let inputs = vec![legacy, input("east", 1, 16, 100..200)];
        let plan = plan(&inputs, TreeShape::Balanced).unwrap();
        let receipt = execute(&plan, &inputs, &mut NoopObserver).unwrap();
        assert_eq!(receipt.sources.len(), 2);
        // Sources follow the plan's sorted input order: east@1 then west@1.
        let east = &receipt.sources[0];
        assert_eq!(east.id.stable_name(), "east@1");
        assert_eq!(east.source_format, Format::V2);
        assert!(!east.migrated);
        let west = &receipt.sources[1];
        assert_eq!(west.id.stable_name(), "west@1");
        assert_eq!(west.source_format, Format::V1);
        assert!(west.migrated);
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
