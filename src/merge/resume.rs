//! Durable per-node checkpoints that let an interrupted rollup resume.
//!
//! A [`SealedNode`] is written once the node it describes has been computed
//! and canonically encoded.  Entries are keyed by plan and node output, bind
//! the exact leaf inputs (identity plus content checksum), and carry the
//! node's own bytes.  Reuse is only possible when the bytes, negotiated
//! capacity, error budget, and leaf set all agree with the current plan and
//! input contents, so a checkpoint can never be passed off under a changed
//! input.  Validation is per node: a corrupted or stale entry is discarded
//! and recomputed without invalidating independent subtrees.

use std::collections::BTreeMap;

use crate::codec::{decode, encode_v2};
use crate::sketch::Sketch;

use super::{InputId, PlanStep};

/// A leaf input bound to the checksum of its canonical sealed bytes.  Any
/// change to the leaf's content changes the checksum, so every node whose
/// subtree contains the leaf stops matching its checkpoint.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct LeafBinding {
    pub id: InputId,
    pub content_checksum: u32,
}

/// A confirmed merge node.  `rank_error` is the raw (unclamped) budget of the
/// node sketch; the encoded bytes only carry the clamped value, so the raw
/// budget travels next to them and is restored on reuse.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedNode {
    pub plan_id: String,
    pub output: String,
    pub left: String,
    pub right: String,
    pub target_k: usize,
    pub population: u64,
    pub rank_error: u64,
    pub leaves: Vec<LeafBinding>,
    pub encoded: Vec<u8>,
}

/// Why a sealed node cannot stand in for a planned step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeRejection {
    /// Plan identity, wiring, or negotiated capacity differs.
    PlanMismatch,
    /// The recorded leaf set (identities or contents) differs from the plan's.
    LeafSetMismatch,
    /// The stored bytes do not decode or are not the canonical encoding.
    ByteCorruption,
    /// Declared population, capacity, or error budget disagrees with the bytes.
    MetadataMismatch,
}

impl SealedNode {
    /// Check this record against a planned step and the leaf bindings computed
    /// from the current inputs.  On success returns the node sketch with its
    /// raw error budget restored, structurally identical to the sketch an
    /// uninterrupted execution would hold.
    pub fn validate(
        &self,
        plan_id: &str,
        step: &PlanStep,
        leaves: &[LeafBinding],
    ) -> std::result::Result<Sketch, NodeRejection> {
        if self.plan_id != plan_id
            || self.output != step.output
            || self.left != step.left
            || self.right != step.right
            || self.target_k != step.target_k
        {
            return Err(NodeRejection::PlanMismatch);
        }
        if self.leaves != leaves {
            return Err(NodeRejection::LeafSetMismatch);
        }
        self.reconstruct()
    }

    /// Check the record against itself: the bytes must decode, be the
    /// canonical encoding, and agree with the declared capacity, population,
    /// and (clamped) error budget.
    pub fn verify(&self) -> std::result::Result<(), NodeRejection> {
        self.reconstruct().map(|_| ())
    }

    fn reconstruct(&self) -> std::result::Result<Sketch, NodeRejection> {
        let decoded = decode(&self.encoded).map_err(|_| NodeRejection::ByteCorruption)?;
        let canonical = encode_v2(&decoded.sketch).map_err(|_| NodeRejection::ByteCorruption)?;
        if canonical != self.encoded {
            return Err(NodeRejection::ByteCorruption);
        }
        let sketch = Sketch::from_parts(
            decoded.sketch.k(),
            decoded.sketch.count(),
            self.rank_error,
            decoded.sketch.raw_levels().to_vec(),
            decoded.sketch.raw_compactions().to_vec(),
        )
        .map_err(|_| NodeRejection::ByteCorruption)?;
        if sketch.k() != self.target_k || sketch.count() != self.population {
            return Err(NodeRejection::MetadataMismatch);
        }
        // The bytes declare the clamped budget; the recorded raw budget must
        // clamp to the same value or the record is internally inconsistent.
        if sketch.rank_error() != decoded.sketch.rank_error() {
            return Err(NodeRejection::MetadataMismatch);
        }
        Ok(sketch)
    }
}

/// Confirmed nodes from earlier executions, keyed by `(plan_id, output)`.
/// The store is a cache: correctness never depends on its contents, only
/// reuse does.  It is persisted inside engine snapshots so an interrupted
/// rollup can resume after a reopen.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResumeStore {
    nodes: BTreeMap<(String, String), SealedNode>,
}

impl ResumeStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    pub fn get(&self, plan_id: &str, output: &str) -> Option<&SealedNode> {
        self.nodes.get(&(plan_id.to_string(), output.to_string()))
    }

    /// Seal a node, replacing any stale or corrupted record for the same
    /// plan position.
    pub fn insert(&mut self, node: SealedNode) {
        self.nodes
            .insert((node.plan_id.clone(), node.output.clone()), node);
    }

    pub fn iter(&self) -> impl Iterator<Item = &SealedNode> {
        self.nodes.values()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::merge::{self, MergeInput, TreeShape};

    fn input(name: &str, generation: u64, k: usize, values: std::ops::Range<i64>) -> MergeInput {
        MergeInput {
            id: InputId::new(name, generation).unwrap(),
            sketch: Sketch::from_values(k, values).unwrap(),
            sealed: true,
            source_format: 2,
        }
    }

    fn two_input_node() -> (merge::MergePlan, SealedNode, Vec<LeafBinding>) {
        let inputs = vec![input("a", 1, 8, 0..8), input("b", 1, 8, 100..108)];
        let plan = merge::plan(&inputs, TreeShape::Balanced).unwrap();
        let mut store = ResumeStore::new();
        merge::execute_resumable(&plan, &inputs, &mut store, &mut merge::NoopObserver).unwrap();
        let node = store.get(&plan.plan_id, "node-0000").unwrap().clone();
        let leaves = vec![
            LeafBinding {
                id: InputId::new("a", 1).unwrap(),
                content_checksum: node.leaves[0].content_checksum,
            },
            LeafBinding {
                id: InputId::new("b", 1).unwrap(),
                content_checksum: node.leaves[1].content_checksum,
            },
        ];
        (plan, node, leaves)
    }

    #[test]
    fn honest_node_validates() {
        let (plan, node, leaves) = two_input_node();
        let sketch = node.validate(&plan.plan_id, &plan.steps[0], &leaves).unwrap();
        assert_eq!(sketch.count(), 16);
        assert_eq!(sketch.k(), 8);
        assert_eq!(sketch.raw_rank_error(), node.rank_error);
    }

    #[test]
    fn plan_drift_is_rejected() {
        let (plan, node, leaves) = two_input_node();
        let mut step = plan.steps[0].clone();
        step.target_k += 8;
        assert_eq!(
            node.validate(&plan.plan_id, &step, &leaves),
            Err(NodeRejection::PlanMismatch)
        );
        assert_eq!(
            node.validate("plan-00000000", &plan.steps[0], &leaves),
            Err(NodeRejection::PlanMismatch)
        );
    }

    #[test]
    fn changed_leaf_content_is_rejected() {
        let (plan, node, mut leaves) = two_input_node();
        leaves[0].content_checksum ^= 0x01;
        assert_eq!(
            node.validate(&plan.plan_id, &plan.steps[0], &leaves),
            Err(NodeRejection::LeafSetMismatch)
        );
    }

    #[test]
    fn corrupted_bytes_are_rejected() {
        let (plan, mut node, leaves) = two_input_node();
        node.encoded[20] ^= 0x01;
        assert_eq!(
            node.validate(&plan.plan_id, &plan.steps[0], &leaves),
            Err(NodeRejection::ByteCorruption)
        );
        let mut truncated = two_input_node().1;
        truncated.encoded.truncate(10);
        assert_eq!(
            truncated.validate(&plan.plan_id, &plan.steps[0], &leaves),
            Err(NodeRejection::ByteCorruption)
        );
    }

    #[test]
    fn tampered_metadata_is_rejected() {
        let (plan, mut node, leaves) = two_input_node();
        node.population += 1;
        assert_eq!(
            node.validate(&plan.plan_id, &plan.steps[0], &leaves),
            Err(NodeRejection::MetadataMismatch)
        );
        // The fixture node has a raw budget below its population, so
        // inflating it to the population changes the clamped value and the
        // record no longer agrees with its own bytes.
        let mut wrong_budget = two_input_node().1;
        assert!(wrong_budget.rank_error < wrong_budget.population);
        wrong_budget.rank_error = wrong_budget.population;
        assert_eq!(
            wrong_budget.validate(&plan.plan_id, &plan.steps[0], &leaves),
            Err(NodeRejection::MetadataMismatch)
        );
    }
}
