//! Filtered and weighted composition of published sketches.
//!
//! Queries run against a deterministic covering plan.  A materialized
//! partition represents a fixed set of raw leaves; when a selector matches
//! both it and some of those leaves, the planner drops candidates whose leaf
//! closure is fully contained in another candidate's and then requires the
//! surviving closures to be pairwise disjoint.  Any overlap that cannot be
//! proven disjoint is rejected instead of silently double-counting a raw
//! generation.  Approximate queries and exact reconciliation expand the same
//! plan, so receipts carry the flattened leaves, their weights and the error
//! contribution of every participating source.

use std::collections::{BTreeMap, BTreeSet};

use crate::catalog::{
    Catalog, Dimensions, Generation, GenerationId, GenerationState, MaterializedLeaf,
};
use crate::error::{Error, Result};
use crate::sketch::target_rank;

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Selector {
    equals: BTreeMap<String, String>,
    partition_prefix: Option<String>,
}

impl Selector {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_equal(mut self, key: impl Into<String>, value: impl Into<String>) -> Result<Self> {
        let key = key.into();
        let value = value.into();
        if key.is_empty() || value.is_empty() {
            return Err(Error::InvalidInput(
                "selector key and value must be non-empty".into(),
            ));
        }
        self.equals.insert(key, value);
        Ok(self)
    }

    pub fn with_partition_prefix(mut self, prefix: impl Into<String>) -> Result<Self> {
        let prefix = prefix.into();
        if prefix.is_empty() {
            return Err(Error::InvalidInput(
                "partition prefix must be non-empty".into(),
            ));
        }
        self.partition_prefix = Some(prefix);
        Ok(self)
    }

    pub fn equals(&self) -> &BTreeMap<String, String> {
        &self.equals
    }

    pub fn partition_prefix(&self) -> Option<&str> {
        self.partition_prefix.as_deref()
    }

    pub fn matches(&self, partition: &str, dimensions: &Dimensions) -> bool {
        if let Some(prefix) = &self.partition_prefix {
            if !partition.starts_with(prefix) {
                return false;
            }
        }
        self.equals
            .iter()
            .all(|(key, expected)| dimensions.get(key) == Some(expected))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EmptyReason {
    NoMatchingPartition,
    MatchingGenerationNotPublished,
    MatchingPopulationEmpty,
}

#[derive(Debug, Clone, PartialEq)]
pub enum QueryOutcome<T> {
    Value(T),
    Empty {
        reason: EmptyReason,
        catalog_revision: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceReceipt {
    pub id: GenerationId,
    pub rows: u64,
    pub partition_weight: u32,
    pub rank_error: u64,
    pub k: usize,
    /// Raw generations represented by this source.  A plain generation lists
    /// itself; a materialized root lists its flattened provenance leaves.
    pub leaves: Vec<MaterializedLeaf>,
    /// True when the source is a verified rollup root rather than a raw leaf.
    pub materialized: bool,
}

/// One raw leaf in the deterministic expansion shared by approximate queries
/// and exact reconciliation.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct ExpandedLeaf {
    pub id: GenerationId,
    pub weight: u32,
}

/// A surviving query candidate after containment/dedup planning, together
/// with the raw closure it covers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlannedSource {
    pub id: GenerationId,
    pub leaves: Vec<ExpandedLeaf>,
}

/// The immutable covering plan bound to one catalog revision.  Every raw
/// generation appears in exactly one source's leaf expansion.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryPlan {
    pub catalog_revision: u64,
    pub sources: Vec<PlannedSource>,
    pub leaves: Vec<ExpandedLeaf>,
}

impl QueryPlan {
    pub fn leaf_ids(&self) -> Vec<GenerationId> {
        self.leaves.iter().map(|leaf| leaf.id.clone()).collect()
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct QuantileReceipt {
    pub fraction: f64,
    pub value: i64,
    pub target_rank: u64,
    pub rank_low: u64,
    pub rank_high: u64,
    pub weighted_population: u64,
    pub weighted_rank_error: u64,
    pub retained_samples: usize,
    pub catalog_revision: u64,
    pub sources: Vec<SourceReceipt>,
    pub plan: QueryPlan,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdfReceipt {
    pub value: i64,
    pub estimated_count: u64,
    pub count_low: u64,
    pub count_high: u64,
    pub weighted_population: u64,
    pub weighted_rank_error: u64,
    pub catalog_revision: u64,
    pub sources: Vec<SourceReceipt>,
    pub plan: QueryPlan,
}

pub fn quantile(
    catalog: &Catalog,
    selector: &Selector,
    fraction: f64,
) -> Result<QueryOutcome<QuantileReceipt>> {
    validate_fraction(fraction)?;
    let selected = select(catalog, selector)?;
    if selected.generations.is_empty() {
        return Ok(QueryOutcome::Empty {
            reason: selected.empty_reason,
            catalog_revision: catalog.revision(),
        });
    }
    let plan = build_plan(catalog, selected.generations)?;
    let aggregate = aggregate(catalog, &plan)?;
    if aggregate.population == 0 {
        return Ok(QueryOutcome::Empty {
            reason: EmptyReason::MatchingPopulationEmpty,
            catalog_revision: catalog.revision(),
        });
    }
    let target = target_rank(aggregate.population, fraction);
    let mut cumulative = 0u64;
    let mut chosen = aggregate
        .samples
        .last()
        .map(|sample| sample.0)
        .ok_or(Error::EmptyPopulation)?;
    for (value, weight) in &aggregate.samples {
        cumulative = cumulative
            .checked_add(*weight)
            .ok_or(Error::Overflow("weighted rank"))?;
        if cumulative >= target {
            chosen = *value;
            break;
        }
    }
    Ok(QueryOutcome::Value(QuantileReceipt {
        fraction,
        value: chosen,
        target_rank: target,
        rank_low: target.saturating_sub(aggregate.rank_error).max(1),
        rank_high: target
            .saturating_add(aggregate.rank_error)
            .min(aggregate.population),
        weighted_population: aggregate.population,
        weighted_rank_error: aggregate.rank_error,
        retained_samples: aggregate.samples.len(),
        catalog_revision: catalog.revision(),
        sources: aggregate.sources,
        plan,
    }))
}

pub fn cdf(catalog: &Catalog, selector: &Selector, value: i64) -> Result<QueryOutcome<CdfReceipt>> {
    let selected = select(catalog, selector)?;
    if selected.generations.is_empty() {
        return Ok(QueryOutcome::Empty {
            reason: selected.empty_reason,
            catalog_revision: catalog.revision(),
        });
    }
    let plan = build_plan(catalog, selected.generations)?;
    let aggregate = aggregate(catalog, &plan)?;
    if aggregate.population == 0 {
        return Ok(QueryOutcome::Empty {
            reason: EmptyReason::MatchingPopulationEmpty,
            catalog_revision: catalog.revision(),
        });
    }
    let estimate = aggregate.samples.iter().try_fold(0u64, |sum, sample| {
        if sample.0 <= value {
            sum.checked_add(sample.1)
                .ok_or(Error::Overflow("weighted CDF"))
        } else {
            Ok(sum)
        }
    })?;
    Ok(QueryOutcome::Value(CdfReceipt {
        value,
        estimated_count: estimate,
        count_low: estimate.saturating_sub(aggregate.rank_error),
        count_high: estimate
            .saturating_add(aggregate.rank_error)
            .min(aggregate.population),
        weighted_population: aggregate.population,
        weighted_rank_error: aggregate.rank_error,
        catalog_revision: catalog.revision(),
        sources: aggregate.sources,
        plan,
    }))
}

struct Selection<'a> {
    generations: Vec<&'a Generation>,
    empty_reason: EmptyReason,
}

fn select<'a>(catalog: &'a Catalog, selector: &Selector) -> Result<Selection<'a>> {
    let mut matching_any = false;
    let mut matching_unpublished = false;
    for generation in catalog.all_generations() {
        if selector.matches(&generation.id().partition, generation.dimensions()) {
            matching_any = true;
            if generation.state() != GenerationState::Published {
                matching_unpublished = true;
            }
        }
    }
    let mut generations: Vec<_> = catalog
        .published()
        .filter(|generation| selector.matches(&generation.id().partition, generation.dimensions()))
        .collect();
    generations.sort_by(|left, right| left.id().cmp(right.id()));
    let empty_reason = if matching_unpublished && generations.is_empty() {
        EmptyReason::MatchingGenerationNotPublished
    } else if matching_any {
        EmptyReason::MatchingPopulationEmpty
    } else {
        EmptyReason::NoMatchingPartition
    };
    Ok(Selection {
        generations,
        empty_reason,
    })
}

/// Build the deterministic covering plan for the matched published
/// generations.
///
/// 1. Every matched materialized root must be fresh for the current catalog
///    revision; a root whose leaves were replaced is rejected rather than
///    silently answering with stale bytes.
/// 2. Each candidate's leaf closure is computed through provenance.
/// 3. Candidates whose closure is fully contained in another candidate's are
///    redundant (the selector matched both the rollup and its leaves) and are
///    dropped; identical closures are deduplicated deterministically.
/// 4. The surviving closures must be pairwise disjoint, otherwise the store
///    cannot prove that every raw generation is counted exactly once.
pub fn build_plan(catalog: &Catalog, candidates: Vec<&Generation>) -> Result<QueryPlan> {
    let mut entries: Vec<(GenerationId, BTreeSet<GenerationId>, Vec<ExpandedLeaf>)> =
        Vec::with_capacity(candidates.len());
    for candidate in candidates {
        let id = candidate.id().clone();
        if catalog.is_stale_materialization(&id) {
            return Err(Error::StaleMaterialization(format!(
                "materialized partition {} was superseded by a replacement leaf; \
                 it is only valid inside its original snapshot revision",
                id.display()
            )));
        }
        let leaves = catalog.leaf_closure(&id)?;
        let id_set: BTreeSet<GenerationId> = leaves.iter().map(|leaf| leaf.id.clone()).collect();
        entries.push((
            id,
            id_set,
            leaves
                .into_iter()
                .map(|leaf| ExpandedLeaf {
                    id: leaf.id,
                    weight: leaf.weight,
                })
                .collect(),
        ));
    }
    entries.sort_by(|left, right| left.0.cmp(&right.0));

    let mut surviving: Vec<(GenerationId, BTreeSet<GenerationId>, Vec<ExpandedLeaf>)> =
        Vec::with_capacity(entries.len());
    for (index, (id, closure, leaves)) in entries.iter().enumerate() {
        let contained_elsewhere =
            entries
                .iter()
                .enumerate()
                .any(|(other_index, (other_id, other_closure, _))| {
                    if other_index == index {
                        return false;
                    }
                    if closure.is_subset(other_closure) {
                        // Deterministic tie-break for identical closures: the
                        // generation with the smaller identity (entries are sorted)
                        // wins, so the larger one is dropped here and the smaller one
                        // is not dropped by the reverse comparison.
                        closure != other_closure || id > other_id
                    } else {
                        false
                    }
                });
        if !contained_elsewhere {
            surviving.push((id.clone(), closure.clone(), leaves.clone()));
        }
    }

    for (index, (id, closure, _)) in surviving.iter().enumerate() {
        for (other_id, other_closure, _) in surviving.iter().skip(index + 1) {
            if !closure.is_disjoint(other_closure) {
                let shared: Vec<_> = closure
                    .intersection(other_closure)
                    .map(|shared| shared.display())
                    .collect();
                return Err(Error::OverlappingSources(format!(
                    "sources {} and {} share raw generation(s) {}; refusing to double-count",
                    id.display(),
                    other_id.display(),
                    shared.join(",")
                )));
            }
        }
    }

    let mut all_leaves: Vec<ExpandedLeaf> = surviving
        .iter()
        .flat_map(|(_, _, leaves)| leaves.clone())
        .collect();
    all_leaves.sort();
    all_leaves.dedup();
    let mut seen = BTreeSet::new();
    for leaf in &all_leaves {
        if !seen.insert(leaf.id.clone()) {
            return Err(Error::OverlappingSources(format!(
                "raw generation {} appears in more than one surviving source",
                leaf.id.display()
            )));
        }
    }
    Ok(QueryPlan {
        catalog_revision: catalog.revision(),
        sources: surviving
            .into_iter()
            .map(|(id, _, leaves)| PlannedSource { id, leaves })
            .collect(),
        leaves: all_leaves,
    })
}

struct Aggregate {
    samples: Vec<(i64, u64)>,
    population: u64,
    rank_error: u64,
    sources: Vec<SourceReceipt>,
}

fn aggregate(catalog: &Catalog, plan: &QueryPlan) -> Result<Aggregate> {
    let generations: Vec<&Generation> = plan
        .sources
        .iter()
        .map(|source| {
            catalog
                .get(&source.id)
                .ok_or_else(|| Error::NotFound(source.id.display()))
        })
        .collect::<Result<Vec<_>>>()?;
    let retained: usize = generations
        .iter()
        .map(|generation| generation.sketch().retained_len())
        .sum();
    let mut samples = Vec::with_capacity(retained);
    let mut population = 0u64;
    let mut rank_error = 0u64;
    let mut sources = Vec::with_capacity(generations.len());
    for generation in generations {
        let scale = generation.weight() as u64;
        let source_population = generation
            .sketch()
            .count()
            .checked_mul(scale)
            .ok_or(Error::Overflow("weighted population"))?;
        population = population
            .checked_add(source_population)
            .ok_or(Error::Overflow("weighted population"))?;
        let source_error = generation
            .sketch()
            .rank_error()
            .checked_mul(scale)
            .ok_or(Error::Overflow("weighted rank error"))?;
        rank_error = rank_error
            .checked_add(source_error)
            .ok_or(Error::Overflow("weighted rank error"))?;
        for (value, weight) in generation.sketch().weighted_samples()? {
            samples.push((
                value,
                weight
                    .checked_mul(scale)
                    .ok_or(Error::Overflow("weighted sample"))?,
            ));
        }
        let planned = plan
            .sources
            .iter()
            .find(|source| source.id == *generation.id())
            .ok_or_else(|| Error::StateConflict("aggregate source missing from plan".into()))?;
        sources.push(SourceReceipt {
            id: generation.id().clone(),
            rows: generation.sketch().count(),
            partition_weight: generation.weight(),
            rank_error: generation.sketch().rank_error(),
            k: generation.sketch().k(),
            leaves: planned
                .leaves
                .iter()
                .map(|leaf| MaterializedLeaf {
                    id: leaf.id.clone(),
                    weight: leaf.weight,
                })
                .collect(),
            materialized: catalog.materialization(generation.id()).is_some(),
        });
    }
    samples.sort_unstable_by_key(|sample| sample.0);
    Ok(Aggregate {
        samples,
        population,
        rank_error: rank_error.min(population),
        sources,
    })
}

fn validate_fraction(fraction: f64) -> Result<()> {
    if !fraction.is_finite() || !(0.0..=1.0).contains(&fraction) {
        return Err(Error::InvalidInput(
            "quantile fraction must be finite and within [0, 1]".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{
        Catalog, Dimensions, GenerationId, MaterializedLeaf, NoopCatalogObserver,
    };
    use crate::codec::encode_v2;
    use crate::sketch::Sketch;

    fn publish(
        catalog: &mut Catalog,
        name: &str,
        values: std::ops::Range<i64>,
        weight: u32,
        region: &str,
    ) {
        let id = GenerationId::new(name, 1).unwrap();
        let mut dims = Dimensions::new();
        dims.insert("region".into(), region.into());
        catalog.create(id.clone(), 16, dims, weight).unwrap();
        catalog.ingest(&id, values).unwrap();
        catalog.seal(&id, &mut NoopCatalogObserver).unwrap();
        catalog.publish(&id, &mut NoopCatalogObserver).unwrap();
    }

    fn materialize(catalog: &mut Catalog, root: &str, leaves: &[&str], dimensions: Dimensions) {
        let mut merged: Option<Sketch> = None;
        let mut leaf_records = Vec::new();
        let mut input_ids = Vec::new();
        let mut weight = 0;
        for name in leaves {
            let id = GenerationId::new(*name, 1).unwrap();
            let generation = catalog.get(&id).unwrap();
            weight = generation.weight();
            merged = Some(match merged {
                None => generation.sketch().clone(),
                Some(previous) => previous.merge(generation.sketch()).unwrap(),
            });
            leaf_records.push(MaterializedLeaf {
                id: id.clone(),
                weight: generation.weight(),
            });
            input_ids.push(id);
        }
        let sketch = merged.unwrap();
        let root_id = GenerationId::new(root, 1).unwrap();
        catalog
            .commit_materialized(
                root_id,
                dimensions,
                weight,
                sketch.clone(),
                encode_v2(&sketch).unwrap(),
                input_ids,
                leaf_records,
                "plan-test".into(),
                "tree-test".into(),
                crate::merge::TreeShape::Balanced,
                false,
                None,
                &mut NoopCatalogObserver,
            )
            .unwrap();
    }

    #[test]
    fn filter_and_weight_change_the_composed_result() {
        let mut catalog = Catalog::new();
        publish(&mut catalog, "west-a", 0..100, 1, "west");
        publish(&mut catalog, "west-b", 1_000..1_100, 4, "west");
        publish(&mut catalog, "east", 10_000..10_100, 10, "east");
        let selector = Selector::new().with_equal("region", "west").unwrap();
        let QueryOutcome::Value(receipt) = quantile(&catalog, &selector, 0.5).unwrap() else {
            panic!("expected value")
        };
        assert_eq!(receipt.weighted_population, 500);
        assert!(receipt.value >= 1_000);
        assert_eq!(receipt.sources.len(), 2);
        assert_eq!(receipt.plan.leaves.len(), 2);
    }

    #[test]
    fn matching_unpublished_is_not_reported_as_no_match() {
        let mut catalog = Catalog::new();
        let id = GenerationId::new("pending", 1).unwrap();
        catalog.create(id, 8, Dimensions::new(), 1).unwrap();
        assert_eq!(
            quantile(&catalog, &Selector::new(), 0.5).unwrap(),
            QueryOutcome::Empty {
                reason: EmptyReason::MatchingGenerationNotPublished,
                catalog_revision: 0
            }
        );
    }

    #[test]
    fn materialized_partition_replaces_its_matching_leaves_without_double_count() {
        let mut catalog = Catalog::new();
        publish(&mut catalog, "west-a", 0..100, 1, "west");
        publish(&mut catalog, "west-b", 1_000..1_100, 1, "west");
        publish(&mut catalog, "east", 10_000..10_100, 1, "east");
        materialize(
            &mut catalog,
            "roll",
            &["west-a", "west-b"],
            Dimensions::new(),
        );

        // No selector: the root and both leaves match.  The root contains both
        // leaves, so the leaves must be dropped and each raw generation is
        // counted exactly once.
        let QueryOutcome::Value(receipt) = quantile(&catalog, &Selector::new(), 0.5).unwrap()
        else {
            panic!("expected value")
        };
        assert_eq!(
            receipt.plan.leaf_ids(),
            vec![
                GenerationId::new("east", 1).unwrap(),
                GenerationId::new("west-a", 1).unwrap(),
                GenerationId::new("west-b", 1).unwrap(),
            ]
        );
        assert_eq!(receipt.weighted_population, 300);
        let source_ids: Vec<_> = receipt.sources.iter().map(|s| s.id.clone()).collect();
        assert_eq!(
            source_ids,
            vec![
                GenerationId::new("east", 1).unwrap(),
                GenerationId::new("roll", 1).unwrap(),
            ]
        );
        let roll_source = receipt
            .sources
            .iter()
            .find(|s| s.id.partition == "roll")
            .unwrap();
        assert!(roll_source.materialized);
        assert_eq!(roll_source.leaves.len(), 2);
    }

    #[test]
    fn partial_leaf_match_is_rejected_because_disjointness_cannot_be_proven() {
        let mut catalog = Catalog::new();
        publish(&mut catalog, "west-a", 0..100, 1, "west");
        publish(&mut catalog, "west-b", 1_000..1_100, 1, "west");
        let mut roll_dims = Dimensions::new();
        roll_dims.insert("region".into(), "west".into());
        materialize(&mut catalog, "roll-ab", &["west-a", "west-b"], roll_dims);

        // Selector matches the root (region=west) and both leaves.  The root
        // contains the leaves, so they are dropped and each raw generation is
        // counted exactly once through the root.
        let selector = Selector::new().with_equal("region", "west").unwrap();
        let QueryOutcome::Value(receipt) = quantile(&catalog, &selector, 0.5).unwrap() else {
            panic!("expected value")
        };
        assert_eq!(receipt.plan.sources.len(), 1);
        assert_eq!(
            receipt.plan.sources[0].id,
            GenerationId::new("roll-ab", 1).unwrap()
        );

        // A second root that shares only west-a overlaps the first root
        // without either closure containing the other.  No disjoint covering
        // exists, so the query must be rejected.
        publish(&mut catalog, "west-c", 2_000..2_100, 1, "west");
        let mut second_dims = Dimensions::new();
        second_dims.insert("region".into(), "west".into());
        materialize(&mut catalog, "roll-ac", &["west-a", "west-c"], second_dims);
        let error = quantile(&catalog, &selector, 0.5).unwrap_err();
        assert!(matches!(error, Error::OverlappingSources(_)));
    }

    #[test]
    fn stale_materialization_is_rejected_for_head_queries() {
        let mut catalog = Catalog::new();
        publish(&mut catalog, "west-a", 0..100, 1, "west");
        publish(&mut catalog, "west-b", 1_000..1_100, 1, "west");
        materialize(
            &mut catalog,
            "roll",
            &["west-a", "west-b"],
            Dimensions::new(),
        );

        // Replace west-a with generation 2.
        let id = GenerationId::new("west-a", 2).unwrap();
        let mut dims = Dimensions::new();
        dims.insert("region".into(), "west".into());
        catalog.create(id.clone(), 16, dims, 1).unwrap();
        catalog.ingest(&id, 500..600).unwrap();
        catalog.seal(&id, &mut NoopCatalogObserver).unwrap();
        catalog.publish(&id, &mut NoopCatalogObserver).unwrap();

        let error = quantile(&catalog, &Selector::new(), 0.5).unwrap_err();
        assert!(matches!(error, Error::StaleMaterialization(_)));
    }

    #[test]
    fn identical_closures_are_deduplicated_deterministically() {
        let mut catalog = Catalog::new();
        publish(&mut catalog, "west-a", 0..100, 1, "west");
        publish(&mut catalog, "west-b", 1_000..1_100, 1, "west");
        materialize(
            &mut catalog,
            "roll-a",
            &["west-a", "west-b"],
            Dimensions::new(),
        );
        materialize(
            &mut catalog,
            "roll-b",
            &["west-a", "west-b"],
            Dimensions::new(),
        );
        let QueryOutcome::Value(receipt) = quantile(&catalog, &Selector::new(), 0.5).unwrap()
        else {
            panic!("expected value")
        };
        // Exactly one of the equal-closure roots survives.
        assert_eq!(receipt.plan.sources.len(), 1);
        assert_eq!(
            receipt.plan.sources[0].id,
            GenerationId::new("roll-a", 1).unwrap()
        );
        assert_eq!(receipt.plan.leaves.len(), 2);
        assert_eq!(receipt.weighted_population, 200);
    }
}
