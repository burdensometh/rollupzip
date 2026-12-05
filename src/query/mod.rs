//! Filtered and weighted composition of published sketches.
//!
//! Ordinary queries re-resolve selectors against the *current* published
//! generations at execution time.  [`snapshot::SelectionSnapshot`] instead
//! freezes the exact source set (catalog revision + `partition@generation`
//! codes + per-generation weights), so a later publication can never mix a
//! new batch into an already planned selection.

pub mod snapshot;

pub use snapshot::{
    cdf_snapshot, cdf_snapshot_strict, quantile_snapshot, quantile_snapshot_strict, FrozenSource,
    SelectionSnapshot, SnapshotFreshness, SnapshotPolicy,
};

use std::collections::BTreeMap;

use crate::catalog::{Catalog, Dimensions, Generation, GenerationId, GenerationState};
use crate::error::{Error, Result};
use crate::sketch::{target_rank, Sketch};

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
    let aggregate = aggregate_generations(&selected.generations)?;
    if aggregate.population == 0 {
        return Ok(QueryOutcome::Empty {
            reason: EmptyReason::MatchingPopulationEmpty,
            catalog_revision: catalog.revision(),
        });
    }
    let receipt = build_quantile_receipt(fraction, &aggregate, catalog.revision())?;
    Ok(QueryOutcome::Value(receipt))
}

pub fn cdf(catalog: &Catalog, selector: &Selector, value: i64) -> Result<QueryOutcome<CdfReceipt>> {
    let selected = select(catalog, selector)?;
    if selected.generations.is_empty() {
        return Ok(QueryOutcome::Empty {
            reason: selected.empty_reason,
            catalog_revision: catalog.revision(),
        });
    }
    let aggregate = aggregate_generations(&selected.generations)?;
    if aggregate.population == 0 {
        return Ok(QueryOutcome::Empty {
            reason: EmptyReason::MatchingPopulationEmpty,
            catalog_revision: catalog.revision(),
        });
    }
    let receipt = build_cdf_receipt(value, &aggregate, catalog.revision())?;
    Ok(QueryOutcome::Value(receipt))
}

/// Build the quantile receipt from an already aggregated source set.  The rank
/// walk and interval clamping are shared by live queries and pinned snapshot
/// execution so both paths compute identical numbers for identical sources.
fn build_quantile_receipt(
    fraction: f64,
    aggregate: &Aggregate,
    revision: u64,
) -> Result<QuantileReceipt> {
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
    Ok(QuantileReceipt {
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
        catalog_revision: revision,
        sources: aggregate.sources.clone(),
    })
}

/// Build the CDF receipt from an already aggregated source set.
fn build_cdf_receipt(value: i64, aggregate: &Aggregate, revision: u64) -> Result<CdfReceipt> {
    let estimate = aggregate.samples.iter().try_fold(0u64, |sum, sample| {
        if sample.0 <= value {
            sum.checked_add(sample.1)
                .ok_or(Error::Overflow("weighted CDF"))
        } else {
            Ok(sum)
        }
    })?;
    Ok(CdfReceipt {
        value,
        estimated_count: estimate,
        count_low: estimate.saturating_sub(aggregate.rank_error),
        count_high: estimate
            .saturating_add(aggregate.rank_error)
            .min(aggregate.population),
        weighted_population: aggregate.population,
        weighted_rank_error: aggregate.rank_error,
        catalog_revision: revision,
        sources: aggregate.sources.clone(),
    })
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

struct Aggregate {
    samples: Vec<(i64, u64)>,
    population: u64,
    rank_error: u64,
    sources: Vec<SourceReceipt>,
}

/// One weighted source entering a composition.  Live queries supply the
/// generation's current weight; snapshot execution supplies the weight frozen
/// in the selection binding, so a later weight change on a new release cannot
/// alter a pinned result.
struct AggregateEntry<'a> {
    id: &'a GenerationId,
    sketch: &'a Sketch,
    weight: u32,
}

fn aggregate_generations(generations: &[&Generation]) -> Result<Aggregate> {
    let entries: Vec<AggregateEntry<'_>> = generations
        .iter()
        .map(|generation| AggregateEntry {
            id: generation.id(),
            sketch: generation.sketch(),
            weight: generation.weight(),
        })
        .collect();
    aggregate(&entries)
}

fn aggregate(entries: &[AggregateEntry<'_>]) -> Result<Aggregate> {
    let retained: usize = entries
        .iter()
        .map(|entry| entry.sketch.retained_len())
        .sum();
    let mut samples = Vec::with_capacity(retained);
    let mut population = 0u64;
    let mut rank_error = 0u64;
    let mut sources = Vec::with_capacity(entries.len());
    for entry in entries {
        let scale = entry.weight as u64;
        let source_population = entry
            .sketch
            .count()
            .checked_mul(scale)
            .ok_or(Error::Overflow("weighted population"))?;
        population = population
            .checked_add(source_population)
            .ok_or(Error::Overflow("weighted population"))?;
        let source_error = entry
            .sketch
            .rank_error()
            .checked_mul(scale)
            .ok_or(Error::Overflow("weighted rank error"))?;
        rank_error = rank_error
            .checked_add(source_error)
            .ok_or(Error::Overflow("weighted rank error"))?;
        for (value, weight) in entry.sketch.weighted_samples()? {
            samples.push((
                value,
                weight
                    .checked_mul(scale)
                    .ok_or(Error::Overflow("weighted sample"))?,
            ));
        }
        sources.push(SourceReceipt {
            id: entry.id.clone(),
            rows: entry.sketch.count(),
            partition_weight: entry.weight,
            rank_error: entry.sketch.rank_error(),
            k: entry.sketch.k(),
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
    use crate::catalog::{Catalog, Dimensions, GenerationId, NoopCatalogObserver};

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
}
