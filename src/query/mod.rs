//! Filtered and weighted composition of published sketches.

use std::collections::BTreeMap;

use crate::catalog::{Catalog, Dimensions, Generation, GenerationId, GenerationState};
use crate::error::{Error, Result};
use crate::sketch::{target_rank, value_rank_interval};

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
    let aggregate = aggregate(&selected.generations)?;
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
    let (rank_low, rank_high) = value_rank_interval(
        &aggregate.samples,
        chosen,
        aggregate.rank_error,
        aggregate.population,
    )?;
    Ok(QueryOutcome::Value(QuantileReceipt {
        fraction,
        value: chosen,
        target_rank: target,
        rank_low,
        rank_high,
        weighted_population: aggregate.population,
        weighted_rank_error: aggregate.rank_error,
        retained_samples: aggregate.samples.len(),
        catalog_revision: catalog.revision(),
        sources: aggregate.sources,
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
    let aggregate = aggregate(&selected.generations)?;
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

struct Aggregate {
    samples: Vec<(i64, u64)>,
    population: u64,
    rank_error: u64,
    sources: Vec<SourceReceipt>,
}

fn aggregate(generations: &[&Generation]) -> Result<Aggregate> {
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
        sources.push(SourceReceipt {
            id: generation.id().clone(),
            rows: generation.sketch().count(),
            partition_weight: generation.weight(),
            rank_error: generation.sketch().rank_error(),
            k: generation.sketch().k(),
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

    #[test]
    fn weighted_duplicate_block_gets_a_covering_rank_interval() {
        let mut catalog = Catalog::new();
        // Each partition fits inside its capacity (no compaction, zero sketch
        // error), but weights and a repeated value create a wide exact rank
        // block.  The interval must cover the whole block, endpoint-inclusive.
        let dup = GenerationId::new("dup", 1).unwrap();
        let mut dup_dims = Dimensions::new();
        dup_dims.insert("region".into(), "west".into());
        catalog.create(dup.clone(), 64, dup_dims, 3).unwrap();
        let mut dup_values = vec![7i64; 40];
        dup_values.push(100);
        catalog.ingest(&dup, dup_values).unwrap();
        catalog.seal(&dup, &mut NoopCatalogObserver).unwrap();
        catalog.publish(&dup, &mut NoopCatalogObserver).unwrap();

        let tail = GenerationId::new("tail", 1).unwrap();
        let mut tail_dims = Dimensions::new();
        tail_dims.insert("region".into(), "east".into());
        catalog.create(tail.clone(), 64, tail_dims, 1).unwrap();
        catalog.ingest(&tail, 200..210).unwrap();
        catalog.seal(&tail, &mut NoopCatalogObserver).unwrap();
        catalog.publish(&tail, &mut NoopCatalogObserver).unwrap();

        // Weighted population: dup has 41 rows * weight 3 = 123, tail 10.
        let selector = Selector::new().with_equal("region", "west").unwrap();
        let QueryOutcome::Value(receipt) = quantile(&catalog, &selector, 0.5).unwrap() else {
            panic!("expected value");
        };
        assert_eq!(receipt.value, 7);
        assert_eq!(receipt.weighted_population, 123);
        // Value 7 repeats 40 times at weight 3 -> exact ranks 1..=120.
        assert_eq!(receipt.rank_low, 1);
        assert_eq!(receipt.rank_high, 120);
        // The target rank still follows the unified endpoint-inclusive rule.
        assert_eq!(receipt.target_rank, target_rank(123, 0.5));
        assert!(
            receipt.rank_low <= receipt.target_rank && receipt.target_rank <= receipt.rank_high
        );
    }

    #[test]
    fn empty_population_keeps_explicit_empty_outcome() {
        let catalog = Catalog::new();
        assert_eq!(
            quantile(&catalog, &Selector::new(), 0.5).unwrap(),
            QueryOutcome::Empty {
                reason: EmptyReason::NoMatchingPartition,
                catalog_revision: 0
            }
        );
    }
}
