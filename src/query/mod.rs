//! Filtered and weighted composition of published sketches.

use std::collections::BTreeMap;

use crate::catalog::{Catalog, Dimensions, Generation, GenerationId, GenerationState};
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

/// Exact target proportion for a ratio query.  `0.99` and `99/100` both mean
/// exactly ninety-nine hundredths; no binary floating point is involved.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RatioTarget {
    numerator: u64,
    denominator: u64,
}

impl RatioTarget {
    pub fn new(numerator: u64, denominator: u64) -> Result<Self> {
        if denominator == 0 {
            return Err(Error::InvalidInput(
                "ratio target denominator must be positive".into(),
            ));
        }
        if numerator > denominator {
            return Err(Error::InvalidInput(format!(
                "ratio target {numerator}/{denominator} exceeds 1"
            )));
        }
        let divisor = gcd(numerator, denominator);
        Ok(Self {
            numerator: numerator / divisor,
            denominator: denominator / divisor,
        })
    }

    /// Parses `numerator/denominator` or a non-negative decimal such as
    /// `0.99`.  Decimals are interpreted exactly as written.
    pub fn parse(text: &str) -> Result<Self> {
        if let Some((numerator, denominator)) = text.split_once('/') {
            let numerator = parse_ratio_component(numerator, "ratio target numerator")?;
            let denominator = parse_ratio_component(denominator, "ratio target denominator")?;
            return Self::new(numerator, denominator);
        }
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        if whole.is_empty() && fraction.is_empty() {
            return Err(Error::InvalidInput("ratio target is empty".into()));
        }
        if !whole.bytes().all(|byte| byte.is_ascii_digit())
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        {
            return Err(Error::InvalidInput(format!("invalid ratio target: {text}")));
        }
        let scale = 10u64
            .checked_pow(fraction.len() as u32)
            .ok_or_else(|| Error::InvalidInput(format!("ratio target is too precise: {text}")))?;
        let whole = if whole.is_empty() {
            0
        } else {
            parse_ratio_component(whole, "ratio target")?
        };
        let fraction_value = if fraction.is_empty() {
            0
        } else {
            parse_ratio_component(fraction, "ratio target")?
        };
        let numerator = whole
            .checked_mul(scale)
            .and_then(|value| value.checked_add(fraction_value))
            .ok_or_else(|| Error::InvalidInput(format!("ratio target is out of range: {text}")))?;
        Self::new(numerator, scale)
    }

    pub fn numerator(&self) -> u64 {
        self.numerator
    }

    pub fn denominator(&self) -> u64 {
        self.denominator
    }

    /// Smallest count that still reaches the target:
    /// `ceil(population * numerator / denominator)` in wide integer arithmetic.
    pub fn required_count(&self, population: u64) -> u64 {
        let product = population as u128 * self.numerator as u128;
        let denominator = self.denominator as u128;
        ((product + denominator - 1) / denominator) as u64
    }
}

fn gcd(mut left: u64, mut right: u64) -> u64 {
    while right != 0 {
        let remainder = left % right;
        left = right;
        right = remainder;
    }
    left
}

fn parse_ratio_component(text: &str, label: &str) -> Result<u64> {
    text.parse::<u64>()
        .map_err(|_| Error::InvalidInput(format!("invalid {label}: {text}")))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RatioVerdict {
    /// The composed evidence proves the target proportion is reached.
    Met,
    /// The composed evidence proves the target proportion is not reached.
    NotMet,
    /// The read budget was exhausted while the interval still straddled the
    /// required count.
    Uncertain,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RatioEvidence {
    /// Weighted sketch interval for the observations not exceeding the
    /// threshold; no raw rows were read for this source.
    Approximate { low: u64, high: u64 },
    /// Weighted exact count obtained by reading this source's raw rows.
    Exact { count: u64 },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RatioSourceReceipt {
    pub id: GenerationId,
    pub rows: u64,
    pub partition_weight: u32,
    pub evidence: RatioEvidence,
}

#[derive(Debug, Clone, PartialEq)]
pub struct RatioReceipt {
    pub threshold: i64,
    pub target: RatioTarget,
    pub target_count: u64,
    pub verdict: RatioVerdict,
    pub count_low: u64,
    pub count_high: u64,
    pub weighted_population: u64,
    pub raw_reads: u64,
    pub read_budget: u64,
    pub catalog_revision: u64,
    pub sources: Vec<RatioSourceReceipt>,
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

/// Decide whether at least `target` of the weighted population does not exceed
/// `threshold`.  Values equal to the threshold count toward the included
/// population.
///
/// The composed CDF interval answers first: when it proves the target met or
/// missed, `exact_count` is never called.  Only while the interval straddles
/// the required count are raw rows read, for at most `read_budget` sources,
/// widest interval first, each source at most once; the remaining sources keep
/// their approximate intervals.  An exhausted budget reports
/// `RatioVerdict::Uncertain`.  `exact_count` must return the exact number of
/// observations not exceeding the threshold in one selected generation.  All
/// evidence comes from the published generations of one catalog revision, and
/// a population overflow is an error rather than a verdict.
pub fn ratio(
    catalog: &Catalog,
    selector: &Selector,
    threshold: i64,
    target: RatioTarget,
    read_budget: u64,
    mut exact_count: impl FnMut(&GenerationId) -> Result<u64>,
) -> Result<QueryOutcome<RatioReceipt>> {
    let selected = select(catalog, selector)?;
    if selected.generations.is_empty() {
        return Ok(QueryOutcome::Empty {
            reason: selected.empty_reason,
            catalog_revision: catalog.revision(),
        });
    }
    struct SourceBound {
        id: GenerationId,
        rows: u64,
        weight: u32,
        low: u64,
        high: u64,
    }
    let mut bounds = Vec::with_capacity(selected.generations.len());
    let mut population = 0u64;
    for generation in &selected.generations {
        let scale = generation.weight() as u64;
        let source_population = generation
            .sketch()
            .count()
            .checked_mul(scale)
            .ok_or(Error::Overflow("weighted population"))?;
        population = population
            .checked_add(source_population)
            .ok_or(Error::Overflow("weighted population"))?;
        let (low, high) = if generation.sketch().is_empty() {
            (0, 0)
        } else {
            let cdf = generation.sketch().cdf(threshold)?;
            (
                cdf.count_low
                    .checked_mul(scale)
                    .ok_or(Error::Overflow("weighted threshold count"))?,
                cdf.count_high
                    .checked_mul(scale)
                    .ok_or(Error::Overflow("weighted threshold count"))?,
            )
        };
        bounds.push(SourceBound {
            id: generation.id().clone(),
            rows: generation.sketch().count(),
            weight: generation.weight(),
            low,
            high,
        });
    }
    if population == 0 {
        return Ok(QueryOutcome::Empty {
            reason: EmptyReason::MatchingPopulationEmpty,
            catalog_revision: catalog.revision(),
        });
    }
    let target_count = target.required_count(population);
    let mut count_low = bounds.iter().try_fold(0u64, |sum, bound| {
        sum.checked_add(bound.low)
            .ok_or(Error::Overflow("weighted threshold count"))
    })?;
    let mut count_high = bounds.iter().try_fold(0u64, |sum, bound| {
        sum.checked_add(bound.high)
            .ok_or(Error::Overflow("weighted threshold count"))
    })?;

    let mut verdict = ratio_decision(count_low, count_high, target_count);
    let mut exact_counts: Vec<Option<u64>> = vec![None; bounds.len()];
    let mut raw_reads = 0u64;
    if verdict.is_none() {
        // Deterministic refinement: resolving the widest remaining interval
        // first removes the most uncertainty per read spent.
        let mut order: Vec<usize> = (0..bounds.len()).collect();
        order.sort_by(|left, right| {
            let left_width = bounds[*left].high - bounds[*left].low;
            let right_width = bounds[*right].high - bounds[*right].low;
            right_width
                .cmp(&left_width)
                .then_with(|| bounds[*left].id.cmp(&bounds[*right].id))
        });
        for index in order {
            if raw_reads >= read_budget || verdict.is_some() {
                break;
            }
            if bounds[index].high == bounds[index].low {
                continue;
            }
            let count = exact_count(&bounds[index].id)?;
            let weighted = count
                .checked_mul(bounds[index].weight as u64)
                .ok_or(Error::Overflow("weighted exact count"))?;
            raw_reads += 1;
            exact_counts[index] = Some(weighted);
            count_low = count_low
                .checked_sub(bounds[index].low)
                .and_then(|sum| sum.checked_add(weighted))
                .ok_or(Error::Overflow("weighted threshold count"))?;
            count_high = count_high
                .checked_sub(bounds[index].high)
                .and_then(|sum| sum.checked_add(weighted))
                .ok_or(Error::Overflow("weighted threshold count"))?;
            verdict = ratio_decision(count_low, count_high, target_count);
        }
    }
    let sources = bounds
        .iter()
        .zip(&exact_counts)
        .map(|(bound, exact)| RatioSourceReceipt {
            id: bound.id.clone(),
            rows: bound.rows,
            partition_weight: bound.weight,
            evidence: match exact {
                Some(count) => RatioEvidence::Exact { count: *count },
                None => RatioEvidence::Approximate {
                    low: bound.low,
                    high: bound.high,
                },
            },
        })
        .collect();
    Ok(QueryOutcome::Value(RatioReceipt {
        threshold,
        target,
        target_count,
        verdict: verdict.unwrap_or(RatioVerdict::Uncertain),
        count_low,
        count_high,
        weighted_population: population,
        raw_reads,
        read_budget,
        catalog_revision: catalog.revision(),
        sources,
    }))
}

fn ratio_decision(low: u64, high: u64, target_count: u64) -> Option<RatioVerdict> {
    if low >= target_count {
        Some(RatioVerdict::Met)
    } else if high < target_count {
        Some(RatioVerdict::NotMet)
    } else {
        None
    }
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

    fn publish_ratio_source(catalog: &mut Catalog, name: &str, values: &[i64], weight: u32) {
        let id = GenerationId::new(name, 1).unwrap();
        catalog
            .create(id.clone(), 8, Dimensions::new(), weight)
            .unwrap();
        catalog.ingest(&id, values.iter().copied()).unwrap();
        catalog.seal(&id, &mut NoopCatalogObserver).unwrap();
        catalog.publish(&id, &mut NoopCatalogObserver).unwrap();
    }

    fn ratio_value(
        catalog: &Catalog,
        threshold: i64,
        target: RatioTarget,
        budget: u64,
        exact: impl FnMut(&GenerationId) -> Result<u64>,
    ) -> RatioReceipt {
        match ratio(catalog, &Selector::new(), threshold, target, budget, exact).unwrap() {
            QueryOutcome::Value(receipt) => receipt,
            QueryOutcome::Empty { reason, .. } => panic!("expected a ratio value, got {reason:?}"),
        }
    }

    #[test]
    fn ratio_target_parses_decimal_and_ratio_exactly() {
        assert_eq!(
            RatioTarget::parse("0.99").unwrap(),
            RatioTarget::new(99, 100).unwrap()
        );
        assert_eq!(
            RatioTarget::parse("99/100").unwrap(),
            RatioTarget::new(99, 100).unwrap()
        );
        assert_eq!(
            RatioTarget::parse("0.990").unwrap(),
            RatioTarget::new(99, 100).unwrap()
        );
        assert_eq!(RatioTarget::parse("1").unwrap(), RatioTarget::new(1, 1).unwrap());
        assert_eq!(RatioTarget::parse("0").unwrap(), RatioTarget::new(0, 1).unwrap());
        assert_eq!(
            RatioTarget::parse("0.5").unwrap(),
            RatioTarget::new(1, 2).unwrap()
        );
        for invalid in [
            "",
            "1.5",
            "2/1",
            "1/0",
            "abc",
            "0.1.2",
            "-0.5",
            "1/",
            "/2",
            "0.9999999999999999999999",
        ] {
            assert!(
                RatioTarget::parse(invalid).is_err(),
                "expected {invalid:?} to be rejected"
            );
        }
    }

    #[test]
    fn ratio_required_count_is_an_exact_ceiling() {
        let target = RatioTarget::new(99, 100).unwrap();
        assert_eq!(target.required_count(100), 99);
        assert_eq!(target.required_count(101), 100);
        assert_eq!(target.required_count(1), 1);
        assert_eq!(target.required_count(0), 0);
        assert_eq!(RatioTarget::new(1, 2).unwrap().required_count(7), 4);
        assert_eq!(RatioTarget::new(0, 1).unwrap().required_count(u64::MAX), 0);
        assert_eq!(
            RatioTarget::new(1, 1).unwrap().required_count(u64::MAX),
            u64::MAX
        );
        // Wide integer arithmetic keeps the ceiling exact at the extremes.
        assert_eq!(
            RatioTarget::new(u64::MAX - 1, u64::MAX)
                .unwrap()
                .required_count(u64::MAX),
            u64::MAX - 1
        );
    }

    #[test]
    fn ratio_interval_decision_never_reads_raw_rows() {
        let mut catalog = Catalog::new();
        publish_ratio_source(&mut catalog, "low", &[1, 2, 3, 4, 5, 6, 7, 8], 1);
        publish_ratio_source(&mut catalog, "high", &[11, 12, 13, 14, 15, 16, 17, 18], 1);
        let mut forbidden = |_: &GenerationId| -> Result<u64> { panic!("raw rows must not be read") };
        let met = ratio_value(
            &catalog,
            8,
            RatioTarget::new(1, 2).unwrap(),
            0,
            &mut forbidden,
        );
        assert_eq!(met.verdict, RatioVerdict::Met);
        assert_eq!(met.raw_reads, 0);
        assert_eq!((met.count_low, met.count_high), (8, 8));
        assert_eq!(met.weighted_population, 16);
        assert_eq!(met.target_count, 8);
        let mut forbidden = |_: &GenerationId| -> Result<u64> { panic!("raw rows must not be read") };
        let missed = ratio_value(
            &catalog,
            8,
            RatioTarget::new(9, 16).unwrap(),
            16,
            &mut forbidden,
        );
        assert_eq!(missed.verdict, RatioVerdict::NotMet);
        assert_eq!(missed.raw_reads, 0);
    }

    #[test]
    fn ratio_threshold_duplicates_count_toward_included_population() {
        let mut catalog = Catalog::new();
        publish_ratio_source(&mut catalog, "dup", &[5, 5, 5, 5, 5, 5, 5, 10], 1);
        let mut forbidden = |_: &GenerationId| -> Result<u64> { panic!("raw rows must not be read") };
        let met = ratio_value(
            &catalog,
            5,
            RatioTarget::new(7, 8).unwrap(),
            0,
            &mut forbidden,
        );
        assert_eq!(met.verdict, RatioVerdict::Met);
        assert_eq!((met.count_low, met.count_high), (7, 7));
        let mut forbidden = |_: &GenerationId| -> Result<u64> { panic!("raw rows must not be read") };
        let missed = ratio_value(
            &catalog,
            5,
            RatioTarget::new(1, 1).unwrap(),
            0,
            &mut forbidden,
        );
        assert_eq!(missed.verdict, RatioVerdict::NotMet);
    }

    #[test]
    fn ratio_weights_scale_population_and_counts() {
        let mut catalog = Catalog::new();
        publish_ratio_source(&mut catalog, "weighted", &[1, 2, 3, 4, 5, 6, 7, 8], 3);
        let mut forbidden = |_: &GenerationId| -> Result<u64> { panic!("raw rows must not be read") };
        let receipt = ratio_value(
            &catalog,
            4,
            RatioTarget::new(1, 2).unwrap(),
            0,
            &mut forbidden,
        );
        assert_eq!(receipt.weighted_population, 24);
        assert_eq!((receipt.count_low, receipt.count_high), (12, 12));
        assert_eq!(receipt.verdict, RatioVerdict::Met);
    }

    #[test]
    fn ratio_refines_widest_interval_first() {
        let mut catalog = Catalog::new();
        publish_ratio_source(&mut catalog, "exact", &[0, 1, 2, 3, 4, 5, 6, 7], 1);
        publish_ratio_source(&mut catalog, "fuzzy", &(0..16).collect::<Vec<_>>(), 1);
        let exact = |id: &GenerationId| -> Result<u64> {
            Ok(match id.partition.as_str() {
                "exact" => 8,
                "fuzzy" => 8,
                other => panic!("unexpected source {other}"),
            })
        };
        // Population 24; the fuzzy sketch holds the interval 4..12 around its
        // true count 8, so the composed interval 12..20 straddles the 16
        // required by a 2/3 target.
        let receipt = ratio_value(&catalog, 7, RatioTarget::new(2, 3).unwrap(), 1, exact);
        assert_eq!(receipt.verdict, RatioVerdict::Met);
        assert_eq!(receipt.raw_reads, 1);
        assert_eq!((receipt.count_low, receipt.count_high), (16, 16));
        // The zero-width source keeps its approximate evidence; the wide
        // source was resolved exactly.  Each source appears exactly once.
        let evidence: Vec<_> = receipt.sources.iter().map(|source| source.evidence).collect();
        assert_eq!(
            evidence,
            vec![
                RatioEvidence::Approximate { low: 8, high: 8 },
                RatioEvidence::Exact { count: 8 },
            ]
        );
        assert_eq!(receipt.catalog_revision, catalog.revision());
    }

    #[test]
    fn ratio_straddle_spends_budget_and_reports_uncertain() {
        let mut catalog = Catalog::new();
        publish_ratio_source(&mut catalog, "fuzzy-a", &(0..16).collect::<Vec<_>>(), 1);
        publish_ratio_source(&mut catalog, "fuzzy-b", &(0..16).collect::<Vec<_>>(), 1);
        let exact = |id: &GenerationId| -> Result<u64> {
            Ok(match id.partition.as_str() {
                "fuzzy-a" => 8,
                "fuzzy-b" => 8,
                other => panic!("unexpected source {other}"),
            })
        };
        // Both sources hold 4..12 around a true count of 8, so the composed
        // interval 8..24 straddles the 16 required by a 1/2 target.
        let target = RatioTarget::new(1, 2).unwrap();
        let uncertain = ratio_value(&catalog, 7, target, 1, exact);
        assert_eq!(uncertain.verdict, RatioVerdict::Uncertain);
        assert_eq!(uncertain.raw_reads, 1);
        assert_eq!((uncertain.count_low, uncertain.count_high), (12, 20));
        let decided = ratio_value(&catalog, 7, target, 2, exact);
        assert_eq!(decided.verdict, RatioVerdict::Met);
        assert_eq!(decided.raw_reads, 2);
        assert_eq!((decided.count_low, decided.count_high), (16, 16));
        let ids: Vec<_> = decided.sources.iter().map(|source| source.id.clone()).collect();
        assert_eq!(
            ids,
            vec![
                GenerationId::new("fuzzy-a", 1).unwrap(),
                GenerationId::new("fuzzy-b", 1).unwrap()
            ]
        );
        assert!(decided
            .sources
            .iter()
            .all(|source| matches!(source.evidence, RatioEvidence::Exact { .. })));
        // One more required row flips the refined answer.
        let missed = ratio_value(&catalog, 7, RatioTarget::new(17, 32).unwrap(), 2, exact);
        assert_eq!(missed.verdict, RatioVerdict::NotMet);
    }

    #[test]
    fn ratio_empty_outcomes_match_other_queries() {
        let catalog = Catalog::new();
        let mut unreachable = |_: &GenerationId| -> Result<u64> { panic!("no sources to read") };
        assert_eq!(
            ratio(
                &catalog,
                &Selector::new(),
                7,
                RatioTarget::new(1, 2).unwrap(),
                0,
                &mut unreachable
            )
            .unwrap(),
            QueryOutcome::Empty {
                reason: EmptyReason::NoMatchingPartition,
                catalog_revision: 0
            }
        );

        let mut catalog = Catalog::new();
        let id = GenerationId::new("pending", 1).unwrap();
        catalog.create(id, 8, Dimensions::new(), 1).unwrap();
        let mut unreachable = |_: &GenerationId| -> Result<u64> { panic!("no sources to read") };
        assert_eq!(
            ratio(
                &catalog,
                &Selector::new(),
                7,
                RatioTarget::new(1, 2).unwrap(),
                0,
                &mut unreachable
            )
            .unwrap(),
            QueryOutcome::Empty {
                reason: EmptyReason::MatchingGenerationNotPublished,
                catalog_revision: 0
            }
        );

        let mut catalog = Catalog::new();
        publish_ratio_source(&mut catalog, "empty", &[], 1);
        let mut unreachable = |_: &GenerationId| -> Result<u64> { panic!("no sources to read") };
        assert_eq!(
            ratio(
                &catalog,
                &Selector::new(),
                7,
                RatioTarget::new(1, 2).unwrap(),
                0,
                &mut unreachable
            )
            .unwrap(),
            QueryOutcome::Empty {
                reason: EmptyReason::MatchingPopulationEmpty,
                catalog_revision: 1
            }
        );
    }
}
