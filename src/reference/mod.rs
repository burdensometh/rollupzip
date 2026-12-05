//! Exact reference data kept independently from retained sketch samples.
//!
//! Weighted partitions are never materialized as a replicated multiset.  The
//! exact store keeps each generation's raw rows once and answers quantile, CDF
//! and rank-segment questions over a compact run-length representation whose
//! multiplicity of a value is the sum of that value's row counts multiplied by
//! the containing partition weight.  Every numeric accumulation uses checked
//! arithmetic and runs while the representation is built, so an overflow is
//! reported before any quantile, CDF or comparison result can be returned.

pub mod workload;

use std::collections::BTreeMap;

use crate::catalog::{Dimensions, GenerationId};
use crate::error::{Error, Result};
use crate::query::{CdfReceipt, QuantileReceipt, Selector, SourceReceipt};
use crate::sketch::target_rank;

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExactGeneration {
    id: GenerationId,
    dimensions: Dimensions,
    weight: u32,
    values: Vec<i64>,
    sealed: bool,
    published: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct ExactStore {
    generations: BTreeMap<GenerationId, ExactGeneration>,
    current: BTreeMap<String, GenerationId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExactQuantile {
    pub value: i64,
    pub target_rank: u64,
    pub population: u64,
    pub sources: Vec<GenerationId>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExactCdf {
    pub value: i64,
    pub count: u64,
    pub population: u64,
    pub sources: Vec<GenerationId>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContractStatus {
    Satisfied,
    RankOutsidePublishedInterval,
    PopulationMismatch,
    SourceSetMismatch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Comparison {
    pub status: ContractStatus,
    pub approximate_value: i64,
    pub exact_value: i64,
    pub exact_rank_of_approximate_low: u64,
    pub exact_rank_of_approximate_high: u64,
    pub published_rank_low: u64,
    pub published_rank_high: u64,
    pub population: u64,
}

/// One distinct observed value together with its multiplicity in the weighted
/// multiset.  `runs` is sorted by value and every multiplicity is strictly
/// positive; the run multiplicities sum to `population`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct WeightedRuns {
    runs: Vec<(i64, u64)>,
    population: u64,
    sources: Vec<SourceRow>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SourceRow {
    id: GenerationId,
    weight: u32,
    rows: u64,
}

impl WeightedRuns {
    fn source_ids(&self) -> Vec<GenerationId> {
        self.sources
            .iter()
            .map(|source| source.id.clone())
            .collect()
    }

    /// Value occupying 1-based `rank` in the explicitly replicated, sorted
    /// multiset.  Duplicates keep their full rank span because each run carries
    /// the aggregated multiplicity.
    fn value_at_rank(&self, rank: u64) -> i64 {
        debug_assert!(rank >= 1 && rank <= self.population);
        let mut cumulative = 0u64;
        for (value, multiplicity) in &self.runs {
            cumulative = cumulative.saturating_add(*multiplicity);
            if cumulative >= rank {
                return *value;
            }
        }
        // Unreachable: the runs represent every rank up to `population`.
        self.runs.last().unwrap().0
    }

    /// Number of multiset entries strictly below `value`.
    fn count_below(&self, value: i64) -> u64 {
        let boundary = self
            .runs
            .partition_point(|(candidate, _)| *candidate < value);
        self.runs[..boundary]
            .iter()
            .fold(0u64, |sum, (_, multiplicity)| sum + *multiplicity)
    }

    /// Number of multiset entries less than or equal to `value`.
    fn count_at_most(&self, value: i64) -> u64 {
        let boundary = self
            .runs
            .partition_point(|(candidate, _)| *candidate <= value);
        self.runs[..boundary]
            .iter()
            .fold(0u64, |sum, (_, multiplicity)| sum + *multiplicity)
    }

    /// Closed 1-based rank span of `value` in the replicated multiset.  A value
    /// that is not itself observed gets a singleton insertion rank, matching the
    /// rank an explicit copy would receive.
    fn rank_range(&self, value: i64) -> (u64, u64) {
        let below = self.count_below(value);
        let at_most = self.count_at_most(value);
        let lower = below + 1;
        let upper = at_most;
        if lower > upper {
            (lower, lower)
        } else {
            (lower, upper)
        }
    }
}

impl ExactStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn create(&mut self, id: GenerationId, dimensions: Dimensions, weight: u32) -> Result<()> {
        if weight == 0 {
            return Err(Error::InvalidInput(
                "exact partition weight must be positive".into(),
            ));
        }
        if self.generations.contains_key(&id) {
            return Err(Error::StateConflict(format!(
                "exact generation {} exists",
                id.display()
            )));
        }
        self.generations.insert(
            id.clone(),
            ExactGeneration {
                id,
                dimensions,
                weight,
                values: Vec::new(),
                sealed: false,
                published: false,
            },
        );
        Ok(())
    }

    pub fn ingest(
        &mut self,
        id: &GenerationId,
        values: impl IntoIterator<Item = i64>,
    ) -> Result<u64> {
        let generation = self
            .generations
            .get_mut(id)
            .ok_or_else(|| Error::NotFound(format!("exact {}", id.display())))?;
        if generation.sealed {
            return Err(Error::StateConflict(format!(
                "exact generation {} is sealed",
                id.display()
            )));
        }
        let before = generation.values.len();
        generation.values.extend(values);
        Ok((generation.values.len() - before) as u64)
    }

    pub fn seal(&mut self, id: &GenerationId) -> Result<()> {
        let generation = self
            .generations
            .get_mut(id)
            .ok_or_else(|| Error::NotFound(format!("exact {}", id.display())))?;
        if generation.sealed {
            return Err(Error::StateConflict(format!(
                "exact generation {} already sealed",
                id.display()
            )));
        }
        generation.sealed = true;
        Ok(())
    }

    pub fn publish(&mut self, id: &GenerationId) -> Result<()> {
        let generation = self
            .generations
            .get(id)
            .ok_or_else(|| Error::NotFound(format!("exact {}", id.display())))?;
        if !generation.sealed || generation.published {
            return Err(Error::StateConflict(format!(
                "exact generation {} cannot publish",
                id.display()
            )));
        }
        if let Some(previous) = self.current.get(&id.partition).cloned() {
            if previous.generation >= id.generation {
                return Err(Error::StateConflict(
                    "exact generations are not monotonic".into(),
                ));
            }
            self.generations.get_mut(&previous).unwrap().published = false;
        }
        self.generations.get_mut(id).unwrap().published = true;
        self.current.insert(id.partition.clone(), id.clone());
        Ok(())
    }

    pub fn quantile(&self, selector: &Selector, fraction: f64) -> Result<ExactQuantile> {
        if !fraction.is_finite() || !(0.0..=1.0).contains(&fraction) {
            return Err(Error::InvalidInput(
                "invalid exact quantile fraction".into(),
            ));
        }
        let runs = self.weighted_runs(selector)?;
        if runs.population == 0 {
            return Err(Error::EmptyPopulation);
        }
        Ok(quantile_from_runs(&runs, fraction))
    }

    pub fn cdf(&self, selector: &Selector, value: i64) -> Result<ExactCdf> {
        let runs = self.weighted_runs(selector)?;
        if runs.population == 0 {
            return Err(Error::EmptyPopulation);
        }
        Ok(cdf_from_runs(&runs, value))
    }

    pub fn compare_quantile(
        &self,
        selector: &Selector,
        approximate: &QuantileReceipt,
    ) -> Result<Comparison> {
        // The run representation is built first: every weighted accumulation is
        // checked there, so an overflow aborts the comparison before any rank or
        // value result is produced.
        let runs = self.weighted_runs(selector)?;
        if runs.population == 0 {
            return Err(Error::EmptyPopulation);
        }
        let exact = quantile_from_runs(&runs, approximate.fraction);
        let (rank_low, rank_high) = runs.rank_range(approximate.value);
        let status = if runs.population != approximate.weighted_population {
            ContractStatus::PopulationMismatch
        } else if !sources_align(&runs, &approximate.sources) {
            ContractStatus::SourceSetMismatch
        } else if rank_high < approximate.rank_low || rank_low > approximate.rank_high {
            ContractStatus::RankOutsidePublishedInterval
        } else {
            ContractStatus::Satisfied
        };
        Ok(Comparison {
            status,
            approximate_value: approximate.value,
            exact_value: exact.value,
            exact_rank_of_approximate_low: rank_low,
            exact_rank_of_approximate_high: rank_high,
            published_rank_low: approximate.rank_low,
            published_rank_high: approximate.rank_high,
            population: runs.population,
        })
    }

    pub fn compare_cdf(
        &self,
        selector: &Selector,
        approximate: &CdfReceipt,
    ) -> Result<ContractStatus> {
        // Build first so an overflow surfaces before any comparison verdict.
        let runs = self.weighted_runs(selector)?;
        if runs.population == 0 {
            return Err(Error::EmptyPopulation);
        }
        let exact = cdf_from_runs(&runs, approximate.value);
        if runs.population != approximate.weighted_population {
            return Ok(ContractStatus::PopulationMismatch);
        }
        if !sources_align(&runs, &approximate.sources) {
            return Ok(ContractStatus::SourceSetMismatch);
        }
        if exact.count < approximate.count_low || exact.count > approximate.count_high {
            Ok(ContractStatus::RankOutsidePublishedInterval)
        } else {
            Ok(ContractStatus::Satisfied)
        }
    }

    /// Build the compact weighted multiset for every current published
    /// generation matching `selector`.  No row is ever replicated: raw values
    /// contribute once per generation and the partition weight is applied to
    /// their multiplicity.  All arithmetic that could overflow the explicit
    /// multiset's row count is checked here, before a query can compare ranks.
    fn weighted_runs(&self, selector: &Selector) -> Result<WeightedRuns> {
        let mut selected: Vec<&ExactGeneration> = self
            .current
            .values()
            .map(|id| self.generations.get(id).unwrap())
            .filter(|generation| selector.matches(&generation.id.partition, &generation.dimensions))
            .collect();
        selected.sort_by(|left, right| left.id.cmp(&right.id));

        let mut entries: Vec<(i64, u64)> = Vec::new();
        let mut sources = Vec::with_capacity(selected.len());
        let mut population = 0u64;
        for generation in selected {
            let rows = u64::try_from(generation.values.len())
                .map_err(|_| Error::Overflow("exact row count"))?;
            let contribution = weighted_contribution(rows, generation.weight)?;
            population = population
                .checked_add(contribution)
                .ok_or(Error::Overflow("exact weighted rows"))?;
            for (value, occurrences) in run_lengths(&generation.values) {
                let multiplicity = weighted_contribution(occurrences, generation.weight)?;
                entries.push((value, multiplicity));
            }
            sources.push(SourceRow {
                id: generation.id.clone(),
                weight: generation.weight,
                rows,
            });
        }

        entries.sort_unstable_by_key(|(value, _)| *value);
        let runs = merge_runs(entries)?;
        Ok(WeightedRuns {
            runs,
            population,
            sources,
        })
    }

    pub(crate) fn export_rows(&self) -> Vec<(GenerationId, Dimensions, u32, Vec<i64>, bool, bool)> {
        self.generations
            .values()
            .map(|generation| {
                (
                    generation.id.clone(),
                    generation.dimensions.clone(),
                    generation.weight,
                    generation.values.clone(),
                    generation.sealed,
                    generation.published,
                )
            })
            .collect()
    }
}

/// Multiply a row count by a partition weight, rejecting any product that the
/// explicit replicated multiset could not have represented either.
fn weighted_contribution(rows: u64, weight: u32) -> Result<u64> {
    rows.checked_mul(weight as u64)
        .ok_or(Error::Overflow("exact weighted rows"))
}

/// Compress raw rows into sorted `(value, occurrences)` runs without allocating
/// a per-row weight-folded copy.  The input slice is never modified: a sorted
/// copy is built first.
fn run_lengths(values: &[i64]) -> Vec<(i64, u64)> {
    if values.is_empty() {
        return Vec::new();
    }
    let mut sorted: Vec<i64> = values.to_vec();
    sorted.sort_unstable();
    let mut runs: Vec<(i64, u64)> = Vec::new();
    for value in sorted {
        match runs.last_mut() {
            Some((last, occurrences)) if *last == value => {
                *occurrences = occurrences
                    .checked_add(1)
                    .expect("row count below u64::MAX");
            }
            _ => runs.push((value, 1)),
        }
    }
    runs
}

/// Merge value-sorted runs so each distinct value appears exactly once with the
/// sum of its per-generation weighted multiplicities.  Adjacent duplicates are
/// compacted in place.
fn merge_runs(entries: Vec<(i64, u64)>) -> Result<Vec<(i64, u64)>> {
    let mut entries = entries;
    let mut write = 0usize;
    for read in 0..entries.len() {
        if write > 0 && entries[write - 1].0 == entries[read].0 {
            let combined = entries[write - 1]
                .1
                .checked_add(entries[read].1)
                .ok_or(Error::Overflow("exact weighted multiplicity"))?;
            entries[write - 1].1 = combined;
        } else {
            entries[write] = entries[read];
            write += 1;
        }
    }
    entries.truncate(write);
    Ok(entries)
}

fn quantile_from_runs(runs: &WeightedRuns, fraction: f64) -> ExactQuantile {
    let target = target_rank(runs.population, fraction);
    ExactQuantile {
        value: runs.value_at_rank(target),
        target_rank: target,
        population: runs.population,
        sources: runs.source_ids(),
    }
}

fn cdf_from_runs(runs: &WeightedRuns, value: i64) -> ExactCdf {
    ExactCdf {
        value,
        count: runs.count_at_most(value),
        population: runs.population,
        sources: runs.source_ids(),
    }
}

/// The approximate receipt must name the same generations in the same order,
/// with the same partition weight and the same unweighted row counts, item by
/// item, as the exact store's selected sources.
fn sources_align(runs: &WeightedRuns, approximate: &[SourceReceipt]) -> bool {
    if runs.sources.len() != approximate.len() {
        return false;
    }
    runs.sources
        .iter()
        .zip(approximate.iter())
        .all(|(exact, receipt)| {
            exact.id == receipt.id
                && exact.weight == receipt.partition_weight
                && exact.rows == receipt.rows
        })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, GenerationId, NoopCatalogObserver};

    fn publish_exact(
        store: &mut ExactStore,
        name: &str,
        values: &[i64],
        weight: u32,
        dimensions: Dimensions,
    ) -> GenerationId {
        let id = GenerationId::new(name, 1).unwrap();
        store.create(id.clone(), dimensions, weight).unwrap();
        store.ingest(&id, values.iter().copied()).unwrap();
        store.seal(&id).unwrap();
        store.publish(&id).unwrap();
        id
    }

    /// Reference oracle that explicitly replicates the weighted multiset, the
    /// behavior the production code must match without paying its memory cost.
    fn explicit_multiset(store: &ExactStore, selector: &Selector) -> (Vec<i64>, Vec<GenerationId>) {
        let mut values = Vec::new();
        let mut sources: Vec<GenerationId> = store
            .current
            .values()
            .map(|id| store.generations.get(id).unwrap())
            .filter(|generation| selector.matches(&generation.id.partition, &generation.dimensions))
            .map(|generation| {
                for _ in 0..generation.weight {
                    values.extend_from_slice(&generation.values);
                }
                generation.id.clone()
            })
            .collect();
        values.sort_unstable();
        sources.sort();
        (values, sources)
    }

    #[test]
    fn exact_weighted_quantile_and_cdf() {
        let mut store = ExactStore::new();
        publish_exact(&mut store, "a", &[0, 1], 1, Dimensions::new());
        publish_exact(&mut store, "b", &[100, 101], 3, Dimensions::new());
        let median = store.quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(median.population, 8);
        assert_eq!(median.value, 100);
        assert_eq!(store.cdf(&Selector::new(), 100).unwrap().count, 5);
    }

    #[test]
    fn compact_runs_match_explicit_replication() {
        let mut store = ExactStore::new();
        let mut west = Dimensions::new();
        west.insert("region".into(), "west".into());
        let mut east = Dimensions::new();
        east.insert("region".into(), "east".into());
        // Duplicate-heavy values inside and across differently weighted
        // generations exercise the merged rank spans.
        publish_exact(&mut store, "west-a", &[0, 0, 0, 4, 4, 8], 1, west.clone());
        publish_exact(&mut store, "west-b", &[4, 4, 4, 8, 9, 10], 4, west.clone());
        publish_exact(&mut store, "east", &[100, 100, 200], 2, east.clone());

        for selector in [
            Selector::new(),
            Selector::new().with_equal("region", "west").unwrap(),
            Selector::new().with_equal("region", "east").unwrap(),
        ] {
            let runs = store.weighted_runs(&selector).unwrap();
            let (explicit, sources) = explicit_multiset(&store, &selector);
            assert_eq!(runs.population as usize, explicit.len());
            assert_eq!(runs.source_ids(), sources);
            // Run multiplicities reconstruct the replicated multiset exactly.
            let expanded: Vec<i64> = runs
                .runs
                .iter()
                .flat_map(|(value, multiplicity)| {
                    std::iter::repeat(*value).take(*multiplicity as usize)
                })
                .collect();
            assert_eq!(expanded, explicit);

            for fraction in [0.0, 0.1, 0.25, 0.5, 0.75, 0.9, 1.0] {
                let exact = store.quantile(&selector, fraction).unwrap();
                let target = target_rank(explicit.len() as u64, fraction);
                assert_eq!(exact.value, explicit[(target - 1) as usize]);
                assert_eq!(exact.target_rank, target);
                assert_eq!(exact.population, explicit.len() as u64);
            }
            for value in [-10, 0, 3, 4, 7, 8, 10, 50, 100, 200, 201] {
                let exact = store.cdf(&selector, value).unwrap();
                let expected = explicit
                    .iter()
                    .filter(|candidate| **candidate <= value)
                    .count();
                assert_eq!(exact.count as usize, expected);
                let (low, high) = runs.rank_range(value);
                let expected_low =
                    explicit.partition_point(|candidate| *candidate < value) as u64 + 1;
                let expected_upper =
                    explicit.partition_point(|candidate| *candidate <= value) as u64;
                if expected_low > expected_upper {
                    assert_eq!((low, high), (expected_low, expected_low));
                } else {
                    assert_eq!((low, high), (expected_low, expected_upper));
                }
            }
        }
    }

    #[test]
    fn huge_weight_does_not_expand_the_multiset() {
        // The old implementation tried to reserve rows * weight slots, which is
        // gigabytes here and made the exact reference unusable for large
        // weights.  The run representation stays proportional to raw rows.
        let mut store = ExactStore::new();
        let rows: Vec<i64> = (0..10).collect();
        publish_exact(&mut store, "heavy", &rows, u32::MAX, Dimensions::new());
        let runs = store.weighted_runs(&Selector::new()).unwrap();
        assert_eq!(runs.runs.len(), rows.len());
        assert_eq!(runs.population, (rows.len() as u64) * (u32::MAX as u64));
        let median = store.quantile(&Selector::new(), 0.5).unwrap();
        let target = target_rank(runs.population, 0.5);
        assert_eq!(median.value, runs.value_at_rank(target));
        assert_eq!(
            store.cdf(&Selector::new(), 4).unwrap().count,
            5u64 * u32::MAX as u64
        );
        let (low, high) = runs.rank_range(4);
        assert_eq!(low, 4u64 * u32::MAX as u64 + 1);
        assert_eq!(high, 5u64 * u32::MAX as u64);
    }

    #[test]
    fn overflow_is_reported_before_any_comparison() {
        // Saturate one generation's contribution so the total weighted
        // population cannot fit in u64.
        assert_eq!(
            weighted_contribution(u64::MAX, 2),
            Err(Error::Overflow("exact weighted rows"))
        );
        // Multiplicity merging catches the same condition across generations.
        assert_eq!(
            merge_runs(vec![(1, u64::MAX), (1, 1)]),
            Err(Error::Overflow("exact weighted multiplicity"))
        );
        assert_eq!(
            merge_runs(vec![(1, u64::MAX), (2, 1)]).unwrap(),
            vec![(1, u64::MAX), (2, 1)]
        );
    }

    #[test]
    fn randomized_runs_always_equal_the_replicated_oracle() {
        // Deterministic xorshift stream: many small generations with varied
        // weights, duplicate-heavy value ranges and selectors, all checked
        // against an explicitly replicated multiset oracle.
        let mut state = 0x1234_5678_9abc_def0u64;
        let mut next = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };
        let mut store = ExactStore::new();
        let mut partitions = Vec::new();
        for partition in 0..12u64 {
            let name = format!("p{partition:02}");
            let row_count = (next() % 40) as usize + 1;
            let weight = (next() % 7) as u32 + 1;
            let span = (next() % 6) as i64 + 1;
            let values: Vec<i64> = (0..row_count)
                .map(|_| (next() as i64).rem_euclid(span) - 2)
                .collect();
            let mut dimensions = Dimensions::new();
            let region = format!("r{}", partition % 3);
            dimensions.insert("region".into(), region.clone());
            publish_exact(&mut store, &name, &values, weight, dimensions);
            partitions.push((name, region));
        }

        let selectors: Vec<Selector> = std::iter::once(Selector::new())
            .chain((0..3).map(|r| {
                Selector::new()
                    .with_equal("region", format!("r{r}"))
                    .unwrap()
            }))
            .collect();
        for selector in selectors {
            let runs = store.weighted_runs(&selector).unwrap();
            let (explicit, sources) = explicit_multiset(&store, &selector);
            assert_eq!(runs.population as usize, explicit.len());
            assert_eq!(runs.source_ids(), sources);
            let expanded: Vec<i64> = runs
                .runs
                .iter()
                .flat_map(|(value, multiplicity)| {
                    std::iter::repeat(*value).take(*multiplicity as usize)
                })
                .collect();
            assert_eq!(expanded, explicit);
            if explicit.is_empty() {
                assert!(matches!(
                    store.quantile(&selector, 0.5),
                    Err(Error::EmptyPopulation)
                ));
                continue;
            }
            for fraction in [0.0, 0.33, 0.5, 0.77, 1.0] {
                let exact = store.quantile(&selector, fraction).unwrap();
                let target = target_rank(explicit.len() as u64, fraction);
                assert_eq!(exact.value, explicit[(target - 1) as usize]);
                assert_eq!(exact.population, explicit.len() as u64);
            }
            let probe = explicit[explicit.len() / 2];
            assert_eq!(
                store.cdf(&selector, probe).unwrap().count as usize,
                explicit
                    .iter()
                    .filter(|candidate| **candidate <= probe)
                    .count()
            );
            let (low, high) = runs.rank_range(probe);
            let expected_low = explicit.partition_point(|candidate| *candidate < probe) as u64 + 1;
            let expected_high = explicit.partition_point(|candidate| *candidate <= probe) as u64;
            assert!(low <= expected_high && high >= expected_low);
            assert_eq!(low, expected_low);
            assert_eq!(high, expected_high);
        }
    }

    #[test]
    fn comparison_checks_sources_and_weights_item_by_item() {
        // Drive both stores through the catalog so an approximate receipt and
        // the exact reference share one ingestion path.
        let mut catalog = Catalog::new();
        let mut store = ExactStore::new();
        let id = GenerationId::new("p", 1).unwrap();
        catalog
            .create(id.clone(), 16, Dimensions::new(), 3)
            .unwrap();
        store.create(id.clone(), Dimensions::new(), 3).unwrap();
        catalog.ingest(&id, 0..12).unwrap();
        store.ingest(&id, (0..12).into_iter()).unwrap();
        catalog.seal(&id, &mut NoopCatalogObserver).unwrap();
        store.seal(&id).unwrap();
        catalog.publish(&id, &mut NoopCatalogObserver).unwrap();
        store.publish(&id).unwrap();

        let selector = Selector::new();
        let receipt = match crate::query::quantile(&catalog, &selector, 0.5).unwrap() {
            crate::query::QueryOutcome::Value(receipt) => receipt,
            crate::query::QueryOutcome::Empty { .. } => panic!("expected value"),
        };
        assert_eq!(
            store.compare_quantile(&selector, &receipt).unwrap().status,
            ContractStatus::Satisfied
        );

        // A tampered partition weight breaks item-by-item alignment even though
        // the value and rank interval would otherwise be plausible.
        let mut tampered = receipt.clone();
        tampered.sources[0].partition_weight = 4;
        assert_eq!(
            store.compare_quantile(&selector, &tampered).unwrap().status,
            ContractStatus::SourceSetMismatch
        );

        // A dropped source and a row-count disagreement are mismatches too.
        let mut dropped = receipt.clone();
        dropped.sources.clear();
        assert_eq!(
            store.compare_quantile(&selector, &dropped).unwrap().status,
            ContractStatus::SourceSetMismatch
        );
        let mut wrong_rows = receipt.clone();
        wrong_rows.sources[0].rows += 1;
        assert_eq!(
            store
                .compare_quantile(&selector, &wrong_rows)
                .unwrap()
                .status,
            ContractStatus::SourceSetMismatch
        );

        // CDF comparisons enforce the same alignment contract.
        let cdf_receipt = match crate::query::cdf(&catalog, &selector, 5).unwrap() {
            crate::query::QueryOutcome::Value(receipt) => receipt,
            crate::query::QueryOutcome::Empty { .. } => panic!("expected value"),
        };
        assert_eq!(
            store.compare_cdf(&selector, &cdf_receipt).unwrap(),
            ContractStatus::Satisfied
        );
        let mut cdf_tampered = cdf_receipt.clone();
        cdf_tampered.sources[0].partition_weight = 9;
        assert_eq!(
            store.compare_cdf(&selector, &cdf_tampered).unwrap(),
            ContractStatus::SourceSetMismatch
        );
    }
}
