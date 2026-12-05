//! Exact reference data kept independently from retained sketch samples.
//!
//! Reconciliation never re-derives a selector on its own: it expands the same
//! [`QueryPlan`] the approximate query used, so the exact side reads the same
//! raw leaves, the same integer weights and the same error-bearing sources.
//! Materialized roots exist in the exact store only as provenance markers with
//! no rows of their own; their contribution is always the expanded leaves.

pub mod workload;

use std::collections::BTreeMap;

use crate::catalog::{Dimensions, GenerationId};
use crate::error::{Error, Result};
use crate::query::{CdfReceipt, QuantileReceipt, QueryPlan, Selector};
use crate::sketch::target_rank;

#[derive(Debug, Clone, PartialEq, Eq)]
struct ExactGeneration {
    id: GenerationId,
    dimensions: Dimensions,
    weight: u32,
    values: Vec<i64>,
    sealed: bool,
    published: bool,
    /// Materialized roots carry no raw rows; they are excluded from raw
    /// selector scans and may never appear as an expanded leaf.
    materialized: bool,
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
                materialized: false,
            },
        );
        Ok(())
    }

    /// Register a materialized root in the exact store.  It holds no raw
    /// observations: reconciliation reaches its population through the
    /// flattened leaf plan recorded in the catalog provenance.
    pub fn create_materialized(
        &mut self,
        id: GenerationId,
        dimensions: Dimensions,
        weight: u32,
    ) -> Result<()> {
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
                sealed: true,
                published: true,
                materialized: true,
            },
        );
        Ok(())
    }

    pub fn is_materialized(&self, id: &GenerationId) -> bool {
        self.generations
            .get(id)
            .map(|generation| generation.materialized)
            .unwrap_or(false)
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

    /// Raw selector scan over non-materialized generations only.
    ///
    /// Materialized roots have no rows here, so this path can never reproduce
    /// a query that uses a rollup partition.  Engine reconciliation goes
    /// through [`Self::quantile_plan`] / [`Self::compare_quantile_plan`] so
    /// the exact side follows the same leaf expansion as the sketch side.
    pub fn quantile(&self, selector: &Selector, fraction: f64) -> Result<ExactQuantile> {
        if !fraction.is_finite() || !(0.0..=1.0).contains(&fraction) {
            return Err(Error::InvalidInput(
                "invalid exact quantile fraction".into(),
            ));
        }
        let (mut values, sources) = self.weighted_values(selector)?;
        if values.is_empty() {
            return Err(Error::EmptyPopulation);
        }
        values.sort_unstable();
        let target = target_rank(values.len() as u64, fraction);
        Ok(ExactQuantile {
            value: values[(target - 1) as usize],
            target_rank: target,
            population: values.len() as u64,
            sources,
        })
    }

    pub fn cdf(&self, selector: &Selector, value: i64) -> Result<ExactCdf> {
        let (values, sources) = self.weighted_values(selector)?;
        if values.is_empty() {
            return Err(Error::EmptyPopulation);
        }
        Ok(ExactCdf {
            value,
            count: values
                .iter()
                .filter(|candidate| **candidate <= value)
                .count() as u64,
            population: values.len() as u64,
            sources,
        })
    }

    pub fn compare_quantile(
        &self,
        selector: &Selector,
        approximate: &QuantileReceipt,
    ) -> Result<Comparison> {
        let exact = self.quantile(selector, approximate.fraction)?;
        let approx_sources: Vec<_> = approximate
            .sources
            .iter()
            .map(|source| source.id.clone())
            .collect();
        let status = if exact.population != approximate.weighted_population {
            ContractStatus::PopulationMismatch
        } else if exact.sources != approx_sources {
            ContractStatus::SourceSetMismatch
        } else {
            let (low, high) = self.rank_range(selector, approximate.value)?;
            if high < approximate.rank_low || low > approximate.rank_high {
                ContractStatus::RankOutsidePublishedInterval
            } else {
                ContractStatus::Satisfied
            }
        };
        let (rank_low, rank_high) = self.rank_range(selector, approximate.value)?;
        Ok(Comparison {
            status,
            approximate_value: approximate.value,
            exact_value: exact.value,
            exact_rank_of_approximate_low: rank_low,
            exact_rank_of_approximate_high: rank_high,
            published_rank_low: approximate.rank_low,
            published_rank_high: approximate.rank_high,
            population: exact.population,
        })
    }

    pub fn compare_cdf(
        &self,
        selector: &Selector,
        approximate: &CdfReceipt,
    ) -> Result<ContractStatus> {
        let exact = self.cdf(selector, approximate.value)?;
        if exact.population != approximate.weighted_population {
            return Ok(ContractStatus::PopulationMismatch);
        }
        if exact.count < approximate.count_low || exact.count > approximate.count_high {
            Ok(ContractStatus::RankOutsidePublishedInterval)
        } else {
            Ok(ContractStatus::Satisfied)
        }
    }

    fn rank_range(&self, selector: &Selector, value: i64) -> Result<(u64, u64)> {
        let (mut values, _) = self.weighted_values(selector)?;
        if values.is_empty() {
            return Err(Error::EmptyPopulation);
        }
        values.sort_unstable();
        let lower = values.partition_point(|candidate| *candidate < value) as u64 + 1;
        let upper = values.partition_point(|candidate| *candidate <= value) as u64;
        if lower > upper {
            // A retained approximation can be between exact observations.  Its
            // insertion rank is still a meaningful singleton for comparison.
            Ok((lower, lower))
        } else {
            Ok((lower, upper))
        }
    }

    fn weighted_values(&self, selector: &Selector) -> Result<(Vec<i64>, Vec<GenerationId>)> {
        let mut values = Vec::new();
        let mut sources = Vec::new();
        for id in self.current.values() {
            let generation = self.generations.get(id).unwrap();
            if generation.materialized {
                continue;
            }
            if !selector.matches(&generation.id.partition, &generation.dimensions) {
                continue;
            }
            let extra = generation
                .values
                .len()
                .checked_mul(generation.weight as usize)
                .ok_or(Error::Overflow("exact weighted rows"))?;
            values
                .try_reserve(extra)
                .map_err(|_| Error::Overflow("exact weighted rows"))?;
            for _ in 0..generation.weight {
                values.extend_from_slice(&generation.values);
            }
            sources.push(generation.id.clone());
        }
        sources.sort();
        Ok((values, sources))
    }

    /// Expand a query plan into exact weighted rows.  The leaf ordering,
    /// identities and weights come straight from the approximate side so the
    /// two computations cannot drift apart.
    fn planned_values(&self, plan: &QueryPlan) -> Result<Vec<i64>> {
        let mut values = Vec::new();
        for leaf in &plan.leaves {
            let generation = self
                .generations
                .get(&leaf.id)
                .ok_or_else(|| Error::NotFound(format!("exact {}", leaf.id.display())))?;
            if generation.materialized {
                return Err(Error::StateConflict(format!(
                    "materialized root {} cannot be an exact expansion leaf",
                    leaf.id.display()
                )));
            }
            if generation.weight != leaf.weight {
                return Err(Error::StateConflict(format!(
                    "exact weight {} for {} differs from planned weight {}",
                    generation.weight,
                    leaf.id.display(),
                    leaf.weight
                )));
            }
            let extra = generation
                .values
                .len()
                .checked_mul(generation.weight as usize)
                .ok_or(Error::Overflow("exact weighted rows"))?;
            values
                .try_reserve(extra)
                .map_err(|_| Error::Overflow("exact weighted rows"))?;
            for _ in 0..generation.weight {
                values.extend_from_slice(&generation.values);
            }
        }
        Ok(values)
    }

    /// Assert that the exact store still recognizes every leaf the
    /// approximate receipt was built from at the same catalog revision.
    fn verify_plan(&self, plan: &QueryPlan) -> Result<()> {
        for leaf in &plan.leaves {
            let generation = self
                .generations
                .get(&leaf.id)
                .ok_or_else(|| Error::NotFound(format!("exact {}", leaf.id.display())))?;
            if generation.materialized {
                return Err(Error::StateConflict(format!(
                    "plan leaf {} is a materialized root, not a raw generation",
                    leaf.id.display()
                )));
            }
        }
        Ok(())
    }

    pub fn quantile_plan(&self, plan: &QueryPlan, fraction: f64) -> Result<ExactQuantile> {
        if !fraction.is_finite() || !(0.0..=1.0).contains(&fraction) {
            return Err(Error::InvalidInput(
                "invalid exact quantile fraction".into(),
            ));
        }
        self.verify_plan(plan)?;
        let mut values = self.planned_values(plan)?;
        if values.is_empty() {
            return Err(Error::EmptyPopulation);
        }
        values.sort_unstable();
        let target = target_rank(values.len() as u64, fraction);
        Ok(ExactQuantile {
            value: values[(target - 1) as usize],
            target_rank: target,
            population: values.len() as u64,
            sources: plan.leaf_ids(),
        })
    }

    pub fn cdf_plan(&self, plan: &QueryPlan, value: i64) -> Result<ExactCdf> {
        self.verify_plan(plan)?;
        let values = self.planned_values(plan)?;
        if values.is_empty() {
            return Err(Error::EmptyPopulation);
        }
        Ok(ExactCdf {
            value,
            count: values
                .iter()
                .filter(|candidate| **candidate <= value)
                .count() as u64,
            population: values.len() as u64,
            sources: plan.leaf_ids(),
        })
    }

    pub fn compare_quantile_plan(&self, approximate: &QuantileReceipt) -> Result<Comparison> {
        let plan = &approximate.plan;
        let exact = self.quantile_plan(plan, approximate.fraction)?;
        let approx_leaves = plan.leaf_ids();
        let status = if exact.population != approximate.weighted_population {
            ContractStatus::PopulationMismatch
        } else if exact.sources != approx_leaves {
            ContractStatus::SourceSetMismatch
        } else {
            let (low, high) = self.plan_rank_range(plan, approximate.value)?;
            if high < approximate.rank_low || low > approximate.rank_high {
                ContractStatus::RankOutsidePublishedInterval
            } else {
                ContractStatus::Satisfied
            }
        };
        let (rank_low, rank_high) = self.plan_rank_range(plan, approximate.value)?;
        Ok(Comparison {
            status,
            approximate_value: approximate.value,
            exact_value: exact.value,
            exact_rank_of_approximate_low: rank_low,
            exact_rank_of_approximate_high: rank_high,
            published_rank_low: approximate.rank_low,
            published_rank_high: approximate.rank_high,
            population: exact.population,
        })
    }

    pub fn compare_cdf_plan(&self, approximate: &CdfReceipt) -> Result<ContractStatus> {
        let plan = &approximate.plan;
        let exact = self.cdf_plan(plan, approximate.value)?;
        if exact.population != approximate.weighted_population {
            return Ok(ContractStatus::PopulationMismatch);
        }
        if exact.count < approximate.count_low || exact.count > approximate.count_high {
            Ok(ContractStatus::RankOutsidePublishedInterval)
        } else {
            Ok(ContractStatus::Satisfied)
        }
    }

    fn plan_rank_range(&self, plan: &QueryPlan, value: i64) -> Result<(u64, u64)> {
        let mut values = self.planned_values(plan)?;
        if values.is_empty() {
            return Err(Error::EmptyPopulation);
        }
        values.sort_unstable();
        let lower = values.partition_point(|candidate| *candidate < value) as u64 + 1;
        let upper = values.partition_point(|candidate| *candidate <= value) as u64;
        if lower > upper {
            // A retained approximation can be between exact observations.  Its
            // insertion rank is still a meaningful singleton for comparison.
            Ok((lower, lower))
        } else {
            Ok((lower, upper))
        }
    }

    pub(crate) fn export_rows(
        &self,
    ) -> Vec<(GenerationId, Dimensions, u32, Vec<i64>, bool, bool, bool)> {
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
                    generation.materialized,
                )
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_weighted_quantile_and_cdf() {
        let mut store = ExactStore::new();
        let a = GenerationId::new("a", 1).unwrap();
        let b = GenerationId::new("b", 1).unwrap();
        store.create(a.clone(), Dimensions::new(), 1).unwrap();
        store.create(b.clone(), Dimensions::new(), 3).unwrap();
        store.ingest(&a, [0, 1]).unwrap();
        store.ingest(&b, [100, 101]).unwrap();
        store.seal(&a).unwrap();
        store.seal(&b).unwrap();
        store.publish(&a).unwrap();
        store.publish(&b).unwrap();
        let median = store.quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(median.population, 8);
        assert_eq!(median.value, 100);
        assert_eq!(store.cdf(&Selector::new(), 100).unwrap().count, 5);
    }
}
