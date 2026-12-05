//! Deterministic compactor sketch.
//!
//! A retained item at level `L` represents `2^L` input rows.  When a level
//! exceeds its capacity, adjacent sorted pairs are represented by alternating
//! members and promoted.  Every promoted pair contributes one level weight to
//! the conservative rank-error budget.  The bound is intentionally simple and
//! auditable; callers never have to interpret a statistical confidence level.

use crate::error::{Error, Result};

pub const MIN_K: usize = 8;
pub const MAX_K: usize = 65_536;
pub const MAX_LEVELS: usize = 63;

#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Quantile {
    pub fraction: f64,
    pub value: i64,
    pub target_rank: u64,
    pub rank_low: u64,
    pub rank_high: u64,
    pub population: u64,
    pub retained: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Cdf {
    pub value: i64,
    pub estimated_count: u64,
    pub count_low: u64,
    pub count_high: u64,
    pub population: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LevelSummary {
    pub level: usize,
    pub weight: u64,
    pub retained: usize,
    pub compactions: u64,
    pub min: Option<i64>,
    pub max: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Sketch {
    k: usize,
    count: u64,
    rank_error: u64,
    levels: Vec<Vec<i64>>,
    compactions: Vec<u64>,
}

impl Sketch {
    pub fn new(k: usize) -> Result<Self> {
        validate_k(k)?;
        Ok(Self {
            k,
            count: 0,
            rank_error: 0,
            levels: vec![Vec::new()],
            compactions: vec![0],
        })
    }

    pub fn from_values(k: usize, values: impl IntoIterator<Item = i64>) -> Result<Self> {
        let mut sketch = Self::new(k)?;
        for value in values {
            sketch.insert(value)?;
        }
        Ok(sketch)
    }

    pub fn k(&self) -> usize {
        self.k
    }

    pub fn count(&self) -> u64 {
        self.count
    }

    pub fn is_empty(&self) -> bool {
        self.count == 0
    }

    /// Clamped rank-error bound used when emitting query intervals.  Use
    /// [`Sketch::raw_rank_error`] for the full accumulated budget, which is the
    /// quantity that must never shrink across a merge.
    pub fn rank_error(&self) -> u64 {
        self.rank_error.min(self.count)
    }

    /// Full accumulated rank-error budget without clamping to the population.
    /// Every compaction contributes `pairs * 2^level` and every merge adds both
    /// child budgets before contributing its own compactions, so a parent's raw
    /// error is always at least the sum of the actual child contributions.
    pub fn raw_rank_error(&self) -> u64 {
        self.rank_error
    }

    pub fn retained_len(&self) -> usize {
        self.levels.iter().map(Vec::len).sum()
    }

    pub fn level_count(&self) -> usize {
        self.levels.len()
    }

    pub fn insert(&mut self, value: i64) -> Result<()> {
        self.count = self
            .count
            .checked_add(1)
            .ok_or(Error::Overflow("row count"))?;
        self.levels[0].push(value);
        self.compact_from(0)
    }

    pub fn insert_many(&mut self, values: impl IntoIterator<Item = i64>) -> Result<u64> {
        let before = self.count;
        for value in values {
            self.insert(value)?;
        }
        Ok(self.count - before)
    }

    pub fn quantile(&self, fraction: f64) -> Result<Quantile> {
        validate_fraction(fraction)?;
        if self.count == 0 {
            return Err(Error::EmptyPopulation);
        }
        let target = target_rank(self.count, fraction);
        let mut samples = self.weighted_samples()?;
        samples.sort_unstable_by_key(|sample| sample.0);
        let mut cumulative = 0u64;
        let mut chosen = samples.last().map(|s| s.0).ok_or(Error::EmptyPopulation)?;
        for (value, weight) in samples.iter().copied() {
            cumulative = cumulative
                .checked_add(weight)
                .ok_or(Error::Overflow("sample rank"))?;
            if cumulative >= target {
                chosen = value;
                break;
            }
        }
        let error = self.rank_error();
        Ok(Quantile {
            fraction,
            value: chosen,
            target_rank: target,
            rank_low: target.saturating_sub(error).max(1),
            rank_high: target.saturating_add(error).min(self.count),
            population: self.count,
            retained: self.retained_len(),
        })
    }

    pub fn cdf(&self, value: i64) -> Result<Cdf> {
        if self.count == 0 {
            return Err(Error::EmptyPopulation);
        }
        let estimated = self
            .weighted_samples()?
            .into_iter()
            .try_fold(0u64, |sum, item| {
                if item.0 <= value {
                    sum.checked_add(item.1).ok_or(Error::Overflow("CDF count"))
                } else {
                    Ok(sum)
                }
            })?;
        let error = self.rank_error();
        Ok(Cdf {
            value,
            estimated_count: estimated,
            count_low: estimated.saturating_sub(error),
            count_high: estimated.saturating_add(error).min(self.count),
            population: self.count,
        })
    }

    pub fn summaries(&self) -> Vec<LevelSummary> {
        self.levels
            .iter()
            .enumerate()
            .map(|(level, values)| {
                let mut sorted = values.clone();
                sorted.sort_unstable();
                LevelSummary {
                    level,
                    weight: level_weight(level).unwrap_or(u64::MAX),
                    retained: values.len(),
                    compactions: self.compactions.get(level).copied().unwrap_or(0),
                    min: sorted.first().copied(),
                    max: sorted.last().copied(),
                }
            })
            .collect()
    }

    pub fn weighted_samples(&self) -> Result<Vec<(i64, u64)>> {
        let mut result = Vec::with_capacity(self.retained_len());
        for (level, values) in self.levels.iter().enumerate() {
            let weight = level_weight(level)?;
            result.extend(values.iter().copied().map(|value| (value, weight)));
        }
        Ok(result)
    }

    /// Reduce capacity without pretending the prior approximation loss did not
    /// happen.  No operation may increase capacity through this method.
    pub fn downsample(&mut self, new_k: usize) -> Result<()> {
        validate_k(new_k)?;
        if new_k > self.k {
            return Err(Error::InvalidInput(format!(
                "cannot increase sketch capacity from {} to {new_k}",
                self.k
            )));
        }
        self.k = new_k;
        self.compact_from(0)
    }

    /// Merge two sketches at the least precise of their own capacities.
    pub fn merge(&self, other: &Self) -> Result<Self> {
        self.merge_at(self.k.min(other.k), other)
    }

    /// Merge two sketches at an externally negotiated capacity, which may be
    /// lower than either child's own k when another tenant elsewhere in the
    /// tree dictates the global floor.  The child sketches are never mutated.
    /// The result's raw rank-error budget is at least the sum of the two child
    /// budgets (their actual accumulated contribution), plus whatever the
    /// downsampling and merge compactions add on top.
    pub fn merge_at(&self, target_k: usize, other: &Self) -> Result<Self> {
        validate_k(target_k)?;
        if target_k > self.k || target_k > other.k {
            return Err(Error::InvalidInput(format!(
                "merge capacity {target_k} exceeds a child capacity ({}, {})",
                self.k, other.k
            )));
        }
        let child_contribution = self
            .rank_error
            .checked_add(other.rank_error)
            .ok_or(Error::Overflow("merged rank error"))?;
        let expected_count = self
            .count
            .checked_add(other.count)
            .ok_or(Error::Overflow("merged row count"))?;
        let mut left = self.clone();
        let mut right = other.clone();
        left.downsample(target_k)?;
        right.downsample(target_k)?;
        left.absorb_same_capacity(&right)?;
        // Postcondition: downsampling only adds error, absorb adds both raw
        // budgets before its own compactions, so this can only fail on a bug.
        if left.rank_error < child_contribution {
            return Err(Error::StateConflict(format!(
                "merge lost rank-error budget: parent {} below child contributions {child_contribution}",
                left.rank_error
            )));
        }
        if left.count != expected_count {
            return Err(Error::StateConflict(
                "merge did not conserve the input row count".into(),
            ));
        }
        Ok(left)
    }

    fn absorb_same_capacity(&mut self, other: &Self) -> Result<()> {
        if self.k != other.k {
            return Err(Error::InvalidInput("sketch capacities differ".into()));
        }
        self.ensure_level(other.levels.len().saturating_sub(1))?;
        for (level, values) in other.levels.iter().enumerate() {
            self.levels[level].extend_from_slice(values);
            self.compactions[level] = self.compactions[level]
                .checked_add(other.compactions.get(level).copied().unwrap_or(0))
                .ok_or(Error::Overflow("compaction count"))?;
        }
        self.count = self
            .count
            .checked_add(other.count)
            .ok_or(Error::Overflow("merged row count"))?;
        self.rank_error = self
            .rank_error
            .checked_add(other.rank_error)
            .ok_or(Error::Overflow("merged rank error"))?;
        self.compact_from(0)
    }

    fn compact_from(&mut self, start: usize) -> Result<()> {
        let mut level = start;
        while level < self.levels.len() {
            while self.levels[level].len() > self.k {
                self.compact_level(level)?;
            }
            level += 1;
        }
        Ok(())
    }

    fn compact_level(&mut self, level: usize) -> Result<()> {
        self.ensure_level(level + 1)?;
        let mut values = std::mem::take(&mut self.levels[level]);
        values.sort_unstable();
        let parity = (self.compactions[level] & 1) as usize;
        self.compactions[level] = self.compactions[level]
            .checked_add(1)
            .ok_or(Error::Overflow("compaction epoch"))?;

        let mut begin = 0usize;
        let mut end = values.len();
        if values.len() % 2 == 1 {
            if parity == 0 {
                self.levels[level].push(values[end - 1]);
                end -= 1;
            } else {
                self.levels[level].push(values[0]);
                begin = 1;
            }
        }

        let weight = level_weight(level)?;
        let pairs = (end - begin) / 2;
        let additional_error = weight
            .checked_mul(pairs as u64)
            .ok_or(Error::Overflow("rank error"))?;
        self.rank_error = self
            .rank_error
            .checked_add(additional_error)
            .ok_or(Error::Overflow("rank error"))?;

        let promoted = &mut self.levels[level + 1];
        for pair in values[begin..end].chunks_exact(2) {
            promoted.push(pair[parity]);
        }
        Ok(())
    }

    fn ensure_level(&mut self, level: usize) -> Result<()> {
        if level >= MAX_LEVELS {
            return Err(Error::Overflow("sketch level"));
        }
        while self.levels.len() <= level {
            self.levels.push(Vec::new());
            self.compactions.push(0);
        }
        Ok(())
    }

    pub(crate) fn raw_levels(&self) -> &[Vec<i64>] {
        &self.levels
    }

    pub(crate) fn raw_compactions(&self) -> &[u64] {
        &self.compactions
    }

    pub(crate) fn from_parts(
        k: usize,
        count: u64,
        rank_error: u64,
        levels: Vec<Vec<i64>>,
        compactions: Vec<u64>,
    ) -> Result<Self> {
        validate_k(k)?;
        if levels.is_empty() || levels.len() > MAX_LEVELS || compactions.len() != levels.len() {
            return Err(Error::CorruptData("invalid level metadata".into()));
        }
        let represented = levels
            .iter()
            .enumerate()
            .try_fold(0u64, |total, (level, values)| {
                let weight = level_weight(level)?;
                let contribution = weight
                    .checked_mul(values.len() as u64)
                    .ok_or(Error::Overflow("represented population"))?;
                total
                    .checked_add(contribution)
                    .ok_or(Error::Overflow("represented population"))
            })?;
        if represented != count {
            return Err(Error::CorruptData(format!(
                "retained weights represent {represented} rows, header declares {count}"
            )));
        }
        // The raw error budget is an unclamped accumulator: a single sketch
        // stays near `count * levels`, but a rollup of many independently
        // compacted tenants can hold many times that, so no tight bound can be
        // reconstructed from the final state alone.  Reject only structurally
        // impossible values; envelope corruption is caught by the checksum
        // before this constructor runs.
        if rank_error > u64::MAX / 2 {
            return Err(Error::CorruptData("implausible rank error".into()));
        }
        for (level, epochs) in compactions.iter().enumerate() {
            // Every recorded epoch charged at least one level weight, so the
            // raw budget can never be below the epoch floor.
            let floor = level_weight(level)?.saturating_mul(*epochs);
            if rank_error < floor {
                return Err(Error::CorruptData(format!(
                    "rank error {rank_error} below compaction epoch floor {floor}"
                )));
            }
        }
        Ok(Self {
            k,
            count,
            rank_error,
            levels,
            compactions,
        })
    }
}

pub fn target_rank(population: u64, fraction: f64) -> u64 {
    if population <= 1 {
        return population;
    }
    ((fraction * (population - 1) as f64).floor() as u64) + 1
}

fn validate_k(k: usize) -> Result<()> {
    if !(MIN_K..=MAX_K).contains(&k) {
        return Err(Error::InvalidConfig(format!(
            "k must be in {MIN_K}..={MAX_K}, got {k}"
        )));
    }
    Ok(())
}

fn validate_fraction(fraction: f64) -> Result<()> {
    if !fraction.is_finite() || !(0.0..=1.0).contains(&fraction) {
        return Err(Error::InvalidInput(format!(
            "quantile fraction must be finite and within [0, 1], got {fraction}"
        )));
    }
    Ok(())
}

fn level_weight(level: usize) -> Result<u64> {
    1u64.checked_shl(level as u32)
        .ok_or(Error::Overflow("level weight"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_below_capacity() {
        let sketch = Sketch::from_values(16, [8, 1, 4, 4, 9]).unwrap();
        let median = sketch.quantile(0.5).unwrap();
        assert_eq!(median.value, 4);
        assert_eq!(median.target_rank, 3);
        assert_eq!(median.rank_low, 3);
        assert_eq!(median.rank_high, 3);
    }

    #[test]
    fn compaction_conserves_represented_population() {
        let sketch = Sketch::from_values(8, 0..10_000).unwrap();
        let represented: u64 = sketch.weighted_samples().unwrap().iter().map(|v| v.1).sum();
        assert_eq!(represented, 10_000);
        assert!(sketch.retained_len() < 200);
        assert!(sketch.rank_error() > 0);
    }

    #[test]
    fn merge_uses_lower_capacity_and_conserves_rows() {
        let left = Sketch::from_values(32, 0..1_000).unwrap();
        let right = Sketch::from_values(16, 1_000..2_000).unwrap();
        let merged = left.merge(&right).unwrap();
        assert_eq!(merged.k(), 16);
        assert_eq!(merged.count(), 2_000);
        assert!(merged.quantile(0.5).unwrap().value > 700);
    }

    #[test]
    fn merge_at_forces_global_floor_below_both_children() {
        let left = Sketch::from_values(64, 0..2_000).unwrap();
        let right = Sketch::from_values(32, 2_000..4_000).unwrap();
        let merged = left.merge_at(8, &right).unwrap();
        assert_eq!(merged.k(), 8);
        assert_eq!(merged.count(), 4_000);
        let represented: u64 = merged.weighted_samples().unwrap().iter().map(|s| s.1).sum();
        assert_eq!(represented, 4_000);
        // A capacity above either child is rejected, never silently upgraded.
        assert!(left.merge_at(128, &right).is_err());
    }

    #[test]
    fn merge_raw_error_covers_child_contributions() {
        let left = Sketch::from_values(8, 0..3_000).unwrap();
        let right = Sketch::from_values(16, 3_000..6_000).unwrap();
        let child_sum = left.raw_rank_error() + right.raw_rank_error();
        let merged = left.merge(&right).unwrap();
        assert!(merged.raw_rank_error() >= child_sum);
        // Children are untouched.
        assert_eq!(left.count(), 3_000);
        assert_eq!(right.count(), 3_000);
    }

    #[test]
    fn raw_budget_is_distinct_from_clamped_query_bound() {
        let sketches: Vec<_> = (0..20)
            .map(|i| Sketch::from_values(8, (i * 500)..(i * 500 + 500)).unwrap())
            .collect();
        let mut folded = sketches[0].clone();
        for next in &sketches[1..] {
            folded = folded.merge(next).unwrap();
        }
        assert!(folded.raw_rank_error() > folded.count());
        assert_eq!(folded.rank_error(), folded.count());
    }

    #[test]
    fn cdf_bounds_are_clamped() {
        let sketch = Sketch::from_values(8, 0..200).unwrap();
        let low = sketch.cdf(-1).unwrap();
        assert_eq!(low.count_low, 0);
        assert!(low.count_high <= 200);
        let high = sketch.cdf(999).unwrap();
        assert_eq!(high.count_high, 200);
    }
}
