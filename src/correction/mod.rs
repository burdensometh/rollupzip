//! Atomic multi-partition corrections published as a new generation.
//!
//! A correction targets the generation that is currently published for a
//! partition.  Removals operate on the exact reference population as a
//! multiset: a repeated value only moves the requested number of copies.
//! Inserts are appended as precise observations.  The corrected population is
//! rebuilt together for the compactor sketch and the exact store so that
//! quantiles, population counts, and the independent reference always describe
//! the same rows.
//!
//! A batch validates every partition before mutating anything.  A missing
//! partition, a current generation that no longer matches the one named in the
//! request, or an overdrawn multiset therefore rejects the whole correction
//! and leaves the engine unchanged.

use std::collections::BTreeMap;

use crate::catalog::GenerationId;
use crate::error::{Error, Result};

/// One precise value removed from a multiset, with the number of copies to
/// move.  Duplicate values across several removals are summed before the
/// multiset check, so callers may list repeats explicitly or aggregated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ObservationRemoval {
    pub value: i64,
    pub count: u64,
}

impl ObservationRemoval {
    pub fn new(value: i64, count: u64) -> Result<Self> {
        if count == 0 {
            return Err(Error::InvalidInput("removal count must be positive".into()));
        }
        Ok(Self { value, count })
    }
}

/// A correction for one partition, pinned to the generation the caller
/// observed as current.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct CorrectionItem {
    pub partition: String,
    pub expected_generation: u64,
    pub removals: Vec<ObservationRemoval>,
    pub inserts: Vec<i64>,
}

impl CorrectionItem {
    pub fn new(
        partition: impl Into<String>,
        expected_generation: u64,
        removals: Vec<ObservationRemoval>,
        inserts: Vec<i64>,
    ) -> Self {
        Self {
            partition: partition.into(),
            expected_generation,
            removals,
            inserts,
        }
    }

    pub(crate) fn is_noop(&self) -> bool {
        self.removals.is_empty() && self.inserts.is_empty()
    }
}

/// Per-partition outcome of an applied correction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionCorrectionReceipt {
    pub partition: String,
    pub source_generation: u64,
    pub new_id: GenerationId,
    pub removed_rows: u64,
    pub inserted_rows: u64,
    pub rows: u64,
}

/// Receipt for an atomic batch correction.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CorrectionReceipt {
    pub partitions: Vec<PartitionCorrectionReceipt>,
    /// Catalog revision after every replacement generation is published.
    pub revision: u64,
}

/// Aggregate the requested removals into per-value multiplicities.  Repeated
/// entries for the same value add their counts.
pub fn requested_removal_counts(removals: &[ObservationRemoval]) -> Result<BTreeMap<i64, u64>> {
    let mut requested = BTreeMap::new();
    for removal in removals {
        let entry = requested.entry(removal.value).or_insert(0u64);
        *entry = entry
            .checked_add(removal.count)
            .ok_or(Error::Overflow("requested removal count"))?;
    }
    Ok(requested)
}

/// Count how many copies of each requested value a population actually holds.
pub fn available_counts<'a>(
    values: impl IntoIterator<Item = &'a i64>,
    requested: &BTreeMap<i64, u64>,
) -> BTreeMap<i64, u64> {
    let mut available = BTreeMap::new();
    for value in values {
        if requested.contains_key(value) {
            *available.entry(*value).or_insert(0) += 1;
        }
    }
    available
}

/// Apply removals (multiset semantics) followed by precise inserts to an exact
/// population.  The caller is expected to have validated every count already;
/// the bounds checks remain here so the transformation cannot overdraw.
pub fn apply_correction(
    values: &[i64],
    removals: &[ObservationRemoval],
    inserts: &[i64],
) -> Result<Vec<i64>> {
    let requested = requested_removal_counts(removals)?;
    // `to_remove` holds only values that still have copies left to move; an
    // entry disappears once its multiplicity is exhausted, so later equal
    // observations are retained rather than skipped again.
    let mut to_remove = requested.clone();
    let removed_total: u64 = requested.values().try_fold(0u64, |sum, count| {
        sum.checked_add(*count)
            .ok_or(Error::Overflow("removed row count"))
    })?;

    let mut corrected = Vec::with_capacity(
        values
            .len()
            .saturating_sub(usize::try_from(removed_total).unwrap_or(usize::MAX))
            .saturating_add(inserts.len()),
    );
    for value in values {
        if let Some(left) = to_remove.get_mut(value) {
            *left -= 1;
            if *left == 0 {
                to_remove.remove(value);
            }
            continue;
        }
        corrected.push(*value);
    }
    if let Some((value, _)) = to_remove.iter().next() {
        return Err(Error::StateConflict(format!(
            "multiset underflow for value {value}"
        )));
    }
    corrected.extend_from_slice(inserts);
    Ok(corrected)
}

/// Validate that every requested removal is covered by the population.  The
/// error names the first value that is short, with requested and held counts.
pub fn ensure_removable(values: &[i64], removals: &[ObservationRemoval]) -> Result<()> {
    let requested = requested_removal_counts(removals)?;
    let available = available_counts(values.iter(), &requested);
    for (value, wanted) in &requested {
        let held = available.get(value).copied().unwrap_or(0);
        if held < *wanted {
            return Err(Error::StateConflict(format!(
                "value {value} has {held} copies but removal requests {wanted}"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn removals_have_multiset_semantics() {
        let values = vec![1, 1, 1, 2, 2, 3];
        let removals = vec![
            ObservationRemoval::new(1, 2).unwrap(),
            ObservationRemoval::new(2, 1).unwrap(),
        ];
        let corrected = apply_correction(&values, &removals, &[9]).unwrap();
        assert_eq!(corrected, vec![1, 2, 3, 9]);
    }

    #[test]
    fn repeated_removal_entries_are_summed() {
        let values = vec![5, 5, 5];
        let removals = vec![
            ObservationRemoval::new(5, 1).unwrap(),
            ObservationRemoval::new(5, 2).unwrap(),
        ];
        assert_eq!(
            apply_correction(&values, &removals, &[]).unwrap(),
            Vec::<i64>::new()
        );
    }

    #[test]
    fn overdrawn_count_is_rejected_without_partial_effect() {
        let values = vec![1, 1, 2];
        let removals = vec![ObservationRemoval::new(1, 3).unwrap()];
        let error = ensure_removable(&values, &removals).unwrap_err();
        assert!(matches!(error, Error::StateConflict(_)));
        assert!(apply_correction(&values, &removals, &[]).is_err());
        // The input population is untouched by the failed attempt.
        assert_eq!(values, vec![1, 1, 2]);
    }

    #[test]
    fn missing_value_is_an_overdraw() {
        let error =
            ensure_removable(&[1, 2], &[ObservationRemoval::new(7, 1).unwrap()]).unwrap_err();
        assert!(matches!(error, Error::StateConflict(_)));
    }

    #[test]
    fn zero_count_removal_is_invalid() {
        assert!(matches!(
            ObservationRemoval::new(1, 0),
            Err(Error::InvalidInput(_))
        ));
    }
}
