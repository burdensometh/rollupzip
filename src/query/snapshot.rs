//! Selection snapshots: a query selection bound to a catalog revision and to
//! exact generation codes.
//!
//! An ordinary [`Selector`] is a predicate: every execution re-resolves it
//! against whatever generations are currently published.  Between planning a
//! selection and executing it, a new `PUBLISH` can replace a partition's
//! current generation (and even its dimensions).  Reading by partition name
//! afterwards then silently composes generations from two catalog revisions —
//! a half-new, half-old source set.
//!
//! [`SelectionSnapshot::plan`] resolves the selector exactly once and freezes
//! the resulting set of [`GenerationId`]s (`partition@generation`), together
//! with each generation's weight, dimensions, row count and a checksum of its
//! canonical sketch bytes.  Snapshot execution looks every binding up by exact
//! code, verifies the *entire* binding set before computing anything, and
//! aggregates with the frozen weights.  A drifted snapshot therefore has two
//! well-defined outcomes:
//!
//! * [`SnapshotPolicy::Reproduce`] — the bound generations are retained by the
//!   catalog (superseded generations stay addressable) and their content
//!   verifies, so the snapshot reproduces the planned result exactly even at a
//!   newer revision;
//! * [`SnapshotPolicy::RequireFresh`] — execution is explicitly rejected when
//!   the catalog revision moved or a bound code is no longer current.
//!
//! In both modes a broken or missing binding is an error: execution never
//! falls back to name-based resolution and never returns a partial mix.

use crate::catalog::{Catalog, Dimensions, Generation, GenerationId};
use crate::codec::crc32;
use crate::error::{Error, Result};
use crate::query::{
    aggregate, build_cdf_receipt, build_quantile_receipt, AggregateEntry, CdfReceipt, EmptyReason,
    QuantileReceipt, QueryOutcome, Selector,
};

/// One frozen source generation inside a [`SelectionSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FrozenSource {
    /// Exact generation code (`partition@generation`) — never resolved by
    /// partition name or the catalog's current pointer.
    pub id: GenerationId,
    /// Partition weight frozen for this generation at plan time.
    pub weight: u32,
    /// Dimensions matched by the planner, frozen so a later dimension change
    /// on a replacement release cannot alter the selection.
    pub dimensions: Dimensions,
    /// Sketch row count at plan time.
    pub rows: u64,
    /// CRC32 of the canonical v2 envelope bytes of the frozen sketch.
    pub content_checksum: u32,
}

/// The execution policy for a snapshot whose binding revision has drifted.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SnapshotPolicy {
    /// Reproduce the planned result from the exact frozen generations.  Drift
    /// is tolerated while every binding still verifies; a broken binding is
    /// rejected.
    #[default]
    Reproduce,
    /// Reject unless the catalog is still at the bound revision and every
    /// bound code is still the current published generation.
    RequireFresh,
}

impl SnapshotPolicy {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Reproduce => "reproduce",
            Self::RequireFresh => "strict",
        }
    }

    /// Parse the protocol spelling of a policy.  `pinned`/`replay` are
    /// accepted as aliases for [`Self::Reproduce`]; `fresh` as an alias for
    /// [`Self::RequireFresh`].
    pub fn parse(raw: &str) -> Result<Self> {
        match raw.to_ascii_lowercase().as_str() {
            "reproduce" | "pinned" | "replay" | "default" => Ok(Self::Reproduce),
            "strict" | "fresh" => Ok(Self::RequireFresh),
            other => Err(Error::InvalidInput(format!(
                "unknown snapshot policy {other:?} (expected reproduce|strict)"
            ))),
        }
    }
}

/// How a snapshot binding relates to the live catalog at inspection time.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SnapshotFreshness {
    /// Bound revision equals the live revision and every bound code is still
    /// current.
    Fresh,
    /// The revision moved, but every frozen binding is retained and verifies,
    /// so the old result can be fully reproduced.
    Reproducible,
    /// At least one binding is missing or fails identity verification; the
    /// snapshot cannot be executed safely.
    Unverified,
}

impl SnapshotFreshness {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fresh => "fresh",
            Self::Reproducible => "reproducible",
            Self::Unverified => "unverified",
        }
    }
}

/// An immutable, content-bound selection plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectionSnapshot {
    /// Deterministic handle and binding fingerprint, e.g. `sel-1a2b3c4d`.
    pub id: String,
    /// Catalog revision the selection was planned at.
    pub revision: u64,
    /// The selector that produced the source set (kept for audit/replay).
    pub selector: Selector,
    /// The exact frozen source set, sorted by [`GenerationId`].
    pub sources: Vec<FrozenSource>,
    /// Why the planned selection was empty, when it was empty.
    pub empty_reason: Option<EmptyReason>,
}

impl SelectionSnapshot {
    /// Resolve `selector` against `catalog` once and freeze the currently
    /// published matching generations at `catalog.revision()`.
    pub fn plan(catalog: &Catalog, selector: Selector) -> Result<Self> {
        let mut matching_any = false;
        let mut matching_unpublished = false;
        for generation in catalog.all_generations() {
            if selector.matches(&generation.id().partition, generation.dimensions()) {
                matching_any = true;
                if generation.state() != crate::catalog::GenerationState::Published {
                    matching_unpublished = true;
                }
            }
        }
        let mut published: Vec<&Generation> = catalog
            .published()
            .filter(|generation| {
                selector.matches(&generation.id().partition, generation.dimensions())
            })
            .collect();
        published.sort_by(|left, right| left.id().cmp(right.id()));

        let empty_reason = if published.is_empty() {
            Some(if matching_unpublished {
                EmptyReason::MatchingGenerationNotPublished
            } else if matching_any {
                EmptyReason::MatchingPopulationEmpty
            } else {
                EmptyReason::NoMatchingPartition
            })
        } else {
            None
        };

        let mut sources = Vec::with_capacity(published.len());
        for generation in published {
            let encoded = generation.encoded().ok_or_else(|| {
                Error::StateConflict(format!(
                    "published generation {} lacks canonical bytes",
                    generation.id().display()
                ))
            })?;
            sources.push(FrozenSource {
                id: generation.id().clone(),
                weight: generation.weight(),
                dimensions: generation.dimensions().clone(),
                rows: generation.sketch().count(),
                content_checksum: crc32(encoded),
            });
        }
        let checksum = binding_checksum(catalog.revision(), &selector, &sources)?;
        Ok(Self {
            id: format!("sel-{checksum:08x}"),
            revision: catalog.revision(),
            selector,
            sources,
            empty_reason,
        })
    }

    /// The deterministic fingerprint of the whole binding.
    pub fn fingerprint(&self) -> &str {
        &self.id
    }

    /// `true` when the live catalog is still at the bound revision and every
    /// bound code is the current published generation of its partition.
    pub fn is_fresh(&self, catalog: &Catalog) -> bool {
        if catalog.revision() != self.revision {
            return false;
        }
        self.sources.iter().all(|source| {
            catalog
                .current(&source.id.partition)
                .map(|current| current.id() == &source.id)
                .unwrap_or(false)
        })
    }

    /// Classify the binding against the live catalog without executing it.
    pub fn freshness(&self, catalog: &Catalog) -> SnapshotFreshness {
        if self.is_fresh(catalog) {
            SnapshotFreshness::Fresh
        } else if self.verify(catalog).is_ok() {
            SnapshotFreshness::Reproducible
        } else {
            SnapshotFreshness::Unverified
        }
    }

    /// Verify every frozen binding against the catalog as one atomic set.
    ///
    /// Each exact code must still exist, and its frozen weight, dimensions and
    /// canonical sketch checksum must match the retained generation.  On any
    /// mismatch this returns an error; callers must not compute a result from
    /// the partially verified set.
    pub fn verify<'a>(&self, catalog: &'a Catalog) -> Result<Vec<&'a Generation>> {
        let mut verified = Vec::with_capacity(self.sources.len());
        for source in &self.sources {
            let generation = catalog.get(&source.id).ok_or_else(|| {
                Error::NotFound(format!(
                    "selection snapshot {} binds missing generation {}",
                    self.id,
                    source.id.display()
                ))
            })?;
            if generation.weight() != source.weight {
                return Err(Error::StateConflict(format!(
                    "selection snapshot {} weight binding for {} drifted: frozen {} but catalog has {}",
                    self.id,
                    source.id.display(),
                    source.weight,
                    generation.weight()
                )));
            }
            if generation.dimensions() != &source.dimensions {
                return Err(Error::StateConflict(format!(
                    "selection snapshot {} dimension binding for {} drifted",
                    self.id,
                    source.id.display()
                )));
            }
            let encoded = generation.encoded().ok_or_else(|| {
                Error::CorruptData(format!(
                    "bound generation {} has no canonical encoded bytes",
                    source.id.display()
                ))
            })?;
            let actual_checksum = crc32(encoded);
            if actual_checksum != source.content_checksum {
                return Err(Error::CorruptData(format!(
                    "selection snapshot {} content checksum mismatch for {}: frozen {:08x} live {:08x}",
                    self.id,
                    source.id.display(),
                    source.content_checksum,
                    actual_checksum
                )));
            }
            verified.push(generation);
        }
        Ok(verified)
    }
}

/// Execute a quantile query strictly against the snapshot's frozen source
/// set using [`SnapshotPolicy::Reproduce`].
pub fn quantile_snapshot(
    catalog: &Catalog,
    snapshot: &SelectionSnapshot,
    fraction: f64,
) -> Result<QueryOutcome<QuantileReceipt>> {
    quantile_with_policy(catalog, snapshot, fraction, SnapshotPolicy::Reproduce)
}

/// Execute a quantile query against the snapshot, rejecting revision drift.
pub fn quantile_snapshot_strict(
    catalog: &Catalog,
    snapshot: &SelectionSnapshot,
    fraction: f64,
) -> Result<QueryOutcome<QuantileReceipt>> {
    quantile_with_policy(catalog, snapshot, fraction, SnapshotPolicy::RequireFresh)
}

/// Execute a CDF query strictly against the snapshot's frozen source set using
/// [`SnapshotPolicy::Reproduce`].
pub fn cdf_snapshot(
    catalog: &Catalog,
    snapshot: &SelectionSnapshot,
    value: i64,
) -> Result<QueryOutcome<CdfReceipt>> {
    cdf_with_policy(catalog, snapshot, value, SnapshotPolicy::Reproduce)
}

/// Execute a CDF query against the snapshot, rejecting revision drift.
pub fn cdf_snapshot_strict(
    catalog: &Catalog,
    snapshot: &SelectionSnapshot,
    value: i64,
) -> Result<QueryOutcome<CdfReceipt>> {
    cdf_with_policy(catalog, snapshot, value, SnapshotPolicy::RequireFresh)
}

pub fn quantile_with_policy(
    catalog: &Catalog,
    snapshot: &SelectionSnapshot,
    fraction: f64,
    policy: SnapshotPolicy,
) -> Result<QueryOutcome<QuantileReceipt>> {
    super::validate_fraction(fraction)?;
    let verified = snapshot.verify(catalog)?;
    if policy == SnapshotPolicy::RequireFresh && !snapshot.is_fresh(catalog) {
        return Err(expired_error(snapshot, catalog));
    }
    if snapshot.sources.is_empty() {
        return Ok(QueryOutcome::Empty {
            reason: snapshot
                .empty_reason
                .unwrap_or(EmptyReason::NoMatchingPartition),
            catalog_revision: snapshot.revision,
        });
    }
    let entries = frozen_entries(snapshot, &verified);
    let aggregate = aggregate(&entries)?;
    if aggregate.population == 0 {
        return Ok(QueryOutcome::Empty {
            reason: EmptyReason::MatchingPopulationEmpty,
            catalog_revision: snapshot.revision,
        });
    }
    let receipt = build_quantile_receipt(fraction, &aggregate, snapshot.revision)?;
    Ok(QueryOutcome::Value(receipt))
}

pub fn cdf_with_policy(
    catalog: &Catalog,
    snapshot: &SelectionSnapshot,
    value: i64,
    policy: SnapshotPolicy,
) -> Result<QueryOutcome<CdfReceipt>> {
    let verified = snapshot.verify(catalog)?;
    if policy == SnapshotPolicy::RequireFresh && !snapshot.is_fresh(catalog) {
        return Err(expired_error(snapshot, catalog));
    }
    if snapshot.sources.is_empty() {
        return Ok(QueryOutcome::Empty {
            reason: snapshot
                .empty_reason
                .unwrap_or(EmptyReason::NoMatchingPartition),
            catalog_revision: snapshot.revision,
        });
    }
    let entries = frozen_entries(snapshot, &verified);
    let aggregate = aggregate(&entries)?;
    if aggregate.population == 0 {
        return Ok(QueryOutcome::Empty {
            reason: EmptyReason::MatchingPopulationEmpty,
            catalog_revision: snapshot.revision,
        });
    }
    let receipt = build_cdf_receipt(value, &aggregate, snapshot.revision)?;
    Ok(QueryOutcome::Value(receipt))
}

fn frozen_entries<'a>(
    snapshot: &'a SelectionSnapshot,
    verified: &[&'a Generation],
) -> Vec<AggregateEntry<'a>> {
    // `verify` returns one generation per source in snapshot order.
    snapshot
        .sources
        .iter()
        .zip(verified.iter().copied())
        .map(|(source, generation)| AggregateEntry {
            id: &source.id,
            sketch: generation.sketch(),
            weight: source.weight,
        })
        .collect()
}

fn expired_error(snapshot: &SelectionSnapshot, catalog: &Catalog) -> Error {
    Error::StateConflict(format!(
        "selection snapshot {} expired: bound revision {} but current revision {}; \
         policy=strict refuses to mix revisions, use policy=reproduce to replay the frozen \
         source set or plan a new snapshot",
        snapshot.id,
        snapshot.revision,
        catalog.revision()
    ))
}

/// Canonical, deterministic encoding of the whole binding used for the
/// snapshot id/fingerprint.
fn binding_checksum(revision: u64, selector: &Selector, sources: &[FrozenSource]) -> Result<u32> {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(b"RZSEL1");
    bytes.extend_from_slice(&revision.to_le_bytes());

    let equals = selector.equals();
    push_u16(&mut bytes, equals.len(), "selector dimension count")?;
    for (key, value) in equals {
        push_string(&mut bytes, key, "selector key")?;
        push_string(&mut bytes, value, "selector value")?;
    }
    match selector.partition_prefix() {
        Some(prefix) => {
            bytes.push(1);
            push_string(&mut bytes, prefix, "partition prefix")?;
        }
        None => bytes.push(0),
    }

    push_u16(&mut bytes, sources.len(), "snapshot source count")?;
    for source in sources {
        push_string(&mut bytes, &source.id.partition, "source partition")?;
        bytes.extend_from_slice(&source.id.generation.to_le_bytes());
        bytes.extend_from_slice(&source.weight.to_le_bytes());
        push_u16(
            &mut bytes,
            source.dimensions.len(),
            "source dimension count",
        )?;
        for (key, value) in &source.dimensions {
            push_string(&mut bytes, key, "source dimension key")?;
            push_string(&mut bytes, value, "source dimension value")?;
        }
        bytes.extend_from_slice(&source.rows.to_le_bytes());
        bytes.extend_from_slice(&source.content_checksum.to_le_bytes());
    }
    Ok(crc32(&bytes))
}

fn push_u16(bytes: &mut Vec<u8>, value: usize, label: &'static str) -> Result<()> {
    let value = u16::try_from(value).map_err(|_| Error::Overflow(label))?;
    bytes.extend_from_slice(&value.to_le_bytes());
    Ok(())
}

fn push_string(bytes: &mut Vec<u8>, value: &str, label: &'static str) -> Result<()> {
    push_u16(bytes, value.len(), label)?;
    bytes.extend_from_slice(value.as_bytes());
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::{Catalog, Dimensions, GenerationId, NoopCatalogObserver};

    fn gid(partition: &str, generation: u64) -> GenerationId {
        GenerationId::new(partition, generation).unwrap()
    }

    fn publish_generation(
        catalog: &mut Catalog,
        name: &str,
        generation: u64,
        values: std::ops::Range<i64>,
        weight: u32,
        dims: Dimensions,
        k: usize,
    ) {
        let id = gid(name, generation);
        catalog.create(id.clone(), k, dims, weight).unwrap();
        catalog.ingest(&id, values).unwrap();
        catalog.seal(&id, &mut NoopCatalogObserver).unwrap();
        catalog.publish(&id, &mut NoopCatalogObserver).unwrap();
    }

    fn west_dims(class: &str) -> Dimensions {
        let mut dims = Dimensions::new();
        dims.insert("region".into(), "west".into());
        dims.insert("class".into(), class.into());
        dims
    }

    fn drift_catalog() -> (Catalog, SelectionSnapshot) {
        let mut catalog = Catalog::new();
        publish_generation(
            &mut catalog,
            "west-a",
            1,
            0..100,
            1,
            west_dims("latency"),
            16,
        );
        publish_generation(
            &mut catalog,
            "west-b",
            1,
            1_000..1_100,
            4,
            west_dims("latency"),
            16,
        );
        publish_generation(
            &mut catalog,
            "east",
            1,
            10_000..10_100,
            10,
            {
                let mut dims = Dimensions::new();
                dims.insert("region".into(), "east".into());
                dims.insert("class".into(), "latency".into());
                dims
            },
            16,
        );
        let selector = Selector::new()
            .with_equal("region", "west")
            .unwrap()
            .with_equal("class", "latency")
            .unwrap();
        let snapshot = SelectionSnapshot::plan(&catalog, selector).unwrap();
        assert_eq!(catalog.revision(), 3);
        assert_eq!(snapshot.revision, 3);
        assert_eq!(
            snapshot
                .sources
                .iter()
                .map(|s| s.id.display())
                .collect::<Vec<_>>(),
            vec!["west-a@1", "west-b@1"]
        );
        (catalog, snapshot)
    }

    #[test]
    fn snapshot_reproduces_old_result_after_replacement_publication() {
        let (mut catalog, snapshot) = drift_catalog();
        let selector = snapshot.selector.clone();
        let before = match crate::query::quantile(&catalog, &selector, 0.5).unwrap() {
            QueryOutcome::Value(receipt) => receipt,
            other => panic!("expected value, got {other:?}"),
        };
        assert_eq!(before.weighted_population, 500);

        // New release replaces west-a: fresh data batch, different weight and
        // even a replaced dimension class.
        publish_generation(
            &mut catalog,
            "west-a",
            2,
            9_000..9_100,
            9,
            west_dims("size"),
            32,
        );
        assert_eq!(catalog.revision(), 4);
        assert_eq!(
            snapshot.freshness(&catalog),
            SnapshotFreshness::Reproducible
        );
        assert!(!snapshot.is_fresh(&catalog));

        // Pinned execution must return the pre-drift receipt verbatim.
        let pinned = match quantile_snapshot(&catalog, &snapshot, 0.5).unwrap() {
            QueryOutcome::Value(receipt) => receipt,
            other => panic!("expected pinned value, got {other:?}"),
        };
        assert_eq!(pinned, before);
        assert_eq!(pinned.catalog_revision, 3);
        assert_eq!(
            pinned
                .sources
                .iter()
                .map(|s| s.id.display())
                .collect::<Vec<_>>(),
            vec!["west-a@1", "west-b@1"]
        );
        assert_eq!(pinned.sources[0].partition_weight, 1);
        assert_eq!(pinned.sources[1].partition_weight, 4);

        // The live selector now resolves a different source set (west-a@2 no
        // longer matches class=latency), proving name-based resolution drifted.
        let live = crate::query::quantile(&catalog, &selector, 0.5).unwrap();
        let QueryOutcome::Value(live_receipt) = live else {
            panic!("live query expected value");
        };
        assert_eq!(
            live_receipt
                .sources
                .iter()
                .map(|s| s.id.display())
                .collect::<Vec<_>>(),
            vec!["west-b@1"]
        );
        assert_ne!(live_receipt.value, pinned.value);
    }

    #[test]
    fn snapshot_with_matching_dimensions_but_new_batch_does_not_mix() {
        let (mut catalog, snapshot) = drift_catalog();
        let before = match quantile_snapshot(&catalog, &snapshot, 0.5).unwrap() {
            QueryOutcome::Value(receipt) => receipt,
            _ => panic!("expected value"),
        };
        // Replacement keeps the same selector dimensions but carries a brand
        // new batch and a new weight.
        publish_generation(
            &mut catalog,
            "west-a",
            2,
            5_000..5_100,
            7,
            west_dims("latency"),
            32,
        );
        let pinned = match quantile_snapshot(&catalog, &snapshot, 0.5).unwrap() {
            QueryOutcome::Value(receipt) => receipt,
            _ => panic!("expected pinned value"),
        };
        assert_eq!(pinned, before);
        let live = crate::query::quantile(&catalog, &snapshot.selector, 0.5).unwrap();
        let QueryOutcome::Value(live_receipt) = live else {
            panic!("live expected value");
        };
        // Live composition is west-a@2 (weight 7) + west-b@1 (weight 4).
        assert_eq!(live_receipt.weighted_population, 100 * 7 + 100 * 4);
        assert_eq!(pinned.weighted_population, 500);
        assert_ne!(live_receipt.sources[0].id, snapshot.sources[0].id);
    }

    #[test]
    fn strict_policy_rejects_drifted_snapshot_explicitly() {
        let (mut catalog, snapshot) = drift_catalog();
        assert!(quantile_snapshot_strict(&catalog, &snapshot, 0.5).is_ok());
        publish_generation(
            &mut catalog,
            "west-a",
            2,
            9_000..9_100,
            9,
            west_dims("latency"),
            16,
        );
        let error = quantile_snapshot_strict(&catalog, &snapshot, 0.5).unwrap_err();
        match error {
            Error::StateConflict(message) => {
                assert!(message.contains("expired"), "message was: {message}");
                assert!(message.contains("revision 3"), "message was: {message}");
                assert!(message.contains("revision 4"), "message was: {message}");
            }
            other => panic!("expected StateConflict, got {other:?}"),
        }
        // CDF strict rejects too.
        assert!(cdf_snapshot_strict(&catalog, &snapshot, 85).is_err());
        // Reproduce still works.
        assert!(quantile_snapshot(&catalog, &snapshot, 0.5).is_ok());
    }

    #[test]
    fn broken_binding_is_rejected_atomically_without_result() {
        let (catalog, mut snapshot) = drift_catalog();
        // Unknown exact code.
        snapshot.sources[0].id = gid("ghost", 7);
        let error = quantile_snapshot(&catalog, &snapshot, 0.5).unwrap_err();
        assert!(matches!(error, Error::NotFound(_)));

        // Tampered content checksum on a real binding.
        let (catalog, mut snapshot) = drift_catalog();
        snapshot.sources[0].content_checksum ^= 0xffff_ffff;
        let error = quantile_snapshot(&catalog, &snapshot, 0.5).unwrap_err();
        assert!(matches!(error, Error::CorruptData(_)));

        // Frozen weight disagreement.
        let (catalog, mut snapshot) = drift_catalog();
        snapshot.sources[0].weight = 999;
        let error = quantile_snapshot(&catalog, &snapshot, 0.5).unwrap_err();
        assert!(matches!(error, Error::StateConflict(_)));

        // Frozen dimensions disagreement.
        let (catalog, mut snapshot) = drift_catalog();
        snapshot.sources[0]
            .dimensions
            .insert("class".into(), "other".into());
        let error = cdf_snapshot(&catalog, &snapshot, 100).unwrap_err();
        assert!(matches!(error, Error::StateConflict(_)));
    }

    #[test]
    fn empty_selection_snapshot_reproduces_empty_or_rejects_strict() {
        let mut catalog = Catalog::new();
        publish_generation(&mut catalog, "only", 1, 0..10, 1, west_dims("latency"), 8);
        let selector = Selector::new().with_equal("region", "nowhere").unwrap();
        let snapshot = SelectionSnapshot::plan(&catalog, selector).unwrap();
        assert_eq!(snapshot.sources.len(), 0);
        assert_eq!(
            snapshot.empty_reason,
            Some(EmptyReason::NoMatchingPartition)
        );
        let outcome = quantile_snapshot(&catalog, &snapshot, 0.5).unwrap();
        assert_eq!(
            outcome,
            QueryOutcome::Empty {
                reason: EmptyReason::NoMatchingPartition,
                catalog_revision: 1,
            }
        );
        // A later publication adds a match; reproduce keeps the old empty.
        publish_generation(
            &mut catalog,
            "new",
            1,
            0..10,
            1,
            {
                let mut dims = Dimensions::new();
                dims.insert("region".into(), "nowhere".into());
                dims
            },
            8,
        );
        assert_eq!(
            snapshot.freshness(&catalog),
            SnapshotFreshness::Reproducible
        );
        let outcome = quantile_snapshot(&catalog, &snapshot, 0.5).unwrap();
        assert!(matches!(
            outcome,
            QueryOutcome::Empty {
                reason: EmptyReason::NoMatchingPartition,
                catalog_revision: 1,
            }
        ));
        assert!(quantile_snapshot_strict(&catalog, &snapshot, 0.5).is_err());
    }

    #[test]
    fn snapshot_id_is_deterministic_and_changes_with_binding() {
        let (catalog, selector) = {
            let (catalog, snapshot) = drift_catalog();
            (catalog, snapshot.selector)
        };
        let first = SelectionSnapshot::plan(&catalog, selector.clone()).unwrap();
        let second = SelectionSnapshot::plan(&catalog, selector).unwrap();
        assert_eq!(first.id, second.id);
        assert!(first.id.starts_with("sel-"));

        let other_selector = Selector::new().with_equal("region", "east").unwrap();
        let other = SelectionSnapshot::plan(&catalog, other_selector).unwrap();
        assert_ne!(first.id, other.id);
    }

    #[test]
    fn cdf_snapshot_uses_frozen_weights() {
        let (mut catalog, snapshot) = drift_catalog();
        let before = match cdf_snapshot(&catalog, &snapshot, 100).unwrap() {
            QueryOutcome::Value(receipt) => receipt,
            _ => panic!("expected value"),
        };
        // west-a@1 values 0..99: all <= 100 -> weighted 100*1; west-b 1000+ none.
        assert_eq!(before.estimated_count, 100);
        assert_eq!(before.weighted_population, 500);

        publish_generation(
            &mut catalog,
            "west-a",
            2,
            0..50,
            20,
            west_dims("latency"),
            8,
        );
        let pinned = match cdf_snapshot(&catalog, &snapshot, 100).unwrap() {
            QueryOutcome::Value(receipt) => receipt,
            _ => panic!("expected value"),
        };
        assert_eq!(pinned, before);
        let live = crate::query::cdf(&catalog, &snapshot.selector, 100).unwrap();
        let QueryOutcome::Value(live) = live else {
            panic!("live cdf expected value");
        };
        // New west-a@2: 50 rows * weight 20 all <= 100 => 1000, plus west-b none.
        assert_eq!(live.estimated_count, 1000);
    }
}
