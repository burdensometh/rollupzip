//! Partition and generation authority.
//!
//! Mutable builders are invisible to queries.  Sealing freezes a sketch and
//! produces canonical bytes; publication atomically makes the matching
//! metadata and bytes visible.  A partition can have historical generations,
//! but at most one published generation is current.

use std::collections::{BTreeMap, BTreeSet};

use crate::codec::{decode, encode_v2};
use crate::error::{Error, Result};
use crate::merge::{InputId, MergeInput};
use crate::sketch::Sketch;

pub type Dimensions = BTreeMap<String, String>;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GenerationId {
    pub partition: String,
    pub generation: u64,
}

impl GenerationId {
    pub fn new(partition: impl Into<String>, generation: u64) -> Result<Self> {
        let partition = partition.into();
        validate_name(&partition, "partition")?;
        if generation == 0 {
            return Err(Error::InvalidInput("generation must be positive".into()));
        }
        Ok(Self {
            partition,
            generation,
        })
    }

    pub fn display(&self) -> String {
        format!("{}@{}", self.partition, self.generation)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GenerationState {
    Mutable,
    Sealed,
    Published,
    Superseded,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Generation {
    id: GenerationId,
    dimensions: Dimensions,
    weight: u32,
    state: GenerationState,
    sketch: Sketch,
    encoded: Option<Vec<u8>>,
}

impl Generation {
    pub fn id(&self) -> &GenerationId {
        &self.id
    }

    pub fn dimensions(&self) -> &Dimensions {
        &self.dimensions
    }

    pub fn weight(&self) -> u32 {
        self.weight
    }

    pub fn state(&self) -> GenerationState {
        self.state
    }

    pub fn sketch(&self) -> &Sketch {
        &self.sketch
    }

    pub fn encoded(&self) -> Option<&[u8]> {
        self.encoded.as_deref()
    }

    pub fn is_queryable(&self) -> bool {
        self.state == GenerationState::Published
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublishReceipt {
    pub id: GenerationId,
    pub previous: Option<GenerationId>,
    pub rows: u64,
    pub weight: u32,
    pub encoded_len: usize,
}

/// One flattened raw leaf inside a materialized partition's provenance.
///
/// The leaf list is the authoritative covering: every raw generation that
/// contributed rows appears exactly once, nested materializations included.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MaterializedLeaf {
    pub id: GenerationId,
    pub weight: u32,
}

/// Durable provenance for a partition whose sketch is a verified rollup root.
///
/// `materialized_revision` is the catalog revision at which the root became
/// visible.  If any leaf is later superseded, the root becomes stale and may
/// only be used inside a snapshot replaying that original revision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Materialization {
    pub root: GenerationId,
    pub leaves: Vec<MaterializedLeaf>,
    pub input_ids: Vec<GenerationId>,
    pub materialized_revision: u64,
    pub plan_id: String,
    pub tree_fingerprint: String,
    pub shape: crate::merge::TreeShape,
    pub weight: u32,
}

/// Receipt returned when a rollup root is committed as a queryable partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MaterializeReceipt {
    pub root: GenerationId,
    pub leaves: Vec<MaterializedLeaf>,
    pub materialized_revision: u64,
    pub tree_fingerprint: String,
    pub rows: u64,
    pub weight: u32,
    pub encoded_len: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogSnapshot {
    pub revision: u64,
    pub generations: Vec<Generation>,
    pub current: BTreeMap<String, GenerationId>,
    pub materializations: Vec<Materialization>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CatalogEvent<'a> {
    BeforeSeal { id: &'a GenerationId },
    AfterEncode { id: &'a GenerationId, bytes: usize },
    BeforePublish { id: &'a GenerationId },
    AfterPublish { id: &'a GenerationId, revision: u64 },
}

pub trait CatalogObserver {
    fn observe(&mut self, event: CatalogEvent<'_>) -> Result<()>;
}

#[derive(Default)]
pub struct NoopCatalogObserver;

impl CatalogObserver for NoopCatalogObserver {
    fn observe(&mut self, _event: CatalogEvent<'_>) -> Result<()> {
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Catalog {
    revision: u64,
    generations: BTreeMap<GenerationId, Generation>,
    current: BTreeMap<String, GenerationId>,
    materializations: BTreeMap<GenerationId, Materialization>,
}

impl Default for Catalog {
    fn default() -> Self {
        Self::new()
    }
}

impl Catalog {
    pub fn new() -> Self {
        Self {
            revision: 0,
            generations: BTreeMap::new(),
            current: BTreeMap::new(),
            materializations: BTreeMap::new(),
        }
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn create(
        &mut self,
        id: GenerationId,
        k: usize,
        dimensions: Dimensions,
        weight: u32,
    ) -> Result<()> {
        validate_dimensions(&dimensions)?;
        if weight == 0 {
            return Err(Error::InvalidInput(
                "partition weight must be positive".into(),
            ));
        }
        if self.generations.contains_key(&id) {
            return Err(Error::StateConflict(format!(
                "generation {} already exists",
                id.display()
            )));
        }
        if let Some(highest) = self
            .generations
            .keys()
            .filter(|candidate| candidate.partition == id.partition)
            .map(|candidate| candidate.generation)
            .max()
        {
            if id.generation <= highest {
                return Err(Error::StateConflict(format!(
                    "generation {} is not newer than existing {highest}",
                    id.generation
                )));
            }
        }
        let sketch = Sketch::new(k)?;
        self.generations.insert(
            id.clone(),
            Generation {
                id,
                dimensions,
                weight,
                state: GenerationState::Mutable,
                sketch,
                encoded: None,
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
            .ok_or_else(|| Error::NotFound(id.display()))?;
        if generation.state != GenerationState::Mutable {
            return Err(Error::StateConflict(format!(
                "generation {} is not mutable",
                id.display()
            )));
        }
        generation.sketch.insert_many(values)
    }

    pub fn seal(&mut self, id: &GenerationId, observer: &mut dyn CatalogObserver) -> Result<usize> {
        let generation = self
            .generations
            .get(id)
            .ok_or_else(|| Error::NotFound(id.display()))?;
        if generation.state != GenerationState::Mutable {
            return Err(Error::StateConflict(format!(
                "generation {} cannot be sealed",
                id.display()
            )));
        }
        observer.observe(CatalogEvent::BeforeSeal { id })?;
        let encoded = encode_v2(&generation.sketch)?;
        observer.observe(CatalogEvent::AfterEncode {
            id,
            bytes: encoded.len(),
        })?;
        let generation = self.generations.get_mut(id).unwrap();
        generation.encoded = Some(encoded);
        generation.state = GenerationState::Sealed;
        Ok(generation.encoded.as_ref().unwrap().len())
    }

    pub fn publish(
        &mut self,
        id: &GenerationId,
        observer: &mut dyn CatalogObserver,
    ) -> Result<PublishReceipt> {
        let candidate = self
            .generations
            .get(id)
            .ok_or_else(|| Error::NotFound(id.display()))?;
        if candidate.state != GenerationState::Sealed {
            return Err(Error::StateConflict(format!(
                "generation {} is not sealed",
                id.display()
            )));
        }
        let encoded_len = candidate
            .encoded
            .as_ref()
            .ok_or_else(|| Error::StateConflict("sealed generation lacks bytes".into()))?
            .len();
        let rows = candidate.sketch.count();
        let weight = candidate.weight;
        observer.observe(CatalogEvent::BeforePublish { id })?;

        let previous = self.current.get(&id.partition).cloned();
        if let Some(previous_id) = &previous {
            if previous_id.generation >= id.generation {
                return Err(Error::StateConflict(format!(
                    "current generation {} is not older than candidate {}",
                    previous_id.display(),
                    id.display()
                )));
            }
        }
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or(Error::Overflow("catalog revision"))?;
        if let Some(previous_id) = &previous {
            if let Some(old) = self.generations.get_mut(previous_id) {
                old.state = GenerationState::Superseded;
            }
        }
        self.generations.get_mut(id).unwrap().state = GenerationState::Published;
        self.current.insert(id.partition.clone(), id.clone());
        observer.observe(CatalogEvent::AfterPublish {
            id,
            revision: self.revision,
        })?;
        Ok(PublishReceipt {
            id: id.clone(),
            previous,
            rows,
            weight,
            encoded_len,
        })
    }

    pub fn get(&self, id: &GenerationId) -> Option<&Generation> {
        self.generations.get(id)
    }

    pub fn current(&self, partition: &str) -> Option<&Generation> {
        self.current
            .get(partition)
            .and_then(|id| self.generations.get(id))
    }

    pub fn all_generations(&self) -> impl Iterator<Item = &Generation> {
        self.generations.values()
    }

    pub fn published(&self) -> impl Iterator<Item = &Generation> {
        self.current
            .values()
            .filter_map(|id| self.generations.get(id))
    }

    pub fn materialization(&self, root: &GenerationId) -> Option<&Materialization> {
        self.materializations.get(root)
    }

    pub fn materializations(&self) -> impl Iterator<Item = &Materialization> {
        self.materializations.values()
    }

    /// A materialized root is current only while every provenance leaf is
    /// still the published generation of its partition.  Publishing a
    /// replacement leaf supersedes the leaf generation, which makes every
    /// covering root stale; the root itself stays stored and addressable.
    pub fn is_stale_materialization(&self, root: &GenerationId) -> bool {
        let Some(materialization) = self.materializations.get(root) else {
            return false;
        };
        materialization.leaves.iter().any(|leaf| {
            self.current
                .get(&leaf.id.partition)
                .map(|current| current != &leaf.id)
                .unwrap_or(true)
        })
    }

    /// Recursively flatten a generation into the raw leaves it represents.
    ///
    /// A plain generation is its own single leaf; a materialized root expands
    /// to the leaves recorded in its provenance.  The closure is sorted and
    /// deduplicated by raw generation identity.  `depth` guards against
    /// corrupted cyclic provenance in restored snapshots.
    pub fn leaf_closure(&self, id: &GenerationId) -> Result<Vec<MaterializedLeaf>> {
        let mut leaves = Vec::new();
        let mut stack = vec![(id.clone(), 0usize)];
        let mut seen = BTreeSet::new();
        while let Some((next, depth)) = stack.pop() {
            if depth > 64 {
                return Err(Error::CorruptData(format!(
                    "materialization provenance for {} is cyclic or too deep",
                    next.display()
                )));
            }
            if let Some(materialization) = self.materializations.get(&next) {
                for leaf in materialization.leaves.iter().rev() {
                    stack.push((leaf.id.clone(), depth + 1));
                }
            } else {
                let generation = self
                    .generations
                    .get(&next)
                    .ok_or_else(|| Error::NotFound(next.display()))?;
                if seen.insert(next.clone()) {
                    leaves.push(MaterializedLeaf {
                        id: next.clone(),
                        weight: generation.weight(),
                    });
                }
            }
        }
        leaves.sort();
        Ok(leaves)
    }

    /// Commit a verified rollup sketch as a new, immediately published
    /// partition with durable provenance.  All direct inputs must currently be
    /// published; their weights must be equal so the root's single partition
    /// weight reproduces the exact weighted population of its leaves.
    pub fn commit_materialized(
        &mut self,
        root_id: GenerationId,
        dimensions: Dimensions,
        weight: u32,
        sketch: Sketch,
        encoded: Vec<u8>,
        input_ids: Vec<GenerationId>,
        leaves: Vec<MaterializedLeaf>,
        plan_id: String,
        tree_fingerprint: String,
        shape: crate::merge::TreeShape,
        replay: bool,
        provenance_revision: Option<u64>,
        observer: &mut dyn CatalogObserver,
    ) -> Result<MaterializeReceipt> {
        validate_dimensions(&dimensions)?;
        if weight == 0 {
            return Err(Error::InvalidInput(
                "materialized partition weight must be positive".into(),
            ));
        }
        if self.generations.contains_key(&root_id) {
            return Err(Error::StateConflict(format!(
                "generation {} already exists",
                root_id.display()
            )));
        }
        if self.current.contains_key(&root_id.partition) {
            return Err(Error::StateConflict(format!(
                "materialized partition {} already has a current generation",
                root_id.partition
            )));
        }
        if leaves.is_empty() {
            return Err(Error::InvalidInput(
                "materialized provenance needs at least one raw leaf".into(),
            ));
        }
        let mut unique_leaves = BTreeSet::new();
        for leaf in &leaves {
            let generation = self
                .generations
                .get(&leaf.id)
                .ok_or_else(|| Error::NotFound(leaf.id.display()))?;
            // A fresh materialization may only cover currently published
            // generations.  During snapshot replay the catalog is rebuilt
            // chronologically, so a leaf that was later superseded is already
            // in its historical state; the persisted revision recorded in the
            // provenance is what bounds staleness at query time.
            if !replay && generation.state != GenerationState::Published {
                return Err(Error::StateConflict(format!(
                    "materialization leaf {} is not published",
                    leaf.id.display()
                )));
            }
            if !replay && self.current.get(&leaf.id.partition) != Some(&leaf.id) {
                return Err(Error::StateConflict(format!(
                    "materialization leaf {} is not the current generation",
                    leaf.id.display()
                )));
            }
            if generation.weight() != leaf.weight {
                return Err(Error::StateConflict(format!(
                    "provenance weight for {} differs from catalog weight",
                    leaf.id.display()
                )));
            }
            if leaf.weight != weight {
                return Err(Error::InvalidInput(format!(
                    "materialized partition weight {} must equal every leaf weight, leaf {} has {}",
                    weight,
                    leaf.id.display(),
                    leaf.weight
                )));
            }
            if !unique_leaves.insert(leaf.id.clone()) {
                return Err(Error::InvalidInput(format!(
                    "raw leaf {} appears more than once in provenance",
                    leaf.id.display()
                )));
            }
        }
        let encoded_len = encoded.len();
        let rows = sketch.count();
        self.revision = self
            .revision
            .checked_add(1)
            .ok_or(Error::Overflow("catalog revision"))?;
        // Replay must preserve the revision at which the root originally
        // became visible, even though the replay counter reaches it via a
        // different sequence of events.
        let materialized_revision = match provenance_revision {
            Some(recorded) => {
                if recorded == 0 || recorded > self.revision {
                    return Err(Error::CorruptData(format!(
                        "materialized revision {recorded} is implausible at catalog revision {}",
                        self.revision
                    )));
                }
                recorded
            }
            None => {
                if replay {
                    return Err(Error::CorruptData(
                        "replayed materialization is missing its original revision".into(),
                    ));
                }
                self.revision
            }
        };
        self.generations.insert(
            root_id.clone(),
            Generation {
                id: root_id.clone(),
                dimensions,
                weight,
                state: GenerationState::Published,
                sketch,
                encoded: Some(encoded),
            },
        );
        self.current
            .insert(root_id.partition.clone(), root_id.clone());
        self.materializations.insert(
            root_id.clone(),
            Materialization {
                root: root_id.clone(),
                leaves,
                input_ids,
                materialized_revision,
                plan_id,
                tree_fingerprint,
                shape,
                weight,
            },
        );
        observer.observe(CatalogEvent::AfterPublish {
            id: &root_id,
            revision: self.revision,
        })?;
        let materialization = self.materializations.get(&root_id).unwrap();
        Ok(MaterializeReceipt {
            root: root_id,
            leaves: materialization.leaves.clone(),
            materialized_revision,
            tree_fingerprint: materialization.tree_fingerprint.clone(),
            rows,
            weight,
            encoded_len,
        })
    }

    pub fn snapshot(&self) -> CatalogSnapshot {
        CatalogSnapshot {
            revision: self.revision,
            generations: self.generations.values().cloned().collect(),
            current: self.current.clone(),
            materializations: self.materializations.values().cloned().collect(),
        }
    }

    pub fn restore(snapshot: CatalogSnapshot) -> Result<Self> {
        let mut generations = BTreeMap::new();
        for generation in snapshot.generations {
            validate_dimensions(&generation.dimensions)?;
            if generation.weight == 0 {
                return Err(Error::CorruptData("zero partition weight".into()));
            }
            if matches!(
                generation.state,
                GenerationState::Sealed | GenerationState::Published | GenerationState::Superseded
            ) {
                let encoded = generation.encoded.as_ref().ok_or_else(|| {
                    Error::CorruptData("sealed generation lacks encoded sketch".into())
                })?;
                // Decoding proves the envelope and its retained weights are
                // valid.  Re-encoding the in-memory sketch proves that the
                // bytes describe the same logical sketch without requiring
                // internal Vec order or an unclamped private error accumulator
                // to survive a canonical storage round trip.
                let _decoded = decode(encoded)?;
                if encode_v2(&generation.sketch)? != *encoded {
                    return Err(Error::CorruptData(
                        "encoded sketch differs from in-memory generation".into(),
                    ));
                }
            } else if generation.encoded.is_some() {
                return Err(Error::CorruptData(
                    "mutable generation has encoded publication bytes".into(),
                ));
            }
            if generations
                .insert(generation.id.clone(), generation)
                .is_some()
            {
                return Err(Error::CorruptData("duplicate generation".into()));
            }
        }
        for (partition, id) in &snapshot.current {
            if partition != &id.partition {
                return Err(Error::CorruptData("current partition key mismatch".into()));
            }
            let generation = generations
                .get(id)
                .ok_or_else(|| Error::CorruptData("current generation missing".into()))?;
            if generation.state != GenerationState::Published {
                return Err(Error::CorruptData(
                    "current generation is not published".into(),
                ));
            }
        }
        let published: BTreeSet<_> = generations
            .values()
            .filter(|generation| generation.state == GenerationState::Published)
            .map(|generation| generation.id.partition.clone())
            .collect();
        if published != snapshot.current.keys().cloned().collect() {
            return Err(Error::CorruptData("published/current set mismatch".into()));
        }
        let mut materializations = BTreeMap::new();
        for materialization in &snapshot.materializations {
            let root = generations.get(&materialization.root).ok_or_else(|| {
                Error::CorruptData(format!(
                    "materialization root {} is missing",
                    materialization.root.display()
                ))
            })?;
            if root.state != GenerationState::Published {
                return Err(Error::CorruptData(format!(
                    "materialization root {} is not published",
                    materialization.root.display()
                )));
            }
            if root.weight() != materialization.weight {
                return Err(Error::CorruptData(format!(
                    "materialization weight mismatch for {}",
                    materialization.root.display()
                )));
            }
            if materialization.leaves.is_empty() {
                return Err(Error::CorruptData(format!(
                    "materialization {} has no provenance leaves",
                    materialization.root.display()
                )));
            }
            let mut unique_leaves = BTreeSet::new();
            for leaf in &materialization.leaves {
                let leaf_generation = generations.get(&leaf.id).ok_or_else(|| {
                    Error::CorruptData(format!(
                        "materialization leaf {} is missing",
                        leaf.id.display()
                    ))
                })?;
                if leaf_generation.weight() != leaf.weight {
                    return Err(Error::CorruptData(format!(
                        "materialization leaf weight mismatch for {}",
                        leaf.id.display()
                    )));
                }
                if !unique_leaves.insert(leaf.id.clone()) {
                    return Err(Error::CorruptData(format!(
                        "duplicate provenance leaf {}",
                        leaf.id.display()
                    )));
                }
            }
            if materialization.materialized_revision > snapshot.revision {
                return Err(Error::CorruptData(format!(
                    "materialization revision {} is ahead of catalog revision {}",
                    materialization.materialized_revision, snapshot.revision
                )));
            }
            if materializations
                .insert(materialization.root.clone(), materialization.clone())
                .is_some()
            {
                return Err(Error::CorruptData(format!(
                    "duplicate materialization record for {}",
                    materialization.root.display()
                )));
            }
        }
        Ok(Self {
            revision: snapshot.revision,
            generations,
            current: snapshot.current,
            materializations,
        })
    }

    pub fn merge_inputs(&self, ids: &[GenerationId]) -> Result<Vec<MergeInput>> {
        let mut seen = BTreeSet::new();
        let mut result = Vec::with_capacity(ids.len());
        for id in ids {
            if !seen.insert(id.clone()) {
                return Err(Error::InvalidInput(format!(
                    "duplicate requested input {}",
                    id.display()
                )));
            }
            let generation = self
                .generations
                .get(id)
                .ok_or_else(|| Error::NotFound(id.display()))?;
            result.push(MergeInput {
                id: InputId::new(id.partition.clone(), id.generation)?,
                sketch: generation.sketch.clone(),
                sealed: matches!(
                    generation.state,
                    GenerationState::Sealed
                        | GenerationState::Published
                        | GenerationState::Superseded
                ),
                source_format: 2,
            });
        }
        Ok(result)
    }
}

fn validate_name(value: &str, label: &str) -> Result<()> {
    if value.is_empty()
        || value.len() > 128
        || !value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
    {
        return Err(Error::InvalidInput(format!("invalid {label}: {value:?}")));
    }
    Ok(())
}

fn validate_dimensions(dimensions: &Dimensions) -> Result<()> {
    if dimensions.len() > 32 {
        return Err(Error::InvalidInput("too many dimensions".into()));
    }
    for (key, value) in dimensions {
        validate_name(key, "dimension key")?;
        if value.is_empty()
            || value.len() > 256
            || value
                .chars()
                .any(|character| matches!(character, '\n' | '\r' | '='))
        {
            return Err(Error::InvalidInput(format!(
                "invalid dimension value for {key}"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn id(partition: &str, generation: u64) -> GenerationId {
        GenerationId::new(partition, generation).unwrap()
    }

    #[test]
    fn only_published_generation_is_queryable() {
        let mut catalog = Catalog::new();
        catalog
            .create(id("west", 1), 8, Dimensions::new(), 1)
            .unwrap();
        catalog.ingest(&id("west", 1), 0..100).unwrap();
        assert_eq!(catalog.published().count(), 0);
        catalog
            .seal(&id("west", 1), &mut NoopCatalogObserver)
            .unwrap();
        assert_eq!(catalog.published().count(), 0);
        catalog
            .publish(&id("west", 1), &mut NoopCatalogObserver)
            .unwrap();
        assert_eq!(catalog.published().count(), 1);
    }

    #[test]
    fn publishing_new_generation_supersedes_old_atomically() {
        let mut catalog = Catalog::new();
        for generation in 1..=2 {
            catalog
                .create(id("west", generation), 8, Dimensions::new(), 1)
                .unwrap();
            catalog
                .ingest(
                    &id("west", generation),
                    generation as i64..generation as i64 + 20,
                )
                .unwrap();
            catalog
                .seal(&id("west", generation), &mut NoopCatalogObserver)
                .unwrap();
            catalog
                .publish(&id("west", generation), &mut NoopCatalogObserver)
                .unwrap();
        }
        assert_eq!(catalog.current("west").unwrap().id().generation, 2);
        assert_eq!(
            catalog.get(&id("west", 1)).unwrap().state(),
            GenerationState::Superseded
        );
    }

    #[test]
    fn snapshot_restore_revalidates_bytes() {
        let mut catalog = Catalog::new();
        let mut dimensions = Dimensions::new();
        dimensions.insert("region".into(), "west".into());
        catalog.create(id("p1", 1), 16, dimensions, 3).unwrap();
        catalog.ingest(&id("p1", 1), -50..50).unwrap();
        catalog
            .seal(&id("p1", 1), &mut NoopCatalogObserver)
            .unwrap();
        catalog
            .publish(&id("p1", 1), &mut NoopCatalogObserver)
            .unwrap();
        let restored = Catalog::restore(catalog.snapshot()).unwrap();
        assert_eq!(restored, catalog);
    }

    fn published_leaf(catalog: &mut Catalog, name: &str, generation: u64, weight: u32) -> Sketch {
        let generation_id = id(name, generation);
        catalog
            .create(generation_id.clone(), 16, Dimensions::new(), weight)
            .unwrap();
        catalog.ingest(&generation_id, 0..20).unwrap();
        catalog
            .seal(&generation_id, &mut NoopCatalogObserver)
            .unwrap();
        catalog
            .publish(&generation_id, &mut NoopCatalogObserver)
            .unwrap();
        catalog.get(&generation_id).unwrap().sketch().clone()
    }

    #[test]
    fn materialized_root_records_flattened_provenance_and_becomes_stale() {
        let mut catalog = Catalog::new();
        let left = published_leaf(&mut catalog, "a", 1, 2);
        let right = published_leaf(&mut catalog, "b", 1, 2);
        let sketch = left.merge(&right).unwrap();
        let encoded = encode_v2(&sketch).unwrap();
        let leaves = vec![
            MaterializedLeaf {
                id: id("a", 1),
                weight: 2,
            },
            MaterializedLeaf {
                id: id("b", 1),
                weight: 2,
            },
        ];
        let root_id = id("roll", 1);
        let receipt = catalog
            .commit_materialized(
                root_id.clone(),
                Dimensions::new(),
                2,
                sketch,
                encoded,
                vec![id("a", 1), id("b", 1)],
                leaves.clone(),
                "plan-test".into(),
                "tree-test".into(),
                crate::merge::TreeShape::Balanced,
                false,
                None,
                &mut NoopCatalogObserver,
            )
            .unwrap();
        assert_eq!(receipt.materialized_revision, catalog.revision());
        assert_eq!(catalog.materialization(&root_id).unwrap().leaves, leaves);
        assert!(!catalog.is_stale_materialization(&root_id));
        assert_eq!(catalog.leaf_closure(&root_id).unwrap(), leaves);

        // Replacing leaf a@1 with a@2 must make the old root stale while the
        // root stays stored and addressable.
        published_leaf(&mut catalog, "a", 2, 2);
        assert!(catalog.is_stale_materialization(&root_id));
        assert!(catalog.get(&root_id).is_some());
    }

    #[test]
    fn materialization_rejects_mismatched_leaf_weights() {
        let mut catalog = Catalog::new();
        let left = published_leaf(&mut catalog, "a", 1, 1);
        let right = published_leaf(&mut catalog, "b", 1, 4);
        let sketch = left.merge(&right).unwrap();
        let encoded = encode_v2(&sketch).unwrap();
        let error = catalog
            .commit_materialized(
                id("roll", 1),
                Dimensions::new(),
                1,
                sketch,
                encoded,
                vec![id("a", 1), id("b", 1)],
                vec![
                    MaterializedLeaf {
                        id: id("a", 1),
                        weight: 1,
                    },
                    MaterializedLeaf {
                        id: id("b", 1),
                        weight: 4,
                    },
                ],
                "plan-test".into(),
                "tree-test".into(),
                crate::merge::TreeShape::Balanced,
                false,
                None,
                &mut NoopCatalogObserver,
            )
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
    }

    #[test]
    fn nested_materialization_flattens_to_raw_leaves() {
        let mut catalog = Catalog::new();
        let a = published_leaf(&mut catalog, "a", 1, 1);
        let b = published_leaf(&mut catalog, "b", 1, 1);
        let inner = a.merge(&b).unwrap();
        let inner_id = id("inner", 1);
        catalog
            .commit_materialized(
                inner_id.clone(),
                Dimensions::new(),
                1,
                inner.clone(),
                encode_v2(&inner).unwrap(),
                vec![id("a", 1), id("b", 1)],
                vec![
                    MaterializedLeaf {
                        id: id("a", 1),
                        weight: 1,
                    },
                    MaterializedLeaf {
                        id: id("b", 1),
                        weight: 1,
                    },
                ],
                "plan-inner".into(),
                "tree-inner".into(),
                crate::merge::TreeShape::Balanced,
                false,
                None,
                &mut NoopCatalogObserver,
            )
            .unwrap();
        let c = published_leaf(&mut catalog, "c", 1, 1);
        let mut closure = catalog.leaf_closure(&inner_id).unwrap();
        closure.push(MaterializedLeaf {
            id: id("c", 1),
            weight: 1,
        });
        closure.sort();
        let outer = inner.merge(&c).unwrap();
        let outer_id = id("outer", 1);
        let outer_encoded = encode_v2(&outer).unwrap();
        catalog
            .commit_materialized(
                outer_id.clone(),
                Dimensions::new(),
                1,
                outer,
                outer_encoded,
                vec![inner_id.clone(), id("c", 1)],
                closure.clone(),
                "plan-outer".into(),
                "tree-outer".into(),
                crate::merge::TreeShape::Balanced,
                false,
                None,
                &mut NoopCatalogObserver,
            )
            .unwrap();
        assert_eq!(
            catalog.leaf_closure(&outer_id).unwrap(),
            vec![
                MaterializedLeaf {
                    id: id("a", 1),
                    weight: 1
                },
                MaterializedLeaf {
                    id: id("b", 1),
                    weight: 1
                },
                MaterializedLeaf {
                    id: id("c", 1),
                    weight: 1
                },
            ]
        );
    }
}
