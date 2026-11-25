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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogSnapshot {
    pub revision: u64,
    pub generations: Vec<Generation>,
    pub current: BTreeMap<String, GenerationId>,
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

    pub fn snapshot(&self) -> CatalogSnapshot {
        CatalogSnapshot {
            revision: self.revision,
            generations: self.generations.values().cloned().collect(),
            current: self.current.clone(),
        }
    }

    pub fn restore(snapshot: CatalogSnapshot) -> Result<Self> {
        let mut generations = BTreeMap::new();
        for mut generation in snapshot.generations {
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
        Ok(Self {
            revision: snapshot.revision,
            generations,
            current: snapshot.current,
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
}
