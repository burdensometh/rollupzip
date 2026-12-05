//! Public orchestration boundary and durable engine snapshot.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::catalog::{
    Catalog, Dimensions, GenerationId, GenerationState, NoopCatalogObserver, PublishReceipt,
};
use crate::codec::crc32;
use crate::correction::{self, CorrectionItem, CorrectionReceipt, PartitionCorrectionReceipt};
use crate::error::{Error, Result};
use crate::merge::{self, MergeReceipt, NoopObserver, TreeShape};
use crate::query::{self, QueryOutcome, Selector};
use crate::reference::{Comparison, ContractStatus, ExactStore};

const SNAPSHOT_MAGIC: &[u8; 4] = b"RZS1";
const SNAPSHOT_VERSION: u16 = 1;
const MAX_SNAPSHOT_BYTES: usize = 512 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CreateReceipt {
    pub id: GenerationId,
    pub k: usize,
    pub weight: u32,
    pub dimensions: Dimensions,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealReceipt {
    pub id: GenerationId,
    pub rows: u64,
    pub encoded_len: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SnapshotReceipt {
    pub revision: u64,
    pub generations: usize,
    pub bytes: usize,
    pub checksum: u32,
}

#[derive(Debug, Clone, PartialEq)]
pub struct CompareReceipt {
    pub approximate: query::QuantileReceipt,
    pub comparison: Comparison,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CdfCompareReceipt {
    pub approximate: query::CdfReceipt,
    pub status: ContractStatus,
    pub exact_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Engine {
    catalog: Catalog,
    reference: ExactStore,
}

impl Default for Engine {
    fn default() -> Self {
        Self::new()
    }
}

impl Engine {
    pub fn new() -> Self {
        Self {
            catalog: Catalog::new(),
            reference: ExactStore::new(),
        }
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn reference(&self) -> &ExactStore {
        &self.reference
    }

    pub fn create_partition(
        &mut self,
        id: GenerationId,
        k: usize,
        dimensions: Dimensions,
        weight: u32,
    ) -> Result<CreateReceipt> {
        let mut catalog = self.catalog.clone();
        let mut reference = self.reference.clone();
        catalog.create(id.clone(), k, dimensions.clone(), weight)?;
        reference.create(id.clone(), dimensions.clone(), weight)?;
        self.catalog = catalog;
        self.reference = reference;
        Ok(CreateReceipt {
            id,
            k,
            weight,
            dimensions,
        })
    }

    pub fn ingest(&mut self, id: &GenerationId, values: &[i64]) -> Result<u64> {
        let mut catalog = self.catalog.clone();
        let mut reference = self.reference.clone();
        let sketch_rows = catalog.ingest(id, values.iter().copied())?;
        let exact_rows = reference.ingest(id, values.iter().copied())?;
        if sketch_rows != exact_rows {
            return Err(Error::StateConflict(
                "sketch and exact ingestion diverged".into(),
            ));
        }
        self.catalog = catalog;
        self.reference = reference;
        Ok(sketch_rows)
    }

    pub fn seal(&mut self, id: &GenerationId) -> Result<SealReceipt> {
        let mut catalog = self.catalog.clone();
        let mut reference = self.reference.clone();
        let encoded_len = catalog.seal(id, &mut NoopCatalogObserver)?;
        reference.seal(id)?;
        let rows = catalog.get(id).unwrap().sketch().count();
        self.catalog = catalog;
        self.reference = reference;
        Ok(SealReceipt {
            id: id.clone(),
            rows,
            encoded_len,
        })
    }

    pub fn publish(&mut self, id: &GenerationId) -> Result<PublishReceipt> {
        let mut catalog = self.catalog.clone();
        let mut reference = self.reference.clone();
        let receipt = catalog.publish(id, &mut NoopCatalogObserver)?;
        reference.publish(id)?;
        self.catalog = catalog;
        self.reference = reference;
        Ok(receipt)
    }

    /// Apply an atomic batch correction and republish every affected partition
    /// under a new generation.
    ///
    /// The whole request is validated against live state before any mutation:
    /// every partition must exist, its current published generation must still
    /// be the generation the correction names, and every multiset removal must
    /// be fully covered by the exact reference population.  Only then are the
    /// sketch and the exact store rebuilt together; a failure at any point
    /// discards the cloned state and leaves this engine unchanged.
    pub fn correct(&mut self, items: &[CorrectionItem]) -> Result<CorrectionReceipt> {
        if items.is_empty() {
            return Err(Error::InvalidInput(
                "correction batch must name at least one partition".into(),
            ));
        }

        // Phase 1: full pre-flight validation on immutable live state.  Keeping
        // this phase side-effect free is what makes the batch all-or-nothing.
        struct PlannedCorrection {
            source_id: GenerationId,
            new_id: GenerationId,
            corrected_values: Vec<i64>,
            k: usize,
            dimensions: Dimensions,
            weight: u32,
            removed_rows: u64,
            inserted_rows: u64,
        }

        let mut plans: Vec<PlannedCorrection> = Vec::with_capacity(items.len());
        let mut seen = std::collections::BTreeSet::new();
        for item in items {
            let partition_id = GenerationId::new(item.partition.clone(), item.expected_generation)?;
            if !seen.insert(partition_id.clone()) {
                return Err(Error::InvalidInput(format!(
                    "duplicate correction for {}",
                    partition_id.display()
                )));
            }
            if item.is_noop() {
                return Err(Error::InvalidInput(format!(
                    "correction for {} neither removes nor inserts rows",
                    partition_id.display()
                )));
            }

            let current = self
                .catalog
                .current(&item.partition)
                .ok_or_else(|| Error::NotFound(format!("partition {}", item.partition)))?;
            if current.id().generation != item.expected_generation {
                return Err(Error::StateConflict(format!(
                    "partition {} current generation {} no longer matches correction source {}",
                    item.partition,
                    current.id().generation,
                    item.expected_generation
                )));
            }

            let exact_values = self
                .reference
                .values_of(&partition_id)
                .ok_or_else(|| Error::NotFound(format!("exact {}", partition_id.display())))?;
            correction::ensure_removable(exact_values, &item.removals)?;

            let removed_rows: u64 = item.removals.iter().try_fold(0u64, |sum, removal| {
                sum.checked_add(removal.count)
                    .ok_or(Error::Overflow("removed row count"))
            })?;
            let inserted_rows = u64::try_from(item.inserts.len())
                .map_err(|_| Error::Overflow("inserted row count"))?;
            let new_count = current
                .sketch()
                .count()
                .checked_sub(removed_rows)
                .ok_or(Error::Overflow("corrected row count"))?
                .checked_add(inserted_rows)
                .ok_or(Error::Overflow("corrected row count"))?;
            // A generation must stay representable by compactor level weights
            // (each retained item stands in for a positive number of rows).
            if new_count > i64::MAX as u64 {
                return Err(Error::Overflow("corrected row count"));
            }

            let highest = self
                .catalog
                .all_generations()
                .filter(|generation| generation.id().partition == item.partition)
                .map(|generation| generation.id().generation)
                .max()
                .unwrap_or(0);
            let new_generation = highest
                .checked_add(1)
                .ok_or(Error::Overflow("generation number"))?;
            let new_id = GenerationId::new(item.partition.clone(), new_generation)?;

            let corrected_values =
                correction::apply_correction(exact_values, &item.removals, &item.inserts)?;
            debug_assert_eq!(corrected_values.len() as u64, new_count);

            plans.push(PlannedCorrection {
                source_id: partition_id,
                new_id,
                corrected_values,
                k: current.sketch().k(),
                dimensions: current.dimensions().clone(),
                weight: current.weight(),
                removed_rows,
                inserted_rows,
            });
        }

        // Phase 2: rebuild on clones.  Any error here is returned before the
        // cloned stores replace the live ones, so a partial correction is
        // never observable.
        let mut catalog = self.catalog.clone();
        let mut reference = self.reference.clone();
        let mut receipts = Vec::with_capacity(plans.len());
        for plan in plans {
            catalog.create(
                plan.new_id.clone(),
                plan.k,
                plan.dimensions.clone(),
                plan.weight,
            )?;
            reference.create(plan.new_id.clone(), plan.dimensions, plan.weight)?;

            let sketch_rows =
                catalog.ingest(&plan.new_id, plan.corrected_values.iter().copied())?;
            let exact_rows =
                reference.ingest(&plan.new_id, plan.corrected_values.iter().copied())?;
            if sketch_rows != exact_rows || sketch_rows != plan.corrected_values.len() as u64 {
                return Err(Error::StateConflict(
                    "correction rebuilt divergent stores".into(),
                ));
            }

            catalog.seal(&plan.new_id, &mut NoopCatalogObserver)?;
            reference.seal(&plan.new_id)?;
            catalog.publish(&plan.new_id, &mut NoopCatalogObserver)?;
            reference.publish(&plan.new_id)?;

            let rows = catalog.get(&plan.new_id).unwrap().sketch().count();
            receipts.push(PartitionCorrectionReceipt {
                partition: plan.new_id.partition.clone(),
                source_generation: plan.source_id.generation,
                new_id: plan.new_id,
                removed_rows: plan.removed_rows,
                inserted_rows: plan.inserted_rows,
                rows,
            });
        }

        let revision = catalog.revision();
        self.catalog = catalog;
        self.reference = reference;
        Ok(CorrectionReceipt {
            partitions: receipts,
            revision,
        })
    }

    pub fn quantile(
        &self,
        selector: &Selector,
        fraction: f64,
    ) -> Result<QueryOutcome<query::QuantileReceipt>> {
        query::quantile(&self.catalog, selector, fraction)
    }

    pub fn cdf(&self, selector: &Selector, value: i64) -> Result<QueryOutcome<query::CdfReceipt>> {
        query::cdf(&self.catalog, selector, value)
    }

    pub fn compare_quantile(&self, selector: &Selector, fraction: f64) -> Result<CompareReceipt> {
        let QueryOutcome::Value(approximate) = self.quantile(selector, fraction)? else {
            return Err(Error::EmptyPopulation);
        };
        let comparison = self.reference.compare_quantile(selector, &approximate)?;
        Ok(CompareReceipt {
            approximate,
            comparison,
        })
    }

    pub fn compare_cdf(&self, selector: &Selector, value: i64) -> Result<CdfCompareReceipt> {
        let QueryOutcome::Value(approximate) = self.cdf(selector, value)? else {
            return Err(Error::EmptyPopulation);
        };
        let exact = self.reference.cdf(selector, value)?;
        let status = self.reference.compare_cdf(selector, &approximate)?;
        Ok(CdfCompareReceipt {
            approximate,
            status,
            exact_count: exact.count,
        })
    }

    pub fn rollup(&self, ids: &[GenerationId], shape: TreeShape) -> Result<MergeReceipt> {
        let inputs = self.catalog.merge_inputs(ids)?;
        let plan = merge::plan(&inputs, shape)?;
        merge::execute(&plan, &inputs, &mut NoopObserver)
    }

    pub fn snapshot_bytes(&self) -> Result<Vec<u8>> {
        let catalog_snapshot = self.catalog.snapshot();
        let exact_rows: BTreeMap<_, _> = self
            .reference
            .export_rows()
            .into_iter()
            .map(|row| (row.0.clone(), row))
            .collect();
        if exact_rows.len() != catalog_snapshot.generations.len() {
            return Err(Error::StateConflict(
                "catalog and exact generation sets differ".into(),
            ));
        }

        let mut writer = Writer::new();
        writer.u16(SNAPSHOT_VERSION);
        writer.u64(catalog_snapshot.revision);
        writer.u32(to_u32(
            catalog_snapshot.generations.len(),
            "snapshot generations",
        )?);
        for generation in &catalog_snapshot.generations {
            let row = exact_rows.get(generation.id()).ok_or_else(|| {
                Error::StateConflict(format!(
                    "missing exact rows for {}",
                    generation.id().display()
                ))
            })?;
            if row.1 != *generation.dimensions() || row.2 != generation.weight() {
                return Err(Error::StateConflict(format!(
                    "metadata differs for {}",
                    generation.id().display()
                )));
            }
            writer.string(&generation.id().partition)?;
            writer.u64(generation.id().generation);
            writer.u32(to_u32(generation.sketch().k(), "snapshot capacity")?);
            writer.u32(generation.weight());
            writer.u8(match generation.state() {
                GenerationState::Mutable => 0,
                GenerationState::Sealed => 1,
                GenerationState::Published => 2,
                GenerationState::Superseded => 3,
            });
            writer.u16(to_u16(generation.dimensions().len(), "dimension count")?);
            for (key, value) in generation.dimensions() {
                writer.string(key)?;
                writer.string(value)?;
            }
            writer.u64(row.3.len() as u64);
            for value in &row.3 {
                writer.i64(*value);
            }
        }
        finish_snapshot(writer.finish())
    }

    pub fn from_snapshot_bytes(bytes: &[u8]) -> Result<Self> {
        let payload = open_snapshot(bytes)?;
        let mut reader = Reader::new(payload);
        let version = reader.u16()?;
        if version != SNAPSHOT_VERSION {
            return Err(Error::UnsupportedVersion(version));
        }
        let declared_revision = reader.u64()?;
        let count = reader.u32()? as usize;
        let mut records = Vec::with_capacity(count);
        for _ in 0..count {
            let partition = reader.string()?;
            let generation_number = reader.u64()?;
            let id = GenerationId::new(partition, generation_number)?;
            let k = reader.u32()? as usize;
            let weight = reader.u32()?;
            let state = match reader.u8()? {
                0 => GenerationState::Mutable,
                1 => GenerationState::Sealed,
                2 => GenerationState::Published,
                3 => GenerationState::Superseded,
                other => {
                    return Err(Error::CorruptData(format!(
                        "unknown generation state {other}"
                    )))
                }
            };
            let dimension_count = reader.u16()? as usize;
            let mut dimensions = Dimensions::new();
            for _ in 0..dimension_count {
                let key = reader.string()?;
                let value = reader.string()?;
                if dimensions.insert(key, value).is_some() {
                    return Err(Error::CorruptData("duplicate dimension key".into()));
                }
            }
            let value_count = reader.u64()?;
            let value_count = usize::try_from(value_count)
                .map_err(|_| Error::CorruptData("snapshot value count too large".into()))?;
            if value_count > reader.remaining() / 8 {
                return Err(Error::CorruptData("snapshot values exceed payload".into()));
            }
            let mut values = Vec::with_capacity(value_count);
            for _ in 0..value_count {
                values.push(reader.i64()?);
            }
            records.push(SnapshotGeneration {
                id,
                k,
                weight,
                state,
                dimensions,
                values,
            });
        }
        if !reader.is_empty() {
            return Err(Error::CorruptData("trailing snapshot payload".into()));
        }
        records.sort_by(|left, right| left.id.cmp(&right.id));

        let mut engine = Self::new();
        for record in &records {
            engine.create_partition(
                record.id.clone(),
                record.k,
                record.dimensions.clone(),
                record.weight,
            )?;
            engine.ingest(&record.id, &record.values)?;
            if record.state != GenerationState::Mutable {
                engine.seal(&record.id)?;
            }
        }
        // Replaying every formerly published generation in generation order
        // reconstructs both current and superseded state.
        for record in &records {
            if matches!(
                record.state,
                GenerationState::Published | GenerationState::Superseded
            ) {
                engine.publish(&record.id)?;
            }
        }
        if engine.catalog.revision() != declared_revision {
            return Err(Error::CorruptData(format!(
                "snapshot revision {declared_revision} does not match replayed {}",
                engine.catalog.revision()
            )));
        }
        for record in &records {
            if engine.catalog.get(&record.id).unwrap().state() != record.state {
                return Err(Error::CorruptData(format!(
                    "state replay differs for {}",
                    record.id.display()
                )));
            }
        }
        Ok(engine)
    }

    pub fn save(&self, path: impl AsRef<Path>) -> Result<SnapshotReceipt> {
        let bytes = self.snapshot_bytes()?;
        let path = path.as_ref();
        let parent = path
            .parent()
            .ok_or_else(|| Error::InvalidInput("snapshot path has no parent".into()))?;
        fs::create_dir_all(parent)?;
        let temporary = path.with_extension("tmp");
        fs::write(&temporary, &bytes)?;
        fs::rename(&temporary, path)?;
        Ok(SnapshotReceipt {
            revision: self.catalog.revision(),
            generations: self.catalog.all_generations().count(),
            bytes: bytes.len(),
            checksum: u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap()),
        })
    }

    pub fn open(path: impl AsRef<Path>) -> Result<(Self, SnapshotReceipt)> {
        let bytes = fs::read(path)?;
        let engine = Self::from_snapshot_bytes(&bytes)?;
        let receipt = SnapshotReceipt {
            revision: engine.catalog.revision(),
            generations: engine.catalog.all_generations().count(),
            bytes: bytes.len(),
            checksum: u32::from_le_bytes(bytes[bytes.len() - 4..].try_into().unwrap()),
        };
        Ok((engine, receipt))
    }
}

#[derive(Debug)]
struct SnapshotGeneration {
    id: GenerationId,
    k: usize,
    weight: u32,
    state: GenerationState,
    dimensions: Dimensions,
    values: Vec<i64>,
}

fn finish_snapshot(payload: Vec<u8>) -> Result<Vec<u8>> {
    if payload.len() > MAX_SNAPSHOT_BYTES {
        return Err(Error::InvalidInput("snapshot payload exceeds limit".into()));
    }
    let mut bytes = Vec::with_capacity(8 + payload.len() + 4);
    bytes.extend_from_slice(SNAPSHOT_MAGIC);
    bytes.extend_from_slice(&to_u32(payload.len(), "snapshot length")?.to_le_bytes());
    bytes.extend_from_slice(&payload);
    bytes.extend_from_slice(&crc32(&payload).to_le_bytes());
    Ok(bytes)
}

fn open_snapshot(bytes: &[u8]) -> Result<&[u8]> {
    if bytes.len() < 12 || &bytes[..4] != SNAPSHOT_MAGIC {
        return Err(Error::CorruptData("invalid engine snapshot header".into()));
    }
    let length = u32::from_le_bytes(bytes[4..8].try_into().unwrap()) as usize;
    if length > MAX_SNAPSHOT_BYTES || bytes.len() != 8 + length + 4 {
        return Err(Error::CorruptData("engine snapshot length mismatch".into()));
    }
    let payload = &bytes[8..8 + length];
    let expected = u32::from_le_bytes(bytes[8 + length..].try_into().unwrap());
    let actual = crc32(payload);
    if expected != actual {
        return Err(Error::CorruptData(
            "engine snapshot checksum mismatch".into(),
        ));
    }
    Ok(payload)
}

fn to_u32(value: usize, label: &'static str) -> Result<u32> {
    u32::try_from(value).map_err(|_| Error::Overflow(label))
}

fn to_u16(value: usize, label: &'static str) -> Result<u16> {
    u16::try_from(value).map_err(|_| Error::Overflow(label))
}

struct Writer {
    bytes: Vec<u8>,
}

impl Writer {
    fn new() -> Self {
        Self { bytes: Vec::new() }
    }

    fn u8(&mut self, value: u8) {
        self.bytes.push(value);
    }

    fn u16(&mut self, value: u16) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn u32(&mut self, value: u32) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn u64(&mut self, value: u64) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn i64(&mut self, value: i64) {
        self.bytes.extend_from_slice(&value.to_le_bytes());
    }

    fn string(&mut self, value: &str) -> Result<()> {
        self.u16(to_u16(value.len(), "snapshot string")?);
        self.bytes.extend_from_slice(value.as_bytes());
        Ok(())
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

struct Reader<'a> {
    bytes: &'a [u8],
    cursor: usize,
}

impl<'a> Reader<'a> {
    fn new(bytes: &'a [u8]) -> Self {
        Self { bytes, cursor: 0 }
    }

    fn remaining(&self) -> usize {
        self.bytes.len() - self.cursor
    }

    fn is_empty(&self) -> bool {
        self.remaining() == 0
    }

    fn take<const N: usize>(&mut self) -> Result<[u8; N]> {
        if self.remaining() < N {
            return Err(Error::CorruptData("unexpected end of snapshot".into()));
        }
        let result = self.bytes[self.cursor..self.cursor + N].try_into().unwrap();
        self.cursor += N;
        Ok(result)
    }

    fn u8(&mut self) -> Result<u8> {
        Ok(self.take::<1>()?[0])
    }

    fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.take()?))
    }

    fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take()?))
    }

    fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take()?))
    }

    fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.take()?))
    }

    fn string(&mut self) -> Result<String> {
        let length = self.u16()? as usize;
        if self.remaining() < length {
            return Err(Error::CorruptData("snapshot string exceeds payload".into()));
        }
        let bytes = &self.bytes[self.cursor..self.cursor + length];
        self.cursor += length;
        String::from_utf8(bytes.to_vec())
            .map_err(|_| Error::CorruptData("snapshot string is not UTF-8".into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::correction::{CorrectionItem, ObservationRemoval};

    fn populated_engine() -> Engine {
        let mut engine = Engine::new();
        for (name, generation, start, region) in [("a", 1, 0, "west"), ("b", 1, 1_000, "east")] {
            let id = GenerationId::new(name, generation).unwrap();
            let mut dimensions = Dimensions::new();
            dimensions.insert("region".into(), region.into());
            engine
                .create_partition(id.clone(), 16, dimensions, 1)
                .unwrap();
            engine
                .ingest(&id, &(start..start + 200).collect::<Vec<_>>())
                .unwrap();
            engine.seal(&id).unwrap();
            engine.publish(&id).unwrap();
        }
        engine
    }

    #[test]
    fn engine_updates_sketch_and_reference_together() {
        let engine = populated_engine();
        let result = engine.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(result.comparison.status, ContractStatus::Satisfied);
        assert_eq!(result.approximate.weighted_population, 400);
    }

    #[test]
    fn snapshot_round_trip_preserves_results() {
        let engine = populated_engine();
        let bytes = engine.snapshot_bytes().unwrap();
        let reopened = Engine::from_snapshot_bytes(&bytes).unwrap();
        assert_eq!(
            engine.quantile(&Selector::new(), 0.9).unwrap(),
            reopened.quantile(&Selector::new(), 0.9).unwrap()
        );
        assert_eq!(engine.catalog.revision(), reopened.catalog.revision());
    }

    #[test]
    fn snapshot_corruption_is_rejected() {
        let mut bytes = populated_engine().snapshot_bytes().unwrap();
        bytes[20] ^= 0x01;
        assert!(matches!(
            Engine::from_snapshot_bytes(&bytes),
            Err(Error::CorruptData(_))
        ));
    }

    #[test]
    fn rollup_binds_published_generations() {
        let engine = populated_engine();
        let ids = vec![
            GenerationId::new("a", 1).unwrap(),
            GenerationId::new("b", 1).unwrap(),
        ];
        let receipt = engine.rollup(&ids, TreeShape::Balanced).unwrap();
        assert_eq!(receipt.sketch.count(), 400);
        assert_eq!(receipt.input_ids.len(), 2);
    }

    fn published_partition(
        engine: &mut Engine,
        name: &str,
        generation: u64,
        values: &[i64],
        weight: u32,
        region: &str,
    ) {
        let id = GenerationId::new(name, generation).unwrap();
        let mut dimensions = Dimensions::new();
        dimensions.insert("region".into(), region.into());
        engine.create_partition(id, 16, dimensions, weight).unwrap();
        engine
            .ingest(&GenerationId::new(name, generation).unwrap(), values)
            .unwrap();
        engine
            .seal(&GenerationId::new(name, generation).unwrap())
            .unwrap();
        engine
            .publish(&GenerationId::new(name, generation).unwrap())
            .unwrap();
    }

    fn two_partition_engine() -> Engine {
        let mut engine = Engine::new();
        published_partition(
            &mut engine,
            "west",
            1,
            &[1, 1, 2, 3, 5, 8, 13, 21],
            2,
            "west",
        );
        published_partition(&mut engine, "east", 1, &[100, 101, 102, 103], 1, "east");
        engine
    }

    #[test]
    fn correction_rebuilds_sketch_and_reference_under_new_generation() {
        let mut engine = two_partition_engine();
        let before = engine.quantile(&Selector::new(), 0.5).unwrap();
        let QueryOutcome::Value(before) = before else {
            panic!("expected value")
        };
        assert_eq!(before.weighted_population, 20);

        let item = CorrectionItem::new(
            "west",
            1,
            vec![ObservationRemoval::new(1, 2).unwrap()],
            vec![30, 31],
        );
        let receipt = engine.correct(&[item]).unwrap();
        assert_eq!(receipt.partitions.len(), 1);
        let partition = &receipt.partitions[0];
        assert_eq!(partition.source_generation, 1);
        assert_eq!(partition.new_id, GenerationId::new("west", 2).unwrap());
        assert_eq!(partition.removed_rows, 2);
        assert_eq!(partition.inserted_rows, 2);
        assert_eq!(partition.rows, 8);

        // The new generation is current and published; the old one is retained
        // and marked superseded.
        assert_eq!(
            engine.catalog.current("west").unwrap().id(),
            &GenerationId::new("west", 2).unwrap()
        );
        assert_eq!(
            engine
                .catalog
                .get(&GenerationId::new("west", 1).unwrap())
                .unwrap()
                .state(),
            GenerationState::Superseded
        );

        // Exact reference matches the corrected multiset.
        let exact = engine
            .reference
            .values_of(&GenerationId::new("west", 2).unwrap())
            .unwrap();
        assert_eq!(exact, &[2, 3, 5, 8, 13, 21, 30, 31]);
        assert_eq!(
            engine
                .reference
                .values_of(&GenerationId::new("west", 1).unwrap())
                .unwrap(),
            &[1, 1, 2, 3, 5, 8, 13, 21]
        );

        // Population, quantile and exact comparison stay consistent after the
        // replacement generation takes over.
        let QueryOutcome::Value(after) = engine.quantile(&Selector::new(), 0.5).unwrap() else {
            panic!("expected value")
        };
        assert_eq!(after.weighted_population, 20);
        let comparison = engine.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(comparison.comparison.status, ContractStatus::Satisfied);
    }

    #[test]
    fn batch_correction_republishes_every_partition_together() {
        let mut engine = two_partition_engine();
        let receipt = engine
            .correct(&[
                CorrectionItem::new(
                    "west",
                    1,
                    vec![ObservationRemoval::new(1, 1).unwrap()],
                    vec![99],
                ),
                CorrectionItem::new(
                    "east",
                    1,
                    vec![ObservationRemoval::new(102, 1).unwrap()],
                    vec![200],
                ),
            ])
            .unwrap();
        assert_eq!(receipt.partitions.len(), 2);
        assert_eq!(engine.catalog.current("west").unwrap().id().generation, 2);
        assert_eq!(engine.catalog.current("east").unwrap().id().generation, 2);
        assert_eq!(
            engine
                .reference
                .values_of(&GenerationId::new("west", 2).unwrap())
                .unwrap(),
            &[1, 2, 3, 5, 8, 13, 21, 99]
        );
        assert_eq!(
            engine
                .reference
                .values_of(&GenerationId::new("east", 2).unwrap())
                .unwrap(),
            &[100, 101, 103, 200]
        );
        let comparison = engine.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(comparison.comparison.status, ContractStatus::Satisfied);
    }

    #[test]
    fn missing_partition_rejects_the_whole_batch() {
        let mut engine = two_partition_engine();
        let revision_before = engine.catalog.revision();
        let result = engine.correct(&[CorrectionItem::new("ghost", 1, vec![], vec![1])]);
        assert!(matches!(result, Err(Error::NotFound(_))));
        assert_eq!(engine.catalog.revision(), revision_before);
        assert!(engine
            .catalog
            .get(&GenerationId::new("ghost", 2).unwrap())
            .is_none());
    }

    #[test]
    fn stale_generation_rejects_the_whole_batch() {
        let mut engine = two_partition_engine();
        let revision_before = engine.catalog.revision();

        // Move west to generation 2 through an ordinary republish first.
        published_partition(&mut engine, "west", 2, &[7, 8, 9], 2, "west");
        let result = engine.correct(&[CorrectionItem::new(
            "west",
            1,
            vec![ObservationRemoval::new(7, 1).unwrap()],
            vec![],
        )]);
        assert!(matches!(result, Err(Error::StateConflict(_))));
        assert_eq!(engine.catalog.current("west").unwrap().id().generation, 2);
        assert!(engine
            .catalog
            .get(&GenerationId::new("west", 3).unwrap())
            .is_none());
        assert!(revision_before < engine.catalog.revision());
    }

    #[test]
    fn multiset_underflow_rejects_and_changes_nothing() {
        let mut engine = two_partition_engine();
        let revision_before = engine.catalog.revision();
        let result = engine.correct(&[
            CorrectionItem::new(
                "west",
                1,
                vec![ObservationRemoval::new(1, 3).unwrap()],
                vec![99],
            ),
            CorrectionItem::new("east", 1, vec![], vec![1]),
        ]);
        assert!(matches!(result, Err(Error::StateConflict(_))));
        assert_eq!(engine.catalog.revision(), revision_before);
        assert!(engine
            .catalog
            .get(&GenerationId::new("west", 2).unwrap())
            .is_none());
        assert!(engine
            .catalog
            .get(&GenerationId::new("east", 2).unwrap())
            .is_none());
        // East must not have been touched either, even though it was valid.
        assert_eq!(
            engine
                .reference
                .values_of(&GenerationId::new("east", 1).unwrap())
                .unwrap(),
            &[100, 101, 102, 103]
        );
    }

    #[test]
    fn duplicate_and_noop_corrections_are_rejected() {
        let mut engine = two_partition_engine();
        let duplicate = engine.correct(&[
            CorrectionItem::new("west", 1, vec![], vec![1]),
            CorrectionItem::new("west", 1, vec![], vec![2]),
        ]);
        assert!(matches!(duplicate, Err(Error::InvalidInput(_))));
        let noop = engine.correct(&[CorrectionItem::new("west", 1, vec![], vec![])]);
        assert!(matches!(noop, Err(Error::InvalidInput(_))));
    }

    #[test]
    fn corrected_generations_survive_snapshot_round_trip() {
        let mut engine = two_partition_engine();
        engine
            .correct(&[CorrectionItem::new(
                "west",
                1,
                vec![ObservationRemoval::new(1, 2).unwrap()],
                vec![30, 31],
            )])
            .unwrap();
        let bytes = engine.snapshot_bytes().unwrap();
        let reopened = Engine::from_snapshot_bytes(&bytes).unwrap();

        assert_eq!(
            reopened.catalog.current("west").unwrap().id(),
            &GenerationId::new("west", 2).unwrap()
        );
        assert_eq!(
            reopened
                .catalog
                .get(&GenerationId::new("west", 1).unwrap())
                .unwrap()
                .state(),
            GenerationState::Superseded
        );
        assert_eq!(
            engine.quantile(&Selector::new(), 0.5).unwrap(),
            reopened.quantile(&Selector::new(), 0.5).unwrap()
        );
        let comparison = reopened.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(comparison.comparison.status, ContractStatus::Satisfied);
    }

    #[test]
    fn superseded_generation_remains_addressable_for_rollups() {
        let mut engine = two_partition_engine();
        engine
            .correct(&[CorrectionItem::new(
                "west",
                1,
                vec![ObservationRemoval::new(1, 1).unwrap()],
                vec![40],
            )])
            .unwrap();
        // The original generation stays usable in an explicit rollup even
        // though queries now bind generation 2.
        let receipt = engine
            .rollup(
                &[
                    GenerationId::new("west", 1).unwrap(),
                    GenerationId::new("east", 1).unwrap(),
                ],
                TreeShape::Balanced,
            )
            .unwrap();
        assert_eq!(receipt.sketch.count(), 12);
    }

    #[test]
    fn correction_may_publish_an_empty_generation() {
        let mut engine = Engine::new();
        published_partition(&mut engine, "p", 1, &[5, 5, 5], 1, "west");
        engine
            .correct(&[CorrectionItem::new(
                "p",
                1,
                vec![ObservationRemoval::new(5, 3).unwrap()],
                vec![],
            )])
            .unwrap();
        let new_id = GenerationId::new("p", 2).unwrap();
        assert_eq!(engine.catalog.get(&new_id).unwrap().sketch().count(), 0);
        assert_eq!(
            engine.reference.values_of(&new_id).unwrap(),
            Vec::<i64>::new()
        );
        assert!(matches!(
            engine.quantile(&Selector::new(), 0.5).unwrap(),
            QueryOutcome::Empty {
                reason: crate::query::EmptyReason::MatchingPopulationEmpty,
                ..
            }
        ));
        // A further correction can repopulate the partition at generation 3.
        engine
            .correct(&[CorrectionItem::new("p", 2, vec![], vec![1, 2])])
            .unwrap();
        assert_eq!(
            engine
                .reference
                .values_of(&GenerationId::new("p", 3).unwrap())
                .unwrap(),
            &[1, 2]
        );
    }

    #[test]
    fn correction_keeps_dimensions_weight_and_capacity() {
        let mut engine = Engine::new();
        let mut dimensions = Dimensions::new();
        dimensions.insert("region".into(), "west".into());
        dimensions.insert("class".into(), "latency".into());
        engine
            .create_partition(GenerationId::new("p", 1).unwrap(), 32, dimensions, 7)
            .unwrap();
        engine
            .ingest(&GenerationId::new("p", 1).unwrap(), &[1, 2, 3, 4])
            .unwrap();
        engine.seal(&GenerationId::new("p", 1).unwrap()).unwrap();
        engine.publish(&GenerationId::new("p", 1).unwrap()).unwrap();
        engine
            .correct(&[CorrectionItem::new(
                "p",
                1,
                vec![ObservationRemoval::new(2, 1).unwrap()],
                vec![9],
            )])
            .unwrap();
        let current = engine.catalog.current("p").unwrap();
        assert_eq!(current.weight(), 7);
        assert_eq!(current.sketch().k(), 32);
        assert_eq!(
            current.dimensions().get("region").map(String::as_str),
            Some("west")
        );
        assert_eq!(
            current.dimensions().get("class").map(String::as_str),
            Some("latency")
        );
    }
}
