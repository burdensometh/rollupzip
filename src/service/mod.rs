//! Public orchestration boundary and durable engine snapshot.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::catalog::{
    Catalog, Dimensions, GenerationId, GenerationState, ImportReceipt, NoopCatalogObserver,
    PublishReceipt,
};
use crate::codec::Format;
use crate::codec::crc32;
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

/// One persisted record presented for migration: its target identity, the
/// partition metadata, and the exact bytes the legacy or current writer
/// produced.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MigrationRequest {
    pub id: GenerationId,
    pub dimensions: Dimensions,
    pub weight: u32,
    pub bytes: Vec<u8>,
}

/// A record that could not be migrated.  The failure is isolated to this
/// record: it left no catalog or reference state behind, and the rest of the
/// batch was still attempted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QuarantinedRecord {
    pub id: GenerationId,
    pub error: Error,
}

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct MigrationReport {
    pub migrated: Vec<ImportReceipt>,
    pub quarantined: Vec<QuarantinedRecord>,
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

    /// Migrate a batch of persisted records into sealed generations.
    ///
    /// Every record is applied in its own transaction: the catalog and the
    /// exact reference store are updated together, or the record lands in
    /// `quarantined` with its error and the batch continues.  Legacy v1
    /// records carry their raw observations, so the exact store is replayed
    /// from them and contract checks keep working.  A record that is already
    /// canonical v2 needs no migration; adopting one here would leave the
    /// exact store without recoverable rows, so it is quarantined with a
    /// clear reason instead of silently degrading the reference.
    pub fn migrate_encoded(&mut self, records: Vec<MigrationRequest>) -> MigrationReport {
        let mut report = MigrationReport::default();
        for record in records {
            match self.migrate_one(&record) {
                Ok(receipt) => report.migrated.push(receipt),
                Err(error) => report.quarantined.push(QuarantinedRecord {
                    id: record.id,
                    error,
                }),
            }
        }
        report
    }

    fn migrate_one(&mut self, record: &MigrationRequest) -> Result<ImportReceipt> {
        let mut catalog = self.catalog.clone();
        let mut reference = self.reference.clone();
        let receipt = catalog.import_encoded(
            record.id.clone(),
            record.dimensions.clone(),
            record.weight,
            &record.bytes,
        )?;
        if receipt.source_format != Format::V1 {
            return Err(Error::InvalidInput(format!(
                "record for {} is already canonical v2; only legacy v1 records need migration",
                record.id.display()
            )));
        }
        let values = receipt.recovered_values.as_deref().ok_or_else(|| {
            Error::CorruptData("v1 record yielded no observations".into())
        })?;
        reference.create(
            record.id.clone(),
            record.dimensions.clone(),
            record.weight,
        )?;
        reference.ingest(&record.id, values.iter().copied())?;
        reference.seal(&record.id)?;
        self.catalog = catalog;
        self.reference = reference;
        Ok(receipt)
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

    fn migration_request(
        partition: &str,
        generation: u64,
        weight: u32,
        bytes: Vec<u8>,
    ) -> MigrationRequest {
        let mut dimensions = Dimensions::new();
        dimensions.insert("region".into(), partition.into());
        MigrationRequest {
            id: GenerationId::new(partition, generation).unwrap(),
            dimensions,
            weight,
            bytes,
        }
    }

    /// Queryable shape of a quantile outcome: everything except provenance.
    /// A migrated generation and a native one must agree on all of these;
    /// their sources differ only in the recorded format and migration flag.
    fn quantile_shape(
        outcome: &QueryOutcome<query::QuantileReceipt>,
    ) -> (i64, u64, u64, u64, u64, u64, usize) {
        let QueryOutcome::Value(receipt) = outcome else {
            panic!("expected value")
        };
        (
            receipt.value,
            receipt.target_rank,
            receipt.rank_low,
            receipt.rank_high,
            receipt.weighted_population,
            receipt.weighted_rank_error,
            receipt.retained_samples,
        )
    }

    fn cdf_shape(outcome: &QueryOutcome<query::CdfReceipt>) -> (u64, u64, u64, u64, u64) {
        let QueryOutcome::Value(receipt) = outcome else {
            panic!("expected value")
        };
        (
            receipt.estimated_count,
            receipt.count_low,
            receipt.count_high,
            receipt.weighted_population,
            receipt.weighted_rank_error,
        )
    }

    fn sources_shape(sources: &[query::SourceReceipt]) -> Vec<(String, u64, u32, u64, usize)> {
        sources
            .iter()
            .map(|source| {
                (
                    source.id.display(),
                    source.rows,
                    source.partition_weight,
                    source.rank_error,
                    source.k,
                )
            })
            .collect()
    }

    #[test]
    fn migrated_v1_generation_queries_like_a_native_one() {
        let values: Vec<i64> = (0..1_000).map(|v| v * 3 - 700).collect();
        let legacy = crate::codec::encode_v1(16, &values).unwrap();

        let mut migrated = Engine::new();
        let report =
            migrated.migrate_encoded(vec![migration_request("p", 1, 2, legacy.clone())]);
        assert_eq!(report.migrated.len(), 1);
        assert!(report.quarantined.is_empty());
        let receipt = &report.migrated[0];
        assert!(receipt.migrated);
        assert_eq!(receipt.rows, 1_000);
        migrated
            .publish(&GenerationId::new("p", 1).unwrap())
            .unwrap();

        let mut native = Engine::new();
        let id = GenerationId::new("p", 1).unwrap();
        let mut dimensions = Dimensions::new();
        dimensions.insert("region".into(), "p".into());
        native.create_partition(id.clone(), 16, dimensions, 2).unwrap();
        native.ingest(&id, &values).unwrap();
        native.seal(&id).unwrap();
        native.publish(&id).unwrap();

        for fraction in [0.0, 0.25, 0.5, 0.75, 1.0] {
            let left = migrated.quantile(&Selector::new(), fraction).unwrap();
            let right = native.quantile(&Selector::new(), fraction).unwrap();
            assert_eq!(quantile_shape(&left), quantile_shape(&right));
            let (
                QueryOutcome::Value(left_receipt),
                QueryOutcome::Value(right_receipt),
            ) = (left, right)
            else {
                panic!("expected values")
            };
            assert_eq!(
                sources_shape(&left_receipt.sources),
                sources_shape(&right_receipt.sources)
            );
            // Provenance is the only intended difference.
            assert!(left_receipt.sources[0].migrated);
            assert!(!right_receipt.sources[0].migrated);
        }
        assert_eq!(
            cdf_shape(&migrated.cdf(&Selector::new(), 42).unwrap()),
            cdf_shape(&native.cdf(&Selector::new(), 42).unwrap())
        );
        // The exact reference was replayed from the record, so the contract
        // check is satisfied, and the sealed bytes are canonical v2.
        let comparison = migrated.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(comparison.comparison.status, ContractStatus::Satisfied);
        let generation = migrated.catalog().get(&id).unwrap();
        assert_eq!(generation.source_format(), crate::codec::Format::V1);
        let stored = generation.encoded().unwrap().to_vec();
        let decoded = crate::codec::decode(&stored).unwrap();
        assert_eq!(decoded.source_format, crate::codec::Format::V2);
        assert!(!decoded.migrated);
    }

    #[test]
    fn migration_quarantines_bad_records_and_keeps_the_good_ones() {
        let good = crate::codec::encode_v1(8, &[10, 20, 30, 40]).unwrap();
        let truncated = good[..good.len() - 2].to_vec();
        let mut corrupt = good.clone();
        corrupt[10] ^= 0xff;
        let already_v2 = crate::codec::encode_v2(
            &crate::sketch::Sketch::from_values(8, 0..50).unwrap(),
        )
        .unwrap();

        let mut engine = Engine::new();
        let report = engine.migrate_encoded(vec![
            migration_request("good", 1, 1, good),
            migration_request("truncated", 1, 1, truncated),
            migration_request("corrupt", 1, 1, corrupt),
            migration_request("current", 1, 1, already_v2),
        ]);
        assert_eq!(report.migrated.len(), 1);
        assert_eq!(report.migrated[0].id.display(), "good@1");
        assert_eq!(report.quarantined.len(), 3);
        let kinds: Vec<_> = report
            .quarantined
            .iter()
            .map(|record| (record.id.display(), record.error.clone()))
            .collect();
        assert!(matches!(kinds[0].1, Error::CorruptData(_)));
        assert_eq!(kinds[0].0, "truncated@1");
        assert!(matches!(kinds[1].1, Error::CorruptData(_)));
        assert_eq!(kinds[1].0, "corrupt@1");
        assert!(matches!(kinds[2].1, Error::InvalidInput(_)));
        assert_eq!(kinds[2].0, "current@1");
        // Only the good record reached the catalog and the exact store.
        assert_eq!(engine.catalog.all_generations().count(), 1);
        assert!(engine.catalog.get(&GenerationId::new("good", 1).unwrap()).is_some());
        engine
            .publish(&GenerationId::new("good", 1).unwrap())
            .unwrap();
        let comparison = engine.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(comparison.comparison.status, ContractStatus::Satisfied);
    }

    #[test]
    fn mixed_rollup_reports_which_inputs_were_migrated() {
        let legacy = crate::codec::encode_v1(32, &(0..100).collect::<Vec<_>>()).unwrap();
        let mut engine = populated_engine();
        let report = engine.migrate_encoded(vec![migration_request("legacy", 1, 1, legacy)]);
        assert!(report.quarantined.is_empty());
        engine
            .publish(&GenerationId::new("legacy", 1).unwrap())
            .unwrap();
        let ids = vec![
            GenerationId::new("a", 1).unwrap(),
            GenerationId::new("legacy", 1).unwrap(),
        ];
        let receipt = engine.rollup(&ids, TreeShape::Balanced).unwrap();
        let legacy_source = receipt
            .sources
            .iter()
            .find(|source| source.id.partition == "legacy")
            .unwrap();
        assert!(legacy_source.migrated);
        assert_eq!(legacy_source.source_format, crate::codec::Format::V1);
        let native_source = receipt
            .sources
            .iter()
            .find(|source| source.id.partition == "a")
            .unwrap();
        assert!(!native_source.migrated);
        // Query sources expose the same provenance.
        let QueryOutcome::Value(quantile) = engine.quantile(&Selector::new(), 0.5).unwrap()
        else {
            panic!("expected value")
        };
        let legacy_query_source = quantile
            .sources
            .iter()
            .find(|source| source.id.partition == "legacy")
            .unwrap();
        assert!(legacy_query_source.migrated);
    }

    #[test]
    fn migrated_engine_survives_a_snapshot_round_trip() {
        let values: Vec<i64> = (-300..300).collect();
        let legacy = crate::codec::encode_v1(16, &values).unwrap();
        let mut engine = Engine::new();
        engine.migrate_encoded(vec![migration_request("p", 1, 3, legacy)]);
        engine.publish(&GenerationId::new("p", 1).unwrap()).unwrap();
        let bytes = engine.snapshot_bytes().unwrap();
        let reopened = Engine::from_snapshot_bytes(&bytes).unwrap();
        // Snapshots replay the recovered observations, so the reopened engine
        // answers identically; the migration provenance itself is not part of
        // the snapshot format.
        assert_eq!(
            quantile_shape(&engine.quantile(&Selector::new(), 0.9).unwrap()),
            quantile_shape(&reopened.quantile(&Selector::new(), 0.9).unwrap())
        );
        let comparison = reopened.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(comparison.comparison.status, ContractStatus::Satisfied);
    }
}
