//! Public orchestration boundary and durable engine snapshot.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::catalog::{
    Catalog, Dimensions, GenerationId, GenerationState, NoopCatalogObserver, PublishReceipt,
};
use crate::codec::crc32;
use crate::error::{Error, Result};
use crate::merge::{self, MergeReceipt, NoopObserver, TreeShape};
use crate::query::snapshot::{SelectionSnapshot, SnapshotPolicy};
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
    /// Named selection snapshots planned by the session.  The bindings are
    /// value objects; execution always re-verifies them against the catalog.
    selection_snapshots: BTreeMap<String, SelectionSnapshot>,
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
            selection_snapshots: BTreeMap::new(),
        }
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn reference(&self) -> &ExactStore {
        &self.reference
    }

    /// Plan a named selection snapshot: resolve `selector` against the current
    /// published generations once and freeze the exact source set, revision
    /// and per-generation weights.  A later publication cannot change what
    /// executing this snapshot reads.
    pub fn plan_selection_snapshot(
        &mut self,
        name: impl Into<String>,
        selector: Selector,
    ) -> Result<SelectionSnapshot> {
        let snapshot = SelectionSnapshot::plan(&self.catalog, selector)?;
        self.selection_snapshots
            .insert(name.into(), snapshot.clone());
        Ok(snapshot)
    }

    pub fn selection_snapshot(&self, name: &str) -> Option<&SelectionSnapshot> {
        self.selection_snapshots.get(name)
    }

    pub fn selection_snapshot_names(&self) -> impl Iterator<Item = (&String, &SelectionSnapshot)> {
        self.selection_snapshots.iter()
    }

    fn require_selection_snapshot(&self, name: &str) -> Result<&SelectionSnapshot> {
        self.selection_snapshots.get(name).ok_or_else(|| {
            Error::NotFound(format!("selection snapshot {name:?} has not been planned"))
        })
    }

    /// Execute a quantile query against a named snapshot using the given
    /// expiry policy.  Only the snapshot's exact generations and frozen
    /// weights are used.
    pub fn quantile_selection_snapshot(
        &self,
        name: &str,
        fraction: f64,
        policy: SnapshotPolicy,
    ) -> Result<QueryOutcome<query::QuantileReceipt>> {
        let snapshot = self.require_selection_snapshot(name)?;
        query::snapshot::quantile_with_policy(&self.catalog, snapshot, fraction, policy)
    }

    /// Execute a CDF query against a named snapshot using the given expiry
    /// policy.
    pub fn cdf_selection_snapshot(
        &self,
        name: &str,
        value: i64,
        policy: SnapshotPolicy,
    ) -> Result<QueryOutcome<query::CdfReceipt>> {
        let snapshot = self.require_selection_snapshot(name)?;
        query::snapshot::cdf_with_policy(&self.catalog, snapshot, value, policy)
    }

    /// Snapshot-backed quantile contract check.  The approximate composition
    /// and the independent exact sort both use the snapshot's frozen source
    /// set, so reconciliation compares the same collection.
    pub fn compare_quantile_selection_snapshot(
        &self,
        name: &str,
        fraction: f64,
        policy: SnapshotPolicy,
    ) -> Result<CompareReceipt> {
        let snapshot = self.require_selection_snapshot(name)?;
        let outcome =
            query::snapshot::quantile_with_policy(&self.catalog, snapshot, fraction, policy)?;
        let QueryOutcome::Value(approximate) = outcome else {
            return Err(Error::EmptyPopulation);
        };
        let comparison = self
            .reference
            .compare_quantile_snapshot(snapshot, &approximate)?;
        Ok(CompareReceipt {
            approximate,
            comparison,
        })
    }

    /// Snapshot-backed CDF contract check with the exact count drawn from the
    /// same frozen source set.
    pub fn compare_cdf_selection_snapshot(
        &self,
        name: &str,
        value: i64,
        policy: SnapshotPolicy,
    ) -> Result<CdfCompareReceipt> {
        let snapshot = self.require_selection_snapshot(name)?;
        let outcome = query::snapshot::cdf_with_policy(&self.catalog, snapshot, value, policy)?;
        let QueryOutcome::Value(approximate) = outcome else {
            return Err(Error::EmptyPopulation);
        };
        let exact = self.reference.cdf_over_sources(&snapshot.sources, value)?;
        let status = self
            .reference
            .compare_cdf_snapshot(snapshot, &approximate)?;
        Ok(CdfCompareReceipt {
            approximate,
            status,
            exact_count: exact.count,
        })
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

    #[test]
    fn selection_snapshot_compare_reconciles_the_same_frozen_set_after_drift() {
        let mut engine = Engine::new();
        let mut west_dims = Dimensions::new();
        west_dims.insert("region".into(), "west".into());
        west_dims.insert("class".into(), "latency".into());

        let a = GenerationId::new("west-a", 1).unwrap();
        engine
            .create_partition(a.clone(), 16, west_dims.clone(), 1)
            .unwrap();
        engine.ingest(&a, &(0..100).collect::<Vec<_>>()).unwrap();
        engine.seal(&a).unwrap();
        engine.publish(&a).unwrap();

        let b = GenerationId::new("west-b", 1).unwrap();
        engine
            .create_partition(b.clone(), 16, west_dims.clone(), 4)
            .unwrap();
        engine
            .ingest(&b, &(1_000..1_100).collect::<Vec<_>>())
            .unwrap();
        engine.seal(&b).unwrap();
        engine.publish(&b).unwrap();

        let selector = Selector::new()
            .with_equal("region", "west")
            .unwrap()
            .with_equal("class", "latency")
            .unwrap();
        let snapshot = engine
            .plan_selection_snapshot("west", selector.clone())
            .unwrap();
        assert_eq!(snapshot.revision, 2);

        let old = engine
            .compare_quantile_selection_snapshot("west", 0.5, SnapshotPolicy::Reproduce)
            .unwrap();
        assert_eq!(old.comparison.status, ContractStatus::Satisfied);
        assert_eq!(old.approximate.weighted_population, 500);
        assert_eq!(old.comparison.population, 500);
        assert_eq!(old.approximate.sources.len(), 2);

        // A replacement release keeps the same dimensions, row count and
        // weight but carries a completely different batch.  Populations stay
        // equal, so only source identity can reveal the drift.
        let a2 = GenerationId::new("west-a", 2).unwrap();
        engine
            .create_partition(a2.clone(), 16, west_dims.clone(), 1)
            .unwrap();
        engine
            .ingest(&a2, &(5_000..5_100).collect::<Vec<_>>())
            .unwrap();
        engine.seal(&a2).unwrap();
        engine.publish(&a2).unwrap();

        let pinned = engine
            .compare_quantile_selection_snapshot("west", 0.5, SnapshotPolicy::Reproduce)
            .unwrap();
        assert_eq!(pinned.comparison.status, ContractStatus::Satisfied);
        assert_eq!(pinned.approximate.weighted_population, 500);
        // The approximate value is a retained sketch sample; `Satisfied`
        // above proves its exact rank is covered by the published interval.
        let ids: Vec<_> = pinned
            .approximate
            .sources
            .iter()
            .map(|source| source.id.display())
            .collect();
        assert_eq!(ids, vec!["west-a@1", "west-b@1"]);

        // Strict policy explicitly rejects the drifted binding.
        let strict =
            engine.compare_quantile_selection_snapshot("west", 0.5, SnapshotPolicy::RequireFresh);
        assert!(matches!(strict, Err(Error::StateConflict(_))));

        // A receipt produced from the drifted live set fails reconciliation
        // against the snapshot's exact source collection with SourceSetMismatch.
        let QueryOutcome::Value(live_receipt) = engine.quantile(&selector, 0.5).unwrap() else {
            panic!("live query expected a value");
        };
        assert_eq!(live_receipt.weighted_population, 500);
        let snapshot = engine.selection_snapshot("west").unwrap();
        let comparison = engine
            .reference()
            .compare_quantile_snapshot(snapshot, &live_receipt)
            .unwrap();
        assert_eq!(comparison.status, ContractStatus::SourceSetMismatch);

        // CDF reconciliation uses the same frozen collection and exact count.
        let cdf = engine
            .compare_cdf_selection_snapshot("west", 100, SnapshotPolicy::Reproduce)
            .unwrap();
        assert_eq!(cdf.status, ContractStatus::Satisfied);
        assert_eq!(cdf.exact_count, 100);

        // An unknown snapshot name is a typed not-found error.
        assert!(matches!(
            engine.quantile_selection_snapshot("missing", 0.5, SnapshotPolicy::Reproduce),
            Err(Error::NotFound(_))
        ));
    }
}
