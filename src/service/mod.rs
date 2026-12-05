//! Public orchestration boundary and durable engine snapshot.

use std::collections::BTreeMap;
use std::fs;
use std::path::Path;

use crate::catalog::{
    Catalog, Dimensions, GenerationId, GenerationState, NoopCatalogObserver, PublishReceipt,
};
use crate::codec::crc32;
use crate::error::{Error, Result};
use crate::merge::{
    self, InputId, LeafBinding, MergeObserver, MergeReceipt, NoopObserver, ResumeStore,
    SealedNode, TreeShape,
};
use crate::query::{self, QueryOutcome, Selector};
use crate::reference::{Comparison, ContractStatus, ExactStore};

const SNAPSHOT_MAGIC: &[u8; 4] = b"RZS1";
const SNAPSHOT_VERSION_V1: u16 = 1;
const SNAPSHOT_VERSION: u16 = 2;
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
    rollup_journal: ResumeStore,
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
            rollup_journal: ResumeStore::new(),
        }
    }

    pub fn catalog(&self) -> &Catalog {
        &self.catalog
    }

    pub fn reference(&self) -> &ExactStore {
        &self.reference
    }

    /// Confirmed rollup nodes from earlier plans.  The journal travels with
    /// snapshots so an interrupted rollup can resume after a reopen.
    pub fn rollup_journal(&self) -> &ResumeStore {
        &self.rollup_journal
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

    pub fn rollup(&mut self, ids: &[GenerationId], shape: TreeShape) -> Result<MergeReceipt> {
        self.rollup_with_observer(ids, shape, &mut NoopObserver)
    }

    /// Execute a rollup, sealing each finished node into the durable journal.
    /// If the observer interrupts the plan, every confirmed node stays
    /// sealed; a later call with the same plan and inputs resumes them and
    /// the root receipt is identical to an uninterrupted execution.
    pub fn rollup_with_observer(
        &mut self,
        ids: &[GenerationId],
        shape: TreeShape,
        observer: &mut dyn MergeObserver,
    ) -> Result<MergeReceipt> {
        let inputs = self.catalog.merge_inputs(ids)?;
        let plan = merge::plan(&inputs, shape)?;
        merge::execute_resumable(&plan, &inputs, &mut self.rollup_journal, observer)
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
        // The rollup journal is a cache of confirmed merge nodes.  Each
        // record is length-prefixed and individually checksummed so one
        // corrupted node is dropped without condemning the others.
        writer.u32(to_u32(self.rollup_journal.len(), "journal records")?);
        for node in self.rollup_journal.iter() {
            let mut record = Writer::new();
            record.string(&node.plan_id)?;
            record.string(&node.output)?;
            record.string(&node.left)?;
            record.string(&node.right)?;
            record.u32(to_u32(node.target_k, "journal capacity")?);
            record.u64(node.population);
            record.u64(node.rank_error);
            record.u32(to_u32(node.leaves.len(), "journal leaves")?);
            for leaf in &node.leaves {
                record.string(&leaf.id.partition)?;
                record.u64(leaf.id.generation);
                record.u32(leaf.content_checksum);
            }
            record.u32(to_u32(node.encoded.len(), "journal node bytes")?);
            record.bytes(&node.encoded);
            let payload = record.finish();
            writer.u32(to_u32(payload.len(), "journal record")?);
            writer.bytes(&payload);
            writer.u32(crc32(&payload));
        }
        finish_snapshot(writer.finish())
    }

    pub fn from_snapshot_bytes(bytes: &[u8]) -> Result<Self> {
        let payload = open_snapshot(bytes)?;
        let mut reader = Reader::new(payload);
        let version = reader.u16()?;
        if version != SNAPSHOT_VERSION_V1 && version != SNAPSHOT_VERSION {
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
        let mut rollup_journal = ResumeStore::new();
        if version >= 2 {
            let record_count = reader.u32()? as usize;
            for _ in 0..record_count {
                let record_len = reader.u32()? as usize;
                let record_payload = reader.take_bytes(record_len)?.to_vec();
                let declared = reader.u32()?;
                // A journal record is only a checkpoint: a corrupted one is
                // dropped so exactly its node (and nothing else) is
                // recomputed on the next rollup.
                if crc32(&record_payload) != declared {
                    continue;
                }
                if let Ok(node) = parse_journal_record(&record_payload) {
                    rollup_journal.insert(node);
                }
            }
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
        engine.rollup_journal = rollup_journal;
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

fn parse_journal_record(payload: &[u8]) -> Result<SealedNode> {
    let mut reader = Reader::new(payload);
    let plan_id = reader.string()?;
    let output = reader.string()?;
    let left = reader.string()?;
    let right = reader.string()?;
    let target_k = reader.u32()? as usize;
    let population = reader.u64()?;
    let rank_error = reader.u64()?;
    let leaf_count = reader.u32()? as usize;
    let mut leaves = Vec::with_capacity(leaf_count.min(64));
    for _ in 0..leaf_count {
        let partition = reader.string()?;
        let generation = reader.u64()?;
        let content_checksum = reader.u32()?;
        let id = InputId::new(partition, generation)?;
        leaves.push(LeafBinding {
            id,
            content_checksum,
        });
    }
    if leaves.windows(2).any(|pair| pair[0].id >= pair[1].id) {
        return Err(Error::CorruptData("journal leaves are not canonical".into()));
    }
    let encoded_len = reader.u32()? as usize;
    let encoded = reader.take_bytes(encoded_len)?.to_vec();
    if !reader.is_empty() {
        return Err(Error::CorruptData("trailing journal record payload".into()));
    }
    let node = SealedNode {
        plan_id,
        output,
        left,
        right,
        target_k,
        population,
        rank_error,
        leaves,
        encoded,
    };
    node.verify()
        .map_err(|_| Error::CorruptData("journal record failed self-check".into()))?;
    Ok(node)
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

    fn bytes(&mut self, value: &[u8]) {
        self.bytes.extend_from_slice(value);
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

    fn take_bytes(&mut self, count: usize) -> Result<&'a [u8]> {
        if self.remaining() < count {
            return Err(Error::CorruptData("unexpected end of snapshot".into()));
        }
        let result = &self.bytes[self.cursor..self.cursor + count];
        self.cursor += count;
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
        let mut engine = populated_engine();
        let ids = vec![
            GenerationId::new("a", 1).unwrap(),
            GenerationId::new("b", 1).unwrap(),
        ];
        let receipt = engine.rollup(&ids, TreeShape::Balanced).unwrap();
        assert_eq!(receipt.sketch.count(), 400);
        assert_eq!(receipt.input_ids.len(), 2);
    }

    fn four_partition_engine() -> Engine {
        let mut engine = Engine::new();
        for (name, start) in [("a", 0), ("b", 1_000), ("c", 2_000), ("d", 3_000)] {
            let id = GenerationId::new(name, 1).unwrap();
            engine
                .create_partition(id.clone(), 16, Dimensions::new(), 1)
                .unwrap();
            engine
                .ingest(&id, &(start..start + 500).collect::<Vec<_>>())
                .unwrap();
            engine.seal(&id).unwrap();
            engine.publish(&id).unwrap();
        }
        engine
    }

    fn four_ids() -> Vec<GenerationId> {
        ["a", "b", "c", "d"]
            .iter()
            .map(|name| GenerationId::new(*name, 1).unwrap())
            .collect()
    }

    #[derive(Default)]
    struct ResumeCounter {
        computed: usize,
        resumed: usize,
    }

    impl merge::MergeObserver for ResumeCounter {
        fn observe(&mut self, event: merge::MergeEvent<'_>) -> Result<()> {
            match event {
                merge::MergeEvent::AfterNode { .. } => self.computed += 1,
                merge::MergeEvent::NodeResumed { .. } => self.resumed += 1,
                _ => {}
            }
            Ok(())
        }
    }

    struct InterruptAfterFirstNode;

    impl merge::MergeObserver for InterruptAfterFirstNode {
        fn observe(&mut self, event: merge::MergeEvent<'_>) -> Result<()> {
            if matches!(event, merge::MergeEvent::AfterNode { ordinal: 0, .. }) {
                return Err(Error::Interrupted("author-controlled stop".into()));
            }
            Ok(())
        }
    }

    #[test]
    fn rollup_journal_survives_snapshot_reopen() {
        let mut engine = four_partition_engine();
        let receipt = engine.rollup(&four_ids(), TreeShape::Balanced).unwrap();
        assert_eq!(engine.rollup_journal().len(), 3);

        let bytes = engine.snapshot_bytes().unwrap();
        let mut reopened = Engine::from_snapshot_bytes(&bytes).unwrap();
        assert_eq!(reopened.rollup_journal(), engine.rollup_journal());

        // Every node is confirmed, so the repeated rollup is a pure resume
        // and yields the identical root receipt.
        let mut counter = ResumeCounter::default();
        let replayed = reopened
            .rollup_with_observer(&four_ids(), TreeShape::Balanced, &mut counter)
            .unwrap();
        assert_eq!(counter.resumed, 3);
        assert_eq!(counter.computed, 0);
        assert_eq!(replayed, receipt);

        // Population, rank contract, and provenance match the uninterrupted
        // execution exactly.
        let mut reference = four_partition_engine();
        let expected = reference.rollup(&four_ids(), TreeShape::Balanced).unwrap();
        // The workload is large enough that the raw error budget exceeds the
        // clamped one, so this comparison proves the raw budget survived the
        // checkpoint round trip instead of collapsing to the clamped value
        // stored in the encoded bytes.
        assert!(expected.sketch.raw_rank_error() > expected.sketch.count());
        assert_eq!(replayed, expected);
        assert_eq!(replayed.sketch.count(), 2_000);
        assert_eq!(replayed.input_ids, expected.input_ids);
        let comparison = reopened
            .compare_quantile(&Selector::new(), 0.5)
            .unwrap();
        assert_eq!(comparison.comparison.status, ContractStatus::Satisfied);
    }

    #[test]
    fn interrupted_rollup_resumes_after_reopen() {
        let mut engine = four_partition_engine();
        let interrupted = engine.rollup_with_observer(
            &four_ids(),
            TreeShape::Balanced,
            &mut InterruptAfterFirstNode,
        );
        assert!(matches!(interrupted, Err(Error::Interrupted(_))));
        // The finished subtree is sealed even though the plan aborted.
        assert_eq!(engine.rollup_journal().len(), 1);

        let bytes = engine.snapshot_bytes().unwrap();
        let mut reopened = Engine::from_snapshot_bytes(&bytes).unwrap();
        assert_eq!(reopened.rollup_journal().len(), 1);

        let mut counter = ResumeCounter::default();
        let receipt = reopened
            .rollup_with_observer(&four_ids(), TreeShape::Balanced, &mut counter)
            .unwrap();
        assert_eq!(counter.resumed, 1);
        assert_eq!(counter.computed, 2);

        let mut reference = four_partition_engine();
        let expected = reference.rollup(&four_ids(), TreeShape::Balanced).unwrap();
        assert_eq!(receipt, expected);
    }

    #[test]
    fn corrupted_journal_record_is_dropped_and_recomputed() {
        let mut engine = four_partition_engine();
        let expected = engine.rollup(&four_ids(), TreeShape::Balanced).unwrap();
        assert_eq!(engine.rollup_journal().len(), 3);

        // Corrupt one node's sealed bytes in memory; the snapshot then
        // carries the corrupted record with a matching envelope checksum, so
        // only the per-record checksum can isolate it on open.
        let mut broken = engine
            .rollup_journal
            .iter()
            .find(|node| node.output == "node-0001")
            .unwrap()
            .clone();
        broken.encoded[20] ^= 0x01;
        engine.rollup_journal.insert(broken);

        let bytes = engine.snapshot_bytes().unwrap();
        let mut reopened = Engine::from_snapshot_bytes(&bytes).unwrap();
        assert_eq!(reopened.rollup_journal().len(), 2);

        let mut counter = ResumeCounter::default();
        let receipt = reopened
            .rollup_with_observer(&four_ids(), TreeShape::Balanced, &mut counter)
            .unwrap();
        // Exactly the corrupted node is recomputed; independent subtrees and
        // the dependent root (restored to identical bytes) are reused.
        assert_eq!(counter.computed, 1);
        assert_eq!(counter.resumed, 2);
        assert_eq!(receipt, expected);
    }

    #[test]
    fn v1_snapshots_open_with_empty_journal() {
        let mut writer = Writer::new();
        writer.u16(SNAPSHOT_VERSION_V1);
        writer.u64(1);
        writer.u32(1);
        writer.string("p").unwrap();
        writer.u64(1);
        writer.u32(16);
        writer.u32(1);
        writer.u8(2);
        writer.u16(0);
        writer.u64(3);
        for value in [1, 2, 3] {
            writer.i64(value);
        }
        let bytes = finish_snapshot(writer.finish()).unwrap();
        let engine = Engine::from_snapshot_bytes(&bytes).unwrap();
        assert_eq!(engine.catalog().revision(), 1);
        assert!(engine.rollup_journal().is_empty());
    }

    #[test]
    fn journal_region_corruption_fails_the_envelope() {
        let mut engine = four_partition_engine();
        engine.rollup(&four_ids(), TreeShape::Balanced).unwrap();
        let mut bytes = engine.snapshot_bytes().unwrap();
        let tail = bytes.len() - 5;
        bytes[tail] ^= 0x01;
        assert!(matches!(
            Engine::from_snapshot_bytes(&bytes),
            Err(Error::CorruptData(_))
        ));
    }
}
