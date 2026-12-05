//! Public orchestration boundary and durable engine snapshot.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

use crate::catalog::{
    Catalog, Dimensions, GenerationId, GenerationState, Materialization, MaterializedLeaf,
    NoopCatalogObserver, PublishReceipt,
};
use crate::codec::{crc32, encode_v2};
use crate::error::{Error, Result};
use crate::merge::{self, MergeReceipt, NoopObserver, TreeShape};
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
        // Reconciliation expands the exact same leaf plan, weights and error
        // sources that produced the approximate receipt.
        let comparison = self.reference.compare_quantile_plan(&approximate)?;
        Ok(CompareReceipt {
            approximate,
            comparison,
        })
    }

    pub fn compare_cdf(&self, selector: &Selector, value: i64) -> Result<CdfCompareReceipt> {
        let QueryOutcome::Value(approximate) = self.cdf(selector, value)? else {
            return Err(Error::EmptyPopulation);
        };
        let exact = self.reference.cdf_plan(&approximate.plan, value)?;
        let status = self.reference.compare_cdf_plan(&approximate)?;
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

    /// Materialize a verified rollup root as a new published partition.
    ///
    /// The merge machinery negotiates capacity and produces the tree
    /// fingerprint; the catalog stores provenance (flattened raw leaves,
    /// uniform weight, originating revision) while the exact store registers a
    /// row-less marker so reconciliation always expands back to raw leaves.
    pub fn materialize(
        &mut self,
        root_id: GenerationId,
        input_ids: &[GenerationId],
        shape: TreeShape,
        dimensions: Dimensions,
    ) -> Result<crate::catalog::MaterializeReceipt> {
        let inputs = self.catalog.merge_inputs(input_ids)?;

        // Every input must share one weight so the root's single partition
        // weight reproduces the weighted population of the leaves exactly.
        let weights: BTreeSet<u32> = input_ids
            .iter()
            .map(|id| {
                self.catalog
                    .get(id)
                    .ok_or_else(|| Error::NotFound(id.display()))
                    .map(|generation| generation.weight())
            })
            .collect::<Result<BTreeSet<u32>>>()?;
        if weights.len() != 1 {
            return Err(Error::InvalidInput(
                "materialized rollup requires every input to have the same partition weight".into(),
            ));
        }
        let weight = *weights.iter().next().unwrap();

        let merge_plan = merge::plan(&inputs, shape)?;
        let receipt = merge::execute(&merge_plan, &inputs, &mut NoopObserver)?;

        // Flatten provenance through any nested materializations.
        let mut leaves: Vec<MaterializedLeaf> = Vec::new();
        for id in input_ids {
            leaves.extend(self.catalog.leaf_closure(id)?);
        }
        leaves.sort();
        leaves.dedup();

        let encoded = encode_v2(&receipt.sketch)?;
        let planned_inputs = merge_plan
            .inputs
            .iter()
            .map(|id| GenerationId::new(id.partition.clone(), id.generation))
            .collect::<Result<Vec<_>>>()?;
        let mut catalog = self.catalog.clone();
        let mut reference = self.reference.clone();
        let materialized = catalog.commit_materialized(
            root_id.clone(),
            dimensions.clone(),
            weight,
            receipt.sketch.clone(),
            encoded,
            planned_inputs,
            leaves,
            receipt.plan_id.clone(),
            receipt.tree_fingerprint.clone(),
            shape,
            false,
            None,
            &mut NoopCatalogObserver,
        )?;
        reference.create_materialized(root_id, dimensions, weight)?;
        self.catalog = catalog;
        self.reference = reference;
        Ok(materialized)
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
            let materialized = self.catalog.materialization(generation.id()).is_some();
            if materialized != row.6 {
                return Err(Error::StateConflict(format!(
                    "materialization marker differs for {}",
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
            // v2 marker byte: 1 for a materialized rollup root, 0 otherwise.
            writer.u8(if materialized { 1 } else { 0 });
            writer.u16(to_u16(generation.dimensions().len(), "dimension count")?);
            for (key, value) in generation.dimensions() {
                writer.string(key)?;
                writer.string(value)?;
            }
            // Materialized roots own no raw rows in the exact store.
            let values: &[i64] = if materialized { &[] } else { &row.3 };
            writer.u64(values.len() as u64);
            for value in values {
                writer.i64(*value);
            }
        }
        writer.u32(to_u32(
            catalog_snapshot.materializations.len(),
            "materialization count",
        )?);
        for materialization in &catalog_snapshot.materializations {
            let root_generation = catalog_snapshot
                .generations
                .iter()
                .find(|generation| generation.id() == &materialization.root)
                .ok_or_else(|| {
                    Error::StateConflict(format!(
                        "materialization root {} missing from snapshot",
                        materialization.root.display()
                    ))
                })?;
            write_materialization(
                &mut writer,
                materialization,
                root_generation.dimensions(),
                materialization.shape,
            )?;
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
            let materialized = if version >= SNAPSHOT_VERSION {
                match reader.u8()? {
                    0 => false,
                    1 => true,
                    other => {
                        return Err(Error::CorruptData(format!(
                            "unknown materialization marker {other}"
                        )))
                    }
                }
            } else {
                false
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
            if materialized && !values.is_empty() {
                return Err(Error::CorruptData(
                    "materialized root must not carry raw exact rows".into(),
                ));
            }
            records.push(SnapshotGeneration {
                id,
                k,
                weight,
                state,
                dimensions,
                values,
                materialized,
            });
        }
        let mut materialized_records = Vec::new();
        if version >= SNAPSHOT_VERSION {
            let materialization_count = reader.u32()? as usize;
            for _ in 0..materialization_count {
                materialized_records.push(read_materialization(&mut reader)?);
            }
        }
        if !reader.is_empty() {
            return Err(Error::CorruptData("trailing snapshot payload".into()));
        }
        records.sort_by(|left, right| left.id.cmp(&right.id));

        let mut engine = Self::new();
        // Phase 1: recreate raw generations through the normal lifecycle.
        for record in &records {
            if record.materialized {
                continue;
            }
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
            if record.materialized {
                continue;
            }
            if matches!(
                record.state,
                GenerationState::Published | GenerationState::Superseded
            ) {
                engine.publish(&record.id)?;
            }
        }
        // Phase 2: replay materializations in provenance order, rebuilding
        // each root deterministically from its inputs.
        let mut replayed: BTreeSet<GenerationId> = BTreeSet::new();
        let mut remaining = materialized_records;
        let mut progress = true;
        while !remaining.is_empty() && progress {
            progress = false;
            let mut next_remaining = Vec::with_capacity(remaining.len());
            for record in remaining {
                let ready = record.input_ids.iter().all(|id| {
                    let exists = engine.catalog.get(id).is_some();
                    let nested_done =
                        !engine.reference.is_materialized(id) || replayed.contains(id);
                    exists && nested_done
                });
                if !ready {
                    next_remaining.push(record);
                    continue;
                }
                engine.replay_materialization(&record)?;
                replayed.insert(record.root.clone());
                progress = true;
            }
            remaining = next_remaining;
        }
        if !remaining.is_empty() {
            return Err(Error::CorruptData(
                "materialization provenance cannot be ordered for replay".into(),
            ));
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

    /// Rebuild one materialized root during snapshot replay.  The merge is
    /// deterministic, so the rebuilt sketch produces the same tree
    /// fingerprint recorded at materialization time; a mismatch means the
    /// persisted provenance cannot be trusted and the snapshot is rejected.
    fn replay_materialization(&mut self, record: &SnapshotMaterialization) -> Result<()> {
        let inputs = self.catalog.merge_inputs(&record.input_ids)?;
        let plan = merge::plan(&inputs, record.shape)?;
        if plan.plan_id != record.plan_id {
            return Err(Error::CorruptData(format!(
                "replayed plan id {} for {} differs from recorded {}",
                plan.plan_id,
                record.root.display(),
                record.plan_id
            )));
        }
        let receipt = merge::execute(&plan, &inputs, &mut NoopObserver)?;
        if receipt.tree_fingerprint != record.tree_fingerprint {
            return Err(Error::CorruptData(format!(
                "replayed materialization {} fingerprint {} differs from recorded {}",
                record.root.display(),
                receipt.tree_fingerprint,
                record.tree_fingerprint
            )));
        }
        let encoded = encode_v2(&receipt.sketch)?;
        let mut catalog = self.catalog.clone();
        let mut reference = self.reference.clone();
        catalog.commit_materialized(
            record.root.clone(),
            record.dimensions.clone(),
            record.weight,
            receipt.sketch,
            encoded,
            record.input_ids.clone(),
            record.leaves.clone(),
            record.plan_id.clone(),
            record.tree_fingerprint.clone(),
            record.shape,
            true,
            Some(record.materialized_revision),
            &mut NoopCatalogObserver,
        )?;
        reference.create_materialized(
            record.root.clone(),
            record.dimensions.clone(),
            record.weight,
        )?;
        self.catalog = catalog;
        self.reference = reference;
        Ok(())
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
    materialized: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SnapshotMaterialization {
    root: GenerationId,
    leaves: Vec<crate::catalog::MaterializedLeaf>,
    input_ids: Vec<GenerationId>,
    materialized_revision: u64,
    plan_id: String,
    tree_fingerprint: String,
    weight: u32,
    shape: TreeShape,
    dimensions: Dimensions,
}

fn write_materialization(
    writer: &mut Writer,
    materialization: &Materialization,
    dimensions: &Dimensions,
    shape: TreeShape,
) -> Result<()> {
    writer.string(&materialization.root.partition)?;
    writer.u64(materialization.root.generation);
    writer.u32(materialization.weight);
    writer.u64(materialization.materialized_revision);
    writer.string(&materialization.plan_id)?;
    writer.string(&materialization.tree_fingerprint)?;
    writer.u8(match shape {
        TreeShape::Balanced => 0,
        TreeShape::LeftDeep => 1,
    });
    writer.u16(to_u16(dimensions.len(), "materialization dimensions")?);
    for (key, value) in dimensions {
        writer.string(key)?;
        writer.string(value)?;
    }
    writer.u32(to_u32(
        materialization.input_ids.len(),
        "materialization inputs",
    )?);
    for id in &materialization.input_ids {
        writer.string(&id.partition)?;
        writer.u64(id.generation);
    }
    writer.u32(to_u32(
        materialization.leaves.len(),
        "materialization leaves",
    )?);
    for leaf in &materialization.leaves {
        writer.string(&leaf.id.partition)?;
        writer.u64(leaf.id.generation);
        writer.u32(leaf.weight);
    }
    Ok(())
}

fn read_materialization(reader: &mut Reader<'_>) -> Result<SnapshotMaterialization> {
    let root = GenerationId::new(reader.string()?, reader.u64()?)?;
    let weight = reader.u32()?;
    let materialized_revision = reader.u64()?;
    let plan_id = reader.string()?;
    let tree_fingerprint = reader.string()?;
    let shape = match reader.u8()? {
        0 => TreeShape::Balanced,
        1 => TreeShape::LeftDeep,
        other => {
            return Err(Error::CorruptData(format!(
                "unknown materialization tree shape {other}"
            )))
        }
    };
    let dimension_count = reader.u16()? as usize;
    let mut dimensions = Dimensions::new();
    for _ in 0..dimension_count {
        let key = reader.string()?;
        let value = reader.string()?;
        if dimensions.insert(key, value).is_some() {
            return Err(Error::CorruptData(
                "duplicate materialization dimension key".into(),
            ));
        }
    }
    let input_count = reader.u32()? as usize;
    let mut input_ids = Vec::with_capacity(input_count);
    for _ in 0..input_count {
        input_ids.push(GenerationId::new(reader.string()?, reader.u64()?)?);
    }
    let leaf_count = reader.u32()? as usize;
    let mut leaves = Vec::with_capacity(leaf_count);
    for _ in 0..leaf_count {
        leaves.push(crate::catalog::MaterializedLeaf {
            id: GenerationId::new(reader.string()?, reader.u64()?)?,
            weight: reader.u32()?,
        });
    }
    Ok(SnapshotMaterialization {
        root,
        leaves,
        input_ids,
        materialized_revision,
        plan_id,
        tree_fingerprint,
        weight,
        shape,
        dimensions,
    })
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

    fn leaf_engine() -> Engine {
        let mut engine = Engine::new();
        for (name, start) in [("a", 0i64), ("b", 1_000i64), ("c", 2_000i64)] {
            let id = GenerationId::new(name, 1).unwrap();
            let mut dimensions = Dimensions::new();
            dimensions.insert("region".into(), "west".into());
            engine
                .create_partition(id.clone(), 32, dimensions, 1)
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
    fn materialized_partition_answers_with_same_contract_as_raw_leaves() {
        let mut engine = leaf_engine();
        let raw = engine.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(raw.comparison.status, ContractStatus::Satisfied);
        let raw_population = raw.approximate.weighted_population;

        let mut dimensions = Dimensions::new();
        dimensions.insert("region".into(), "west".into());
        engine
            .materialize(
                GenerationId::new("roll", 1).unwrap(),
                &[
                    GenerationId::new("a", 1).unwrap(),
                    GenerationId::new("b", 1).unwrap(),
                ],
                TreeShape::Balanced,
                dimensions,
            )
            .unwrap();

        // The selector now matches the root plus all three leaves.  The root
        // contains a and b, so they are dropped; surviving sources are the
        // root and c, covering every raw generation exactly once.
        let receipt = engine.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(receipt.comparison.status, ContractStatus::Satisfied);
        assert_eq!(
            receipt.approximate.weighted_population, raw_population,
            "materialized covering must not double-count leaves"
        );
        let expanded = receipt.approximate.plan.leaf_ids();
        assert_eq!(
            expanded,
            vec![
                GenerationId::new("a", 1).unwrap(),
                GenerationId::new("b", 1).unwrap(),
                GenerationId::new("c", 1).unwrap(),
            ]
        );
        // Exact reconciliation used the identical leaf expansion.
        assert_eq!(receipt.comparison.population, raw_population);

        // CDF comparison shares the same plan.
        let cdf = engine.compare_cdf(&Selector::new(), 5_000).unwrap();
        assert_eq!(cdf.status, ContractStatus::Satisfied);
        assert_eq!(cdf.approximate.plan.leaves.len(), 3);
    }

    #[test]
    fn materialized_provenance_survives_snapshot_reopen_and_reconciles() {
        let mut engine = leaf_engine();
        let mut dimensions = Dimensions::new();
        dimensions.insert("region".into(), "west".into());
        engine
            .materialize(
                GenerationId::new("roll", 1).unwrap(),
                &[
                    GenerationId::new("a", 1).unwrap(),
                    GenerationId::new("b", 1).unwrap(),
                ],
                TreeShape::LeftDeep,
                dimensions,
            )
            .unwrap();
        let before = engine.quantile(&Selector::new(), 0.75).unwrap();
        let bytes = engine.snapshot_bytes().unwrap();
        let reopened = Engine::from_snapshot_bytes(&bytes).unwrap();

        // Provenance is fully reconstructable after reopen.
        let root = GenerationId::new("roll", 1).unwrap();
        let materialization = reopened
            .catalog()
            .materialization(&root)
            .expect("materialization restored");
        assert_eq!(materialization.leaves.len(), 2);
        assert_eq!(
            reopened.catalog().leaf_closure(&root).unwrap(),
            engine.catalog().leaf_closure(&root).unwrap()
        );
        // Deterministic rebuild reproduces the exact query answer.
        let after = reopened.quantile(&Selector::new(), 0.75).unwrap();
        assert_eq!(before, after);
        let comparison = reopened
            .compare_quantile(&Selector::new(), 0.75)
            .unwrap();
        assert_eq!(comparison.comparison.status, ContractStatus::Satisfied);
    }

    #[test]
    fn nested_materialization_rebuilds_in_provenance_order_after_reopen() {
        let mut engine = leaf_engine();
        // Inner root covers a and b; outer root covers the inner root plus c.
        engine
            .materialize(
                GenerationId::new("inner", 1).unwrap(),
                &[
                    GenerationId::new("a", 1).unwrap(),
                    GenerationId::new("b", 1).unwrap(),
                ],
                TreeShape::Balanced,
                Dimensions::new(),
            )
            .unwrap();
        engine
            .materialize(
                GenerationId::new("outer", 1).unwrap(),
                &[
                    GenerationId::new("inner", 1).unwrap(),
                    GenerationId::new("c", 1).unwrap(),
                ],
                TreeShape::LeftDeep,
                Dimensions::new(),
            )
            .unwrap();
        let expected_closure = vec![
            GenerationId::new("a", 1).unwrap(),
            GenerationId::new("b", 1).unwrap(),
            GenerationId::new("c", 1).unwrap(),
        ];
        assert_eq!(
            engine
                .catalog()
                .leaf_closure(&GenerationId::new("outer", 1).unwrap())
                .unwrap()
                .into_iter()
                .map(|leaf| leaf.id)
                .collect::<Vec<_>>(),
            expected_closure
        );
        let before = engine.quantile(&Selector::new(), 0.5).unwrap();
        let bytes = engine.snapshot_bytes().unwrap();
        let reopened = Engine::from_snapshot_bytes(&bytes).unwrap();

        // Replay ordering must rebuild the inner root before the outer one.
        assert!(reopened
            .catalog()
            .materialization(&GenerationId::new("inner", 1).unwrap())
            .is_some());
        let outer = reopened
            .catalog()
            .materialization(&GenerationId::new("outer", 1).unwrap())
            .expect("nested root restored");
        assert_eq!(outer.leaves.len(), 3);
        assert_eq!(
            reopened
                .catalog()
                .leaf_closure(&GenerationId::new("outer", 1).unwrap())
                .unwrap()
                .into_iter()
                .map(|leaf| leaf.id)
                .collect::<Vec<_>>(),
            expected_closure
        );
        assert_eq!(reopened.quantile(&Selector::new(), 0.5).unwrap(), before);
        assert_eq!(
            reopened
                .compare_quantile(&Selector::new(), 0.5)
                .unwrap()
                .comparison
                .status,
            ContractStatus::Satisfied
        );
    }

    #[test]
    fn replaced_leaf_makes_old_root_stale_but_snapshot_keeps_it_usable() {
        let mut engine = leaf_engine();
        let dimensions = Dimensions::new();
        engine
            .materialize(
                GenerationId::new("roll", 1).unwrap(),
                &[
                    GenerationId::new("a", 1).unwrap(),
                    GenerationId::new("b", 1).unwrap(),
                ],
                TreeShape::Balanced,
                dimensions,
            )
            .unwrap();
        // Snapshot at the original revision keeps the root valid.
        let snapshot_bytes = engine.snapshot_bytes().unwrap();
        let at_snapshot = Engine::from_snapshot_bytes(&snapshot_bytes).unwrap();
        at_snapshot.quantile(&Selector::new(), 0.5).unwrap();

        // Replace leaf a with generation 2.
        let id = GenerationId::new("a", 2).unwrap();
        engine
            .create_partition(id.clone(), 32, Dimensions::new(), 1)
            .unwrap();
        engine
            .ingest(&id, &(9_000..9_200).collect::<Vec<_>>())
            .unwrap();
        engine.seal(&id).unwrap();
        engine.publish(&id).unwrap();

        let error = engine.quantile(&Selector::new(), 0.5).unwrap_err();
        assert!(matches!(error, Error::StaleMaterialization(_)));
        // The old root remains stored and inspectable; compare is blocked too.
        assert!(engine
            .catalog()
            .materialization(&GenerationId::new("roll", 1).unwrap())
            .is_some());
        let compare_error = engine.compare_quantile(&Selector::new(), 0.5).unwrap_err();
        assert!(matches!(compare_error, Error::StaleMaterialization(_)));

        // Reopening the earlier snapshot restores the original revision where
        // the root was fresh, so it answers again with the same leaves.
        let restored = Engine::from_snapshot_bytes(&snapshot_bytes).unwrap();
        let receipt = restored.quantile(&Selector::new(), 0.5).unwrap();
        let QueryOutcome::Value(value) = receipt else {
            panic!("expected value in original snapshot")
        };
        assert_eq!(value.plan.leaves.len(), 3);
    }

    #[test]
    fn materialization_requires_uniform_weights() {
        let mut engine = Engine::new();
        let a = GenerationId::new("a", 1).unwrap();
        engine
            .create_partition(a.clone(), 16, Dimensions::new(), 1)
            .unwrap();
        engine.ingest(&a, &[1, 2, 3]).unwrap();
        engine.seal(&a).unwrap();
        engine.publish(&a).unwrap();
        let b = GenerationId::new("b", 1).unwrap();
        engine
            .create_partition(b.clone(), 16, Dimensions::new(), 4)
            .unwrap();
        engine.ingest(&b, &[4, 5, 6]).unwrap();
        engine.seal(&b).unwrap();
        engine.publish(&b).unwrap();
        let error = engine
            .materialize(
                GenerationId::new("roll", 1).unwrap(),
                &[a, b],
                TreeShape::Balanced,
                Dimensions::new(),
            )
            .unwrap_err();
        assert!(matches!(error, Error::InvalidInput(_)));
    }

    /// Hand-build a version-1 snapshot (no marker byte, no materialization
    /// section) to prove the v2 reader still replays legacy bytes.
    #[test]
    fn legacy_v1_snapshot_still_replays() {
        let mut payload = Vec::new();
        payload.extend_from_slice(&1u16.to_le_bytes()); // version 1
        payload.extend_from_slice(&1u64.to_le_bytes()); // revision
        payload.extend_from_slice(&1u32.to_le_bytes()); // generation count
        payload.extend_from_slice(&2u16.to_le_bytes()); // partition name length
        payload.extend_from_slice(b"p1");
        payload.extend_from_slice(&1u64.to_le_bytes()); // generation
        payload.extend_from_slice(&16u32.to_le_bytes()); // k
        payload.extend_from_slice(&1u32.to_le_bytes()); // weight
        payload.push(2); // published
        payload.extend_from_slice(&0u16.to_le_bytes()); // no dimensions
        payload.extend_from_slice(&3u64.to_le_bytes()); // three values
        for value in [10i64, 20, 30] {
            payload.extend_from_slice(&value.to_le_bytes());
        }
        let mut bytes = Vec::new();
        bytes.extend_from_slice(SNAPSHOT_MAGIC);
        bytes.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        bytes.extend_from_slice(&payload);
        bytes.extend_from_slice(&crc32(&payload).to_le_bytes());

        let engine = Engine::from_snapshot_bytes(&bytes).unwrap();
        assert_eq!(engine.catalog().revision(), 1);
        let receipt = engine.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(receipt.comparison.status, ContractStatus::Satisfied);
        // Re-saving upgrades the legacy snapshot to v2 without changing data.
        let upgraded = engine.snapshot_bytes().unwrap();
        let reopened = Engine::from_snapshot_bytes(&upgraded).unwrap();
        assert_eq!(reopened, engine);
    }

    #[test]
    fn corrupt_materialization_provenance_is_rejected() {
        let mut engine = leaf_engine();
        engine
            .materialize(
                GenerationId::new("roll", 1).unwrap(),
                &[
                    GenerationId::new("a", 1).unwrap(),
                    GenerationId::new("b", 1).unwrap(),
                ],
                TreeShape::Balanced,
                Dimensions::new(),
            )
            .unwrap();
        let mut bytes = engine.snapshot_bytes().unwrap();
        // Flip a byte inside the materialization section (near the tail,
        // inside a leaf partition name or fingerprint).
        let target = bytes.len() - 12;
        bytes[target] ^= 0x01;
        assert!(matches!(
            Engine::from_snapshot_bytes(&bytes),
            Err(Error::CorruptData(_))
        ));
    }
}
