//! Deterministic workload construction for examples, benchmarks, and contract
//! comparisons.  This is production code rather than an author answer: users
//! can reproduce a population from its seed and distribution parameters.

use crate::catalog::{Dimensions, GenerationId};
use crate::error::{Error, Result};
use crate::query::Selector;
use crate::service::Engine;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Distribution {
    Uniform {
        low: i64,
        high: i64,
    },
    DuplicateHeavy {
        center: i64,
        outlier_every: u32,
        outlier_delta: i64,
    },
    TwoCluster {
        left: i64,
        right: i64,
        left_percent: u8,
        radius: u32,
    },
    Sawtooth {
        base: i64,
        width: u32,
        step: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSpec {
    pub name: String,
    pub generation: u64,
    pub rows: usize,
    pub k: usize,
    pub weight: u32,
    pub dimensions: Dimensions,
    pub distribution: Distribution,
    pub seed: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkloadSpec {
    pub partitions: Vec<PartitionSpec>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionSummary {
    pub id: GenerationId,
    pub rows: usize,
    pub minimum: Option<i64>,
    pub maximum: Option<i64>,
    pub checksum: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkloadReceipt {
    pub partitions: Vec<PartitionSummary>,
    pub total_rows: u64,
    pub weighted_rows: u64,
    pub fingerprint: String,
}

#[derive(Debug, Clone, PartialEq)]
pub struct QuantileSeriesPoint {
    pub fraction: f64,
    pub approximate: i64,
    pub exact: i64,
    pub rank_low: u64,
    pub rank_high: u64,
    pub exact_rank_low: u64,
    pub exact_rank_high: u64,
}

impl WorkloadSpec {
    pub fn validate(&self) -> Result<()> {
        if self.partitions.is_empty() {
            return Err(Error::InvalidInput("workload has no partitions".into()));
        }
        if self.partitions.len() > 10_000 {
            return Err(Error::InvalidInput(
                "workload has too many partitions".into(),
            ));
        }
        let mut ids = std::collections::BTreeSet::new();
        for partition in &self.partitions {
            if partition.rows > 10_000_000 {
                return Err(Error::InvalidInput(format!(
                    "partition {} row count exceeds workload limit",
                    partition.name
                )));
            }
            let id = GenerationId::new(partition.name.clone(), partition.generation)?;
            if !ids.insert(id.clone()) {
                return Err(Error::InvalidInput(format!(
                    "duplicate workload id {}",
                    id.display()
                )));
            }
            validate_distribution(partition.distribution)?;
        }
        Ok(())
    }

    pub fn representative(partitions: usize, rows_per_partition: usize) -> Result<Self> {
        if partitions == 0 || partitions > 1_000 {
            return Err(Error::InvalidInput(
                "representative partition count must be 1..=1000".into(),
            ));
        }
        let mut specs = Vec::with_capacity(partitions);
        for index in 0..partitions {
            let mut dimensions = Dimensions::new();
            dimensions.insert("region".into(), format!("r{}", index % 8));
            dimensions.insert(
                "class".into(),
                if index % 3 == 0 { "latency" } else { "size" }.into(),
            );
            let distribution = match index % 4 {
                0 => Distribution::Uniform {
                    low: -100_000,
                    high: 100_000,
                },
                1 => Distribution::DuplicateHeavy {
                    center: (index as i64) * 10,
                    outlier_every: 97,
                    outlier_delta: 1_000_000,
                },
                2 => Distribution::TwoCluster {
                    left: -10_000,
                    right: 50_000,
                    left_percent: 73,
                    radius: 250,
                },
                _ => Distribution::Sawtooth {
                    base: -500,
                    width: 1_001,
                    step: 17,
                },
            };
            specs.push(PartitionSpec {
                name: format!("partition-{index:04}"),
                generation: 1,
                rows: rows_per_partition,
                k: [32, 64, 128][index % 3],
                weight: 1 + (index % 5) as u32,
                dimensions,
                distribution,
                seed: 0x9e37_79b9_7f4a_7c15u64 ^ index as u64,
            });
        }
        Ok(Self { partitions: specs })
    }
}

pub fn materialize(engine: &mut Engine, spec: &WorkloadSpec) -> Result<WorkloadReceipt> {
    spec.validate()?;
    let mut summaries = Vec::with_capacity(spec.partitions.len());
    let mut total_rows = 0u64;
    let mut weighted_rows = 0u64;
    let mut fingerprint = 0xcbf2_9ce4_8422_2325u64;
    for partition in &spec.partitions {
        let id = GenerationId::new(partition.name.clone(), partition.generation)?;
        let values = generate(partition)?;
        let checksum = value_checksum(&values);
        let minimum = values.iter().min().copied();
        let maximum = values.iter().max().copied();
        engine.create_partition(
            id.clone(),
            partition.k,
            partition.dimensions.clone(),
            partition.weight,
        )?;
        engine.ingest(&id, &values)?;
        engine.seal(&id)?;
        engine.publish(&id)?;
        total_rows = total_rows
            .checked_add(values.len() as u64)
            .ok_or(Error::Overflow("workload rows"))?;
        weighted_rows = weighted_rows
            .checked_add(
                (values.len() as u64)
                    .checked_mul(partition.weight as u64)
                    .ok_or(Error::Overflow("weighted workload rows"))?,
            )
            .ok_or(Error::Overflow("weighted workload rows"))?;
        fingerprint = mix(fingerprint, checksum);
        fingerprint = mix(fingerprint, partition.weight as u64);
        summaries.push(PartitionSummary {
            id,
            rows: values.len(),
            minimum,
            maximum,
            checksum,
        });
    }
    Ok(WorkloadReceipt {
        partitions: summaries,
        total_rows,
        weighted_rows,
        fingerprint: format!("workload-{fingerprint:016x}"),
    })
}

pub fn compare_quantile_series(
    engine: &Engine,
    selector: &Selector,
    fractions: &[f64],
) -> Result<Vec<QuantileSeriesPoint>> {
    let mut points = Vec::with_capacity(fractions.len());
    let mut previous_fraction = None;
    for fraction in fractions {
        if let Some(previous) = previous_fraction {
            if *fraction < previous {
                return Err(Error::InvalidInput(
                    "quantile series must be ordered".into(),
                ));
            }
        }
        let receipt = engine.compare_quantile(selector, *fraction)?;
        points.push(QuantileSeriesPoint {
            fraction: *fraction,
            approximate: receipt.comparison.approximate_value,
            exact: receipt.comparison.exact_value,
            rank_low: receipt.comparison.published_rank_low,
            rank_high: receipt.comparison.published_rank_high,
            exact_rank_low: receipt.comparison.exact_rank_of_approximate_low,
            exact_rank_high: receipt.comparison.exact_rank_of_approximate_high,
        });
        previous_fraction = Some(*fraction);
    }
    Ok(points)
}

pub fn generate(spec: &PartitionSpec) -> Result<Vec<i64>> {
    validate_distribution(spec.distribution)?;
    let mut generator = Generator::new(spec.seed);
    let mut values = Vec::with_capacity(spec.rows);
    for index in 0..spec.rows {
        let value = match spec.distribution {
            Distribution::Uniform { low, high } => generator.range_inclusive(low, high)?,
            Distribution::DuplicateHeavy {
                center,
                outlier_every,
                outlier_delta,
            } => {
                if index > 0 && index % outlier_every as usize == 0 {
                    if (index / outlier_every as usize) % 2 == 0 {
                        center
                            .checked_add(outlier_delta)
                            .ok_or(Error::Overflow("outlier value"))?
                    } else {
                        center
                            .checked_sub(outlier_delta)
                            .ok_or(Error::Overflow("outlier value"))?
                    }
                } else {
                    center
                }
            }
            Distribution::TwoCluster {
                left,
                right,
                left_percent,
                radius,
            } => {
                let center = if generator.next_u64() % 100 < left_percent as u64 {
                    left
                } else {
                    right
                };
                let offset = generator.range_inclusive(-(radius as i64), radius as i64)?;
                center
                    .checked_add(offset)
                    .ok_or(Error::Overflow("cluster value"))?
            }
            Distribution::Sawtooth { base, width, step } => {
                let position = (index as u64).wrapping_mul(step as u64) % width as u64;
                base.checked_add(position as i64)
                    .ok_or(Error::Overflow("sawtooth value"))?
            }
        };
        values.push(value);
    }
    Ok(values)
}

fn validate_distribution(distribution: Distribution) -> Result<()> {
    match distribution {
        Distribution::Uniform { low, high } if low > high => {
            Err(Error::InvalidInput("uniform low exceeds high".into()))
        }
        Distribution::DuplicateHeavy {
            outlier_every: 0, ..
        } => Err(Error::InvalidInput(
            "outlier interval must be positive".into(),
        )),
        Distribution::TwoCluster { left_percent, .. } if left_percent > 100 => {
            Err(Error::InvalidInput("cluster percentage exceeds 100".into()))
        }
        Distribution::Sawtooth { width: 0, .. } => Err(Error::InvalidInput(
            "sawtooth width must be positive".into(),
        )),
        _ => Ok(()),
    }
}

fn value_checksum(values: &[i64]) -> u64 {
    values.iter().fold(0xcbf2_9ce4_8422_2325u64, |hash, value| {
        value.to_le_bytes().iter().fold(hash, |current, byte| {
            (current ^ *byte as u64).wrapping_mul(0x100_0000_01b3)
        })
    })
}

fn mix(left: u64, right: u64) -> u64 {
    (left ^ right)
        .wrapping_mul(0x9e37_79b9_7f4a_7c15)
        .rotate_left(17)
}

struct Generator {
    state: u64,
}

impl Generator {
    fn new(seed: u64) -> Self {
        Self {
            state: seed ^ 0xa076_1d64_78bd_642f,
        }
    }

    fn next_u64(&mut self) -> u64 {
        self.state ^= self.state >> 12;
        self.state ^= self.state << 25;
        self.state ^= self.state >> 27;
        self.state = self.state.wrapping_mul(0x2545_f491_4f6c_dd1d);
        self.state
    }

    fn range_inclusive(&mut self, low: i64, high: i64) -> Result<i64> {
        if low > high {
            return Err(Error::InvalidInput("range low exceeds high".into()));
        }
        let width = (high as i128) - (low as i128) + 1;
        let offset = if width == (u64::MAX as i128) + 1 {
            self.next_u64() as i128
        } else {
            (self.next_u64() % width as u64) as i128
        };
        i64::try_from((low as i128) + offset).map_err(|_| Error::Overflow("generated value"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reference::ContractStatus;

    #[test]
    fn generation_is_reproducible() {
        let spec = PartitionSpec {
            name: "p".into(),
            generation: 1,
            rows: 100,
            k: 16,
            weight: 1,
            dimensions: Dimensions::new(),
            distribution: Distribution::Uniform {
                low: i64::MIN,
                high: i64::MAX,
            },
            seed: 42,
        };
        assert_eq!(generate(&spec).unwrap(), generate(&spec).unwrap());
    }

    #[test]
    fn representative_workload_has_exact_contract_reference() {
        let spec = WorkloadSpec::representative(12, 500).unwrap();
        let mut engine = Engine::new();
        let receipt = materialize(&mut engine, &spec).unwrap();
        assert_eq!(receipt.total_rows, 6_000);
        let comparison = engine.compare_quantile(&Selector::new(), 0.5).unwrap();
        assert_eq!(comparison.comparison.status, ContractStatus::Satisfied);
    }
}
