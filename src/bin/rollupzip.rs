use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};

use rollupzip::catalog::{Dimensions, GenerationId};
use rollupzip::merge::TreeShape;
use rollupzip::query::snapshot::{SelectionSnapshot, SnapshotPolicy};
use rollupzip::query::{EmptyReason, QueryOutcome, Selector};
use rollupzip::reference::ContractStatus;
use rollupzip::service::Engine;
use rollupzip::{Error, Result};

fn main() {
    if let Err(error) = run() {
        eprintln!("ERR kind=fatal message={}", quote(&error.to_string()));
        std::process::exit(1);
    }
}

fn run() -> Result<()> {
    let stdin = io::stdin();
    let mut stdout = io::BufWriter::new(io::stdout().lock());
    let mut engine = Engine::new();
    writeln!(stdout, "OK service=rollupzip protocol=1")?;
    stdout.flush()?;
    for line in stdin.lock().lines() {
        let line = line?;
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed.eq_ignore_ascii_case("QUIT") {
            writeln!(stdout, "OK bye=true")?;
            stdout.flush()?;
            break;
        }
        let response = dispatch(&mut engine, trimmed);
        match response {
            Ok(text) => writeln!(stdout, "OK {text}")?,
            Err(error) => writeln!(
                stdout,
                "ERR kind={} message={}",
                error_kind(&error),
                quote(&error.to_string())
            )?,
        }
        stdout.flush()?;
    }
    Ok(())
}

fn dispatch(engine: &mut Engine, line: &str) -> Result<String> {
    let fields = tokenize(line)?;
    let Some(command) = fields.first() else {
        return Err(Error::InvalidInput("missing command".into()));
    };
    match command.to_ascii_uppercase().as_str() {
        "CREATE" => command_create(engine, &fields[1..]),
        "ADD" => command_add(engine, &fields[1..]),
        "SEAL" => command_seal(engine, &fields[1..]),
        "PUBLISH" => command_publish(engine, &fields[1..]),
        "PLAN" => command_plan_snapshot(engine, &fields[1..]),
        "SELECT" => command_plan_snapshot(engine, &fields[1..]),
        "SELECTION" => command_selection(engine, &fields[1..]),
        "QUANTILE" => command_quantile(engine, &fields[1..]),
        "CDF" => command_cdf(engine, &fields[1..]),
        "COMPARE" => command_compare(engine, &fields[1..]),
        "ROLLUP" => command_rollup(engine, &fields[1..]),
        "SNAPSHOT" => command_snapshot(engine, &fields[1..]),
        "OPEN" => command_open(engine, &fields[1..]),
        "INSPECT" => command_inspect(engine, &fields[1..]),
        "HELP" => Ok("commands=CREATE,ADD,SEAL,PUBLISH,PLAN,SELECT,SELECTION,QUANTILE,CDF,COMPARE,ROLLUP,SNAPSHOT,OPEN,INSPECT,QUIT".into()),
        other => Err(Error::InvalidInput(format!("unknown command {other}"))),
    }
}

fn command_create(engine: &mut Engine, fields: &[String]) -> Result<String> {
    if fields.len() < 4 {
        return Err(Error::InvalidInput(
            "CREATE requires partition generation k weight [key=value ...]".into(),
        ));
    }
    let id = parse_id(&fields[0], &fields[1])?;
    let k = parse_usize(&fields[2], "capacity")?;
    let weight = parse_u32(&fields[3], "weight")?;
    let dimensions = parse_pairs(&fields[4..])?;
    let receipt = engine.create_partition(id, k, dimensions, weight)?;
    Ok(format!(
        "action=create id={} k={} weight={} dimensions={}",
        receipt.id.display(),
        receipt.k,
        receipt.weight,
        format_pairs(&receipt.dimensions)
    ))
}

fn command_add(engine: &mut Engine, fields: &[String]) -> Result<String> {
    if fields.len() != 3 {
        return Err(Error::InvalidInput(
            "ADD requires partition generation comma-separated-values".into(),
        ));
    }
    let id = parse_id(&fields[0], &fields[1])?;
    let values = parse_values(&fields[2])?;
    let inserted = engine.ingest(&id, &values)?;
    Ok(format!(
        "action=add id={} inserted={inserted}",
        id.display()
    ))
}

fn command_seal(engine: &mut Engine, fields: &[String]) -> Result<String> {
    if fields.len() != 2 {
        return Err(Error::InvalidInput(
            "SEAL requires partition generation".into(),
        ));
    }
    let id = parse_id(&fields[0], &fields[1])?;
    let receipt = engine.seal(&id)?;
    Ok(format!(
        "action=seal id={} rows={} bytes={}",
        receipt.id.display(),
        receipt.rows,
        receipt.encoded_len
    ))
}

fn command_publish(engine: &mut Engine, fields: &[String]) -> Result<String> {
    if fields.len() != 2 {
        return Err(Error::InvalidInput(
            "PUBLISH requires partition generation".into(),
        ));
    }
    let id = parse_id(&fields[0], &fields[1])?;
    let receipt = engine.publish(&id)?;
    Ok(format!(
        "action=publish id={} previous={} rows={} weight={} bytes={}",
        receipt.id.display(),
        receipt
            .previous
            .map(|id| id.display())
            .unwrap_or_else(|| "none".into()),
        receipt.rows,
        receipt.weight,
        receipt.encoded_len
    ))
}

fn command_quantile(engine: &Engine, fields: &[String]) -> Result<String> {
    if fields.is_empty() {
        return Err(Error::InvalidInput(
            "QUANTILE requires fraction [selectors] [snapshot=<name> [snapshot-policy=reproduce|strict]]".into(),
        ));
    }
    let fraction = parse_f64(&fields[0], "fraction")?;
    let mut pairs = parse_pairs(&fields[1..])?;
    let snapshot_ref = take_snapshot_token(&mut pairs)?;
    let selector = selector_from_pairs(pairs)?;
    if let Some((name, policy)) = snapshot_ref {
        return run_snapshot_quantile(engine, &name, fraction, policy, "quantile");
    }
    match engine.quantile(&selector, fraction)? {
        QueryOutcome::Empty { reason, catalog_revision } => Ok(format!(
            "action=quantile outcome=empty reason={} revision={catalog_revision}",
            empty_reason(reason)
        )),
        QueryOutcome::Value(receipt) => Ok(format!(
            "action=quantile outcome=value value={} target_rank={} rank={}..{} population={} error={} sources={} revision={}",
            receipt.value,
            receipt.target_rank,
            receipt.rank_low,
            receipt.rank_high,
            receipt.weighted_population,
            receipt.weighted_rank_error,
            receipt.sources.iter().map(|source| source.id.display()).collect::<Vec<_>>().join(","),
            receipt.catalog_revision
        )),
    }
}

fn command_cdf(engine: &Engine, fields: &[String]) -> Result<String> {
    if fields.is_empty() {
        return Err(Error::InvalidInput("CDF requires value [selectors]".into()));
    }
    let value = parse_i64(&fields[0], "CDF value")?;
    let mut pairs = parse_pairs(&fields[1..])?;
    let snapshot_ref = take_snapshot_token(&mut pairs)?;
    let selector = selector_from_pairs(pairs)?;
    if let Some((name, policy)) = snapshot_ref {
        return run_snapshot_cdf(engine, &name, value, policy, "cdf");
    }
    match engine.cdf(&selector, value)? {
        QueryOutcome::Empty { reason, catalog_revision } => Ok(format!(
            "action=cdf outcome=empty reason={} revision={catalog_revision}",
            empty_reason(reason)
        )),
        QueryOutcome::Value(receipt) => Ok(format!(
            "action=cdf outcome=value count={} interval={}..{} population={} error={} sources={} revision={}",
            receipt.estimated_count,
            receipt.count_low,
            receipt.count_high,
            receipt.weighted_population,
            receipt.weighted_rank_error,
            receipt.sources.iter().map(|source| source.id.display()).collect::<Vec<_>>().join(","),
            receipt.catalog_revision
        )),
    }
}

fn command_compare(engine: &Engine, fields: &[String]) -> Result<String> {
    if fields.len() < 2 {
        return Err(Error::InvalidInput(
            "COMPARE requires QUANTILE fraction or CDF value".into(),
        ));
    }
    let mut pairs = parse_pairs(&fields[2..])?;
    let snapshot_ref = take_snapshot_token(&mut pairs)?;
    let selector = selector_from_pairs(pairs)?;
    match fields[0].to_ascii_uppercase().as_str() {
        "QUANTILE" => {
            let fraction = parse_f64(&fields[1], "fraction")?;
            if let Some((name, policy)) = snapshot_ref {
                return run_snapshot_compare_quantile(engine, &name, fraction, policy, "compare");
            }
            let receipt = engine.compare_quantile(&selector, fraction)?;
            Ok(format!(
                "action=compare kind=quantile status={} approximate={} exact={} exact_rank={}..{} published_rank={}..{} population={}",
                contract_status(receipt.comparison.status),
                receipt.comparison.approximate_value,
                receipt.comparison.exact_value,
                receipt.comparison.exact_rank_of_approximate_low,
                receipt.comparison.exact_rank_of_approximate_high,
                receipt.comparison.published_rank_low,
                receipt.comparison.published_rank_high,
                receipt.comparison.population
            ))
        }
        "CDF" => {
            let value = parse_i64(&fields[1], "CDF value")?;
            if let Some((name, policy)) = snapshot_ref {
                return run_snapshot_compare_cdf(engine, &name, value, policy, "compare");
            }
            let receipt = engine.compare_cdf(&selector, value)?;
            Ok(format!(
                "action=compare kind=cdf status={} approximate={} interval={}..{} exact={} population={}",
                contract_status(receipt.status),
                receipt.approximate.estimated_count,
                receipt.approximate.count_low,
                receipt.approximate.count_high,
                receipt.exact_count,
                receipt.approximate.weighted_population
            ))
        }
        other => Err(Error::InvalidInput(format!("unknown COMPARE kind {other}"))),
    }
}

fn command_plan_snapshot(engine: &mut Engine, fields: &[String]) -> Result<String> {
    if fields.is_empty() {
        return Err(Error::InvalidInput(
            "PLAN requires snapshot name [key=value ...]".into(),
        ));
    }
    let name = fields[0].clone();
    let selector = parse_selector(&fields[1..])?;
    let snapshot = engine.plan_selection_snapshot(name.clone(), selector)?;
    let sources = snapshot
        .sources
        .iter()
        .map(|source| source.id.display())
        .collect::<Vec<_>>()
        .join(",");
    let weights = snapshot
        .sources
        .iter()
        .map(|source| source.weight.to_string())
        .collect::<Vec<_>>()
        .join(",");
    let empty_reason = snapshot
        .empty_reason
        .map(|reason| format!(" empty_reason={}", empty_reason(reason)))
        .unwrap_or_default();
    Ok(format!(
        "action=plan-selection name={name} snapshot={} revision={} count={} sources={} weights={weights}{empty_reason}",
        snapshot.id,
        snapshot.revision,
        snapshot.sources.len(),
        sources
    ))
}

fn command_selection(engine: &mut Engine, fields: &[String]) -> Result<String> {
    let subcommand = fields.first().ok_or_else(|| {
        Error::InvalidInput("SELECTION requires PLAN|LIST|INSPECT|QUANTILE|CDF|COMPARE".into())
    })?;
    match subcommand.to_ascii_uppercase().as_str() {
        "PLAN" => {
            // `SELECTION PLAN <name> [selectors...]` mirrors top-level PLAN.
            command_plan_snapshot(engine, &fields[1..])
        }
        "LIST" => {
            if fields.len() != 1 {
                return Err(Error::InvalidInput(
                    "SELECTION LIST takes no arguments".into(),
                ));
            }
            let entries = engine
                .selection_snapshot_names()
                .map(|(name, snapshot)| format!("{name}:{}@{}", snapshot.id, snapshot.revision))
                .collect::<Vec<_>>();
            Ok(format!(
                "action=selection-list count={} snapshots={}",
                entries.len(),
                entries.join(",")
            ))
        }
        "INSPECT" => {
            if fields.len() != 2 {
                return Err(Error::InvalidInput(
                    "SELECTION INSPECT requires snapshot name".into(),
                ));
            }
            let name = &fields[1];
            let snapshot = engine
                .selection_snapshot(name)
                .ok_or_else(|| Error::NotFound(format!("selection snapshot {name:?}")))?;
            let sources = snapshot
                .sources
                .iter()
                .map(|source| {
                    format!(
                        "{}:weight={}:rows={}:checksum={:08x}",
                        source.id.display(),
                        source.weight,
                        source.rows,
                        source.content_checksum
                    )
                })
                .collect::<Vec<_>>()
                .join(",");
            Ok(format!(
                "action=selection-inspect name={name} snapshot={} revision={} selector={} count={} sources={}",
                snapshot.id,
                snapshot.revision,
                format_selector(&snapshot.selector),
                snapshot.sources.len(),
                sources
            ))
        }
        "QUANTILE" => {
            if fields.len() < 3 || fields.len() > 4 {
                return Err(Error::InvalidInput(
                    "SELECTION QUANTILE requires name fraction [reproduce|strict]".into(),
                ));
            }
            let name = &fields[1];
            let fraction = parse_f64(&fields[2], "fraction")?;
            let policy = fields
                .get(3)
                .map(|raw| SnapshotPolicy::parse(raw))
                .transpose()?
                .unwrap_or_default();
            let outcome = engine.quantile_selection_snapshot(name, fraction, policy)?;
            format_snapshot_quantile(engine, name, outcome, policy, "selection-quantile")
        }
        "CDF" => {
            if fields.len() < 3 || fields.len() > 4 {
                return Err(Error::InvalidInput(
                    "SELECTION CDF requires name value [reproduce|strict]".into(),
                ));
            }
            let name = &fields[1];
            let value = parse_i64(&fields[2], "CDF value")?;
            let policy = fields
                .get(3)
                .map(|raw| SnapshotPolicy::parse(raw))
                .transpose()?
                .unwrap_or_default();
            let outcome = engine.cdf_selection_snapshot(name, value, policy)?;
            format_snapshot_cdf(engine, name, outcome, policy, "selection-cdf")
        }
        "COMPARE" => command_selection_compare(engine, &fields[1..]),
        other => Err(Error::InvalidInput(format!(
            "unknown SELECTION subcommand {other}; expected PLAN|LIST|INSPECT|QUANTILE|CDF|COMPARE"
        ))),
    }
}

fn command_selection_compare(engine: &mut Engine, fields: &[String]) -> Result<String> {
    if fields.len() < 3 || fields.len() > 4 {
        return Err(Error::InvalidInput(
            "SELECTION COMPARE QUANTILE|CDF <name> <fraction|value> [reproduce|strict]".into(),
        ));
    }
    let kind = fields[0].to_ascii_uppercase();
    let name = &fields[1];
    let policy = fields
        .get(3)
        .map(|raw| SnapshotPolicy::parse(raw))
        .transpose()?
        .unwrap_or_default();
    match kind.as_str() {
        "QUANTILE" => {
            let fraction = parse_f64(&fields[2], "fraction")?;
            let receipt = engine.compare_quantile_selection_snapshot(name, fraction, policy)?;
            format_snapshot_compare_quantile(engine, name, &receipt, policy, "selection-compare")
        }
        "CDF" => {
            let value = parse_i64(&fields[2], "CDF value")?;
            let receipt = engine.compare_cdf_selection_snapshot(name, value, policy)?;
            format_snapshot_compare_cdf(
                engine,
                name,
                &receipt.approximate,
                receipt.status,
                receipt.exact_count,
                policy,
                "selection-compare",
            )
        }
        other => Err(Error::InvalidInput(format!("unknown COMPARE kind {other}"))),
    }
}

fn run_snapshot_quantile(
    engine: &Engine,
    name: &str,
    fraction: f64,
    policy: SnapshotPolicy,
    action: &str,
) -> Result<String> {
    let outcome = engine.quantile_selection_snapshot(name, fraction, policy)?;
    format_snapshot_quantile(engine, name, outcome, policy, action)
}

fn run_snapshot_cdf(
    engine: &Engine,
    name: &str,
    value: i64,
    policy: SnapshotPolicy,
    action: &str,
) -> Result<String> {
    let outcome = engine.cdf_selection_snapshot(name, value, policy)?;
    format_snapshot_cdf(engine, name, outcome, policy, action)
}

fn run_snapshot_compare_quantile(
    engine: &Engine,
    name: &str,
    fraction: f64,
    policy: SnapshotPolicy,
    action: &str,
) -> Result<String> {
    let receipt = engine.compare_quantile_selection_snapshot(name, fraction, policy)?;
    format_snapshot_compare_quantile(engine, name, &receipt, policy, action)
}

fn run_snapshot_compare_cdf(
    engine: &Engine,
    name: &str,
    value: i64,
    policy: SnapshotPolicy,
    action: &str,
) -> Result<String> {
    let receipt = engine.compare_cdf_selection_snapshot(name, value, policy)?;
    format_snapshot_compare_cdf(
        engine,
        name,
        &receipt.approximate,
        receipt.status,
        receipt.exact_count,
        policy,
        action,
    )
}

fn snapshot_meta<'a>(
    engine: &'a Engine,
    name: &str,
    policy: SnapshotPolicy,
) -> Result<SnapshotMeta<'a>> {
    let snapshot = engine
        .selection_snapshot(name)
        .ok_or_else(|| Error::NotFound(format!("selection snapshot {name:?}")))?;
    Ok(SnapshotMeta {
        snapshot,
        policy,
        freshness: snapshot.freshness(engine.catalog()),
        live_revision: engine.catalog().revision(),
    })
}

struct SnapshotMeta<'a> {
    snapshot: &'a SelectionSnapshot,
    policy: SnapshotPolicy,
    freshness: rollupzip::query::snapshot::SnapshotFreshness,
    live_revision: u64,
}

fn snapshot_binding_fields(meta: &SnapshotMeta<'_>) -> String {
    format!(
        "snapshot={} policy={} freshness={} bound_revision={} live_revision={}",
        meta.snapshot.id,
        meta.policy.as_str(),
        meta.freshness.as_str(),
        meta.snapshot.revision,
        meta.live_revision
    )
}

fn format_snapshot_quantile(
    engine: &Engine,
    name: &str,
    outcome: QueryOutcome<rollupzip::query::QuantileReceipt>,
    policy: SnapshotPolicy,
    action: &str,
) -> Result<String> {
    let meta = snapshot_meta(engine, name, policy)?;
    let binding = snapshot_binding_fields(&meta);
    match outcome {
        QueryOutcome::Empty { reason, catalog_revision } => Ok(format!(
            "action={action} name={name} {binding} outcome=empty reason={} revision={catalog_revision}",
            empty_reason(reason)
        )),
        QueryOutcome::Value(receipt) => Ok(format!(
            "action={action} name={name} {binding} outcome=value value={} target_rank={} rank={}..{} population={} error={} sources={} revision={}",
            receipt.value,
            receipt.target_rank,
            receipt.rank_low,
            receipt.rank_high,
            receipt.weighted_population,
            receipt.weighted_rank_error,
            receipt.sources.iter().map(|source| source.id.display()).collect::<Vec<_>>().join(","),
            receipt.catalog_revision
        )),
    }
}

fn format_snapshot_cdf(
    engine: &Engine,
    name: &str,
    outcome: QueryOutcome<rollupzip::query::CdfReceipt>,
    policy: SnapshotPolicy,
    action: &str,
) -> Result<String> {
    let meta = snapshot_meta(engine, name, policy)?;
    let binding = snapshot_binding_fields(&meta);
    match outcome {
        QueryOutcome::Empty { reason, catalog_revision } => Ok(format!(
            "action={action} name={name} {binding} outcome=empty reason={} revision={catalog_revision}",
            empty_reason(reason)
        )),
        QueryOutcome::Value(receipt) => Ok(format!(
            "action={action} name={name} {binding} outcome=value count={} interval={}..{} population={} error={} sources={} revision={}",
            receipt.estimated_count,
            receipt.count_low,
            receipt.count_high,
            receipt.weighted_population,
            receipt.weighted_rank_error,
            receipt.sources.iter().map(|source| source.id.display()).collect::<Vec<_>>().join(","),
            receipt.catalog_revision
        )),
    }
}

fn format_snapshot_compare_quantile(
    engine: &Engine,
    name: &str,
    receipt: &rollupzip::service::CompareReceipt,
    policy: SnapshotPolicy,
    action: &str,
) -> Result<String> {
    let meta = snapshot_meta(engine, name, policy)?;
    let binding = snapshot_binding_fields(&meta);
    let approximate = &receipt.approximate;
    let comparison = &receipt.comparison;
    let sources = approximate
        .sources
        .iter()
        .map(|source| source.id.display())
        .collect::<Vec<_>>()
        .join(",");
    Ok(format!(
        "action={action} kind=quantile name={name} {binding} status={} approximate={} exact={} exact_rank={}..{} published_rank={}..{} population={} sources={sources} revision={}",
        contract_status(comparison.status),
        comparison.approximate_value,
        comparison.exact_value,
        comparison.exact_rank_of_approximate_low,
        comparison.exact_rank_of_approximate_high,
        comparison.published_rank_low,
        comparison.published_rank_high,
        comparison.population,
        approximate.catalog_revision
    ))
}

fn format_snapshot_compare_cdf(
    engine: &Engine,
    name: &str,
    approximate: &rollupzip::query::CdfReceipt,
    status: ContractStatus,
    exact_count: u64,
    policy: SnapshotPolicy,
    action: &str,
) -> Result<String> {
    let meta = snapshot_meta(engine, name, policy)?;
    let binding = snapshot_binding_fields(&meta);
    let sources = approximate
        .sources
        .iter()
        .map(|source| source.id.display())
        .collect::<Vec<_>>()
        .join(",");
    Ok(format!(
        "action={action} kind=cdf name={name} {binding} status={} approximate={} interval={}..{} exact={exact_count} population={} sources={sources} revision={}",
        contract_status(status),
        approximate.estimated_count,
        approximate.count_low,
        approximate.count_high,
        approximate.weighted_population,
        approximate.catalog_revision
    ))
}

fn command_rollup(engine: &Engine, fields: &[String]) -> Result<String> {
    if fields.len() < 3 || fields.len() % 2 == 0 {
        return Err(Error::InvalidInput(
            "ROLLUP requires BALANCED|LEFT partition generation [partition generation ...]".into(),
        ));
    }
    let shape = match fields[0].to_ascii_uppercase().as_str() {
        "BALANCED" => TreeShape::Balanced,
        "LEFT" | "LEFT-DEEP" => TreeShape::LeftDeep,
        other => return Err(Error::InvalidInput(format!("unknown tree shape {other}"))),
    };
    let mut ids = Vec::new();
    for pair in fields[1..].chunks_exact(2) {
        ids.push(parse_id(&pair[0], &pair[1])?);
    }
    let receipt = engine.rollup(&ids, shape)?;
    Ok(format!(
        "action=rollup plan={} root={} tree={} inputs={} k={} rows={} error={} nodes={}",
        receipt.plan_id,
        receipt.root,
        receipt.tree_fingerprint,
        receipt
            .input_ids
            .iter()
            .map(|id| id.stable_name())
            .collect::<Vec<_>>()
            .join(","),
        receipt.sketch.k(),
        receipt.sketch.count(),
        receipt.sketch.rank_error(),
        receipt.nodes.len()
    ))
}

fn command_snapshot(engine: &Engine, fields: &[String]) -> Result<String> {
    if fields.len() != 1 {
        return Err(Error::InvalidInput("SNAPSHOT requires a path".into()));
    }
    let receipt = engine.save(&fields[0])?;
    Ok(format!(
        "action=snapshot revision={} generations={} bytes={} checksum={:08x}",
        receipt.revision, receipt.generations, receipt.bytes, receipt.checksum
    ))
}

fn command_open(engine: &mut Engine, fields: &[String]) -> Result<String> {
    if fields.len() != 1 {
        return Err(Error::InvalidInput("OPEN requires a path".into()));
    }
    let (opened, receipt) = Engine::open(&fields[0])?;
    *engine = opened;
    Ok(format!(
        "action=open revision={} generations={} bytes={} checksum={:08x}",
        receipt.revision, receipt.generations, receipt.bytes, receipt.checksum
    ))
}

fn command_inspect(engine: &Engine, fields: &[String]) -> Result<String> {
    if fields.len() != 2 {
        return Err(Error::InvalidInput(
            "INSPECT requires partition generation".into(),
        ));
    }
    let id = parse_id(&fields[0], &fields[1])?;
    let generation = engine
        .catalog()
        .get(&id)
        .ok_or_else(|| Error::NotFound(id.display()))?;
    let levels = generation
        .sketch()
        .summaries()
        .iter()
        .map(|level| format!("{}:{}:{}", level.level, level.retained, level.compactions))
        .collect::<Vec<_>>()
        .join(",");
    Ok(format!(
        "action=inspect id={} state={:?} rows={} k={} error={} retained={} levels={} dimensions={}",
        id.display(),
        generation.state(),
        generation.sketch().count(),
        generation.sketch().k(),
        generation.sketch().rank_error(),
        generation.sketch().retained_len(),
        levels,
        format_pairs(generation.dimensions())
    ))
}

fn parse_id(partition: &str, generation: &str) -> Result<GenerationId> {
    GenerationId::new(partition, parse_u64(generation, "generation")?)
}

fn parse_pairs(fields: &[String]) -> Result<Dimensions> {
    let mut result = BTreeMap::new();
    for field in fields {
        let (key, value) = field
            .split_once('=')
            .ok_or_else(|| Error::InvalidInput(format!("expected key=value, got {field:?}")))?;
        if result.insert(key.to_string(), value.to_string()).is_some() {
            return Err(Error::InvalidInput(format!("duplicate key {key}")));
        }
    }
    Ok(result)
}

fn parse_selector(fields: &[String]) -> Result<Selector> {
    selector_from_pairs(parse_pairs(fields)?)
}

fn selector_from_pairs(pairs: Dimensions) -> Result<Selector> {
    let mut selector = Selector::new();
    for (key, value) in pairs {
        if key == "partition-prefix" {
            selector = selector.with_partition_prefix(value)?;
        } else {
            selector = selector.with_equal(key, value)?;
        }
    }
    Ok(selector)
}

/// Remove the reserved `snapshot=<name>` / `snapshot-policy=<policy>` routing
/// tokens from selector pairs.  They bind a query to a planned selection
/// snapshot and are never treated as dimension predicates.
fn take_snapshot_token(
    pairs: &mut BTreeMap<String, String>,
) -> Result<Option<(String, SnapshotPolicy)>> {
    // `snapshot=<name>` is the canonical token; `selection=<name>` is an
    // accepted alias for the same selection binding.
    let name = pairs
        .remove("snapshot")
        .or_else(|| pairs.remove("selection"));
    let policy = match pairs.remove("snapshot-policy") {
        None => match pairs.remove("selection-policy") {
            None => SnapshotPolicy::Reproduce,
            Some(raw) => SnapshotPolicy::parse(&raw)?,
        },
        Some(raw) => SnapshotPolicy::parse(&raw)?,
    };
    Ok(name.map(|name| (name, policy)))
}

fn format_selector(selector: &Selector) -> String {
    let mut pairs: Vec<String> = selector
        .equals()
        .iter()
        .map(|(key, value)| format!("{key}={value}"))
        .collect();
    if let Some(prefix) = selector.partition_prefix() {
        pairs.push(format!("partition-prefix={prefix}"));
    }
    if pairs.is_empty() {
        "none".to_string()
    } else {
        pairs.join(",")
    }
}

fn parse_values(field: &str) -> Result<Vec<i64>> {
    if field.is_empty() {
        return Err(Error::InvalidInput("value list is empty".into()));
    }
    field
        .split(',')
        .map(|value| parse_i64(value, "observation"))
        .collect()
}

fn parse_u64(value: &str, label: &str) -> Result<u64> {
    value
        .parse()
        .map_err(|_| Error::InvalidInput(format!("invalid {label}: {value}")))
}

fn parse_u32(value: &str, label: &str) -> Result<u32> {
    value
        .parse()
        .map_err(|_| Error::InvalidInput(format!("invalid {label}: {value}")))
}

fn parse_usize(value: &str, label: &str) -> Result<usize> {
    value
        .parse()
        .map_err(|_| Error::InvalidInput(format!("invalid {label}: {value}")))
}

fn parse_i64(value: &str, label: &str) -> Result<i64> {
    value
        .parse()
        .map_err(|_| Error::InvalidInput(format!("invalid {label}: {value}")))
}

fn parse_f64(value: &str, label: &str) -> Result<f64> {
    value
        .parse()
        .map_err(|_| Error::InvalidInput(format!("invalid {label}: {value}")))
}

fn tokenize(line: &str) -> Result<Vec<String>> {
    let mut fields = Vec::new();
    let mut current = String::new();
    let mut quoted = false;
    let mut escaped = false;
    for character in line.chars() {
        if escaped {
            current.push(character);
            escaped = false;
        } else if character == '\\' {
            escaped = true;
        } else if character == '"' {
            quoted = !quoted;
        } else if character.is_whitespace() && !quoted {
            if !current.is_empty() {
                fields.push(std::mem::take(&mut current));
            }
        } else {
            current.push(character);
        }
    }
    if escaped || quoted {
        return Err(Error::InvalidInput("unterminated escape or quote".into()));
    }
    if !current.is_empty() {
        fields.push(current);
    }
    Ok(fields)
}

fn format_pairs(pairs: &Dimensions) -> String {
    if pairs.is_empty() {
        "none".into()
    } else {
        pairs
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join(",")
    }
}

fn quote(value: &str) -> String {
    format!(
        "\"{}\"",
        value
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\n', "\\n")
    )
}

fn empty_reason(reason: EmptyReason) -> &'static str {
    match reason {
        EmptyReason::NoMatchingPartition => "no-matching-partition",
        EmptyReason::MatchingGenerationNotPublished => "matching-generation-not-published",
        EmptyReason::MatchingPopulationEmpty => "matching-population-empty",
    }
}

fn contract_status(status: ContractStatus) -> &'static str {
    match status {
        ContractStatus::Satisfied => "satisfied",
        ContractStatus::RankOutsidePublishedInterval => "rank-outside-published-interval",
        ContractStatus::PopulationMismatch => "population-mismatch",
        ContractStatus::SourceSetMismatch => "source-set-mismatch",
    }
}

fn error_kind(error: &Error) -> &'static str {
    match error {
        Error::InvalidConfig(_) => "invalid-config",
        Error::InvalidInput(_) => "invalid-input",
        Error::StateConflict(_) => "state-conflict",
        Error::NotFound(_) => "not-found",
        Error::EmptyPopulation => "empty-population",
        Error::CorruptData(_) => "corrupt-data",
        Error::UnsupportedVersion(_) => "unsupported-version",
        Error::Overflow(_) => "overflow",
        Error::Interrupted(_) => "interrupted",
        Error::Io(_) => "io",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tokenizer_supports_quoted_paths() {
        assert_eq!(
            tokenize("SNAPSHOT \"a path/snapshot.rzs\"").unwrap(),
            vec!["SNAPSHOT", "a path/snapshot.rzs"]
        );
    }

    #[test]
    fn command_flow_exposes_exact_comparison() {
        let mut engine = Engine::new();
        dispatch(&mut engine, "CREATE west 1 8 1 region=west").unwrap();
        dispatch(&mut engine, "ADD west 1 1,2,3,4,5,6,7,8,9").unwrap();
        dispatch(&mut engine, "SEAL west 1").unwrap();
        dispatch(&mut engine, "PUBLISH west 1").unwrap();
        let output = dispatch(&mut engine, "COMPARE QUANTILE 0.5 region=west").unwrap();
        assert!(output.contains("status=satisfied"));
    }

    #[test]
    fn selection_snapshot_pins_sources_across_replacement() {
        let mut engine = Engine::new();
        let setup = [
            "CREATE west-a 1 16 1 region=west class=latency",
            "ADD west-a 1 0,1,2,3,4,5,6,7,8,9",
            "SEAL west-a 1",
            "PUBLISH west-a 1",
            "CREATE west-b 1 16 4 region=west class=latency",
            "ADD west-b 1 100,101,102,103,104,105,106,107,108,109",
            "SEAL west-b 1",
            "PUBLISH west-b 1",
        ];
        for line in setup {
            dispatch(&mut engine, line).unwrap();
        }

        let planned = dispatch(&mut engine, "PLAN west-latency region=west class=latency").unwrap();
        assert!(planned.contains("action=plan-selection name=west-latency"));
        assert!(planned.contains("revision=2"));
        assert!(planned.contains("sources=west-a@1,west-b@1"));
        assert!(planned.contains("weights=1,4"));
        let snapshot_id = planned
            .split_whitespace()
            .find_map(|token| token.strip_prefix("snapshot="))
            .unwrap()
            .to_string();
        assert!(snapshot_id.starts_with("sel-"));

        // Snapshot query before drift is fresh and reconciles.
        let before = dispatch(&mut engine, "SELECTION QUANTILE west-latency 0.5").unwrap();
        assert!(before.contains("freshness=fresh"));
        assert!(before.contains("outcome=value"));
        assert!(before.contains("sources=west-a@1,west-b@1"));
        let compare_before =
            dispatch(&mut engine, "SELECTION COMPARE QUANTILE west-latency 0.5").unwrap();
        assert!(compare_before.contains("status=satisfied"));
        assert!(compare_before.contains("sources=west-a@1,west-b@1"));

        // Replace west-a with a new release: new batch, new weight, replaced
        // dimension class.
        let drift = [
            "CREATE west-a 2 32 9 region=west class=size",
            "ADD west-a 2 900,901,902,903,904,905,906,907,908,909",
            "SEAL west-a 2",
            "PUBLISH west-a 2",
        ];
        for line in drift {
            dispatch(&mut engine, line).unwrap();
        }

        // Reproduce policy (default): the snapshot still answers the old set.
        let pinned = dispatch(&mut engine, "SELECTION QUANTILE west-latency 0.5").unwrap();
        assert!(pinned.contains("freshness=reproducible"));
        assert!(pinned.contains("bound_revision=2"));
        assert!(pinned.contains("live_revision=3"));
        assert!(pinned.contains("sources=west-a@1,west-b@1"));
        assert!(pinned.contains(&format!("snapshot={snapshot_id}")));

        // The legacy command with the snapshot token routes to the same pin.
        let tokenized = dispatch(
            &mut engine,
            "QUANTILE 0.5 region=west class=latency snapshot=west-latency",
        )
        .unwrap();
        assert!(tokenized.starts_with("action=quantile"));
        assert!(tokenized.contains("sources=west-a@1,west-b@1"));
        assert!(tokenized.contains("freshness=reproducible"));

        // Snapshot comparison still reconciles the identical frozen set.
        let compared =
            dispatch(&mut engine, "SELECTION COMPARE QUANTILE west-latency 0.5").unwrap();
        assert!(compared.contains("status=satisfied"));
        assert!(compared.contains("sources=west-a@1,west-b@1"));

        // Strict policy explicitly rejects the expired binding.
        let strict =
            dispatch(&mut engine, "SELECTION QUANTILE west-latency 0.5 strict").unwrap_err();
        assert!(matches!(strict, Error::StateConflict(_)));
        assert!(strict.to_string().contains("expired"));
        let strict_compare =
            dispatch(&mut engine, "SELECTION COMPARE CDF west-latency 100 strict").unwrap_err();
        assert!(matches!(strict_compare, Error::StateConflict(_)));

        // LIST and INSPECT expose the binding.
        let list = dispatch(&mut engine, "SELECTION LIST").unwrap();
        assert!(list.contains("action=selection-list count=1"));
        assert!(list.contains("west-latency:"));
        let inspect = dispatch(&mut engine, "SELECTION INSPECT west-latency").unwrap();
        assert!(inspect.contains("action=selection-inspect"));
        assert!(inspect.contains("west-a@1:weight=1:rows=10:checksum="));
        assert!(inspect.contains("west-b@1:weight=4:rows=10:checksum="));

        // Unknown snapshot name is a typed not-found error.
        let missing = dispatch(&mut engine, "SELECTION QUANTILE nope 0.5").unwrap_err();
        assert!(matches!(missing, Error::NotFound(_)));

        // Unknown policy is an invalid input.
        let bad_policy = dispatch(&mut engine, "SELECTION CDF west-latency 100 bogus").unwrap_err();
        assert!(matches!(bad_policy, Error::InvalidInput(_)));
    }
}
