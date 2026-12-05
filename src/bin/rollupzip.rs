use std::collections::BTreeMap;
use std::io::{self, BufRead, Write};

use rollupzip::catalog::{Dimensions, GenerationId};
use rollupzip::merge::TreeShape;
use rollupzip::query::{EmptyReason, QueryOutcome, Selector};
use rollupzip::reference::ContractStatus;
use rollupzip::service::{Engine, MigrationRequest};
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
        "MIGRATE" => command_migrate(engine, &fields[1..]),
        "QUANTILE" => command_quantile(engine, &fields[1..]),
        "CDF" => command_cdf(engine, &fields[1..]),
        "COMPARE" => command_compare(engine, &fields[1..]),
        "ROLLUP" => command_rollup(engine, &fields[1..]),
        "SNAPSHOT" => command_snapshot(engine, &fields[1..]),
        "OPEN" => command_open(engine, &fields[1..]),
        "INSPECT" => command_inspect(engine, &fields[1..]),
        "HELP" => Ok("commands=CREATE,ADD,SEAL,PUBLISH,MIGRATE,QUANTILE,CDF,COMPARE,ROLLUP,SNAPSHOT,OPEN,INSPECT,QUIT".into()),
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

fn command_migrate(engine: &mut Engine, fields: &[String]) -> Result<String> {
    if fields.len() < 4 {
        return Err(Error::InvalidInput(
            "MIGRATE requires partition generation weight hex-record [key=value ...]".into(),
        ));
    }
    let id = parse_id(&fields[0], &fields[1])?;
    let weight = parse_u32(&fields[2], "weight")?;
    let bytes = parse_hex(&fields[3])?;
    let dimensions = parse_pairs(&fields[4..])?;
    let request = MigrationRequest {
        id: id.clone(),
        dimensions,
        weight,
        bytes,
    };
    let mut report = engine.migrate_encoded(vec![request]);
    if let Some(quarantined) = report.quarantined.pop() {
        return Err(quarantined.error);
    }
    let receipt = report
        .migrated
        .pop()
        .ok_or_else(|| Error::StateConflict("migration produced no outcome".into()))?;
    Ok(format!(
        "action=migrate id={} source={} migrated={} rows={} canonical_bytes={} checksum={:08x}",
        receipt.id.display(),
        receipt.source_format.label(),
        receipt.migrated,
        receipt.rows,
        receipt.canonical_len,
        receipt.source_checksum
    ))
}

fn command_quantile(engine: &Engine, fields: &[String]) -> Result<String> {
    if fields.is_empty() {
        return Err(Error::InvalidInput(
            "QUANTILE requires fraction [selectors]".into(),
        ));
    }
    let fraction = parse_f64(&fields[0], "fraction")?;
    let selector = parse_selector(&fields[1..])?;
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
    let selector = parse_selector(&fields[1..])?;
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
    let selector = parse_selector(&fields[2..])?;
    match fields[0].to_ascii_uppercase().as_str() {
        "QUANTILE" => {
            let fraction = parse_f64(&fields[1], "fraction")?;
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
    let migrated: Vec<_> = receipt
        .sources
        .iter()
        .filter(|source| source.migrated)
        .map(|source| source.id.stable_name())
        .collect();
    Ok(format!(
        "action=rollup plan={} root={} tree={} inputs={} k={} rows={} error={} nodes={} migrated={}",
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
        receipt.nodes.len(),
        if migrated.is_empty() {
            "none".into()
        } else {
            migrated.join(",")
        }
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
    let pairs = parse_pairs(fields)?;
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

fn parse_values(field: &str) -> Result<Vec<i64>> {
    if field.is_empty() {
        return Err(Error::InvalidInput("value list is empty".into()));
    }
    field
        .split(',')
        .map(|value| parse_i64(value, "observation"))
        .collect()
}

fn parse_hex(field: &str) -> Result<Vec<u8>> {
    if field.is_empty() || field.len() % 2 != 0 {
        return Err(Error::InvalidInput(format!(
            "hex record must have an even number of digits: {field:?}"
        )));
    }
    (0..field.len() / 2)
        .map(|index| {
            u8::from_str_radix(&field[index * 2..index * 2 + 2], 16)
                .map_err(|_| Error::InvalidInput(format!("invalid hex record: {field:?}")))
        })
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

    fn to_hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }

    #[test]
    fn migrate_command_loads_legacy_record_and_rollup_shows_provenance() {
        let legacy = rollupzip::codec::encode_v1(8, &[5, 1, 4, 1, 5, 9, 2, 6]).unwrap();
        let mut engine = Engine::new();
        let output = dispatch(
            &mut engine,
            &format!("MIGRATE legacy 1 1 {} region=west", to_hex(&legacy)),
        )
        .unwrap();
        assert!(output.contains("source=v1"));
        assert!(output.contains("migrated=true"));
        assert!(output.contains("rows=8"));
        dispatch(&mut engine, "PUBLISH legacy 1").unwrap();
        let query = dispatch(&mut engine, "QUANTILE 0.5 region=west").unwrap();
        assert!(query.contains("outcome=value"));
        assert!(query.contains("sources=legacy@1"));

        dispatch(&mut engine, "CREATE native 1 8 1 region=west").unwrap();
        dispatch(&mut engine, "ADD native 1 100,101,102").unwrap();
        dispatch(&mut engine, "SEAL native 1").unwrap();
        dispatch(&mut engine, "PUBLISH native 1").unwrap();
        let rollup = dispatch(&mut engine, "ROLLUP BALANCED legacy 1 native 1").unwrap();
        assert!(rollup.contains("inputs=legacy@1,native@1"));
        assert!(rollup.contains("migrated=legacy@1"));
    }

    #[test]
    fn migrate_command_isolates_corrupt_records() {
        let legacy = rollupzip::codec::encode_v1(8, &[3, 1, 4]).unwrap();
        let truncated = &legacy[..legacy.len() - 2];
        let mut engine = Engine::new();
        let error = dispatch(
            &mut engine,
            &format!("MIGRATE bad 1 1 {}", to_hex(truncated)),
        )
        .unwrap_err();
        assert!(matches!(error, Error::CorruptData(_)));
        // The failed record left nothing behind; the engine still works.
        let error = dispatch(&mut engine, "INSPECT bad 1").unwrap_err();
        assert!(matches!(error, Error::NotFound(_)));
        let output = dispatch(
            &mut engine,
            &format!("MIGRATE good 1 1 {}", to_hex(&legacy)),
        )
        .unwrap();
        assert!(output.contains("migrated=true"));
        assert!(dispatch(&mut engine, "MIGRATE odd 1 1 abc").is_err());
    }
}
