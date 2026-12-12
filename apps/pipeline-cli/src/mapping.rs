//! Mapping workbook → pipelines (E14-2).
//!
//! Analysts keep source-to-target mappings in a spreadsheet; this turns each
//! pipeline in it into a validated YAML document, so the workbook stays the
//! place where mappings are maintained and the YAML is regenerated from it.
//!
//! Sheet `Pipelines`, one row per pipeline:
//! `pipeline`, `lifecycle`, `schedule`, `source_connector`,
//! `source_location` (a path, or a table), `source_url` (a `secret://`
//! reference), `incremental_column`, `filter`, `sink_connector`,
//! `sink_location`, `sink_url`, `sink_mode`, `sink_keys` (comma separated).
//!
//! Sheet `Columns`, one row per target column:
//! `pipeline`, `target`, `source` (a source column), `expression`, `type`
//! (a cast target), `notes`. A column takes either `source` or `expression`.

use connectors::formats::ExcelReader;
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;

type Row = BTreeMap<String, String>;

/// One generated pipeline.
#[derive(Debug)]
pub struct Generated {
    pub name: String,
    pub yaml: String,
    pub columns: usize,
    /// Why it is not usable, when validation failed.
    pub problems: Vec<Diagnostic>,
}

fn problem(path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(path, message).with_code("PLAT-MAP-001")
}

fn key(name: &str) -> String {
    name.trim().to_ascii_lowercase().replace([' ', '-'], "_")
}

fn sheet(path: &Path, name: &str) -> Result<Vec<Row>, Diagnostic> {
    let reader = ExcelReader::open(path, &json!({ "sheet": name })).map_err(|d| {
        problem(
            name,
            format!("the workbook needs a sheet named {name}: {}", d.message),
        )
    })?;
    let mut rows = Vec::new();
    for batch in reader {
        for record in data_batch::rows::batch_to_rows(&batch?)? {
            let row: Row = record
                .iter()
                .filter_map(|(k, v)| {
                    let text = v.as_str()?.trim();
                    (!text.is_empty()).then(|| (key(k), text.to_owned()))
                })
                .collect();
            if !row.is_empty() {
                rows.push(row);
            }
        }
    }
    Ok(rows)
}

const FILES: [&str; 5] = ["csv", "json", "excel", "parquet", "fixed_width"];

fn endpoint(
    row: &Row,
    role: &str,
    path: &str,
    out: &mut Vec<Diagnostic>,
) -> Option<Map<String, Value>> {
    let connector = row.get(&format!("{role}_connector"))?;
    let location = row.get(&format!("{role}_location"));
    let mut config = Map::new();
    let Some(location) = location else {
        out.push(problem(
            &format!("{path}.{role}_location"),
            "name the path or table",
        ));
        return None;
    };
    if FILES.contains(&connector.as_str()) {
        config.insert("path".into(), json!(location));
    } else {
        config.insert("table".into(), json!(location));
        if let Some(url) = row.get(&format!("{role}_url")) {
            config.insert("url".into(), json!(url));
        } else {
            out.push(problem(
                &format!("{path}.{role}_url"),
                "give a secret:// reference to the connection",
            ));
        }
    }
    let mut endpoint = Map::new();
    endpoint.insert("connector".into(), json!(connector));
    endpoint.insert("config".into(), Value::Object(config));
    Some(endpoint)
}

fn cast(expression: &str, kind: &str) -> String {
    format!("cast({expression} as {kind})")
}

fn mapping(columns: &[&Row], path: &str, out: &mut Vec<Diagnostic>) -> Map<String, Value> {
    let mut mapping = Map::new();
    for (index, row) in columns.iter().enumerate() {
        let here = format!("{path}.Columns[{}]", index + 1);
        let Some(target) = row.get("target") else {
            out.push(problem(&here, "a column needs a target name"));
            continue;
        };
        let value = match (row.get("source"), row.get("expression"), row.get("type")) {
            (Some(_), Some(_), _) => {
                out.push(problem(
                    &here,
                    format!("{target}: give a source column or an expression, not both"),
                ));
                continue;
            }
            (None, None, _) => {
                out.push(problem(
                    &here,
                    format!("{target}: give a source column or an expression"),
                ));
                continue;
            }
            (Some(source), None, None) => json!(source),
            (Some(source), None, Some(kind)) => {
                json!({ "expression": cast(&format!("`{source}`"), kind) })
            }
            (None, Some(expression), None) => json!({ "expression": expression }),
            (None, Some(expression), Some(kind)) => {
                json!({ "expression": cast(&format!("({expression})"), kind) })
            }
        };
        if mapping.insert(target.clone(), value).is_some() {
            out.push(problem(&here, format!("{target} is mapped twice")));
        }
    }
    mapping
}

fn document(row: &Row, columns: &[&Row], path: &str, out: &mut Vec<Diagnostic>) -> Option<Value> {
    let name = row.get("pipeline")?;
    let source = endpoint(row, "source", path, out);
    let sink = endpoint(row, "sink", path, out);
    let mut spec = Map::new();
    spec.insert(
        "lifecycle".into(),
        json!(row.get("lifecycle").map_or("one_time", String::as_str)),
    );
    if let Some(cron) = row.get("schedule") {
        spec.insert("schedule".into(), json!({ "cron": cron }));
    }
    let mut source = source?;
    if let Some(column) = row.get("incremental_column") {
        source["config"]["incremental"] = json!({ "column": column });
    }
    spec.insert("source".into(), Value::Object(source));
    let mut steps = Vec::new();
    if let Some(filter) = row.get("filter") {
        steps.push(json!({ "type": "filter", "expression": filter }));
    }
    let mapped = mapping(columns, path, out);
    if !mapped.is_empty() {
        steps.push(json!({ "type": "project", "mapping": mapped }));
    }
    if !steps.is_empty() {
        spec.insert("transformations".into(), Value::Array(steps));
    }
    let mut sink = sink?;
    if let Some(v) = row.get("sink_mode") {
        sink["config"]["mode"] = json!(v);
    }
    if let Some(keys) = row.get("sink_keys") {
        let keys: Vec<&str> = keys
            .split(',')
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .collect();
        sink["config"]["keys"] = json!(keys);
    }
    spec.insert("sink".into(), Value::Object(sink));
    let metadata = json!({ "name": name, "labels": { "origin": "mapping-workbook" } });
    Some(json!({
        "apiVersion": "platform/v2",
        "kind": "Pipeline",
        "metadata": metadata,
        "spec": Value::Object(spec)
    }))
}

/// Generates a pipeline for each row of the workbook's `Pipelines` sheet.
///
/// # Errors
/// Returns `PLAT-MAP-001` when the workbook cannot be read or lacks a sheet.
/// Problems inside one pipeline are returned with it, so the others still
/// generate.
pub fn generate(workbook: &Path) -> Result<Vec<Generated>, Diagnostic> {
    let pipelines = sheet(workbook, "Pipelines")?;
    let columns = sheet(workbook, "Columns")?;
    if pipelines.is_empty() {
        return Err(problem("Pipelines", "the sheet has no pipelines"));
    }
    let mut out = Vec::new();
    let mut seen = std::collections::BTreeSet::new();
    for (index, row) in pipelines.iter().enumerate() {
        let path = format!("Pipelines[{}]", index + 1);
        let mut problems = Vec::new();
        let Some(name) = row.get("pipeline") else {
            out.push(Generated {
                name: path.clone(),
                yaml: String::new(),
                columns: 0,
                problems: vec![problem(&path, "a pipeline needs a name")],
            });
            continue;
        };
        if !seen.insert(name.clone()) {
            problems.push(problem(&path, format!("{name} is listed twice")));
        }
        let own: Vec<&Row> = columns
            .iter()
            .filter(|c| c.get("pipeline") == Some(name))
            .collect();
        let yaml = document(row, &own, &path, &mut problems)
            .and_then(|doc| serde_yaml_ng::to_string(&doc).ok())
            .unwrap_or_default();
        if problems.is_empty()
            && let Err(found) = crate::validate_yaml_with_warnings(&yaml)
        {
            problems = found.into_iter().filter(Diagnostic::is_error).collect();
        }
        out.push(Generated {
            name: name.clone(),
            yaml,
            columns: own.len(),
            problems,
        });
    }
    for name in columns.iter().filter_map(|c| c.get("pipeline")) {
        if !seen.contains(name) {
            out.push(Generated {
                name: name.clone(),
                yaml: String::new(),
                columns: 0,
                problems: vec![problem(
                    "Columns",
                    format!("{name} has columns but is not on the Pipelines sheet"),
                )],
            });
        }
    }
    out.dedup_by(|a, b| a.name == b.name && a.yaml.is_empty() && b.yaml.is_empty());
    Ok(out)
}

/// Writes `<name>.yaml` for each valid pipeline and `mapping-report.md`.
///
/// # Errors
/// Returns a diagnostic when a file cannot be written.
pub fn write(generated: &[Generated], out: &Path) -> Result<(), Diagnostic> {
    let io = |path: &Path, e: std::io::Error| {
        problem("out", format!("cannot write {}: {e}", path.display()))
    };
    std::fs::create_dir_all(out).map_err(|e| io(out, e))?;
    let mut report = String::from(
        "# Mapping workbook report\n\n| Pipeline | Columns | Result |\n| --- | --- | --- |\n",
    );
    for item in generated {
        let result = if item.problems.is_empty() {
            let file = out.join(format!("{}.yaml", item.name));
            std::fs::write(&file, &item.yaml).map_err(|e| io(&file, e))?;
            format!("written to `{}.yaml`", item.name)
        } else {
            format!("{} problem(s)", item.problems.len())
        };
        let _ = writeln!(report, "| {} | {} | {result} |", item.name, item.columns);
    }
    for item in generated.iter().filter(|g| !g.problems.is_empty()) {
        let _ = write!(report, "\n## {}\n\n", item.name);
        for p in &item.problems {
            let _ = writeln!(
                report,
                "- `{}` {}: {}",
                p.code,
                p.path.as_deref().unwrap_or(""),
                p.message
            );
        }
    }
    let file = out.join("mapping-report.md");
    std::fs::write(&file, report).map_err(|e| io(&file, e))
}

// --- the customer mapping workbook (E20-5) ----------------------------------
//
// A source's customer mapping as a workbook an analyst can edit and send
// back. Sheet `Mapping`: `attribute`, `source_column`, `class`, `type`,
// `notes`, one row for every attribute of the customer model (so the sheet
// shows what is left to map). Sheet `Source`: `setting`, `value` rows
// `source`, `id_column`, `model`, `version`. Cells are written as text, never
// as formulas. On import only `id_column` and the attribute/source_column
// pairs count; everything else is for the reader.

/// The workbook for one stored mapping, as `.xlsx` bytes.
///
/// # Errors
/// `PLAT-MAP-001` if the workbook cannot be built.
pub fn export_customer_mapping(m: &control::mappings::Mapping) -> Result<Vec<u8>, Diagnostic> {
    use control::customers::{ATTRIBUTES, Class};
    let fail = |e: rust_xlsxwriter::XlsxError| problem("workbook", e.to_string());
    let mut book = rust_xlsxwriter::Workbook::new();
    let sheet = book.add_worksheet();
    sheet.set_name("Mapping").map_err(fail)?;
    for (col, title) in ["attribute", "source_column", "class", "type", "notes"]
        .iter()
        .enumerate()
    {
        sheet
            .write_string(0, u16::try_from(col).unwrap_or(0), *title)
            .map_err(fail)?;
    }
    for (i, (name, kind, class)) in ATTRIBUTES.iter().enumerate() {
        let row = u32::try_from(i + 1).unwrap_or(u32::MAX);
        let source = m.mapping.get(*name).and_then(Value::as_str).unwrap_or("");
        let class = if *class == Class::Pii {
            "personal"
        } else {
            "open"
        };
        for (col, text) in [*name, source, class, &format!("{kind:?}").to_lowercase()]
            .iter()
            .enumerate()
        {
            sheet
                .write_string(row, u16::try_from(col).unwrap_or(0), *text)
                .map_err(fail)?;
        }
    }
    let info = book.add_worksheet();
    info.set_name("Source").map_err(fail)?;
    info.write_string(0, 0, "setting").map_err(fail)?;
    info.write_string(0, 1, "value").map_err(fail)?;
    for (i, (k, v)) in [
        ("source", m.source.clone()),
        ("id_column", m.id_column.clone()),
        ("model", "customer v1".to_owned()),
        ("version", m.version.to_string()),
    ]
    .iter()
    .enumerate()
    {
        let row = u32::try_from(i + 1).unwrap_or(u32::MAX);
        info.write_string(row, 0, *k).map_err(fail)?;
        info.write_string(row, 1, v).map_err(fail)?;
    }
    book.save_to_buffer().map_err(fail)
}

/// Reads a customer mapping workbook: the id column and the attribute to
/// source column pairs. Rows with no source column are unmapped attributes.
/// The pairs are checked when they are saved, not here.
///
/// # Errors
/// `PLAT-MAP-001` for a workbook without the two sheets, with no `id_column`
/// or a repeated attribute.
pub fn import_customer_mapping(
    path: &Path,
) -> Result<(String, Map<String, Value>), Vec<Diagnostic>> {
    let rows = sheet(path, "Mapping").map_err(|d| vec![d])?;
    let info = sheet(path, "Source").map_err(|d| vec![d])?;
    let id_column = info
        .iter()
        .find(|r| r.get("setting").is_some_and(|s| key(s) == "id_column"))
        .and_then(|r| r.get("value"))
        .cloned()
        .ok_or_else(|| vec![problem("Source", "the Source sheet needs an id_column row")])?;
    let mut mapping = Map::new();
    let mut problems = Vec::new();
    for row in &rows {
        let (Some(attribute), Some(column)) = (row.get("attribute"), row.get("source_column"))
        else {
            continue;
        };
        if mapping
            .insert(attribute.clone(), Value::String(column.clone()))
            .is_some()
        {
            problems.push(problem("Mapping", format!("'{attribute}' is listed twice")));
        }
    }
    if problems.is_empty() {
        Ok((id_column, mapping))
    } else {
        Err(problems)
    }
}
