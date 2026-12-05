//! Kettle steps as CDP sources, transformations and sinks.
//!
//! Each converter returns the CDP fragments for one step, or a message saying
//! why the step needs a manual edit. Warnings and notes go to the `Log`.

use crate::expr::{convert, ident, literal, mask_to_glob, string};
use crate::ktr::{Ctx, Step};
use crate::xml::{find, flag, list, number, raw, text};
use crate::{Log, V, arr, obj, s, strs};
use std::fmt::Write;

pub(crate) type Out<T> = Result<T, String>;

/// Kettle step types the converter handles, for the report.
pub const SUPPORTED: [&str; 24] = [
    "TableInput",
    "CsvInput",
    "TextFileInput",
    "ExcelInput",
    "TableOutput",
    "InsertUpdate",
    "SelectValues",
    "FilterRows",
    "Calculator",
    "Constant",
    "ValueMapper",
    "StringOperations",
    "IfNull",
    "SortRows",
    "Unique",
    "UniqueRowsByHashSet",
    "GroupBy",
    "MemoryGroupBy",
    "StreamLookup",
    "DBLookup",
    "MergeJoin",
    "AddSequence",
    "Dummy",
    "BlockingStep",
];

pub(crate) fn is_source(kind: &str) -> bool {
    matches!(
        kind,
        "TableInput" | "CsvInput" | "TextFileInput" | "ExcelInput"
    )
}

/// Steps that pass rows through unchanged on a lookup or join branch.
fn is_passthrough(kind: &str) -> bool {
    matches!(kind, "SortRows" | "Dummy" | "BlockingStep")
}

// ---------------------------------------------------------------- sources

/// A source step: the CDP source and any casts its typed fields need.
pub(crate) fn source(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<(V, Vec<V>)> {
    match step.kind.as_str() {
        "TableInput" => table_input(ctx, step, log).map(|v| (v, Vec::new())),
        "CsvInput" => csv_input(ctx, step, log),
        "TextFileInput" => text_file_input(ctx, step, log),
        "ExcelInput" => excel_input(ctx, step, log),
        other => Err(format!("{other} is not a supported input step")),
    }
}

fn table_input(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<V> {
    let (connector, url) = ctx.connection(step, log)?;
    let sql = raw(step.node, "sql")
        .trim()
        .trim_end_matches(';')
        .trim()
        .to_owned();
    if sql.is_empty() {
        return Err("the query is empty".into());
    }
    crate::ktr::no_variables(&sql, "the query", log);
    let parameters = text(step.node, "lookup");
    if !parameters.is_empty() {
        return Err(format!(
            "the query takes parameters from step '{parameters}'"
        ));
    }
    let limit = number(step.node, "limit", 0);
    if limit > 0 {
        log.warn(format!(
            "the row limit of {limit} was dropped; add it to the query"
        ));
    }
    Ok(obj(vec![
        ("connector", s(connector)),
        ("config", obj(vec![("url", url), ("query", s(sql))])),
    ]))
}

fn separator(step: &Step) -> Out<String> {
    let value = raw(step.node, "separator");
    let value = match value.as_str() {
        "" => ",".to_owned(),
        "\\t" | "\t" => "\t".to_owned(),
        other => other.to_owned(),
    };
    if value.chars().count() == 1 && value.is_ascii() {
        Ok(value)
    } else {
        Err(format!(
            "the separator '{value}' is not one ASCII character"
        ))
    }
}

/// Casts for the typed fields of a file input, whose columns arrive as text.
fn typed_fields(step: &Step) -> Out<Vec<V>> {
    let mut fields = Vec::new();
    for field in list(step.node, "fields/field") {
        let name = text(field, "name");
        let converted = convert(
            &name,
            &text(field, "type"),
            &text(field, "format"),
            number(field, "length", -1),
            number(field, "precision", -1),
            true,
        )
        .map_err(|e| format!("field '{name}': {e}"))?;
        if let Some(expression) = converted {
            fields.push((name, s(expression)));
        }
    }
    Ok(derive(fields).into_iter().collect())
}

/// A `derive` step, if there are fields.
pub(crate) fn derive(fields: Vec<(String, V)>) -> Option<V> {
    if fields.is_empty() {
        return None;
    }
    let mut map = serde_yaml_ng::Mapping::new();
    for (name, value) in fields {
        map.insert(s(name), value);
    }
    Some(obj(vec![
        ("type", s("derive")),
        ("fields", V::Mapping(map)),
    ]))
}

fn encoding(step: &Step, log: &mut Log) {
    let encoding = text(step.node, "encoding");
    if !encoding.is_empty() && !encoding.eq_ignore_ascii_case("UTF-8") {
        log.warn(format!("the file is read as UTF-8, not {encoding}"));
    }
}

fn csv_input(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<(V, Vec<V>)> {
    let path = ctx.path(&text(step.node, "filename"), log)?;
    encoding(step, log);
    let enclosure = text(step.node, "enclosure");
    if !enclosure.is_empty() && enclosure != "\"" {
        log.warn(format!("values are quoted with '\"', not '{enclosure}'"));
    }
    let config = obj(vec![
        ("path", s(path)),
        ("delimiter", s(separator(step)?)),
        ("has_headers", V::Bool(flag(step.node, "header"))),
    ]);
    Ok((
        obj(vec![("connector", s("csv")), ("config", config)]),
        typed_fields(step)?,
    ))
}

/// The one file a file input reads, with its wildcard mask.
fn file_path(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<String> {
    let files = list(step.node, "file/name");
    let masks = list(step.node, "file/filemask");
    if files.len() != 1 {
        return Err(format!(
            "reads {} file entries; CDP reads one path or pattern",
            files.len()
        ));
    }
    let name = ctx.path(&crate::xml::text(files[0], ""), log)?;
    let mask = masks
        .first()
        .map(|m| crate::xml::text(*m, ""))
        .unwrap_or_default();
    if mask.is_empty() {
        return Ok(name);
    }
    let glob = mask_to_glob(&mask)?;
    Ok(format!("{}/{glob}", name.trim_end_matches(['/', '\\'])))
}

fn text_file_input(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<(V, Vec<V>)> {
    let path = file_path(ctx, step, log)?;
    encoding(step, log);
    let header = flag(step.node, "header");
    let header_lines = number(step.node, "nr_headerlines", 1);
    if header && header_lines > 1 {
        return Err(format!("the file has {header_lines} header lines"));
    }
    if text(step.node, "file_type").eq_ignore_ascii_case("Fixed") {
        let mut columns = Vec::new();
        for field in list(step.node, "fields/field") {
            let start = number(field, "position", -1);
            let length = number(field, "length", -1);
            if start < 0 || length <= 0 {
                return Err(format!(
                    "field '{}' has no position and length",
                    text(field, "name")
                ));
            }
            columns.push(obj(vec![
                ("name", s(text(field, "name"))),
                ("start", V::Number((start + 1).into())),
                ("length", V::Number(length.into())),
            ]));
        }
        let mut config = vec![("path", s(path))];
        if header {
            config.push(("skip_lines", V::Number(1.into())));
        }
        config.push(("columns", arr(columns)));
        return Ok((
            obj(vec![
                ("connector", s("fixed_width")),
                ("config", obj(config)),
            ]),
            typed_fields(step)?,
        ));
    }
    let config = obj(vec![
        ("path", s(path)),
        ("delimiter", s(separator(step)?)),
        ("has_headers", V::Bool(header)),
    ]);
    Ok((
        obj(vec![("connector", s("csv")), ("config", config)]),
        typed_fields(step)?,
    ))
}

fn excel_input(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<(V, Vec<V>)> {
    let path = file_path(ctx, step, log)?;
    let sheets = list(step.node, "sheets/sheet");
    if sheets.len() > 1 {
        return Err(format!("reads {} sheets; CDP reads one", sheets.len()));
    }
    let mut config = vec![("path", s(path))];
    if let Some(sheet) = sheets.first() {
        if number(*sheet, "startcol", 0) > 0 {
            return Err("the sheet starts after the first column".into());
        }
        let name = text(*sheet, "name");
        if !name.is_empty() {
            config.push(("sheet", s(name)));
        }
        let start = number(*sheet, "startrow", 0);
        if start > 0 {
            config.push(("skip_rows", V::Number(start.into())));
        }
    }
    if !flag(step.node, "header") {
        return Err("the sheet has no header row".into());
    }
    Ok((
        obj(vec![("connector", s("excel")), ("config", obj(config))]),
        typed_fields(step)?,
    ))
}

/// The dataset a lookup or join branch reads: a source, possibly behind
/// sorts or dummies that change nothing for a keyed lookup.
pub(crate) fn reference(ctx: &Ctx, name: &str, log: &mut Log) -> Out<V> {
    let mut current = name.to_owned();
    loop {
        let step = ctx
            .step(&current)
            .ok_or_else(|| format!("step '{current}' does not exist"))?;
        if is_source(&step.kind) {
            let (endpoint, casts) = source(ctx, step, log)?;
            if !casts.is_empty() {
                return Err(format!("the reference '{current}' needs typed fields"));
            }
            return Ok(endpoint);
        }
        if !is_passthrough(&step.kind) {
            return Err(format!(
                "the reference branch goes through {} step '{current}'",
                step.kind
            ));
        }
        let inputs = ctx.inputs(&current);
        let [only] = inputs.as_slice() else {
            return Err(format!(
                "the reference step '{current}' has {} inputs",
                inputs.len()
            ));
        };
        current = (*only).to_owned();
    }
}

// ------------------------------------------------------------------ sinks

/// An output step: transformations before the sink, and the sink.
pub(crate) fn sink(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<(Vec<V>, V)> {
    match step.kind.as_str() {
        "TableOutput" => table_output(ctx, step, log),
        "InsertUpdate" => insert_update(ctx, step, log),
        "TextFileOutput" => Err(
            "CDP has no delimited-file sink yet; write Parquet, or deliver it with the sftp sink"
                .into(),
        ),
        other => Err(format!("{other} is not a supported output step")),
    }
}

fn table_name(node: roxmltree::Node<'_, '_>, log: &mut Log) -> Out<String> {
    let schema = text(node, "schema");
    let table = text(node, "table");
    if table.is_empty() {
        return Err("no table is named".into());
    }
    let name = if schema.is_empty() {
        table
    } else {
        format!("{schema}.{table}")
    };
    crate::ktr::no_variables(&name, "the table name", log);
    Ok(name)
}

fn mapping(pairs: Vec<(String, String)>) -> V {
    let mut map = serde_yaml_ng::Mapping::new();
    for (target, from) in pairs {
        map.insert(s(target), s(from));
    }
    V::Mapping(map)
}

fn table_output(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<(Vec<V>, V)> {
    let (connector, url) = ctx.connection(step, log)?;
    if flag(step.node, "tablename_in_field") || flag(step.node, "partitioning_enabled") {
        return Err("the table name comes from a field or a partitioning scheme".into());
    }
    let table = table_name(step.node, log)?;
    let mut before = Vec::new();
    if flag(step.node, "specify_fields") {
        let pairs: Vec<(String, String)> = list(step.node, "fields/field")
            .into_iter()
            .map(|f| (text(f, "column_name"), text(f, "stream_name")))
            .collect();
        if pairs.is_empty() {
            return Err("specify_fields is set without fields".into());
        }
        before.push(obj(vec![
            ("type", s("project")),
            ("mapping", mapping(pairs)),
        ]));
    }
    let mut config = vec![("url", url), ("table", s(table))];
    if flag(step.node, "truncate") {
        config.push(("mode", s("replace")));
    }
    Ok((
        before,
        obj(vec![("connector", s(connector)), ("config", obj(config))]),
    ))
}

fn insert_update(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<(Vec<V>, V)> {
    let (connector, url) = ctx.connection(step, log)?;
    if flag(step.node, "update_bypassed") {
        return Err("it only inserts missing rows, which no CDP sink mode does".into());
    }
    if connector == "odbc" {
        return Err(
            "the ODBC sink cannot upsert; load a staging table and MERGE in the database".into(),
        );
    }
    let lookup = find(step.node, "lookup").ok_or("no lookup settings")?;
    let table = table_name(lookup, log)?;
    let mut pairs = Vec::new();
    let mut keys = Vec::new();
    for key in list(lookup, "key") {
        let condition = text(key, "condition");
        if !condition.is_empty() && condition != "=" {
            return Err(format!("key condition '{condition}' is not an equality"));
        }
        let column = text(key, "field");
        pairs.push((column.clone(), text(key, "name")));
        keys.push(column);
    }
    if keys.is_empty() {
        return Err("no key fields".into());
    }
    let mut insert_only = Vec::new();
    for value in list(lookup, "value") {
        let column = text(value, "name");
        let stream = text(value, "rename");
        let stream = if stream.is_empty() {
            column.clone()
        } else {
            stream
        };
        if !flag(value, "update") {
            insert_only.push(column.clone());
        }
        if !pairs.iter().any(|(c, _)| *c == column) {
            pairs.push((column, stream));
        }
    }
    if !insert_only.is_empty() {
        log.warn(format!(
            "columns {} are updated too; Kettle only set them on insert",
            insert_only.join(", ")
        ));
    }
    let before = vec![obj(vec![
        ("type", s("project")),
        ("mapping", mapping(pairs)),
    ])];
    let config = obj(vec![
        ("url", url),
        ("table", s(table)),
        ("keys", strs(&keys)),
    ]);
    Ok((
        before,
        obj(vec![("connector", s(connector)), ("config", config)]),
    ))
}

// -------------------------------------------------------- transformations

/// A step between the source and the sink. `next` is the step the pipeline
/// continues with, which picks the branch of a `FilterRows`.
pub(crate) fn transform(ctx: &Ctx, step: &Step, next: &str, log: &mut Log) -> Out<Vec<V>> {
    match step.kind.as_str() {
        "Dummy" | "BlockingStep" => Ok(Vec::new()),
        "SelectValues" => select_values(step),
        "FilterRows" => filter_rows(step, next, log),
        "Calculator" => crate::calc::calculator(step),
        "Constant" => constants(step),
        "ValueMapper" => Ok(value_mapper(step)),
        "StringOperations" => string_operations(step),
        "IfNull" => if_null(step),
        "SortRows"
            if !flag(step.node, "unique_rows")
                && ctx
                    .step(next)
                    .is_some_and(|n| matches!(n.kind.as_str(), "MergeJoin" | "GroupBy")) =>
        {
            log.info("dropped: Kettle needs sorted input here, CDP's join and aggregate do not");
            Ok(Vec::new())
        }
        "SortRows" => sort_rows(step, log),
        "Unique" | "UniqueRowsByHashSet" => unique(step, log),
        "GroupBy" | "MemoryGroupBy" => group_by(step, log),
        "StreamLookup" => stream_lookup(ctx, step, log),
        "DBLookup" => db_lookup(ctx, step, log),
        "MergeJoin" => merge_join(ctx, step, log),
        "AddSequence" => add_sequence(step),
        other => Err(format!("{other} steps are not supported")),
    }
}

fn select_values(step: &Step) -> Out<Vec<V>> {
    let mut out = Vec::new();
    let selected = list(step.node, "fields/field");
    let keep_others = flag(step.node, "fields/select_unspecified");
    if !list(step.node, "fields/remove").is_empty() {
        return Err(
            "removing fields needs the full column list; list the kept fields instead".into(),
        );
    }
    if !selected.is_empty() {
        let mut pairs = Vec::new();
        for field in selected {
            let name = text(field, "name");
            let rename = text(field, "rename");
            if keep_others && !rename.is_empty() && rename != name {
                return Err(format!("renames '{name}' while keeping unlisted fields"));
            }
            pairs.push((
                if rename.is_empty() {
                    name.clone()
                } else {
                    rename
                },
                name,
            ));
        }
        let mut project = vec![("type", s("project")), ("mapping", mapping(pairs))];
        if keep_others {
            project.push(("keep_input", V::Bool(true)));
        }
        out.push(obj(project));
    }
    let mut changes = Vec::new();
    for meta in list(step.node, "fields/meta") {
        let name = text(meta, "name");
        let rename = text(meta, "rename");
        if !rename.is_empty() && rename != name {
            return Err(format!(
                "the metadata tab renames '{name}'; rename it on the select tab"
            ));
        }
        let converted = convert(
            &name,
            &text(meta, "type"),
            &text(meta, "conversion_mask"),
            number(meta, "length", -1),
            number(meta, "precision", -1),
            false,
        )
        .map_err(|e| format!("field '{name}': {e}"))?;
        if let Some(expression) = converted {
            changes.push((name, s(expression)));
        }
    }
    out.extend(derive(changes));
    Ok(out)
}

fn filter_rows(step: &Step, next: &str, log: &mut Log) -> Out<Vec<V>> {
    let condition = find(step.node, "compare/condition")
        .map(crate::expr::condition)
        .transpose()?
        .flatten();
    let on_false = text(step.node, "send_false_to");
    let expression = match condition {
        None if on_false == next => return Err("this branch receives no rows".into()),
        None => {
            log.info("the condition accepts every row; no filter was generated");
            return Ok(Vec::new());
        }
        Some(e) if !on_false.is_empty() && on_false == next => {
            format!("not coalesce({e}, false)")
        }
        Some(e) => e,
    };
    Ok(vec![obj(vec![
        ("type", s("filter")),
        ("expression", s(expression)),
    ])])
}

fn constants(step: &Step) -> Out<Vec<V>> {
    let mut fields = Vec::new();
    for field in list(step.node, "fields/field") {
        let name = text(field, "name");
        let kind = text(field, "type");
        let value = raw(field, "nullif");
        let expression = if flag(field, "set_empty_string") {
            "''".to_owned()
        } else if value.is_empty() {
            "null".to_owned()
        } else {
            literal(&kind, &value, &text(field, "format"))
                .map_err(|e| format!("constant '{name}': {e}"))?
        };
        fields.push((name, s(expression)));
    }
    Ok(derive(fields).into_iter().collect())
}

fn value_mapper(step: &Step) -> Vec<V> {
    let source = text(step.node, "field_to_use");
    let target = text(step.node, "target_field");
    let default = raw(step.node, "non_match_default");
    let f = ident(&source);
    let mut cases = String::from("case");
    for pair in list(step.node, "fields/field") {
        let from = raw(pair, "source_value");
        let to = string(&raw(pair, "target_value"));
        if from.is_empty() {
            let _ = write!(cases, " when {f} is null or {f} = '' then {to}");
        } else {
            let _ = write!(cases, " when {f} = {} then {to}", string(&from));
        }
    }
    let otherwise = if !default.is_empty() {
        string(&default)
    } else if target.is_empty() {
        f.clone()
    } else {
        "null".to_owned()
    };
    let _ = write!(cases, " else {otherwise} end");
    let output = if target.is_empty() { source } else { target };
    derive(vec![(output, s(cases))]).into_iter().collect()
}

fn string_operations(step: &Step) -> Out<Vec<V>> {
    let mut fields = Vec::new();
    for field in list(step.node, "fields/field") {
        let input = text(field, "in_stream_name");
        let output = text(field, "out_stream_name");
        let mut e = ident(&input);
        match text(field, "trim_type").as_str() {
            "left" => e = format!("ltrim({e})"),
            "right" => e = format!("rtrim({e})"),
            "both" => e = format!("trim({e})"),
            _ => {}
        }
        match text(field, "lower_upper").as_str() {
            "upper" => e = format!("upper({e})"),
            "lower" => e = format!("lower({e})"),
            _ => {}
        }
        let length = number(field, "pad_len", 0);
        let pad = raw(field, "pad_char");
        let pad = if pad.is_empty() { " ".to_owned() } else { pad };
        match text(field, "padding_type").as_str() {
            "left" => e = format!("lpad({e}, {length}, {})", string(&pad)),
            "right" => e = format!("rpad({e}, {length}, {})", string(&pad)),
            _ => {}
        }
        if text(field, "init_cap") == "yes" {
            e = format!("initcap({e})");
        }
        for option in ["mask_xml", "digits", "remove_special_characters"] {
            let value = text(field, option);
            if !value.is_empty() && value != "none" {
                return Err(format!(
                    "field '{input}': {option} '{value}' is not supported"
                ));
            }
        }
        fields.push((if output.is_empty() { input } else { output }, s(e)));
    }
    Ok(derive(fields).into_iter().collect())
}

fn if_null(step: &Step) -> Out<Vec<V>> {
    if !flag(step.node, "selectFields") {
        return Err("replacing nulls in every field or by type needs the column list".into());
    }
    let mut fields = Vec::new();
    for field in list(step.node, "fields/field") {
        let name = text(field, "name");
        let value = raw(field, "value");
        let replacement = if flag(field, "set_empty_string") {
            "''".to_owned()
        } else if value.trim().parse::<f64>().is_ok() {
            value.trim().to_owned()
        } else if !text(field, "mask").is_empty() {
            literal("Date", &value, &text(field, "mask"))?
        } else {
            string(&value)
        };
        let f = ident(&name);
        fields.push((name, s(format!("coalesce({f}, {replacement})"))));
    }
    Ok(derive(fields).into_iter().collect())
}

fn sort_rows(step: &Step, log: &mut Log) -> Out<Vec<V>> {
    let fields = list(step.node, "fields/field");
    if fields.is_empty() {
        return Err("no sort fields".into());
    }
    // A stable sort by each key from the last to the first orders by all.
    let mut out: Vec<V> = fields
        .iter()
        .rev()
        .map(|f| {
            if find(*f, "case_sensitive").is_some() && !flag(*f, "case_sensitive") {
                log.warn(format!("'{}' sorts case-sensitively", text(*f, "name")));
            }
            let order = if flag(*f, "ascending") { "asc" } else { "desc" };
            obj(vec![
                ("type", s("sort")),
                ("field", s(text(*f, "name"))),
                ("order", s(order)),
            ])
        })
        .collect();
    if flag(step.node, "unique_rows") {
        let keys: Vec<String> = fields.iter().map(|f| text(*f, "name")).collect();
        out.push(obj(vec![("type", s("deduplicate")), ("keys", strs(&keys))]));
    }
    Ok(out)
}

fn unique(step: &Step, log: &mut Log) -> Out<Vec<V>> {
    if flag(step.node, "count_rows") || flag(step.node, "reject_duplicate_row") {
        return Err("counting or rejecting duplicates is not supported".into());
    }
    let fields = list(step.node, "fields/field");
    if fields.is_empty() {
        return Err("comparing whole rows needs the column list; name the key fields".into());
    }
    if fields.iter().any(|f| flag(*f, "case_insensitive")) {
        log.warn("keys are compared case-sensitively");
    }
    let keys: Vec<String> = fields.iter().map(|f| text(*f, "name")).collect();
    Ok(vec![obj(vec![
        ("type", s("deduplicate")),
        ("keys", strs(&keys)),
    ])])
}

fn group_by(step: &Step, log: &mut Log) -> Out<Vec<V>> {
    if flag(step.node, "all_rows") {
        return Err("passing all rows with the aggregates is not supported; use a window".into());
    }
    let keys: Vec<String> = list(step.node, "group/field")
        .into_iter()
        .map(|f| text(f, "name"))
        .collect();
    let mut measures = Vec::new();
    for field in list(step.node, "fields/field") {
        let name = text(field, "aggregate");
        let subject = text(field, "subject");
        let kind = text(field, "type");
        let (function, with_field) = match kind.as_str() {
            "SUM" => ("sum", true),
            "AVERAGE" => ("avg", true),
            "MIN" => ("min", true),
            "MAX" => ("max", true),
            "COUNT_ALL" => ("count", true),
            "COUNT_ANY" => ("count", false),
            "COUNT_DISTINCT" => ("count_distinct", true),
            "FIRST_INCL_NULL" => ("first", true),
            "LAST_INCL_NULL" => ("last", true),
            "FIRST" | "LAST" => {
                log.warn(format!("'{name}' may be null where Kettle skipped nulls"));
                (if kind == "FIRST" { "first" } else { "last" }, true)
            }
            other => return Err(format!("aggregate {other} for '{name}' is not supported")),
        };
        let mut measure = vec![("name", s(name)), ("function", s(function))];
        if with_field {
            measure.push(("field", s(subject)));
        }
        measures.push(obj(measure));
    }
    if measures.is_empty() {
        return Err("no aggregates".into());
    }
    Ok(vec![obj(vec![
        ("type", s("aggregate")),
        ("group_by", strs(&keys)),
        ("measures", arr(measures)),
    ])])
}

fn defaults(
    values: &[roxmltree::Node<'_, '_>],
    output: impl Fn(roxmltree::Node<'_, '_>) -> String,
) -> Option<V> {
    let fields: Vec<(String, V)> = values
        .iter()
        .filter_map(|v| {
            let default = raw(*v, "default");
            if default.is_empty() {
                return None;
            }
            let name = output(*v);
            let replacement = if default.trim().parse::<f64>().is_ok() {
                default.trim().to_owned()
            } else {
                string(&default)
            };
            Some((
                name.clone(),
                s(format!("coalesce({}, {replacement})", ident(&name))),
            ))
        })
        .collect();
    derive(fields)
}

fn lookup_fields(values: &[roxmltree::Node<'_, '_>]) -> V {
    mapping(
        values
            .iter()
            .map(|v| {
                let name = text(*v, "name");
                let rename = text(*v, "rename");
                (
                    if rename.is_empty() {
                        name.clone()
                    } else {
                        rename
                    },
                    name,
                )
            })
            .collect(),
    )
}

fn renamed(v: roxmltree::Node<'_, '_>) -> String {
    let rename = text(v, "rename");
    if rename.is_empty() {
        text(v, "name")
    } else {
        rename
    }
}

fn stream_lookup(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<Vec<V>> {
    let from = text(step.node, "from");
    let with = reference(ctx, &from, log)?;
    let keys: Vec<(String, String)> = list(step.node, "lookup/key")
        .into_iter()
        .map(|k| (text(k, "name"), text(k, "field")))
        .collect();
    let values = list(step.node, "lookup/value");
    if keys.is_empty() || values.is_empty() {
        return Err("the lookup needs keys and values".into());
    }
    log.warn("a key that repeats in the reference fails the run (Kettle kept one row)");
    let mut out = vec![obj(vec![
        ("type", s("lookup")),
        ("with", with),
        ("key", mapping(keys)),
        ("fields", lookup_fields(&values)),
    ])];
    out.extend(defaults(&values, renamed));
    Ok(out)
}

fn db_lookup(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<Vec<V>> {
    let (connector, url) = ctx.connection(step, log)?;
    let lookup = find(step.node, "lookup").ok_or("no lookup settings")?;
    let table = table_name(lookup, log)?;
    let mut keys = Vec::new();
    for key in list(lookup, "key") {
        let condition = text(key, "condition");
        if !condition.is_empty() && condition != "=" {
            return Err(format!("key condition '{condition}' is not an equality"));
        }
        keys.push((text(key, "name"), text(key, "field")));
    }
    let values = list(lookup, "value");
    if keys.is_empty() || values.is_empty() {
        return Err("the lookup needs keys and values".into());
    }
    if !text(lookup, "orderby").is_empty() {
        log.warn("the lookup's ORDER BY was dropped; keys must be unique in the table");
    }
    let with = obj(vec![
        ("connector", s(connector)),
        ("config", obj(vec![("url", url), ("table", s(table))])),
    ]);
    let mut lookup_step = vec![
        ("type", s("lookup")),
        ("with", with),
        ("key", mapping(keys)),
        ("fields", lookup_fields(&values)),
    ];
    if flag(lookup, "eat_row_on_failure") || flag(step.node, "eat_row_on_failure") {
        lookup_step.push(("on_missing", s("drop")));
    }
    let mut out = vec![obj(lookup_step)];
    out.extend(defaults(&values, renamed));
    Ok(out)
}

/// The branch of a `MergeJoin` that reads the reference dataset, and whether it
/// is the first input (so left and right swap).
pub(crate) fn join_reference(ctx: &Ctx, step: &Step) -> Out<(String, bool)> {
    let first = text(step.node, "step1");
    let second = text(step.node, "step2");
    if reference(ctx, &second, &mut Log::default()).is_ok() {
        Ok((second, false))
    } else if reference(ctx, &first, &mut Log::default()).is_ok() {
        Ok((first, true))
    } else {
        Err("neither join input is a plain source; CDP joins a stream with a dataset".into())
    }
}

fn merge_join(ctx: &Ctx, step: &Step, log: &mut Log) -> Out<Vec<V>> {
    let (other, swapped) = join_reference(ctx, step)?;
    let with = reference(ctx, &other, log)?;
    let first: Vec<String> = list(step.node, "keys_1/key")
        .into_iter()
        .map(|k| text(k, ""))
        .collect();
    let second: Vec<String> = list(step.node, "keys_2/key")
        .into_iter()
        .map(|k| text(k, ""))
        .collect();
    if first.is_empty() || first.len() != second.len() {
        return Err("the join keys do not pair up".into());
    }
    let (mine, theirs) = if swapped {
        (second, first)
    } else {
        (first, second)
    };
    let how = match (
        text(step.node, "join_type").to_ascii_uppercase().as_str(),
        swapped,
    ) {
        ("INNER", _) => "inner",
        ("LEFT OUTER", false) | ("RIGHT OUTER", true) => "left",
        ("RIGHT OUTER", false) | ("LEFT OUTER", true) => "right",
        ("FULL OUTER", _) => "full",
        (other, _) => return Err(format!("join type '{other}' is not supported")),
    };
    log.info("right-hand columns whose names clash get the prefix right_ (Kettle added _1)");
    Ok(vec![obj(vec![
        ("type", s("join")),
        ("with", with),
        ("on", mapping(mine.into_iter().zip(theirs).collect())),
        ("how", s(how)),
    ])])
}

fn add_sequence(step: &Step) -> Out<Vec<V>> {
    if flag(step.node, "use_database") {
        return Err("database sequences are not supported".into());
    }
    let name = text(step.node, "valuename");
    let start = number(step.node, "start_at", 1);
    let step_by = number(step.node, "increment_by", 1);
    let mut columns = serde_yaml_ng::Mapping::new();
    columns.insert(s(name.clone()), obj(vec![("function", s("row_number"))]));
    let mut out = vec![obj(vec![
        ("type", s("window")),
        ("columns", V::Mapping(columns)),
    ])];
    if start != 1 || step_by != 1 {
        let f = ident(&name);
        out.extend(derive(vec![(
            name,
            s(format!("{start} + ({f} - 1) * {step_by}")),
        )]));
    }
    Ok(out)
}
