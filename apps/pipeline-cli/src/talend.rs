//! Talend job converter: reads a Talend Open Studio job (`.item`) and writes a
//! pipeline for each job that is a straight line of one input, an optional
//! `tMap` and one output. Anything else is named in the report and left for a
//! person; nothing is guessed.
//!
//! Supported components: `tFileInputDelimited`, `tMysqlInput`,
//! `tPostgresqlInput`, `tMap` (one input, one output, plain column
//! expressions `rowN.column`), `tFileOutputDelimited`, `tMysqlOutput`,
//! `tPostgresqlOutput`. A password is never read: a database component gets a
//! `secret://` reference to create.
//!
//! Written from the `.item` layout (`node`, `elementParameter`, `connection`,
//! `metadata`); it has not been run against exports from a real Talend Studio.
use platform_core::Diagnostic;
use roxmltree::{Document, Node};
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::{Path, PathBuf};

/// One note about a job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Note {
    pub job: String,
    pub component: Option<String>,
    pub manual: bool,
    pub message: String,
}

/// A converted job.
#[derive(Debug)]
pub struct Converted {
    pub job: String,
    pub file: String,
    /// The pipeline document, when the job could be converted.
    pub pipeline: Option<Value>,
}

/// What a run of the converter found.
#[derive(Debug, Default)]
pub struct Conversion {
    pub jobs: Vec<Converted>,
    pub notes: Vec<Note>,
}

fn invalid(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("talend", message).with_code("PLAT-TAL-001")
}

/// A parameter's text with the Java string quotes taken off.
fn unquote(value: &str) -> String {
    let v = value.trim();
    v.strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .unwrap_or(v)
        .to_owned()
}

struct Component<'a, 'i> {
    node: Node<'a, 'i>,
    kind: String,
    name: String,
}

impl Component<'_, '_> {
    fn param(&self, name: &str) -> Option<String> {
        self.node
            .children()
            .find(|c| c.has_tag_name("elementParameter") && c.attribute("name") == Some(name))
            .and_then(|c| c.attribute("value"))
            .map(unquote)
    }

    /// Output columns of the component's flow: `(name, key)`.
    fn columns(&self) -> Vec<(String, bool)> {
        self.node
            .children()
            .filter(|c| c.has_tag_name("metadata") && c.attribute("connector") == Some("FLOW"))
            .flat_map(|m| m.children().filter(|c| c.has_tag_name("column")))
            .filter_map(|c| {
                Some((
                    c.attribute("name")?.to_owned(),
                    c.attribute("key") == Some("true"),
                ))
            })
            .collect()
    }
}

fn secret_name(job: &str, component: &str) -> String {
    format!(
        "talend-{}-{}",
        job.to_ascii_lowercase()
            .replace(|c: char| !c.is_ascii_alphanumeric(), "-"),
        component
            .to_ascii_lowercase()
            .replace(|c: char| !c.is_ascii_alphanumeric(), "-")
    )
}

/// The `source` or `sink` half for a component, and notes on what to do by hand.
#[allow(clippy::too_many_lines)] // one arm for each component kind
fn endpoint(job: &str, c: &Component<'_, '_>, input: bool, notes: &mut Vec<Note>) -> Option<Value> {
    let note = |manual: bool, message: String| Note {
        job: job.to_owned(),
        component: Some(c.name.clone()),
        manual,
        message,
    };
    let context = |v: &str| v.contains("context.") || v.contains("globalMap");
    for p in ["FILENAME", "TABLE", "HOST", "DBNAME"] {
        if c.param(p).is_some_and(|v| context(&v)) {
            notes.push(note(
                true,
                format!("{p} uses a Talend context variable; set the value in the pipeline"),
            ));
            return None;
        }
    }
    match c.kind.as_str() {
        "tFileInputDelimited" | "tFileOutputDelimited" => {
            let path = c.param("FILENAME").unwrap_or_default();
            let delimiter = c.param("FIELDSEPARATOR").unwrap_or_else(|| ";".into());
            let delimiter = if delimiter.is_empty() {
                ";".into()
            } else {
                delimiter
            };
            if input {
                let header = c
                    .param("HEADER")
                    .and_then(|h| h.parse::<u32>().ok())
                    .unwrap_or(0);
                if header > 1 {
                    notes.push(note(
                        true,
                        format!("{header} header rows; the CSV reader takes one"),
                    ));
                }
                Some(json!({ "connector": "csv", "config": {
                    "path": path, "delimiter": delimiter, "has_headers": header >= 1 } }))
            } else {
                let header = c.param("INCLUDEHEADER").is_some_and(|h| h == "true");
                Some(json!({ "connector": "csv", "config": {
                    "path": path, "delimiter": delimiter, "header": header } }))
            }
        }
        "tMysqlInput" | "tMysqlOutput" | "tPostgresqlInput" | "tPostgresqlOutput" => {
            let connector = if c.kind.contains("Mysql") {
                "mysql"
            } else {
                "postgresql"
            };
            let secret = secret_name(job, &c.name);
            notes.push(note(
                false,
                format!(
                    "the connection is the secret '{secret}': create it as {connector}://USER:PASSWORD@{}:{}/{} (the password is never read from the job)",
                    c.param("HOST").unwrap_or_default(),
                    c.param("PORT").unwrap_or_default(),
                    c.param("DBNAME").unwrap_or_default()
                ),
            ));
            let mut config = json!({ "url": format!("secret://{secret}") });
            if input {
                if let Some(q) = c.param("QUERY").filter(|q| !q.is_empty()) {
                    config["query"] = json!(q.replace("\\\"", "\""));
                } else if let Some(t) = c.param("TABLE") {
                    config["table"] = json!(t);
                }
            } else {
                config["table"] = json!(c.param("TABLE").unwrap_or_default());
                match c.param("DATA_ACTION").as_deref().unwrap_or("INSERT") {
                    "INSERT" => config["mode"] = json!("append"),
                    "INSERT_OR_UPDATE" | "UPDATE_OR_INSERT" | "UPDATE" => {
                        let keys: Vec<String> = c
                            .columns()
                            .into_iter()
                            .filter(|c| c.1)
                            .map(|c| c.0)
                            .collect();
                        if keys.is_empty() {
                            notes.push(note(
                                true,
                                "an update needs key columns, and none is marked as a key".into(),
                            ));
                            return None;
                        }
                        config["keys"] = json!(keys);
                        config["mode"] = json!(if c.param("DATA_ACTION").as_deref()
                            == Some("UPDATE")
                            && connector == "mysql"
                        {
                            "update"
                        } else {
                            "upsert"
                        });
                    }
                    other => {
                        notes.push(note(true, format!("data action {other} is not converted")));
                        return None;
                    }
                }
            }
            Some(json!({ "connector": connector, "config": config }))
        }
        other => {
            notes.push(note(true, format!("component {other} is not converted")));
            None
        }
    }
}

/// `tMap`: plain `rowN.column` expressions become a project step.
fn map_step(job: &str, c: &Component<'_, '_>, notes: &mut Vec<Note>) -> Option<Value> {
    let outputs: Vec<Node> = c
        .node
        .descendants()
        .filter(|n| n.has_tag_name("outputTables"))
        .collect();
    let inputs = c
        .node
        .descendants()
        .filter(|n| n.has_tag_name("inputTables"))
        .count();
    let mut say = |manual: bool, message: String| {
        notes.push(Note {
            job: job.to_owned(),
            component: Some(c.name.clone()),
            manual,
            message,
        });
    };
    if outputs.len() != 1 || inputs != 1 {
        say(
            true,
            format!(
                "a tMap with {inputs} inputs and {} outputs is not converted",
                outputs.len()
            ),
        );
        return None;
    }
    let mut mapping = BTreeMap::new();
    for entry in outputs[0]
        .children()
        .filter(|n| n.has_tag_name("mapperTableEntries"))
    {
        let (Some(name), Some(expression)) =
            (entry.attribute("name"), entry.attribute("expression"))
        else {
            continue;
        };
        let expression = expression.trim();
        if expression.is_empty() {
            continue;
        }
        let plain = expression.split_once('.').filter(|(row, col)| {
            row.starts_with("row")
                && !col.is_empty()
                && col
                    .chars()
                    .all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        });
        if let Some((_, column)) = plain {
            mapping.insert(name.to_owned(), column.to_owned());
        } else {
            say(
                true,
                format!(
                    "the expression for {name} ({expression}) is not a plain column; write it by hand"
                ),
            );
            return None;
        }
    }
    if outputs[0]
        .attribute("expressionFilter")
        .is_some_and(|f| !f.trim().is_empty())
    {
        say(
            true,
            "the output has a filter expression; add a filter step by hand".into(),
        );
        return None;
    }
    if mapping.is_empty() {
        say(true, "the tMap maps no columns".into());
        return None;
    }
    Some(json!({ "type": "project", "mapping": mapping }))
}

fn pipeline_name(job: &str) -> String {
    let name: String = job
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect();
    format!("talend-{}", name.trim_matches('-'))
}

/// Converts the job in one `.item` document.
///
/// # Errors
/// `PLAT-TAL-001` when the text is not XML or holds no Talend job.
#[allow(clippy::too_many_lines)] // one job, read top to bottom
pub fn convert_text(
    file: &str,
    text: &str,
    notes: &mut Vec<Note>,
) -> Result<Converted, Diagnostic> {
    let document = Document::parse(text).map_err(|e| invalid(format!("{file}: {e}")))?;
    let root = document.root_element();
    if !root.tag_name().name().contains("ProcessType") {
        return Err(invalid(format!("{file}: not a Talend job (.item) file")));
    }
    let job = Path::new(file)
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("job")
        .split('_')
        .next()
        .unwrap_or("job")
        .to_owned();
    let mut components = Vec::new();
    for node in root.children().filter(|n| n.has_tag_name("node")) {
        let kind = node
            .attribute("componentName")
            .unwrap_or_default()
            .to_owned();
        let mut component = Component {
            node,
            kind,
            name: String::new(),
        };
        component.name = component
            .param("UNIQUE_NAME")
            .unwrap_or_else(|| component.kind.clone());
        components.push(component);
    }
    let flows: Vec<(String, String)> = root
        .children()
        .filter(|n| {
            n.has_tag_name("connection")
                && n.attribute("connectorName")
                    .is_some_and(|c| c == "FLOW" || c == "MAIN")
        })
        .filter_map(|n| {
            Some((
                n.attribute("source")?.to_owned(),
                n.attribute("target")?.to_owned(),
            ))
        })
        .collect();
    let mut converted = Converted {
        job: job.clone(),
        file: file.to_owned(),
        pipeline: None,
    };
    let note = |notes: &mut Vec<Note>, message: String| {
        notes.push(Note {
            job: job.clone(),
            component: None,
            manual: true,
            message,
        });
    };
    // Walk the one chain from the node nothing flows into.
    let first: Vec<&Component> = components
        .iter()
        .filter(|c| !flows.iter().any(|f| f.1 == c.name) && flows.iter().any(|f| f.0 == c.name))
        .collect();
    if first.len() != 1 {
        note(
            notes,
            format!(
                "the job has {} flow starts; only a single straight flow is converted",
                first.len()
            ),
        );
        return Ok(converted);
    }
    let mut chain = vec![first[0]];
    while let Some(next) = flows
        .iter()
        .filter(|f| f.0 == chain[chain.len() - 1].name)
        .map(|f| &f.1)
        .collect::<Vec<_>>()
        .first()
        .and_then(|target| components.iter().find(|c| &c.name == *target))
    {
        if chain.len() > 8
            || flows
                .iter()
                .filter(|f| f.0 == chain[chain.len() - 1].name)
                .count()
                > 1
        {
            note(
                notes,
                "the flow splits; only a single straight flow is converted".into(),
            );
            return Ok(converted);
        }
        chain.push(next);
    }
    let extra = components.len() - chain.len();
    if extra > 0 {
        let others: Vec<&str> = components
            .iter()
            .filter(|c| !chain.iter().any(|k| k.name == c.name))
            .map(|c| c.name.as_str())
            .collect();
        notes.push(Note {
            job: job.clone(),
            component: None,
            manual: false,
            message: format!(
                "not part of the data flow and left out: {}",
                others.join(", ")
            ),
        });
    }
    if chain.len() < 2 {
        note(
            notes,
            "the job has no flow from an input to an output".into(),
        );
        return Ok(converted);
    }
    let (source_c, sink_c) = (chain[0], chain[chain.len() - 1]);
    let mut steps = Vec::new();
    for middle in &chain[1..chain.len() - 1] {
        if middle.kind == "tMap" {
            let Some(step) = map_step(&job, middle, notes) else {
                return Ok(converted);
            };
            steps.push(step);
        } else {
            notes.push(Note {
                job: job.clone(),
                component: Some(middle.name.clone()),
                manual: true,
                message: format!("component {} is not converted", middle.kind),
            });
            return Ok(converted);
        }
    }
    let (Some(source), Some(sink)) = (
        endpoint(&job, source_c, true, notes),
        endpoint(&job, sink_c, false, notes),
    ) else {
        return Ok(converted);
    };
    let name = pipeline_name(&job);
    let mut spec = json!({ "lifecycle": "one_time", "source": source, "sink": sink });
    if !steps.is_empty() {
        spec["transformations"] = json!(steps);
    }
    converted.pipeline = Some(json!({
        "apiVersion": "platform/v2", "kind": "Pipeline",
        "metadata": { "name": name }, "spec": spec,
    }));
    Ok(converted)
}

fn collect(path: &Path, out: &mut Vec<PathBuf>) -> Result<(), Diagnostic> {
    if path.is_dir() {
        let mut entries: Vec<PathBuf> = std::fs::read_dir(path)
            .map_err(|e| invalid(format!("{}: {e}", path.display())))?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .collect();
        entries.sort();
        for entry in entries {
            collect(&entry, out)?;
        }
    } else if path.extension().is_some_and(|e| e == "item")
        && path
            .file_name()
            .and_then(|n| n.to_str())
            .is_some_and(|n| !n.starts_with("Context") && !n.contains(".properties"))
    {
        out.push(path.to_owned());
    }
    Ok(())
}

/// Converts every job `.item` under the given files and directories.
///
/// # Errors
/// A path that cannot be read.
pub fn convert(paths: &[PathBuf]) -> Result<Conversion, Diagnostic> {
    let mut files = Vec::new();
    for path in paths {
        collect(path, &mut files)?;
    }
    let mut conversion = Conversion::default();
    for file in files {
        let text = std::fs::read_to_string(&file)
            .map_err(|e| invalid(format!("{}: {e}", file.display())))?;
        match convert_text(&file.display().to_string(), &text, &mut conversion.notes) {
            Ok(done) => conversion.jobs.push(done),
            Err(e) => conversion.notes.push(Note {
                job: file.display().to_string(),
                component: None,
                manual: true,
                message: e.message,
            }),
        }
    }
    Ok(conversion)
}

/// Writes each converted pipeline and `report.md` into `out`.
///
/// # Errors
/// A file that cannot be written.
pub fn write(conversion: &Conversion, out: &Path) -> Result<(), Diagnostic> {
    std::fs::create_dir_all(out).map_err(|e| invalid(format!("{}: {e}", out.display())))?;
    let mut report = String::from("# Talend conversion\n\n");
    for job in &conversion.jobs {
        match &job.pipeline {
            Some(pipeline) => {
                let name = pipeline["metadata"]["name"].as_str().unwrap_or("job");
                let yaml =
                    serde_yaml_ng::to_string(pipeline).map_err(|e| invalid(e.to_string()))?;
                std::fs::write(out.join(format!("{name}.yaml")), yaml)
                    .map_err(|e| invalid(e.to_string()))?;
                let _ = writeln!(report, "- converted `{}` to `{name}.yaml`", job.job);
            }
            None => {
                let _ = writeln!(report, "- NOT converted `{}`", job.job);
            }
        }
    }
    report.push_str("\n## Notes\n\n");
    for n in &conversion.notes {
        let _ = writeln!(
            report,
            "- {} {} {}{}",
            if n.manual { "MANUAL" } else { "note" },
            n.job,
            n.component
                .as_deref()
                .map(|c| format!("({c}) "))
                .unwrap_or_default(),
            n.message
        );
    }
    std::fs::write(out.join("report.md"), report).map_err(|e| invalid(e.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(extra_map: &str, action: &str) -> String {
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?>
<talendfile:ProcessType xmlns:talendfile="http://www.talend.org/mapper">
 <node componentName="tFileInputDelimited">
  <elementParameter name="UNIQUE_NAME" value="tFileInputDelimited_1"/>
  <elementParameter name="FILENAME" value="&quot;/data/in.csv&quot;"/>
  <elementParameter name="FIELDSEPARATOR" value="&quot;,&quot;"/>
  <elementParameter name="HEADER" value="1"/>
 </node>
 <node componentName="tMap">
  <elementParameter name="UNIQUE_NAME" value="tMap_1"/>
  <nodeData>
   <inputTables name="row1"/>
   <outputTables name="out1">
    <mapperTableEntries name="customer_id" expression="row1.id"/>
    <mapperTableEntries name="full_name" expression="{extra_map}"/>
   </outputTables>
  </nodeData>
 </node>
 <node componentName="tMysqlOutput">
  <elementParameter name="UNIQUE_NAME" value="tMysqlOutput_1"/>
  <elementParameter name="HOST" value="&quot;db.example.com&quot;"/>
  <elementParameter name="PORT" value="&quot;3306&quot;"/>
  <elementParameter name="DBNAME" value="&quot;shop&quot;"/>
  <elementParameter name="PASS" value="&quot;hunter2&quot;"/>
  <elementParameter name="TABLE" value="&quot;customers&quot;"/>
  <elementParameter name="DATA_ACTION" value="{action}"/>
  <metadata connector="FLOW" name="out1"><column name="customer_id" key="true"/><column name="full_name"/></metadata>
 </node>
 <connection source="tFileInputDelimited_1" target="tMap_1" connectorName="FLOW" label="row1"/>
 <connection source="tMap_1" target="tMysqlOutput_1" connectorName="FLOW" label="out1"/>
</talendfile:ProcessType>"#
        )
    }

    #[test]
    fn a_straight_job_becomes_a_pipeline_and_never_carries_the_password() {
        let mut notes = Vec::new();
        let done = convert_text(
            "Load_Customers_0.1.item",
            &job("row1.name", "INSERT_OR_UPDATE"),
            &mut notes,
        )
        .unwrap();
        let pipeline = done.pipeline.expect("converted");
        let spec = &pipeline["spec"];
        assert_eq!(pipeline["metadata"]["name"], "talend-load");
        assert_eq!(spec["source"]["config"]["path"], "/data/in.csv");
        assert_eq!(spec["transformations"][0]["mapping"]["customer_id"], "id");
        assert_eq!(spec["sink"]["config"]["mode"], "upsert");
        assert_eq!(spec["sink"]["config"]["keys"][0], "customer_id");
        let text = pipeline.to_string() + &format!("{notes:?}");
        assert!(!text.contains("hunter2"), "{text}");
        assert!(notes.iter().any(|n| n.message.contains("secret '")));
    }

    #[test]
    fn what_cannot_be_converted_is_named_and_nothing_is_guessed() {
        let mut notes = Vec::new();
        let done =
            convert_text("J_0.1.item", &job("row1.a + row1.b", "INSERT"), &mut notes).unwrap();
        assert!(done.pipeline.is_none());
        assert!(
            notes
                .iter()
                .any(|n| n.manual && n.message.contains("not a plain column"))
        );
        let done = convert_text("J_0.1.item", &job("row1.name", "DELETE"), &mut notes).unwrap();
        assert!(done.pipeline.is_none());
        assert!(convert_text("x.item", "<a/>", &mut notes).is_err());
    }
}
