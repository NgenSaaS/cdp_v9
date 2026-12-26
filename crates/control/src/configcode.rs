//! Configuration as code (E32-1): a workspace's sources, segments and tracking plan as one
//! document, so a change can go through review and a pipeline.
//!
//! The document holds sources, mappings, segments, audiences and the tracking plan.
//! `export_config` writes the document. `apply_config` reads one: it checks the whole document
//! first and changes nothing if any part is invalid, then creates what is new, updates what
//! differs and leaves what is the same (a segment gets a new version only when its definition
//! changed). It deletes only with `"prune": true` (sources and planned events the document leaves out), and it never publishes a segment: going live stays a separate,
//! reviewed step. With `dry_run` it reports what it would do and changes nothing.

use crate::audiences::clean_destination;
use crate::consent::valid_purpose;
use crate::ingest::check_mapping;
use crate::sources::{SourceInput, valid_name, validate};
use crate::{Control, segments};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// True when a pipeline document names the source: `ref: name` as a whole word.
fn refers_to(yaml: &str, name: &str) -> bool {
    yaml.match_indices("ref:").any(|(at, _)| {
        let rest = yaml[at + 4..].trim_start_matches([' ', '\'', '"']);
        rest.strip_prefix(name).is_some_and(|after| {
            !after.starts_with(|c: char| c.is_ascii_alphanumeric() || c == '_' || c == '-')
        })
    })
}

/// The document version this build reads and writes.
pub const CONFIG_VERSION: i64 = 1;

fn bad(path: &str, message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid(path, message).with_code("PLAT-CFG-001")
}

fn text(v: &Value, key: &str) -> Option<String> {
    v.get(key).and_then(Value::as_str).map(str::to_owned)
}

impl Control {
    /// The workspace's configuration as a document.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn export_config(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
        let sources: Vec<Value> = self
            .sources(workspace)?
            .into_iter()
            .map(|s| {
                json!({
                    "name": s.name, "connector": s.connector, "config": s.config,
                    "description": s.description,
                })
            })
            .collect();
        let segments: Vec<Value> = self
            .segments(workspace)?
            .into_iter()
            .map(|s| {
                json!({
                    "name": s["name"], "description": s["description"],
                    "definition": s["definition"],
                })
            })
            .collect();
        let mut mappings = Vec::new();
        for src in self.sources(workspace)? {
            if let Some(m) = self.mapping(workspace, &src.name, None)? {
                mappings.push(json!({
                    "source": m.source, "id_column": m.id_column, "mapping": m.mapping,
                }));
            }
        }
        let audiences: Vec<Value> = self
            .audiences(workspace)?
            .into_iter()
            .map(|a| {
                json!({
                    "name": a["name"], "description": a["description"], "segment": a["segment"],
                    "purpose": a["purpose"], "destination": a["destination"],
                })
            })
            .collect();
        let plan = self.tracking_plan(workspace)?;
        Ok(json!({
            "version": CONFIG_VERSION,
            "workspace": workspace,
            "sources": sources,
            "mappings": mappings,
            "segments": segments,
            "audiences": audiences,
            "tracking_plan": { "mode": plan["mode"], "events": plan["events"] },
        }))
    }

    /// Applies a configuration document and reports what it did (or, with `dry_run`, would do).
    ///
    /// # Errors
    /// `PLAT-CFG-001` lines for every part of the document that is not valid; a database
    /// diagnostic.
    #[allow(clippy::too_many_lines)]
    pub fn apply_config(
        &mut self,
        workspace: &str,
        document: &Value,
        actor: &str,
        dry_run: bool,
    ) -> Result<Value, Vec<Diagnostic>> {
        if document.get("version").and_then(Value::as_i64) != Some(CONFIG_VERSION) {
            return Err(vec![bad(
                "version",
                format!("expected version {CONFIG_VERSION}"),
            )]);
        }
        let list = |key: &str| document.get(key).and_then(Value::as_array).cloned();
        let mut problems = Vec::new();

        let mut sources = Vec::new();
        for (i, s) in list("sources").unwrap_or_default().iter().enumerate() {
            let name = text(s, "name").unwrap_or_default();
            let input = SourceInput {
                connector: text(s, "connector").unwrap_or_default(),
                config: s.get("config").cloned().unwrap_or_else(|| json!({})),
                description: text(s, "description"),
                owner: None,
            };
            if !valid_name(&name) {
                problems.push(bad(
                    &format!("sources[{i}].name"),
                    "not a valid source name",
                ));
            } else if let Err(ds) = validate(&name, &input) {
                problems.extend(
                    ds.into_iter()
                        .map(|d| bad(&format!("sources[{i}]"), format!("{name}: {}", d.message))),
                );
            }
            sources.push((name, input));
        }

        let mut segs = Vec::new();
        for (i, s) in list("segments").unwrap_or_default().iter().enumerate() {
            let name = text(s, "name").unwrap_or_default();
            if !valid_name(&name) {
                problems.push(bad(
                    &format!("segments[{i}].name"),
                    "not a valid segment name",
                ));
            }
            match segments::clean(s.get("definition").unwrap_or(&Value::Null)) {
                Ok(def) => segs.push((name, text(s, "description"), def)),
                Err(d) => problems.push(bad(
                    &format!("segments[{i}]"),
                    format!("{name}: {}", d.message),
                )),
            }
        }

        let custom = self.custom_kinds(workspace).map_err(|d| vec![d])?;
        let mut maps: Vec<(String, String, Map<String, Value>)> = Vec::new();
        for (i, m) in list("mappings").unwrap_or_default().iter().enumerate() {
            let source = text(m, "source").unwrap_or_default();
            let id_column = text(m, "id_column").unwrap_or_default();
            let mapping = m
                .get("mapping")
                .and_then(Value::as_object)
                .cloned()
                .unwrap_or_default();
            let known = sources.iter().any(|(n, _)| *n == source)
                || self
                    .source(workspace, &source)
                    .map_err(|d| vec![d])?
                    .is_some();
            if !known {
                problems.push(bad(
                    &format!("mappings[{i}].source"),
                    format!("no source '{source}'"),
                ));
            }
            for d in check_mapping(&id_column, &mapping, &custom) {
                problems.push(bad(
                    &format!("mappings[{i}]"),
                    format!("{source}: {}", d.message),
                ));
            }
            maps.push((source, id_column, mapping));
        }

        let mut auds = Vec::new();
        for (i, a) in list("audiences").unwrap_or_default().iter().enumerate() {
            let name = text(a, "name").unwrap_or_default();
            let segment = text(a, "segment").unwrap_or_default();
            let purpose = text(a, "purpose").unwrap_or_default();
            let path = format!("audiences[{i}]");
            if !valid_name(&name) {
                problems.push(bad(&path, "not a valid audience name"));
            }
            if !valid_purpose(&purpose) {
                problems.push(bad(&path, format!("{name}: not a valid consent purpose")));
            }
            let in_doc = segs.iter().any(|(n, _, _)| *n == segment);
            if !in_doc
                && self
                    .segment(workspace, &segment)
                    .map_err(|d| vec![d])?
                    .is_none()
            {
                problems.push(bad(&path, format!("{name}: no segment '{segment}'")));
            }
            match clean_destination(a.get("destination").unwrap_or(&Value::Null)) {
                Ok(dest) => auds.push((name, text(a, "description"), segment, purpose, dest)),
                Err(d) => problems.push(bad(&path, format!("{name}: {}", d.message))),
            }
        }

        let mut plan_events: Vec<(String, Vec<String>)> = Vec::new();
        let mut mode = None;
        if let Some(plan) = document.get("tracking_plan") {
            if let Some(m) = plan.get("mode").and_then(Value::as_str) {
                if matches!(m, "off" | "warn" | "enforce") {
                    mode = Some(m.to_owned());
                } else {
                    problems.push(bad("tracking_plan.mode", "off, warn or enforce"));
                }
            }
            for (i, e) in plan
                .get("events")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .enumerate()
            {
                let kind = text(e, "event").unwrap_or_default();
                if !crate::events::valid_kind(&kind) {
                    problems.push(bad(
                        &format!("tracking_plan.events[{i}].event"),
                        "not a valid event type",
                    ));
                }
                let required = e
                    .get("required")
                    .and_then(Value::as_array)
                    .map(|a| {
                        a.iter()
                            .filter_map(|v| v.as_str().map(str::to_owned))
                            .collect()
                    })
                    .unwrap_or_default();
                plan_events.push((kind, required));
            }
        }
        // With `"prune": true`, a kind the document lists is made to match it: sources and
        // planned events the document leaves out are deleted. Segments, audiences and mappings
        // are never deleted (they carry history). A source that a mapping or a pipeline still
        // uses is not pruned: the whole document is refused and nothing changes.
        let prune = document.get("prune").and_then(Value::as_bool) == Some(true);
        let mut prune_sources: Vec<String> = Vec::new();
        let mut prune_events: Vec<String> = Vec::new();
        if prune {
            if document.get("sources").is_some() {
                let pipelines = self.pipelines_in(workspace).map_err(|d| vec![d])?;
                let mut texts = Vec::new();
                for p in &pipelines {
                    let key = crate::pipeline_key(workspace, &p.name);
                    texts.push((
                        p.name.clone(),
                        self.version(&key, p.version).map_err(|d| vec![d])?.yaml,
                    ));
                }
                for existing in self.sources(workspace).map_err(|d| vec![d])? {
                    if sources.iter().any(|(n, _)| *n == existing.name) {
                        continue;
                    }
                    if self
                        .mapping(workspace, &existing.name, None)
                        .map_err(|d| vec![d])?
                        .is_some()
                    {
                        problems.push(bad(
                            "prune",
                            format!(
                                "{}: it has a mapping, which is never deleted",
                                existing.name
                            ),
                        ));
                    } else if let Some((user, _)) = texts
                        .iter()
                        .find(|(_, yaml)| refers_to(yaml, &existing.name))
                    {
                        problems.push(bad(
                            "prune",
                            format!("{}: pipeline {user} still uses it", existing.name),
                        ));
                    } else {
                        prune_sources.push(existing.name);
                    }
                }
            }
            if document
                .get("tracking_plan")
                .is_some_and(|p| p.get("events").is_some())
            {
                let current = self.tracking_plan(workspace).map_err(|d| vec![d])?;
                for e in current["events"].as_array().into_iter().flatten() {
                    if let Some(kind) = e["event"].as_str()
                        && !plan_events.iter().any(|(k, _)| k == kind)
                    {
                        prune_events.push(kind.to_owned());
                    }
                }
            }
        }
        if !problems.is_empty() {
            return Err(problems);
        }

        let one = |d: Diagnostic| vec![d];
        let mut report: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
        let mut note = |kind: &'static str, name: &str, what: &str| {
            report
                .entry(kind)
                .or_default()
                .push(json!({ "name": name, "action": what }));
        };

        for (name, input) in &sources {
            let current = self.source(workspace, name).map_err(one)?;
            let same = current.as_ref().is_some_and(|c| {
                c.connector == input.connector
                    && c.config == input.config
                    && c.description == input.description
            });
            let what = match (&current, same) {
                (None, _) => "create",
                (Some(_), true) => "unchanged",
                (Some(_), false) => "update",
            };
            if what != "unchanged" && !dry_run {
                let mut keep = input.clone();
                keep.owner = current
                    .and_then(|c| c.owner)
                    .or_else(|| Some(actor.to_owned()));
                self.put_source(workspace, name, &keep)?;
            }
            note("sources", name, what);
        }
        for (source, id_column, mapping) in &maps {
            let current = self.mapping(workspace, source, None).map_err(one)?;
            let same = current
                .as_ref()
                .is_some_and(|c| &c.id_column == id_column && &c.mapping == mapping);
            if !same && !dry_run {
                self.put_mapping(workspace, source, id_column, mapping)?;
            }
            let what = if current.is_none() {
                "create"
            } else if same {
                "unchanged"
            } else {
                "update"
            };
            note("mappings", source, what);
        }
        for (name, description, definition) in &segs {
            let current = self.segment(workspace, name).map_err(one)?;
            let what = match &current {
                None => "create",
                Some(c) if &c["definition"] == definition => "unchanged",
                Some(_) => "update",
            };
            if what != "unchanged" && !dry_run {
                self.put_segment(workspace, name, actor, description.as_deref(), definition)
                    .map_err(one)?;
            }
            note("segments", name, what);
        }
        for (name, description, segment, purpose, destination) in &auds {
            let current = self.audience(workspace, name).map_err(one)?;
            let same = current.as_ref().is_some_and(|c| {
                c["segment"] == *segment
                    && c["purpose"] == *purpose
                    && c["destination"] == *destination
                    && (description.is_none() || c["description"] == json!(description))
            });
            if !same && !dry_run {
                self.put_audience(
                    workspace,
                    name,
                    actor,
                    description.as_deref(),
                    segment,
                    purpose,
                    destination,
                )
                .map_err(one)?;
            }
            let what = if current.is_none() {
                "create"
            } else if same {
                "unchanged"
            } else {
                "update"
            };
            note("audiences", name, what);
        }
        if !plan_events.is_empty() || mode.is_some() {
            let current = self.tracking_plan(workspace).map_err(one)?;
            for (kind, required) in &plan_events {
                let same = current["events"].as_array().is_some_and(|a| {
                    a.iter().any(|e| {
                        e["event"] == *kind
                            && e["required"].as_array().is_some_and(|r| {
                                r.iter()
                                    .filter_map(Value::as_str)
                                    .eq(required.iter().map(String::as_str))
                            })
                    })
                });
                if !same && !dry_run {
                    self.put_tracked_event(workspace, kind, required, actor)
                        .map_err(one)?;
                }
                note(
                    "tracking_events",
                    kind,
                    if same { "unchanged" } else { "apply" },
                );
            }
            if let Some(m) = &mode {
                let same = current["mode"] == *m;
                if !same && !dry_run {
                    self.set_tracking_mode(workspace, m, actor).map_err(one)?;
                }
                note("tracking_mode", m, if same { "unchanged" } else { "apply" });
            }
        }
        for name in &prune_sources {
            if !dry_run {
                self.delete_source(workspace, name).map_err(one)?;
            }
            report
                .entry("sources")
                .or_default()
                .push(json!({ "name": name, "action": "delete" }));
        }
        for kind in &prune_events {
            if !dry_run {
                self.remove_tracked_event(workspace, kind).map_err(one)?;
            }
            report
                .entry("tracking_events")
                .or_default()
                .push(json!({ "name": kind, "action": "delete" }));
        }
        Ok(json!({ "dry_run": dry_run, "applied": report }))
    }
}
