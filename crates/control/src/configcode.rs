//! Configuration as code (E32-1): a workspace's sources, segments and tracking plan as one
//! document, so a change can go through review and a pipeline.
//!
//! `export_config` writes the document. `apply_config` reads one: it checks the whole document
//! first and changes nothing if any part is invalid, then creates what is new, updates what
//! differs and leaves what is the same (a segment gets a new version only when its definition
//! changed). It never deletes, and it never publishes a segment: going live stays a separate,
//! reviewed step. With `dry_run` it reports what it would do and changes nothing.

use crate::sources::{SourceInput, valid_name, validate};
use crate::{Control, segments};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::collections::BTreeMap;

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
        let plan = self.tracking_plan(workspace)?;
        Ok(json!({
            "version": CONFIG_VERSION,
            "workspace": workspace,
            "sources": sources,
            "segments": segments,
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
        Ok(json!({ "dry_run": dry_run, "applied": report }))
    }
}
