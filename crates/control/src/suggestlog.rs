//! How well mapping suggestions held up (E20-3), measured on the workspace's own use.
//!
//! When suggestions are made they are remembered for the source. When a mapping is then saved,
//! each suggested attribute is marked `kept` (saved from the suggested column, or from an
//! expression over only that column), `changed` (saved from something else) or `dropped` (not
//! saved), and each saved attribute nobody suggested is `added`. Only attribute names and
//! confidences are stored: no column name, no value.
//!
//! Precision is kept over everything suggested; recall is kept over everything saved. These are
//! the people's own choices on this workspace's own data, so they say how the suggester does for
//! them, not how it does in general; with few comparisons they say little, and the answer says
//! how many there are.

use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};

/// One suggested attribute and the column it came from.
#[derive(Clone, Debug, PartialEq)]
pub struct Link {
    pub attribute: String,
    pub column: String,
    pub confidence: f64,
}

/// What became of one attribute.
#[derive(Clone, Debug, PartialEq)]
pub struct Outcome {
    pub attribute: String,
    pub confidence: Option<f64>,
    pub outcome: &'static str,
}

/// Compares a suggestion with the mapping that was saved.
#[must_use]
pub fn compare(suggested: &[Link], saved: &Map<String, Value>) -> Vec<Outcome> {
    let mut out = Vec::new();
    for link in suggested {
        let outcome = match saved.get(&link.attribute).and_then(Value::as_str) {
            None => "dropped",
            Some(entry) => {
                let columns = crate::transforms::parse(entry).map(|e| e.columns());
                if columns.is_ok_and(|c| c == [link.column.clone()]) {
                    "kept"
                } else {
                    "changed"
                }
            }
        };
        out.push(Outcome {
            attribute: link.attribute.clone(),
            confidence: Some(link.confidence),
            outcome,
        });
    }
    for attribute in saved.keys() {
        if !suggested.iter().any(|l| &l.attribute == attribute) {
            out.push(Outcome {
                attribute: attribute.clone(),
                confidence: None,
                outcome: "added",
            });
        }
    }
    out
}

/// The links in a suggestion answer.
#[must_use]
pub fn links(answer: &Value) -> Vec<Link> {
    answer["links"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|l| {
                    Some(Link {
                        attribute: l["attribute"].as_str()?.to_owned(),
                        column: l["column"].as_str()?.to_owned(),
                        confidence: l["confidence"].as_f64()?,
                    })
                })
                .collect()
        })
        .unwrap_or_default()
}

impl Control {
    /// Remembers the latest suggestion for a source (replacing the one before it).
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn record_suggestion(
        &mut self,
        workspace: &str,
        source: &str,
        answer: &Value,
    ) -> Result<(), Diagnostic> {
        self.scope_mappings(workspace, source)?;
        let s = self.s().to_owned();
        let found: Vec<Value> = links(answer)
            .iter()
            .map(|l| json!({"attribute": l.attribute, "column": l.column, "confidence": l.confidence}))
            .collect();
        self.client
            .execute(
                &format!("INSERT INTO {s}.suggestion_pending (workspace, source, links, at) VALUES ($1, $2, $3, now()) ON CONFLICT (workspace, source) DO UPDATE SET links = $3, at = now()"),
                &[&workspace, &source, &Value::Array(found)],
            )
            .map_err(|e| db_error("remember suggestion", &e))?;
        Ok(())
    }

    /// Compares the remembered suggestion with a mapping just saved, records the outcomes and
    /// forgets the suggestion (a later save is compared with a later suggestion, never this one
    /// again). Does nothing when no suggestion is remembered.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn record_suggestion_outcome(
        &mut self,
        workspace: &str,
        source: &str,
        saved: &Map<String, Value>,
    ) -> Result<usize, Diagnostic> {
        self.scope_mappings(workspace, source)?;
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("record suggestion outcome", &e);
        let Some(row) = self
            .client
            .query_opt(
                &format!("DELETE FROM {s}.suggestion_pending WHERE workspace = $1 AND source = $2 RETURNING links"),
                &[&workspace, &source],
            )
            .map_err(db)?
        else {
            return Ok(0);
        };
        let pending = links(&json!({"links": row.get::<_, Value>(0)}));
        let outcomes = compare(&pending, saved);
        for o in &outcomes {
            self.client
                .execute(
                    &format!("INSERT INTO {s}.suggestion_outcomes (workspace, source, attribute, confidence, outcome) VALUES ($1, $2, $3, $4, $5)"),
                    &[&workspace, &source, &o.attribute, &o.confidence, &o.outcome],
                )
                .map_err(db)?;
        }
        Ok(outcomes.len())
    }

    /// How suggestions have fared in this workspace, overall and by confidence band.
    ///
    /// # Errors
    /// A database diagnostic.
    pub fn suggestion_accuracy(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
        self.scope_mappings(workspace, "none")?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT CASE WHEN confidence IS NULL THEN 'none' WHEN confidence < 0.6 THEN 'below 0.6' WHEN confidence < 0.8 THEN '0.6 to 0.8' ELSE '0.8 and above' END AS band,
                            outcome, count(*) FROM {s}.suggestion_outcomes WHERE workspace = $1 GROUP BY 1, 2"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("read suggestion accuracy", &e))?;
        let mut counts: std::collections::BTreeMap<String, [i64; 4]> =
            std::collections::BTreeMap::new();
        for r in &rows {
            let slot = match r.get::<_, String>(1).as_str() {
                "kept" => 0,
                "changed" => 1,
                "dropped" => 2,
                _ => 3,
            };
            counts.entry(r.get::<_, String>(0)).or_default()[slot] += r.get::<_, i64>(2);
        }
        #[allow(clippy::cast_precision_loss)] // counts of a few thousand rows at most
        let ratio = |a: i64, b: i64| (b > 0).then(|| (a as f64 / b as f64 * 100.0).round() / 100.0);
        let band = |c: &[i64; 4]| {
            let suggested = c[0] + c[1] + c[2];
            json!({"kept": c[0], "changed": c[1], "dropped": c[2], "suggested": suggested, "precision": ratio(c[0], suggested)})
        };
        let total = counts.values().fold([0_i64; 4], |mut t, c| {
            for (t, c) in t.iter_mut().zip(c) {
                *t += c;
            }
            t
        });
        let by_band: Vec<Value> = ["below 0.6", "0.6 to 0.8", "0.8 and above"]
            .iter()
            .map(|b| {
                let mut v = band(&counts.get(*b).copied().unwrap_or_default());
                v["band"] = json!(b);
                v
            })
            .collect();
        let mut overall = band(&total);
        overall["added"] = json!(total[3]);
        overall["recall"] = json!(ratio(total[0], total[0] + total[1] + total[3]));
        Ok(json!({
            "measured_on": "this workspace's own saved mappings, not independent data",
            "overall": overall,
            "by_confidence": by_band,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn link(a: &str, c: &str, p: f64) -> Link {
        Link {
            attribute: a.to_owned(),
            column: c.to_owned(),
            confidence: p,
        }
    }

    fn saved(pairs: &[(&str, &str)]) -> Map<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), json!(v)))
            .collect()
    }

    #[test]
    fn each_suggestion_is_kept_changed_or_dropped_and_extras_are_added() {
        let suggested = [
            link("email", "mail", 0.95),
            link("first_name", "fname", 0.8),
            link("city", "town", 0.5),
            link("phone", "tel", 0.7),
        ];
        let out = compare(
            &suggested,
            &saved(&[
                ("email", "mail"),
                ("first_name", "trim(fname)"),
                ("city", "locality"),
                ("last_name", "surname"),
            ]),
        );
        let got: Vec<(&str, &str)> = out
            .iter()
            .map(|o| (o.attribute.as_str(), o.outcome))
            .collect();
        assert_eq!(
            got,
            [
                ("email", "kept"),
                ("first_name", "kept"),
                ("city", "changed"),
                ("phone", "dropped"),
                ("last_name", "added"),
            ]
        );
        // An expression over a different or extra column is a change.
        let out = compare(
            &[link("city", "town", 0.9)],
            &saved(&[("city", "concat_ws(' ', town, zip)")]),
        );
        assert_eq!(out[0].outcome, "changed");
    }
}
