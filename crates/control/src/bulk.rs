//! Bulk actions on a selection (E23-6): turn what the Customer Explorer
//! shows into a segment, and optionally an audience, in one step.
//!
//! The selection is the **filter**, never a list of customer ids: a million
//! matches cost the same request as ten, and the segment keeps following the
//! filter afterwards. The segment is published and evaluated at once, so the
//! members are there when the call returns; the audience (when asked for) is
//! created with a pull destination and is not synced here, since a sync
//! needs the administrator.

use crate::Control;
use platform_core::Diagnostic;
use serde_json::{Value, json};

/// `existing` OR `added`, kept one level deep: an existing top-level OR just gains the new
/// selection (once), so repeated adds do not nest past the depth limit.
fn widen(existing: &Value, added: &Value) -> Value {
    let mut parts: Vec<Value> = match existing.get("or").and_then(Value::as_array) {
        Some(list) if existing.as_object().is_some_and(|o| o.len() == 1) => list.clone(),
        _ => vec![existing.clone()],
    };
    if !parts.contains(added) {
        parts.push(added.clone());
    }
    if parts.len() == 1 {
        return parts.remove(0);
    }
    json!({ "or": parts })
}

impl Control {
    /// Saves `filter` as a segment named `segment`, publishes and evaluates
    /// it, and when `audience` is `Some((name, purpose))` creates an
    /// audience over it. Naming an existing segment saves a new version of
    /// it, so a repeat call with the same filter changes nothing.
    /// With `add`, the selection is OR-ed into the segment that is there.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad filter, name or purpose, or `add` to a segment that is not there; a database
    /// diagnostic.
    #[allow(clippy::too_many_arguments)] // the whole request, written once
    pub fn bulk_to_segment(
        &mut self,
        workspace: &str,
        actor: &str,
        filter: &Value,
        segment: &str,
        description: Option<&str>,
        audience: Option<(&str, &str)>,
        add: bool,
        publish: bool,
    ) -> Result<Value, Diagnostic> {
        // Adding to an existing segment widens it: the new selection is OR-ed into what it
        // already holds (E23-6). A selection already inside it changes nothing.
        let filter = if add {
            let found = self.segment(workspace, segment)?.ok_or_else(|| {
                Diagnostic::invalid(
                    "bulk",
                    format!("segment '{segment}': there is none to add to"),
                )
                .with_code("PLAT-QRY-001")
            })?;
            widen(&found["definition"]["filter"], filter)
        } else {
            filter.clone()
        };
        let filter = &filter;
        let matched = self.count_customers(workspace, filter, false)?;
        let definition = json!({ "filter": filter });
        // The same selection again is not a new version.
        let same = self
            .segment(workspace, segment)?
            .is_some_and(|found| found["definition"] == definition);
        let created = if same {
            false
        } else {
            self.put_segment(workspace, segment, actor, description, &definition)?
                .1
        };
        // Where a second person must review a version first, the selection is saved and left for
        // review: nothing goes live and no audience is made from a segment that is not live.
        if !publish {
            return Ok(json!({
                "matched": matched, "segment": segment, "segment_created": created,
                "evaluated": null, "audience": null, "needs_review": true,
            }));
        }
        self.publish_segment(workspace, segment, actor, None)?;
        let evaluated = self.evaluate_segment(workspace, segment)?;
        let audience = match audience {
            Some((name, purpose)) => {
                let (a, _) = self.put_audience(
                    workspace,
                    name,
                    actor,
                    description,
                    segment,
                    purpose,
                    &json!({"kind": "pull"}),
                )?;
                Some(a)
            }
            None => None,
        };
        Ok(json!({
            "matched": matched, "segment": segment, "segment_created": created,
            "evaluated": evaluated, "audience": audience,
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn adding_widens_with_or_and_does_not_nest_or_repeat() {
        let a = json!({"field": "city", "op": "eq", "value": "Pune"});
        let b = json!({"field": "city", "op": "eq", "value": "Oslo"});
        let c = json!({"field": "city", "op": "eq", "value": "Leeds"});
        assert_eq!(widen(&a, &a), a, "the same selection adds nothing");
        let ab = widen(&a, &b);
        assert_eq!(ab, json!({"or": [a, b]}));
        assert_eq!(
            widen(&ab, &c),
            json!({"or": [a, b, c]}),
            "one level, however many adds"
        );
        assert_eq!(widen(&ab, &b), ab);
    }
}
