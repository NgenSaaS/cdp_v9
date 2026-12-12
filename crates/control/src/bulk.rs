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

impl Control {
    /// Saves `filter` as a segment named `segment`, publishes and evaluates
    /// it, and when `audience` is `Some((name, purpose))` creates an
    /// audience over it. Naming an existing segment saves a new version of
    /// it, so a repeat call with the same filter changes nothing.
    ///
    /// # Errors
    /// `PLAT-QRY-001` for a bad filter, name or purpose; a database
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
    ) -> Result<Value, Diagnostic> {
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
