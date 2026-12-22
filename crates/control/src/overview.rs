//! The numbers behind the Overview page (E17-5), read from real tables.
//!
//! Customer and source counts are for one workspace (row-level security
//! applies). Pipelines and runs belong to the whole platform: they have no
//! workspace yet, and the document says so.
use crate::{Control, db_error};
use platform_core::Diagnostic;
use serde_json::{Value, json};

impl Control {
    /// The Overview document for `workspace`.
    ///
    /// # Errors
    /// `PLAT-CUST-001` for an invalid workspace; a database diagnostic.
    pub fn overview(&mut self, workspace: &str) -> Result<Value, Diagnostic> {
        let profiles = self.count_profiles(workspace)?;
        let sources = self.sources(workspace)?;
        let tested = |ok: bool| {
            sources
                .iter()
                .filter(|s| s.last_test.as_ref().is_some_and(|t| t["ok"] == ok))
                .count()
        };
        let (healthy, failing) = (tested(true), tested(false));
        let untested = sources.len() - healthy - failing;
        let s = self.s().to_owned();
        let runs = self
            .client
            .query_one(
                &format!(
                    "SELECT
                        (SELECT count(*) FROM {s}.pipelines),
                        count(*) FILTER (WHERE state = 'succeeded' AND finished_at > now() - interval '24 hours'),
                        count(*) FILTER (WHERE state = 'failed' AND finished_at > now() - interval '24 hours'),
                        count(*) FILTER (WHERE state IN ('queued', 'running')),
                        coalesce(sum(rows_written) FILTER (WHERE state = 'succeeded' AND finished_at > now() - interval '24 hours'), 0)::bigint,
                        count(*) FILTER (WHERE state = 'succeeded')
                     FROM {s}.jobs"
                ),
                &[],
            )
            .map_err(|e| db_error("overview", &e))?;
        let (pipelines, ok24, failed24, active, rows24, ever_ok): (i64, i64, i64, i64, i64, i64) = (
            runs.get(0),
            runs.get(1),
            runs.get(2),
            runs.get(3),
            runs.get(4),
            runs.get(5),
        );
        let (requests_open, requests_overdue) =
            self.open_requests(workspace, chrono::Utc::now())?;
        let step = |id: &str, title: &str, done: bool, href: &str| json!({ "id": id, "title": title, "done": done, "href": href });
        Ok(json!({
            "workspace": workspace,
            "customers": { "profiles": profiles },
            // False when the database role bypasses row-level security: the
            // workspace separation then rests on the application alone.
            "isolation_enforced": self.isolation_enforced()?,
            "sources": {
                "total": sources.len(), "healthy": healthy, "failing": failing, "untested": untested,
            },
            "privacy": { "requests_open": requests_open, "requests_overdue": requests_overdue },
            "platform": {
                "pipelines": pipelines,
                "runs_24h": { "succeeded": ok24, "failed": failed24, "rows_written": rows24 },
                "runs_active": active,
            },
            "checklist": [
                step("source", "Connect a data source", !sources.is_empty(), "#/sources"),
                step("test", "Test a source connection", healthy > 0, "#/sources"),
                step("pipeline", "Register a pipeline", pipelines > 0, "#/pipelines"),
                step("run", "Complete a first run", ever_ok > 0, "#/runs"),
                step("customers", "Load customer profiles", profiles > 0, "#/overview"),
            ],
        }))
    }
}
