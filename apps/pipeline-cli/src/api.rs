//! The REST API (E9-2): `pipeline serve`.
//!
//! The API answers the same questions as the CLI with the same JSON
//! documents ([`crate::views`]): validate and plan a document, register
//! pipelines, queue and cancel runs, list runs and read the evidence a run
//! kept. Runs execute on `pipeline worker` processes, as scheduled runs do.
//!
//! Errors carry the CLI's exit code and diagnostics; the HTTP status
//! follows the exit code (invalid 422, unavailable 503, busy 409) and
//! unknown pipelines, runs and artifacts are 404.
//!
//! Every `/v1` call presents a bearer token: an OIDC access token whose
//! roles claim decides what it may do ([`crate::auth`]), or the shared
//! `CDP_API_TOKEN`. Without either configured the API serves loopback only.
//! Each [`Route`] names the permission it needs; privileged routes are
//! audited before they run and again with their outcome, and refused
//! requests are audited too (E8-5). A request that cannot be audited does
//! not run.
use crate::auth::{Oidc, Permission, Principal, Role};
use crate::control_plane::ControlDb;
use crate::views;
use axum::Router;
use axum::extract::{Extension, MatchedPath, Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use control::Control;
use control::audit::{AuditEntry, AuditOutcome, AuditQuery};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// A route: what it needs, and the audit action it records if privileged.
#[derive(Clone, Copy, Debug)]
pub struct Route {
    pub method: &'static str,
    pub path: &'static str,
    pub permission: Permission,
    pub action: Option<&'static str>,
}

const fn route(
    method: &'static str,
    path: &'static str,
    permission: Permission,
    action: Option<&'static str>,
) -> Route {
    Route {
        method,
        path,
        permission,
        action,
    }
}

/// Every route; the `OpenAPI` document lists exactly these.
pub const ROUTES: [Route; 292] = [
    // Client agents (E36-24): a program in the customer's network that takes that customer's jobs.
    route("get", "/v1/agents", Permission::Read, None),
    route(
        "post",
        "/v1/agents",
        Permission::AgentManage,
        Some("agent.create"),
    ),
    route(
        "delete",
        "/v1/agents/{name}",
        Permission::AgentManage,
        Some("agent.revoke"),
    ),
    route(
        "put",
        "/v1/pipelines/{name}/runs-on",
        Permission::Register,
        Some("pipeline.runs_on"),
    ),
    route("get", "/v1/agents/enrolments", Permission::Read, None),
    route(
        "post",
        "/v1/agents/enrolments",
        Permission::AgentManage,
        Some("agent.enrol"),
    ),
    route(
        "delete",
        "/v1/agents/enrolments/{id}",
        Permission::AgentManage,
        Some("agent.enrol_withdraw"),
    ),
    route(
        "post",
        "/v1/agents/{name}/rotate",
        Permission::AgentManage,
        Some("agent.rotate"),
    ),
    route("post", "/v1/agent/enrol", Permission::Public, None),
    route("post", "/v1/agent/ping", Permission::AgentWork, None),
    route("post", "/v1/agent/rotate", Permission::AgentWork, None),
    route("post", "/v1/agent/claim", Permission::AgentWork, None),
    route(
        "post",
        "/v1/agent/jobs/{id}/heartbeat",
        Permission::AgentWork,
        None,
    ),
    route(
        "post",
        "/v1/agent/jobs/{id}/log",
        Permission::AgentWork,
        None,
    ),
    route(
        "post",
        "/v1/agent/jobs/{id}/complete",
        Permission::AgentWork,
        None,
    ),
    // A customer's secrets in OpenBao or Vault; a value is written, never returned.
    route("get", "/v1/secrets", Permission::Secrets, None),
    route(
        "put",
        "/v1/secrets/{name}",
        Permission::Secrets,
        Some("secret.put"),
    ),
    route(
        "delete",
        "/v1/secrets/{name}",
        Permission::Secrets,
        Some("secret.delete"),
    ),
    // Customer accounts (E36-1): platform level, admin only.
    route("get", "/v1/accounts", Permission::Accounts, None),
    // Usage metering per client (E38-4).
    route("get", "/v1/usage", Permission::Read, None),
    route("get", "/v1/usage/clients", Permission::Accounts, None),
    route("get", "/v1/usage/export", Permission::Accounts, None),
    // The machines that run every client's pipelines, and the installation's settings (E36-27).
    route("get", "/v1/fleet", Permission::Accounts, None),
    route("get", "/v1/platform/settings", Permission::Accounts, None),
    // Kettle and Talend files turned into pipeline documents in the browser; nothing is registered.
    route("post", "/v1/convert", Permission::Register, None),
    // Jobs (E36-28): a client's pipelines in stages, run as one unit.
    route("get", "/v1/jobs", Permission::Read, None),
    route("get", "/v1/jobs/{name}", Permission::Read, None),
    route(
        "put",
        "/v1/jobs/{name}",
        Permission::Register,
        Some("job.save"),
    ),
    route(
        "delete",
        "/v1/jobs/{name}",
        Permission::Register,
        Some("job.delete"),
    ),
    route(
        "post",
        "/v1/jobs/{name}/runs",
        Permission::Operate,
        Some("job.run"),
    ),
    route("get", "/v1/jobs/{name}/runs", Permission::Read, None),
    route(
        "post",
        "/v1/jobs/{name}/pause",
        Permission::Operate,
        Some("job.pause"),
    ),
    route(
        "post",
        "/v1/jobs/{name}/resume",
        Permission::Operate,
        Some("job.resume"),
    ),
    route("get", "/v1/job-runs/{id}", Permission::Read, None),
    // Portable downloads (E36-30): connections filled in, secrets as references only.
    route(
        "get",
        "/v1/pipelines/{name}/portable",
        Permission::Read,
        Some("pipeline.download"),
    ),
    route(
        "get",
        "/v1/jobs/{name}/portable",
        Permission::Read,
        Some("job.download"),
    ),
    // Sealed downloads (E36-31): a client's machines by public key, and files only one can open.
    // Appearance (E36-32): the console's theme for a client, or the platform's look and defaults.
    route("get", "/v1/appearance", Permission::Read, None),
    route(
        "put",
        "/v1/appearance",
        Permission::AgentManage,
        Some("appearance.change"),
    ),
    route("get", "/v1/machines", Permission::Read, None),
    route(
        "put",
        "/v1/machines/{name}",
        Permission::AgentManage,
        Some("machine.add"),
    ),
    route(
        "delete",
        "/v1/machines/{name}",
        Permission::AgentManage,
        Some("machine.revoke"),
    ),
    route(
        "post",
        "/v1/pipelines/{name}/sealed",
        Permission::Secrets,
        Some("pipeline.seal"),
    ),
    route(
        "post",
        "/v1/jobs/{name}/sealed",
        Permission::Secrets,
        Some("job.seal"),
    ),
    route(
        "post",
        "/v1/job-runs/{id}/{action}",
        Permission::Operate,
        Some("job.run_action"),
    ),
    route(
        "post",
        "/v1/accounts",
        Permission::Accounts,
        Some("account.create"),
    ),
    route(
        "post",
        "/v1/accounts/adopt",
        Permission::Accounts,
        Some("account.adopt"),
    ),
    route("get", "/v1/accounts/{id}", Permission::Accounts, None),
    route(
        "post",
        "/v1/accounts/{id}/suspend",
        Permission::Accounts,
        Some("account.suspend"),
    ),
    route(
        "post",
        "/v1/accounts/{id}/resume",
        Permission::Accounts,
        Some("account.resume"),
    ),
    route(
        "post",
        "/v1/accounts/{id}/archive",
        Permission::Accounts,
        Some("account.archive"),
    ),
    route(
        "put",
        "/v1/accounts/{id}/limits",
        Permission::Accounts,
        Some("account.limits"),
    ),
    route("get", "/v1/accounts/{id}/keys", Permission::Accounts, None),
    route(
        "get",
        "/scim/v2/{client}/ServiceProviderConfig",
        Permission::Public,
        None,
    ),
    route("get", "/scim/v2/{client}/Users", Permission::Public, None),
    route("post", "/scim/v2/{client}/Users", Permission::Public, None),
    route(
        "get",
        "/scim/v2/{client}/Users/{id}",
        Permission::Public,
        None,
    ),
    route(
        "put",
        "/scim/v2/{client}/Users/{id}",
        Permission::Public,
        None,
    ),
    route(
        "patch",
        "/scim/v2/{client}/Users/{id}",
        Permission::Public,
        None,
    ),
    route(
        "delete",
        "/scim/v2/{client}/Users/{id}",
        Permission::Public,
        None,
    ),
    route("get", "/scim/v2/{client}/Groups", Permission::Public, None),
    route("post", "/scim/v2/{client}/Groups", Permission::Public, None),
    route(
        "get",
        "/scim/v2/{client}/Groups/{id}",
        Permission::Public,
        None,
    ),
    route(
        "put",
        "/scim/v2/{client}/Groups/{id}",
        Permission::Public,
        None,
    ),
    route(
        "patch",
        "/scim/v2/{client}/Groups/{id}",
        Permission::Public,
        None,
    ),
    route(
        "delete",
        "/scim/v2/{client}/Groups/{id}",
        Permission::Public,
        None,
    ),
    route("get", "/v1/accounts/{id}/scim", Permission::Accounts, None),
    route(
        "post",
        "/v1/accounts/{id}/scim",
        Permission::Accounts,
        Some("account.scim.token"),
    ),
    route(
        "delete",
        "/v1/accounts/{id}/scim",
        Permission::Accounts,
        Some("account.scim.off"),
    ),
    route(
        "get",
        "/v1/accounts/{id}/identity",
        Permission::Accounts,
        None,
    ),
    route(
        "put",
        "/v1/accounts/{id}/identity",
        Permission::Accounts,
        Some("account.identity"),
    ),
    route(
        "delete",
        "/v1/accounts/{id}/identity",
        Permission::Accounts,
        Some("account.identity"),
    ),
    route(
        "post",
        "/v1/accounts/{id}/keys",
        Permission::Accounts,
        Some("account.key.create"),
    ),
    route(
        "delete",
        "/v1/accounts/{id}/keys/{key_id}",
        Permission::Accounts,
        Some("account.key.revoke"),
    ),
    route("get", "/healthz", Permission::Public, None),
    route("get", "/readyz", Permission::Public, None),
    route("get", "/console/oidc", Permission::Public, None),
    route("post", "/console/oidc/token", Permission::Public, None),
    route("get", "/metrics", Permission::Metrics, None),
    route("get", "/v1/openapi.json", Permission::Read, None),
    route("get", "/v1/me", Permission::Read, None),
    route("post", "/v1/validate", Permission::Read, None),
    route("post", "/v1/plan", Permission::Read, None),
    route("get", "/v1/pipelines", Permission::Read, None),
    route(
        "post",
        "/v1/pipelines",
        Permission::Register,
        Some("pipeline.register"),
    ),
    route("get", "/v1/pipelines/{name}", Permission::Read, None),
    route(
        "get",
        "/v1/pipelines/{name}/versions/{version}",
        Permission::Read,
        None,
    ),
    route(
        "post",
        "/v1/pipelines/{name}/runs",
        Permission::Operate,
        Some("run.trigger"),
    ),
    route(
        "post",
        "/v1/pipelines/{name}/reports",
        Permission::Operate,
        Some("run.report"),
    ),
    route(
        "post",
        "/v1/pipelines/{name}/pause",
        Permission::Operate,
        Some("schedule.pause"),
    ),
    route(
        "post",
        "/v1/pipelines/{name}/resume",
        Permission::Operate,
        Some("schedule.resume"),
    ),
    route("get", "/v1/runs", Permission::Read, None),
    route("get", "/v1/runs/{id}", Permission::Read, None),
    route(
        "post",
        "/v1/runs/{id}/cancel",
        Permission::Operate,
        Some("run.cancel"),
    ),
    route(
        "get",
        "/v1/runs/{id}/artifacts/{artifact}",
        Permission::Read,
        None,
    ),
    route("get", "/v1/runs/{id}/logs", Permission::Read, None),
    route("get", "/v1/audit", Permission::Audit, Some("audit.read")),
    route("get", "/v1/datasets", Permission::Read, None),
    route("get", "/v1/datasets/{id}", Permission::Read, None),
    route("get", "/v1/datasets/{id}/lineage", Permission::Read, None),
    route(
        "get",
        "/v1/pipelines/{name}/lineage",
        Permission::Read,
        None,
    ),
    route("get", "/v1/pipelines/{name}/diff", Permission::Read, None),
    route("get", "/v1/overview", Permission::Read, None),
    route("get", "/v1/vector-writer", Permission::Read, None),
    route("get", "/v1/sources", Permission::Read, None),
    route("get", "/v1/activity", Permission::Read, None),
    route("post", "/v1/activity/seen", Permission::Read, None),
    route("post", "/v1/customers/search", Permission::Read, None),
    route("post", "/v1/customers/estimate", Permission::Read, None),
    route("post", "/v1/customers/sql", Permission::Read, None),
    route(
        "put",
        "/v1/customers/model/attributes/{name}",
        Permission::CustomerWrite,
        Some("model.attribute"),
    ),
    route(
        "delete",
        "/v1/customers/model/attributes/{name}",
        Permission::CustomerWrite,
        Some("model.attribute.remove"),
    ),
    route(
        "post",
        "/v1/customers/bulk",
        Permission::SegmentPublish,
        Some("customer.bulk"),
    ),
    route("get", "/v1/audiences", Permission::Read, None),
    route("get", "/v1/audiences/{name}", Permission::Read, None),
    route(
        "put",
        "/v1/audiences/{name}",
        Permission::CustomerWrite,
        Some("audience.write"),
    ),
    route(
        "post",
        "/v1/audiences/{name}/sync",
        Permission::Export,
        Some("audience.sync"),
    ),
    route("get", "/v1/audiences/{name}/syncs", Permission::Read, None),
    route(
        "get",
        "/v1/audiences/{name}/syncs/{id}/changes",
        Permission::Read,
        None,
    ),
    route(
        "get",
        "/v1/audiences/{name}/syncs/{id}/members",
        Permission::Read,
        None,
    ),
    route(
        "post",
        "/v1/audiences/{name}/syncs/{id}/ack",
        Permission::Export,
        Some("audience.ack"),
    ),
    route(
        "get",
        "/v1/audiences/{name}/deliveries",
        Permission::Read,
        None,
    ),
    route(
        "get",
        "/v1/audiences/{name}/syncs/{id}/delivery",
        Permission::Read,
        None,
    ),
    route(
        "post",
        "/v1/audiences/{name}/syncs/{id}/delivery/run",
        Permission::Export,
        Some("audience.deliver"),
    ),
    route(
        "get",
        "/v1/audiences/{name}/syncs/{id}/plan",
        Permission::Read,
        None,
    ),
    route(
        "get",
        "/v1/audiences/{name}/syncs/{id}/lineage",
        Permission::Read,
        None,
    ),
    // A scheduled audience sync sends data out on its own, so scheduling is admin-only (Export).
    route("get", "/v1/refresh-schedules", Permission::Read, None),
    route(
        "put",
        "/v1/refresh-schedules/{kind}/{name}",
        Permission::Export,
        Some("refresh.schedule"),
    ),
    route(
        "delete",
        "/v1/refresh-schedules/{kind}/{name}",
        Permission::Export,
        Some("refresh.unschedule"),
    ),
    // A segment that follows events can start audience syncs, so like scheduling it is admin-only.
    route("get", "/v1/event-refresh", Permission::Read, None),
    route(
        "put",
        "/v1/event-refresh/{segment}",
        Permission::Export,
        Some("refresh.on_events"),
    ),
    route(
        "delete",
        "/v1/event-refresh/{segment}",
        Permission::Export,
        Some("refresh.off_events"),
    ),
    route("get", "/v1/searches", Permission::Read, None),
    route("get", "/v1/searches/{name}", Permission::Read, None),
    route(
        "put",
        "/v1/searches/{name}",
        Permission::CustomerWrite,
        Some("search.write"),
    ),
    route(
        "delete",
        "/v1/searches/{name}",
        Permission::CustomerWrite,
        Some("search.delete"),
    ),
    route("post", "/v1/searches/{name}/run", Permission::Read, None),
    route("get", "/v1/sources/health", Permission::Read, None),
    route("get", "/v1/sources/{name}", Permission::Read, None),
    route("get", "/v1/sources/{name}/impact", Permission::Read, None),
    route(
        "put",
        "/v1/sources/{name}/freshness",
        Permission::SourceManage,
        Some("source.freshness"),
    ),
    route(
        "put",
        "/v1/sources/{name}/volume",
        Permission::SourceManage,
        Some("source.volume"),
    ),
    route(
        "post",
        "/v1/sources/{name}/pause",
        Permission::SourceManage,
        Some("source.pause"),
    ),
    route(
        "post",
        "/v1/sources/{name}/resume",
        Permission::SourceManage,
        Some("source.resume"),
    ),
    route(
        "put",
        "/v1/sources/{name}",
        Permission::SourceManage,
        Some("source.write"),
    ),
    route(
        "delete",
        "/v1/sources/{name}",
        Permission::SourceManage,
        Some("source.delete"),
    ),
    route(
        "post",
        "/v1/sources/{name}/test",
        Permission::SourceManage,
        Some("source.test"),
    ),
    route(
        "get",
        "/v1/sources/{name}/schema",
        Permission::SourceManage,
        Some("source.discover"),
    ),
    route(
        "post",
        "/v1/events",
        Permission::Collect,
        Some("event.append"),
    ),
    route(
        "post",
        "/v1/customers/batch",
        Permission::CustomerWrite,
        Some("customer.batch"),
    ),
    route("get", "/v1/customers/{id}/events", Permission::Read, None),
    route(
        "get",
        "/v1/customers/{id}/events/archived",
        Permission::Read,
        None,
    ),
    route(
        "post",
        "/v1/events/archive",
        Permission::Tune,
        Some("events.archive"),
    ),
    route("get", "/v1/events/archives", Permission::Read, None),
    route("get", "/v1/sources/{name}/mapping", Permission::Read, None),
    route(
        "put",
        "/v1/sources/{name}/mapping",
        Permission::SourceManage,
        Some("mapping.put"),
    ),
    route(
        "get",
        "/v1/sources/{name}/mapping/workbook",
        Permission::Read,
        None,
    ),
    route(
        "put",
        "/v1/sources/{name}/mapping/workbook",
        Permission::SourceManage,
        Some("mapping.import"),
    ),
    route(
        "post",
        "/v1/sources/{name}/mapping/preview",
        Permission::SourceManage,
        Some("mapping.preview"),
    ),
    route(
        "post",
        "/v1/sources/{name}/mapping/suggest",
        Permission::SourceManage,
        Some("mapping.suggest"),
    ),
    route(
        "get",
        "/v1/mapping/suggestions/accuracy",
        Permission::Read,
        None,
    ),
    route(
        "get",
        "/v1/sources/{name}/mapping/versions",
        Permission::Read,
        None,
    ),
    route(
        "get",
        "/v1/sources/{name}/mapping/diff",
        Permission::Read,
        None,
    ),
    route(
        "get",
        "/v1/sources/{name}/mapping/impact",
        Permission::Read,
        None,
    ),
    route(
        "post",
        "/v1/sources/{name}/mapping/rollback",
        Permission::SourceManage,
        Some("mapping.rollback"),
    ),
    route(
        "post",
        "/v1/sources/{name}/ingestion/plan",
        Permission::SourceManage,
        Some("ingest.plan"),
    ),
    route(
        "post",
        "/v1/sources/{name}/migration",
        Permission::SourceManage,
        Some("migration.plan"),
    ),
    route(
        "post",
        "/v1/sources/{name}/ingestion/promote",
        Permission::CustomerWrite,
        Some("ingest.promote"),
    ),
    route("get", "/v1/customers/{id}/identity", Permission::Read, None),
    route(
        "get",
        "/v1/customers/{id}/identity/graph",
        Permission::Read,
        None,
    ),
    route("get", "/v1/segments", Permission::Read, None),
    route("get", "/v1/segments/{name}", Permission::Read, None),
    route(
        "put",
        "/v1/segments/{name}",
        Permission::CustomerWrite,
        Some("segment.write"),
    ),
    route(
        "post",
        "/v1/segments/{name}/publish",
        Permission::SegmentPublish,
        Some("segment.publish"),
    ),
    route(
        "post",
        "/v1/segments/{name}/rollback",
        Permission::SegmentPublish,
        Some("segment.rollback"),
    ),
    route(
        "post",
        "/v1/segments/{name}/evaluate",
        Permission::CustomerWrite,
        Some("segment.evaluate"),
    ),
    route(
        "post",
        "/v1/segments/{name}/snapshots",
        Permission::CustomerWrite,
        Some("segment.snapshot"),
    ),
    route(
        "get",
        "/v1/segments/{name}/snapshots",
        Permission::Read,
        None,
    ),
    route("get", "/v1/segments/{name}/overlap", Permission::Read, None),
    route(
        "post",
        "/v1/segments/{name}/review",
        Permission::SegmentPublish,
        Some("segment.review"),
    ),
    route("get", "/v1/segments/{name}/reviews", Permission::Read, None),
    route("get", "/v1/segments/{name}/members", Permission::Read, None),
    route("get", "/v1/segments/{name}/history", Permission::Read, None),
    route("get", "/v1/customers/{id}/consent", Permission::Read, None),
    route(
        "put",
        "/v1/customers/{id}/consent/{purpose}",
        Permission::CustomerWrite,
        Some("consent.change"),
    ),
    route("get", "/v1/customers/{id}/changes", Permission::Read, None),
    route(
        "post",
        "/v1/consent/import",
        Permission::CustomerWrite,
        Some("consent.import"),
    ),
    route(
        "get",
        "/v1/customers/{id}/aggregate",
        Permission::Read,
        None,
    ),
    route("get", "/v1/identity/stats", Permission::Read, None),
    route("get", "/v1/sources/{name}/quality", Permission::Read, None),
    route(
        "get",
        "/v1/sources/{name}/quality/history",
        Permission::Read,
        None,
    ),
    route(
        "post",
        "/v1/sources/{name}/quality/snapshot",
        Permission::SourceManage,
        Some("quality.snapshot"),
    ),
    route("get", "/v1/ingestion/monitor", Permission::Read, None),
    route("get", "/v1/write-keys", Permission::SourceManage, None),
    route(
        "post",
        "/v1/write-keys",
        Permission::SourceManage,
        Some("writekey.create"),
    ),
    route(
        "delete",
        "/v1/write-keys/{id}",
        Permission::SourceManage,
        Some("writekey.revoke"),
    ),
    route("get", "/v1/quality/rule-templates", Permission::Read, None),
    route("get", "/v1/quality/custom-rules", Permission::Read, None),
    route(
        "put",
        "/v1/quality/custom-rules/{name}",
        Permission::SourceManage,
        Some("quality.custom_rule"),
    ),
    route(
        "delete",
        "/v1/quality/custom-rules/{name}",
        Permission::SourceManage,
        Some("quality.custom_rule_delete"),
    ),
    route("get", "/v1/feed/profiles", Permission::Read, None),
    route("get", "/v1/feed/ids", Permission::Read, None),
    route("get", "/v1/traits", Permission::Read, None),
    route("get", "/v1/traits/{name}", Permission::Read, None),
    route(
        "put",
        "/v1/traits/{name}",
        Permission::CustomerWrite,
        Some("trait.put"),
    ),
    route(
        "delete",
        "/v1/traits/{name}",
        Permission::CustomerWrite,
        Some("trait.delete"),
    ),
    route(
        "post",
        "/v1/traits/{name}/preview",
        Permission::CustomerWrite,
        None,
    ),
    route(
        "post",
        "/v1/traits/{name}/compute",
        Permission::CustomerWrite,
        Some("trait.compute"),
    ),
    route("get", "/v1/event-streams", Permission::Read, None),
    route(
        "put",
        "/v1/event-streams/{name}",
        Permission::SourceManage,
        Some("stream.put"),
    ),
    route("get", "/v1/event-streams/{name}", Permission::Read, None),
    route(
        "delete",
        "/v1/event-streams/{name}",
        Permission::SourceManage,
        Some("stream.delete"),
    ),
    route(
        "post",
        "/v1/event-streams/{name}/poll",
        Permission::SourceManage,
        Some("stream.poll"),
    ),
    route(
        "post",
        "/v1/event-streams/{name}/pause",
        Permission::SourceManage,
        Some("stream.pause"),
    ),
    route(
        "post",
        "/v1/event-streams/{name}/resume",
        Permission::SourceManage,
        Some("stream.resume"),
    ),
    route(
        "post",
        "/v1/event-streams/{name}/replay",
        Permission::SourceManage,
        Some("stream.replay"),
    ),
    route(
        "get",
        "/v1/event-streams/{name}/rejects",
        Permission::Read,
        None,
    ),
    route("get", "/v1/sources/{name}/rules", Permission::Read, None),
    route(
        "put",
        "/v1/sources/{name}/rules",
        Permission::SourceManage,
        Some("source.rules"),
    ),
    route(
        "post",
        "/v1/identity/merges/{id}/unmerge",
        Permission::CustomerWrite,
        Some("identity.unmerge"),
    ),
    route(
        "post",
        "/v1/customers/{id}/unmerge-history",
        Permission::CustomerWrite,
        Some("identity.unmerge_history"),
    ),
    route("get", "/v1/identity/replay", Permission::Read, None),
    route(
        "post",
        "/v1/exports",
        Permission::CustomerWrite,
        Some("export.create"),
    ),
    route("get", "/v1/exports", Permission::Read, None),
    route("get", "/v1/approvals", Permission::Approve, None),
    route(
        "post",
        "/v1/backfills",
        Permission::Operate,
        Some("backfill.request"),
    ),
    route("get", "/v1/backfills", Permission::Read, None),
    route(
        "post",
        "/v1/customers/{id}/erase",
        Permission::Erase,
        Some("customer.erase"),
    ),
    route(
        "post",
        "/v1/customers/erase-bulk",
        Permission::Erase,
        Some("customer.erase_bulk"),
    ),
    route("get", "/v1/erasures", Permission::Audit, None),
    route(
        "post",
        "/v1/customers/{id}/erase/schedule",
        Permission::Erase,
        Some("customer.erase_schedule"),
    ),
    route("get", "/v1/tracking-plan", Permission::Read, None),
    route(
        "put",
        "/v1/tracking-plan/mode",
        Permission::SourceManage,
        Some("tracking.mode"),
    ),
    route(
        "put",
        "/v1/tracking-plan/events/{event}",
        Permission::SourceManage,
        Some("tracking.event"),
    ),
    route(
        "post",
        "/v1/tracking-plan/events/{event}/remove",
        Permission::SourceManage,
        Some("tracking.remove"),
    ),
    route("get", "/v1/groups", Permission::Read, None),
    route(
        "put",
        "/v1/groups/{kind}",
        Permission::SourceManage,
        Some("group.set"),
    ),
    route(
        "post",
        "/v1/groups/{kind}/remove",
        Permission::SourceManage,
        Some("group.remove"),
    ),
    route("get", "/v1/groups/{kind}/keys", Permission::Read, None),
    route("get", "/v1/groups/{kind}/members", Permission::Read, None),
    route("get", "/v1/customers/{id}/groups", Permission::Read, None),
    route("get", "/v1/customers/{id}/devices", Permission::Read, None),
    route("get", "/v1/config/export", Permission::SourceManage, None),
    route(
        "post",
        "/v1/config/apply",
        Permission::SourceManage,
        Some("config.apply"),
    ),
    route("get", "/v1/schema-changes", Permission::Read, None),
    route(
        "post",
        "/v1/schema-changes/{id}/dismiss",
        Permission::SourceManage,
        Some("schema.dismiss"),
    ),
    route("get", "/v1/retention", Permission::Audit, None),
    route("get", "/v1/privacy-report", Permission::Audit, None),
    route(
        "put",
        "/v1/retention/{class}",
        Permission::Erase,
        Some("retention.set"),
    ),
    route(
        "post",
        "/v1/retention/{class}/clear",
        Permission::Erase,
        Some("retention.clear"),
    ),
    route(
        "post",
        "/v1/retention/run",
        Permission::Erase,
        Some("retention.run"),
    ),
    route("get", "/v1/erasure-requests", Permission::Audit, None),
    route(
        "post",
        "/v1/subject-requests",
        Permission::Erase,
        Some("subject.request"),
    ),
    route("get", "/v1/subject-requests", Permission::Audit, None),
    route(
        "post",
        "/v1/subject-requests/{id}/decide",
        Permission::Approve,
        Some("subject.decide"),
    ),
    route(
        "post",
        "/v1/subject-requests/{id}/cancel",
        Permission::Erase,
        Some("subject.cancel"),
    ),
    route(
        "post",
        "/v1/subject-requests/{id}/access-file",
        Permission::RevealPii,
        Some("subject.access_file"),
    ),
    route(
        "post",
        "/v1/erasure-requests/{id}/cancel",
        Permission::Erase,
        Some("customer.erase_cancel"),
    ),
    route(
        "post",
        "/v1/customers/indexes",
        Permission::Tune,
        Some("customer.index"),
    ),
    route("get", "/v1/customers/indexes", Permission::Read, None),
    route(
        "get",
        "/v1/customers/indexes/suggestions",
        Permission::Read,
        None,
    ),
    route("get", "/v1/quality/profile", Permission::Read, None),
    route("get", "/v1/quality/profile/history", Permission::Read, None),
    route(
        "post",
        "/v1/quality/profile/snapshot",
        Permission::SourceManage,
        Some("quality.profile_snapshot"),
    ),
    route(
        "post",
        "/v1/backfills/{id}/decision",
        Permission::Approve,
        Some("backfill.decide"),
    ),
    route("get", "/v1/exports/{id}", Permission::Read, None),
    route(
        "post",
        "/v1/exports/{id}/decision",
        Permission::Export,
        Some("export.decide"),
    ),
    route(
        "get",
        "/v1/exports/{id}/download",
        Permission::Read,
        Some("export.download"),
    ),
    route("get", "/v1/quality/results", Permission::Read, None),
    // Anomalies learned from each dataset's history (E38-5).
    route("get", "/v1/quality/anomalies", Permission::Read, None),
    route(
        "post",
        "/v1/quality/anomalies/{id}/ack",
        Permission::Operate,
        Some("anomaly.ack"),
    ),
    route("get", "/v1/quality/failed", Permission::Read, None),
    route("get", "/v1/quality/warnings", Permission::Read, None),
    route(
        "post",
        "/v1/quality/failed/reprocess",
        Permission::SourceManage,
        Some("quality.reprocess"),
    ),
    route(
        "post",
        "/v1/quality/failed/{id}/dismiss",
        Permission::CustomerWrite,
        Some("quality.dismiss"),
    ),
    route("get", "/v1/identity/survivorship", Permission::Read, None),
    route(
        "put",
        "/v1/identity/survivorship",
        Permission::SourceManage,
        Some("identity.survivorship"),
    ),
    route(
        "post",
        "/v1/identity/survivorship/apply",
        Permission::SourceManage,
        Some("identity.survivorship_apply"),
    ),
    route("get", "/v1/identity/settings", Permission::Read, None),
    route(
        "put",
        "/v1/identity/settings",
        Permission::CustomerWrite,
        Some("identity.settings"),
    ),
    route("get", "/v1/identity/match-config", Permission::Read, None),
    route(
        "put",
        "/v1/identity/match-config",
        Permission::CustomerWrite,
        Some("identity.match_config"),
    ),
    route("post", "/v1/identity/match/preview", Permission::Read, None),
    route(
        "post",
        "/v1/identity/match/scan",
        Permission::CustomerWrite,
        Some("identity.scan"),
    ),
    route("get", "/v1/identity/candidates", Permission::Read, None),
    route(
        "post",
        "/v1/identity/candidates/{id}/decision",
        Permission::CustomerWrite,
        Some("identity.review"),
    ),
    route(
        "post",
        "/v1/identity/labels",
        Permission::CustomerWrite,
        Some("identity.labels"),
    ),
    route("get", "/v1/identity/match/quality", Permission::Read, None),
    route(
        "post",
        "/v1/identity/match/fit",
        Permission::CustomerWrite,
        Some("identity.match_fit"),
    ),
    route("get", "/v1/customer-model", Permission::Read, None),
    route("get", "/v1/customers", Permission::Read, None),
    route("get", "/v1/customers/{id}", Permission::Read, None),
    route(
        "put",
        "/v1/customers/{id}",
        Permission::CustomerWrite,
        Some("customer.write"),
    ),
];

/// The `OpenAPI` 3.1 description of the API.
pub const OPENAPI: &str = include_str!("openapi.json");

/// The most runs one listing returns.
const MAX_LIMIT: i64 = 500;
/// Idle control-database connections kept for reuse.
const IDLE_CONNECTIONS: usize = 8;

/// Settings for [`router`] and [`serve`].
#[derive(Clone)]
pub struct ApiOptions {
    pub db: ControlDb,
    /// A shared bearer token that acts as admin, if any.
    pub token: Option<String>,
    /// A bearer token for Prometheus that may read `/metrics` only.
    pub metrics_token: Option<String>,
    /// OIDC access-token verification, if configured.
    pub oidc: Option<Arc<Oidc>>,
}

/// Control-database connections, reused between requests.
struct Pool {
    db: ControlDb,
    idle: Mutex<Vec<Control>>,
}

impl Pool {
    fn with<R>(
        &self,
        f: impl FnOnce(&mut Control) -> Result<R, Diagnostic>,
    ) -> Result<R, Diagnostic> {
        let reused = self.idle.lock().ok().and_then(|mut idle| idle.pop());
        let mut control = match reused {
            Some(control) => control,
            None => self.db.connect()?,
        };
        let result = f(&mut control);
        // A database error may have broken the connection: do not reuse it.
        let broken = matches!(&result, Err(d) if d.code == "PLAT-CTL-001");
        if !broken
            && let Ok(mut idle) = self.idle.lock()
            && idle.len() < IDLE_CONNECTIONS
        {
            idle.push(control);
        }
        result
    }
}

impl Drop for Pool {
    fn drop(&mut self) {
        // The synchronous client cannot be dropped on an async runtime
        // thread (it blocks on its own runtime): close them on a plain one.
        let idle = self.idle.get_mut().map(std::mem::take).unwrap_or_default();
        if !idle.is_empty() {
            let _ = std::thread::spawn(move || drop(idle)).join();
        }
    }
}

struct ApiState {
    /// Write keys seen recently, by hash: a lookup per request would double the
    /// database work of event collection. A revoked key stops within `KEY_CACHE`.
    keys: Mutex<HashMap<String, (control::writekeys::WriteKey, Instant)>>,
    /// Token buckets per write key: (tokens, when they were last topped up).
    buckets: Mutex<HashMap<String, (f64, Instant)>>,
    pool: Pool,
    token: Option<String>,
    metrics_token: Option<String>,
    oidc: Option<Arc<Oidc>>,
    /// `CDP_RATE_LIMIT_SCOPE=process`: buckets are kept in this process only (E19-3).
    local_limits: bool,
    /// The write path to customers' secrets (`OpenBao` or Vault KV v2); none when not configured.
    secret_store: Option<Result<Arc<connectors::secret_store::SecretStore>, Diagnostic>>,
    /// Refuse a workspace that no active customer account owns (E36-1).
    require_accounts: bool,
    /// Account status by id, seen recently: a lookup per request would double the database work.
    accounts: Mutex<HashMap<String, (Option<control::accounts::Status>, Instant)>>,
    /// Requests each caller may make (E37-6): token buckets by subject.
    callers: Mutex<HashMap<String, (f64, Instant)>>,
    /// Failed sign-ins each address may make (E37-6): token buckets by remote address.
    failures: Mutex<HashMap<String, (f64, Instant)>>,
    limits: RateLimits,
    /// Clients' own identity providers (E37-4), discovered on first use: by workspace, the
    /// provider and the identity it was made from.
    client_idps: Mutex<HashMap<String, ClientIdp>>,
}

/// A client's provider, ready to check tokens (E37-4).
#[derive(Clone)]
struct ClientIdp {
    identity: control::client_identity::ClientIdentity,
    oidc: Arc<Oidc>,
}

/// How fast callers may go (E37-6). Per API process: with several replicas, each keeps its own.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct RateLimits {
    /// Requests a second each signed-in caller may make, and how many it may make at once;
    /// `None` is no limit (`CDP_API_RATE=0`).
    pub caller: Option<(f64, f64)>,
    /// Failed sign-ins a second from one address, and at once; `None` is no limit.
    pub failures: Option<(f64, f64)>,
    /// `CDP_API_RATE_SCOPE=shared`: the buckets are kept in the control database, so every API
    /// replica counts against one budget (E37-8). Otherwise each process keeps its own.
    pub shared: bool,
}

impl RateLimits {
    /// `CDP_API_RATE` (default 50 a second) and `CDP_API_BURST` (default 500) for each caller;
    /// `CDP_API_AUTH_FAIL_RATE` (default 1 a second) and `CDP_API_AUTH_FAIL_BURST` (default 30)
    /// for failed sign-ins from one address. A rate of `0` turns that limit off.
    #[must_use]
    pub fn from_env() -> Self {
        let read = |name: &str, default: f64| {
            std::env::var(name)
                .ok()
                .and_then(|v| v.trim().parse::<f64>().ok())
                .filter(|v| v.is_finite() && *v >= 0.0)
                .unwrap_or(default)
        };
        let pair = |rate: f64, burst: f64| (rate > 0.0).then_some((rate, burst.max(1.0)));
        Self {
            caller: pair(read("CDP_API_RATE", 50.0), read("CDP_API_BURST", 500.0)),
            failures: pair(
                read("CDP_API_AUTH_FAIL_RATE", 1.0),
                read("CDP_API_AUTH_FAIL_BURST", 30.0),
            ),
            shared: std::env::var("CDP_API_RATE_SCOPE").is_ok_and(|v| v.trim() == "shared"),
        }
    }
}

/// Takes one request from `key`'s bucket of `burst` refilled at `rate` a second. Returns how
/// many whole seconds to wait when it is empty.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // a small positive number of seconds
fn take_request(
    buckets: &Mutex<HashMap<String, (f64, Instant)>>,
    key: &str,
    (rate, burst): (f64, f64),
) -> Result<(), u64> {
    let now = Instant::now();
    let Ok(mut buckets) = buckets.lock() else {
        return Ok(());
    };
    if buckets.len() > 50_000 {
        // Full buckets carry no state worth keeping; drop them rather than grow without end.
        buckets.retain(|_, (tokens, at)| {
            (*tokens + now.duration_since(*at).as_secs_f64() * rate) < burst
        });
    }
    let entry = buckets.entry(key.to_owned()).or_insert((burst, now));
    let refilled = (entry.0 + now.duration_since(entry.1).as_secs_f64() * rate).min(burst);
    if refilled >= 1.0 {
        *entry = (refilled - 1.0, now);
        Ok(())
    } else {
        *entry = (refilled, now);
        let wait = ((1.0 - refilled) / rate).ceil();
        Err(if wait < 1.0 { 1 } else { wait as u64 })
    }
}

/// Takes one request from a bucket: in the control database when the limits are shared
/// (E37-8), falling back to this process's own bucket when the database cannot answer.
async fn take_limited(
    state: &Shared,
    local: &Mutex<HashMap<String, (f64, Instant)>>,
    key: &str,
    limit: (f64, f64),
) -> Result<(), u64> {
    if state.limits.shared {
        let id = key.to_owned();
        if let Ok(outcome) =
            with_control(state, move |c| c.take_bucket(&id, limit.0, limit.1, 1.0)).await
        {
            return outcome;
        }
    }
    take_request(local, key, limit)
}

/// `429 Too Many Requests` with `Retry-After`.
fn too_many(message: String, wait: u64) -> Response {
    let mut response =
        ApiError::from(Diagnostic::invalid("rate", message).with_code("PLAT-API-429"))
            .into_response();
    if let Ok(value) = header::HeaderValue::from_str(&wait.to_string()) {
        response.headers_mut().insert(header::RETRY_AFTER, value);
    }
    response
}

type Shared = Arc<ApiState>;

/// A failed request: the CLI's failure document with a matching status.
pub struct ApiError(Vec<Diagnostic>);

impl From<Diagnostic> for ApiError {
    fn from(diagnostic: Diagnostic) -> Self {
        Self(vec![diagnostic])
    }
}

impl From<Vec<Diagnostic>> for ApiError {
    fn from(diagnostics: Vec<Diagnostic>) -> Self {
        Self(diagnostics)
    }
}

/// The HTTP status for a failure.
#[must_use]
pub fn status_for(diagnostics: &[Diagnostic]) -> StatusCode {
    let first = diagnostics.iter().find(|d| d.is_error());
    match first.map(|d| d.code.as_str()) {
        Some(
            "PLAT-CTL-003" | "PLAT-CTL-005" | "PLAT-API-404" | "PLAT-JOB-404" | "PLAT-MACH-404"
            | "PLAT-ANOM-404",
        ) => StatusCode::NOT_FOUND,
        Some(
            "PLAT-CTL-004" | "PLAT-ACCT-003" | "PLAT-JOB-002" | "PLAT-MACH-002" | "PLAT-IDP-002",
        ) => StatusCode::CONFLICT,
        Some("PLAT-CTL-001" | "PLAT-API-503") => StatusCode::SERVICE_UNAVAILABLE,
        Some("PLAT-SECRET-011" | "PLAT-SEAL-501") => StatusCode::NOT_IMPLEMENTED,
        Some("PLAT-SECRET-012" | "PLAT-SEAL-502") => StatusCode::BAD_GATEWAY,
        Some("PLAT-API-401") => StatusCode::UNAUTHORIZED,
        Some("PLAT-API-429" | "PLAT-QUOTA-001" | "PLAT-QUOTA-002") => StatusCode::TOO_MANY_REQUESTS,
        Some(
            "PLAT-API-403" | "PLAT-ACCT-002" | "PLAT-ACCT-005" | "PLAT-SECRET-020"
            | "PLAT-LOOK-003",
        ) => StatusCode::FORBIDDEN,
        _ => match crate::exit::code(diagnostics) {
            crate::exit::INVALID | crate::exit::DATA_REJECTED => StatusCode::UNPROCESSABLE_ENTITY,
            crate::exit::UNAVAILABLE => StatusCode::SERVICE_UNAVAILABLE,
            crate::exit::BUSY => StatusCode::CONFLICT,
            _ => StatusCode::INTERNAL_SERVER_ERROR,
        },
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let detail = self
            .0
            .iter()
            .find(|d| d.is_error())
            .map(|d| AuditDetail(d.code.clone()));
        let mut response =
            (status_for(&self.0), axum::Json(views::failed(&self.0))).into_response();
        if let Some(detail) = detail {
            response.extensions_mut().insert(detail);
        }
        response
    }
}

/// What a privileged handler reports for the audit log (on the response).
#[derive(Clone, Debug)]
struct AuditDetail(String);

fn with_detail(mut response: Response, detail: String) -> Response {
    response.extensions_mut().insert(AuditDetail(detail));
    response
}

type ApiResult = Result<Response, ApiError>;

fn ok(value: Value) -> Response {
    axum::Json(value).into_response()
}

/// Runs blocking work (the synchronous database client, planning) on its
/// own thread, outside the async runtime.
async fn blocking<R: Send + 'static>(
    f: impl FnOnce() -> Result<R, ApiError> + Send + 'static,
) -> Result<R, ApiError> {
    let (sender, receiver) = tokio::sync::oneshot::channel();
    std::thread::spawn(move || {
        let _ = sender.send(f());
    });
    receiver.await.unwrap_or_else(|_| {
        Err(
            Diagnostic::invalid("api", "the request stopped unexpectedly")
                .with_code("PLAT-API-500")
                .into(),
        )
    })
}

async fn with_control<R: Send + 'static>(
    state: &Shared,
    f: impl FnOnce(&mut Control) -> Result<R, Diagnostic> + Send + 'static,
) -> Result<R, ApiError> {
    let state = state.clone();
    blocking(move || state.pool.with(f).map_err(ApiError::from)).await
}

/// The API's routes over the control database. The interactive API reference
/// (`/docs`) is served only when `CDP_API_DOCS` is on; see [`api_docs_enabled`].
pub fn router(options: &ApiOptions) -> Router {
    router_with_docs(options, api_docs_enabled())
}

/// [`router`] with the API reference switched on or off explicitly.
#[allow(clippy::too_many_lines)] // one route table, read top to bottom
pub fn router_with_docs(options: &ApiOptions, docs: bool) -> Router {
    router_with_accounts(options, docs, accounts_required_by_env())
}

/// Whether `CDP_CUSTOMER_ACCOUNTS=required` is set. Without it a workspace name needs no account
/// (the behaviour before E36-1); the compose file and the Helm chart switch it on.
pub fn accounts_required_by_env() -> bool {
    std::env::var("CDP_CUSTOMER_ACCOUNTS").is_ok_and(|v| v.trim() == "required")
}

/// [`router_with_docs`] with customer accounts required or not (E36-1).
#[allow(clippy::too_many_lines)] // one route table, read top to bottom
pub fn router_with_accounts(options: &ApiOptions, docs: bool, require_accounts: bool) -> Router {
    let state: Shared = Arc::new(ApiState {
        secret_store: connectors::secret_store::SecretStore::from_env().map(|r| r.map(Arc::new)),
        require_accounts,
        accounts: Mutex::new(HashMap::new()),
        keys: Mutex::new(HashMap::new()),
        buckets: Mutex::new(HashMap::new()),
        pool: Pool {
            db: options.db.clone(),
            idle: Mutex::new(Vec::new()),
        },
        token: options.token.clone(),
        metrics_token: options.metrics_token.clone(),
        oidc: options.oidc.clone(),
        local_limits: std::env::var("CDP_RATE_LIMIT_SCOPE").is_ok_and(|v| v.trim() == "process"),
        callers: Mutex::new(HashMap::new()),
        client_idps: Mutex::new(HashMap::new()),
        failures: Mutex::new(HashMap::new()),
        limits: RateLimits::from_env(),
    });
    let origins = Arc::new(cors_origins());
    let app = Router::new()
        .route(
            "/healthz",
            get(|| async { axum::Json(json!({ "status": "ok" })) }),
        )
        .route("/readyz", get(ready))
        .route("/metrics", get(metrics))
        .route("/v1/openapi.json", get(openapi))
        .route("/v1/me", get(me))
        .route("/v1/validate", post(validate))
        .route("/v1/plan", post(plan))
        .route("/v1/pipelines", get(list_pipelines).post(register))
        .route("/v1/pipelines/{name}", get(pipeline))
        .route("/v1/pipelines/{name}/versions/{version}", get(version))
        .route("/v1/pipelines/{name}/runs", post(trigger))
        .route("/v1/pipelines/{name}/reports", post(report_run))
        .route("/v1/pipelines/{name}/pause", post(pause))
        .route("/v1/pipelines/{name}/resume", post(resume))
        .route("/v1/runs", get(runs))
        .route("/v1/runs/{id}", get(run))
        .route("/v1/runs/{id}/cancel", post(cancel))
        .route("/v1/runs/{id}/artifacts/{artifact}", get(artifact))
        .route("/v1/runs/{id}/logs", get(run_logs))
        .route("/v1/audit", get(audit_log))
        .route("/v1/datasets", get(datasets))
        .route("/v1/datasets/{id}", get(dataset))
        .route("/v1/datasets/{id}/lineage", get(lineage))
        .route("/v1/pipelines/{name}/lineage", get(pipeline_lineage))
        .route("/v1/pipelines/{name}/diff", get(pipeline_diff))
        .route("/v1/overview", get(overview))
        .route("/v1/vector-writer", get(vector_writer))
        .route("/v1/sources", get(sources))
        .route(
            "/v1/sources/{name}",
            get(source).put(put_source).delete(delete_source),
        )
        .route("/v1/activity", get(activity_feed))
        .route("/v1/activity/seen", post(activity_seen))
        .route("/v1/customers/search", post(search_customers))
        .route("/v1/customers/estimate", post(estimate_customers))
        .route("/v1/customers/sql", post(customers_sql))
        .route("/v1/customers/bulk", post(bulk_customers))
        .route(
            "/v1/customers/model/attributes/{name}",
            put(define_attribute).delete(remove_attribute),
        )
        .route("/v1/audiences", get(list_audiences))
        .route("/v1/audiences/{name}", get(get_audience).put(put_audience))
        .route("/v1/audiences/{name}/sync", post(sync_audience))
        .route("/v1/audiences/{name}/syncs", get(audience_syncs))
        .route(
            "/v1/audiences/{name}/syncs/{id}/changes",
            get(audience_changes),
        )
        .route(
            "/v1/audiences/{name}/syncs/{id}/members",
            get(audience_sync_members),
        )
        .route("/v1/audiences/{name}/syncs/{id}/ack", post(ack_audience))
        .route("/v1/audiences/{name}/deliveries", get(audience_deliveries))
        .route(
            "/v1/audiences/{name}/syncs/{id}/delivery",
            get(sync_delivery),
        )
        .route(
            "/v1/audiences/{name}/syncs/{id}/delivery/run",
            post(run_sync_delivery),
        )
        .route("/v1/audiences/{name}/syncs/{id}/plan", get(sync_plan))
        .route("/v1/audiences/{name}/syncs/{id}/lineage", get(sync_lineage))
        .route("/v1/refresh-schedules", get(list_refresh_schedules))
        .route(
            "/v1/refresh-schedules/{kind}/{name}",
            put(put_refresh_schedule).delete(delete_refresh_schedule),
        )
        .route("/v1/event-refresh", get(list_event_refresh))
        .route(
            "/v1/event-refresh/{segment}",
            put(put_event_refresh).delete(delete_event_refresh),
        )
        .route("/v1/searches", get(list_searches))
        .route(
            "/v1/searches/{name}",
            get(get_search).put(put_search).delete(delete_search),
        )
        .route("/v1/searches/{name}/run", post(run_search))
        .route("/v1/sources/health", get(sources_health))
        .route("/v1/sources/{name}/impact", get(source_impact))
        .route("/v1/sources/{name}/freshness", put(set_freshness))
        .route("/v1/sources/{name}/volume", put(set_volume))
        .route("/v1/sources/{name}/pause", post(pause_source))
        .route("/v1/sources/{name}/resume", post(resume_source))
        .route("/v1/sources/{name}/test", post(test_source))
        .route("/v1/sources/{name}/schema", get(source_schema))
        .route("/v1/events", post(append_events))
        .route("/v1/customers/batch", post(batch_customers))
        .route("/v1/customers/{id}/events", get(customer_events))
        .route("/v1/customers/{id}/events/archived", get(archived_events))
        .route("/v1/events/archive", post(archive_events))
        .route("/v1/events/archives", get(list_archives))
        .route(
            "/v1/sources/{name}/mapping",
            get(get_mapping).put(put_mapping),
        )
        .route("/v1/sources/{name}/mapping/versions", get(mapping_versions))
        .route("/v1/sources/{name}/mapping/diff", get(mapping_diff))
        .route("/v1/sources/{name}/mapping/impact", get(mapping_impact))
        .route(
            "/v1/sources/{name}/mapping/rollback",
            post(rollback_mapping),
        )
        .route("/v1/sources/{name}/mapping/suggest", post(suggest_mapping))
        .route("/v1/mapping/suggestions/accuracy", get(suggestion_accuracy))
        .route("/v1/sources/{name}/mapping/preview", post(preview_mapping))
        .route(
            "/v1/sources/{name}/mapping/workbook",
            get(export_mapping).put(import_mapping),
        )
        .route("/v1/sources/{name}/ingestion/plan", post(plan_ingestion))
        .route("/v1/sources/{name}/migration", post(plan_migration))
        .route(
            "/v1/sources/{name}/ingestion/promote",
            post(promote_ingestion),
        )
        .route("/v1/customers/{id}/identity", get(customer_identity))
        .route("/v1/customers/{id}/aggregate", get(customer_aggregate))
        .route("/v1/customers/{id}/changes", get(customer_changes))
        .route("/v1/customers/{id}/identity/graph", get(customer_graph))
        .route("/v1/segments", get(list_segments))
        .route("/v1/segments/{name}", get(get_segment).put(put_segment))
        .route("/v1/segments/{name}/publish", post(publish_segment))
        .route("/v1/segments/{name}/rollback", post(rollback_segment))
        .route("/v1/segments/{name}/evaluate", post(evaluate_segment))
        .route("/v1/segments/{name}/members", get(segment_members))
        .route("/v1/segments/{name}/history", get(segment_history))
        .route("/v1/segments/{name}/overlap", get(segment_overlap))
        .route("/v1/segments/{name}/review", post(review_segment))
        .route("/v1/segments/{name}/reviews", get(segment_reviews))
        .route(
            "/v1/segments/{name}/snapshots",
            get(list_segment_snapshots).post(take_segment_snapshot),
        )
        .route("/v1/customers/{id}/consent", get(customer_consent))
        .route("/v1/customers/{id}/consent/{purpose}", put(set_consent))
        .route("/v1/consent/import", post(import_consent))
        .route("/v1/identity/stats", get(identity_stats))
        .route("/v1/sources/{name}/quality", get(source_quality))
        .route(
            "/v1/sources/{name}/quality/history",
            get(source_quality_history),
        )
        .route(
            "/v1/sources/{name}/quality/snapshot",
            post(source_quality_snapshot),
        )
        .route("/v1/ingestion/monitor", get(ingestion_monitor))
        .route(
            "/v1/write-keys",
            get(list_write_keys).post(create_write_key),
        )
        .route(
            "/v1/write-keys/{id}",
            axum::routing::delete(revoke_write_key),
        )
        .route("/v1/quality/rule-templates", get(rule_templates))
        .route("/v1/feed/profiles", get(feed_profiles))
        .route("/v1/feed/ids", get(feed_ids))
        .route("/v1/traits", get(list_traits))
        .route(
            "/v1/traits/{name}",
            get(get_trait).put(put_trait).delete(delete_trait),
        )
        .route("/v1/traits/{name}/preview", post(preview_trait))
        .route("/v1/traits/{name}/compute", post(compute_trait))
        .route("/v1/event-streams", get(list_event_streams))
        .route(
            "/v1/event-streams/{name}",
            get(get_event_stream)
                .put(put_event_stream)
                .delete(delete_event_stream),
        )
        .route("/v1/event-streams/{name}/poll", post(poll_event_stream))
        .route("/v1/event-streams/{name}/pause", post(pause_event_stream))
        .route("/v1/event-streams/{name}/resume", post(resume_event_stream))
        .route("/v1/event-streams/{name}/replay", post(replay_event_stream))
        .route(
            "/v1/event-streams/{name}/rejects",
            get(event_stream_rejects),
        )
        .route("/v1/quality/custom-rules", get(list_custom_rules))
        .route(
            "/v1/quality/custom-rules/{name}",
            put(put_custom_rule).delete(delete_custom_rule),
        )
        .route(
            "/v1/sources/{name}/rules",
            get(get_source_rules).put(put_source_rules),
        )
        .route("/v1/identity/merges/{id}/unmerge", post(unmerge))
        .route("/v1/customers/{id}/unmerge-history", post(unmerge_history))
        .route("/v1/identity/replay", get(identity_replay))
        .route("/v1/exports", get(list_exports).post(create_export))
        .route("/v1/approvals", get(list_approvals))
        .route("/v1/backfills", get(list_backfills).post(request_backfill))
        .route("/v1/customers/{id}/erase", post(erase_customer))
        .route("/v1/customers/erase-bulk", post(erase_customers))
        .route("/v1/erasures", get(list_erasures))
        .route("/v1/customers/{id}/erase/schedule", post(schedule_erasure))
        .route("/v1/tracking-plan", get(get_tracking_plan))
        .route("/v1/tracking-plan/mode", put(set_tracking_mode))
        .route("/v1/tracking-plan/events/{event}", put(put_tracked_event))
        .route(
            "/v1/tracking-plan/events/{event}/remove",
            post(remove_tracked_event),
        )
        .route("/v1/groups", get(list_group_kinds))
        .route("/v1/groups/{kind}", put(put_group_kind))
        .route("/v1/groups/{kind}/remove", post(remove_group_kind))
        .route("/v1/groups/{kind}/keys", get(list_groups))
        .route("/v1/groups/{kind}/members", get(group_members))
        .route("/v1/customers/{id}/groups", get(customer_groups))
        .route("/v1/customers/{id}/devices", get(customer_devices))
        .route("/v1/config/export", get(export_config))
        .route("/v1/config/apply", post(apply_config))
        .route("/v1/schema-changes", get(list_schema_changes))
        .route(
            "/v1/schema-changes/{id}/dismiss",
            post(dismiss_schema_change),
        )
        .route("/v1/retention", get(get_retention))
        .route("/v1/privacy-report", get(privacy_report))
        .route("/v1/retention/run", post(run_retention))
        .route("/v1/retention/{class}", put(set_retention))
        .route("/v1/retention/{class}/clear", post(clear_retention))
        .route("/v1/erasure-requests", get(list_erasure_requests))
        .route(
            "/v1/subject-requests",
            get(list_subject_requests).post(create_subject_request),
        )
        .route(
            "/v1/subject-requests/{id}/decide",
            post(decide_subject_request),
        )
        .route(
            "/v1/subject-requests/{id}/cancel",
            post(cancel_subject_request),
        )
        .route(
            "/v1/subject-requests/{id}/access-file",
            post(subject_access_file),
        )
        .route(
            "/v1/erasure-requests/{id}/cancel",
            post(cancel_erasure_request),
        )
        .route(
            "/v1/customers/indexes",
            get(list_indexes).post(create_index),
        )
        .route("/v1/customers/indexes/suggestions", get(suggest_indexes))
        .route("/v1/quality/profile", get(quality_profile))
        .route("/v1/quality/profile/history", get(quality_profile_history))
        .route(
            "/v1/quality/profile/snapshot",
            post(quality_profile_snapshot),
        )
        .route("/v1/backfills/{id}/decision", post(decide_backfill))
        .route("/v1/exports/{id}", get(get_export))
        .route("/v1/exports/{id}/decision", post(decide_export))
        .route("/v1/exports/{id}/download", get(download_export))
        .route("/v1/quality/results", get(quality_results))
        .route("/v1/quality/failed", get(failed_records))
        .route("/v1/quality/warnings", get(quality_warnings))
        .route("/v1/quality/failed/reprocess", post(reprocess_failed))
        .route("/v1/quality/failed/{id}/dismiss", post(dismiss_failed))
        .route(
            "/v1/identity/survivorship",
            get(get_survivorship).put(put_survivorship),
        )
        .route("/v1/identity/survivorship/apply", post(apply_survivorship))
        .route(
            "/v1/identity/match-config",
            get(get_match_config).put(put_match_config),
        )
        .route("/v1/identity/match/preview", post(preview_match))
        .route("/v1/identity/match/scan", post(scan_matches))
        .route("/v1/identity/candidates", get(list_candidates))
        .route(
            "/v1/identity/settings",
            get(get_identity_settings).put(put_identity_settings),
        )
        .route(
            "/v1/identity/candidates/{id}/decision",
            post(decide_candidate),
        )
        .route("/v1/identity/labels", post(put_labels))
        .route("/v1/identity/match/quality", get(match_quality))
        .route("/v1/identity/match/fit", post(fit_match))
        .route("/v1/agents", get(list_agents).post(create_agent))
        .route("/v1/agents/{name}", axum::routing::delete(revoke_agent))
        .route("/v1/agents/{name}/rotate", post(rotate_agent))
        .route(
            "/v1/agents/enrolments",
            get(list_enrolments).post(create_enrolment),
        )
        .route(
            "/v1/agents/enrolments/{id}",
            axum::routing::delete(withdraw_enrolment),
        )
        .route("/v1/agent/enrol", post(agent_enrol))
        .route("/v1/agent/ping", post(agent_ping))
        .route("/v1/agent/rotate", post(agent_rotate))
        .route("/v1/pipelines/{name}/runs-on", put(set_runs_on))
        .route("/v1/agent/claim", post(agent_claim))
        .route("/v1/agent/jobs/{id}/heartbeat", post(agent_heartbeat))
        .route("/v1/agent/jobs/{id}/log", post(agent_log))
        .route("/v1/agent/jobs/{id}/complete", post(agent_complete))
        .route("/v1/secrets", get(list_secrets))
        .route("/v1/secrets/{name}", put(put_secret).delete(delete_secret))
        .route("/v1/accounts", get(list_accounts).post(create_account))
        .route("/v1/usage", get(usage))
        .route("/v1/quality/anomalies", get(list_anomalies))
        .route("/v1/quality/anomalies/{id}/ack", post(ack_anomaly))
        .route("/v1/usage/clients", get(usage_clients))
        .route("/v1/usage/export", get(usage_export))
        .route("/v1/fleet", get(fleet))
        .route("/v1/platform/settings", get(platform_settings))
        .route("/v1/convert", post(convert_files))
        .route("/v1/jobs", get(list_jobs))
        .route(
            "/v1/jobs/{name}",
            get(get_job).put(save_job).delete(delete_job),
        )
        .route("/v1/jobs/{name}/runs", post(start_job).get(list_job_runs))
        .route("/v1/jobs/{name}/pause", post(pause_job))
        .route("/v1/jobs/{name}/resume", post(resume_job))
        .route("/v1/job-runs/{id}", get(get_job_run))
        .route("/v1/pipelines/{name}/portable", get(portable_pipeline))
        .route("/v1/jobs/{name}/portable", get(portable_job))
        .route("/v1/appearance", get(get_appearance).put(put_appearance))
        .route("/v1/machines", get(list_machines))
        .route(
            "/v1/machines/{name}",
            put(add_machine).delete(revoke_machine),
        )
        .route("/v1/pipelines/{name}/sealed", post(seal_pipeline))
        .route("/v1/jobs/{name}/sealed", post(seal_job))
        .route("/v1/job-runs/{id}/{action}", post(job_run_action))
        .route("/v1/accounts/adopt", post(adopt_accounts))
        .route("/v1/accounts/{id}", get(get_account))
        .route("/v1/accounts/{id}/suspend", post(suspend_account))
        .route("/v1/accounts/{id}/resume", post(resume_account))
        .route("/v1/accounts/{id}/archive", post(archive_account))
        .route("/v1/accounts/{id}/limits", put(set_account_limits))
        .route(
            "/v1/accounts/{id}/identity",
            get(client_identity)
                .put(put_client_identity)
                .delete(delete_client_identity),
        )
        .route(
            "/v1/accounts/{id}/keys",
            get(list_customer_keys).post(create_customer_key),
        )
        .route(
            "/v1/accounts/{id}/keys/{key_id}",
            axum::routing::delete(revoke_customer_key),
        )
        .route(
            "/v1/accounts/{id}/scim",
            get(scim_status)
                .post(create_scim_token)
                .delete(delete_scim_token),
        )
        .route(
            "/scim/v2/{client}/ServiceProviderConfig",
            get(scim::service_provider_config),
        )
        .route(
            "/scim/v2/{client}/Users",
            get(scim::list_users).post(scim::create_user),
        )
        .route(
            "/scim/v2/{client}/Users/{id}",
            get(scim::get_user)
                .put(scim::replace_user)
                .patch(scim::patch_user)
                .delete(scim::delete_user),
        )
        .route(
            "/scim/v2/{client}/Groups",
            get(scim::list_groups).post(scim::create_group),
        )
        .route(
            "/scim/v2/{client}/Groups/{id}",
            get(scim::get_group)
                .put(scim::replace_group)
                .patch(scim::patch_group)
                .delete(scim::delete_group),
        )
        .route("/v1/customer-model", get(customer_model))
        .route("/v1/customers", get(customers))
        .route("/v1/customers/{id}", get(customer).put(put_customer))
        .route_layer(middleware::from_fn_with_state(state.clone(), guard))
        // The console's own files: no data, so no token; every call the page
        // makes to /v1 carries the signed-in user's.
        .route(
            "/console",
            get(|| async { console("text/html; charset=utf-8", CONSOLE_HTML) }),
        )
        .route(
            "/console/app.js",
            get(|| async { console("text/javascript; charset=utf-8", CONSOLE_JS) }),
        )
        .route(
            "/console/app.css",
            get(|| async { console("text/css; charset=utf-8", CONSOLE_CSS) }),
        )
        .route(
            "/console/themes.json",
            get(|| async { console("application/json", crate::appearance::THEMES_JSON) }),
        )
        .route("/console/fonts/{file}", get(console_font))
        .route("/console/brand/{file}", get(console_brand))
        .route("/console/oidc", get(console_oidc))
        .route("/console/oidc/token", post(console_oidc_token))
        .fallback(|| async {
            ApiError::from(
                Diagnostic::invalid("path", "no such route; see /v1/openapi.json")
                    .with_code("PLAT-API-404"),
            )
        })
        .with_state(state)
        .layer(middleware::from_fn_with_state(origins, cors));
    if docs { app.merge(docs_routes()) } else { app }
}

/// Whether the interactive API reference is on: `CDP_API_DOCS` set to `1`,
/// `true`, `on` or `yes`. Off by default; when off, `/docs` does not exist
/// and answers like any unknown path.
#[must_use]
pub fn api_docs_enabled() -> bool {
    std::env::var("CDP_API_DOCS").is_ok_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "on" | "yes"
        )
    })
}

const DOCS_HTML: &str = include_str!("docs/index.html");
const DOCS_BOOT_JS: &str = include_str!("docs/boot.js");
const DOCS_RAPIDOC_JS: &str = include_str!("docs/rapidoc.js");

/// The API reference page, its start-up script and the `RapiDoc` library. The
/// files hold no data, so they need no token: the page asks for one and sends
/// it with every call it makes, exactly as the console does.
fn docs_routes() -> Router {
    Router::new()
        .route(
            "/docs",
            get(|| async { console("text/html; charset=utf-8", DOCS_HTML) }),
        )
        .route(
            "/docs/boot.js",
            get(|| async { console("text/javascript; charset=utf-8", DOCS_BOOT_JS) }),
        )
        .route(
            "/docs/rapidoc.js",
            get(|| async { console("text/javascript; charset=utf-8", DOCS_RAPIDOC_JS) }),
        )
}

/// The origins that may call the event collection endpoint from a browser
/// (`CDP_CORS_ORIGINS`, comma-separated; `*` for any). Unset, no browser origin is allowed.
fn cors_origins() -> Vec<String> {
    std::env::var("CDP_CORS_ORIGINS")
        .unwrap_or_default()
        .split(',')
        .map(|o| o.trim().trim_end_matches('/').to_owned())
        .filter(|o| !o.is_empty())
        .collect()
}

/// Cross-origin access for event collection only (E19-3): a page sends events with a write
/// key, which can do nothing else. Every other path stays same-origin, so the console and the
/// admin API never answer a foreign page. The preflight is answered here, before any
/// authentication; a request from an origin that is not listed gets no CORS headers at all.
async fn cors(State(origins): State<Arc<Vec<String>>>, request: Request, next: Next) -> Response {
    let allowed = (request.uri().path() == "/v1/events")
        .then(|| {
            request
                .headers()
                .get(header::ORIGIN)
                .and_then(|o| o.to_str().ok())
                .filter(|o| origins.iter().any(|a| a == "*" || a == o))
                .map(str::to_owned)
        })
        .flatten();
    let preflight = request.method() == axum::http::Method::OPTIONS;
    let mut response = if preflight && allowed.is_some() {
        Response::builder()
            .status(StatusCode::NO_CONTENT)
            .header(header::ACCESS_CONTROL_ALLOW_METHODS, "POST, OPTIONS")
            .header(
                header::ACCESS_CONTROL_ALLOW_HEADERS,
                "authorization, content-type",
            )
            .header(header::ACCESS_CONTROL_MAX_AGE, "600")
            .body(axum::body::Body::empty())
            .unwrap_or_default()
    } else {
        next.run(request).await
    };
    if let Some(origin) = allowed {
        let headers = response.headers_mut();
        // Write keys travel in a header, not a cookie, so `*` needs no credentials mode.
        let shown = if origins.iter().any(|a| a == "*") {
            "*"
        } else {
            origin.as_str()
        };
        if let Ok(value) = header::HeaderValue::from_str(shown) {
            headers.insert(header::ACCESS_CONTROL_ALLOW_ORIGIN, value);
        }
        headers.insert(header::VARY, header::HeaderValue::from_static("Origin"));
        headers.insert(
            header::ACCESS_CONTROL_EXPOSE_HEADERS,
            header::HeaderValue::from_static("retry-after"),
        );
    }
    response
}

/// Takes events from the key's bucket: the shared one in the database, so replicas keep to one
/// budget per key, or this process's own when the scope is `process` or the database fails.
async fn take_rate(state: &Shared, key_id: &str, rate: f64, cost: f64) -> Result<(), u64> {
    if !state.local_limits {
        let id = key_id.to_owned();
        if let Ok(outcome) = with_control(state, move |c| c.take_rate(&id, rate, cost)).await {
            return outcome;
        }
    }
    take_events(state, key_id, rate, cost)
}

/// Compares in time independent of where the inputs differ.
fn same(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Who is calling: the shared token, or a verified OIDC access token.
async fn principal(state: &Shared, headers: &HeaderMap) -> Result<Principal, Diagnostic> {
    if state.token.is_none() && state.oidc.is_none() && state.metrics_token.is_none() {
        // No authentication configured: `serve` allows this on loopback only.
        return Ok(Principal {
            subject: "local".into(),
            role: Role::Admin,
            workspace: None,
            kinds: Vec::new(),
            customers: None,
        });
    }
    let presented = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .ok_or_else(|| {
            Diagnostic::invalid("authorization", "a bearer token is required")
                .with_code("PLAT-API-401")
        })?
        .to_owned();
    if let Some(token) = &state.token
        && same(presented.as_bytes(), token.as_bytes())
    {
        return Ok(Principal {
            subject: "token".into(),
            role: Role::Admin,
            workspace: None,
            kinds: Vec::new(),
            customers: None,
        });
    }
    if let Some(token) = &state.metrics_token
        && same(presented.as_bytes(), token.as_bytes())
    {
        return Ok(Principal {
            subject: "metrics".into(),
            role: Role::Scraper,
            workspace: None,
            kinds: Vec::new(),
            customers: None,
        });
    }
    if presented.starts_with(WRITE_KEY_PREFIX) {
        return write_key_principal(state, &presented).await;
    }
    if presented.starts_with(CUSTOMER_KEY_PREFIX) {
        return customer_key_principal(state, &presented).await;
    }
    if presented.starts_with(AGENT_KEY_PREFIX) {
        return agent_principal(state, &presented).await;
    }
    let claimed = crate::auth::claimed_issuer(&presented);
    let platform = state
        .oidc
        .clone()
        .filter(|o| claimed.is_none() || claimed.as_deref() == Some(o.issuer()));
    let mut refusal = Diagnostic::invalid("authorization", "the bearer token is not valid")
        .with_code("PLAT-API-401");
    if let Some(oidc) = platform {
        // Verifying may refetch the issuer's keys: a blocking call.
        let token = presented.clone();
        match blocking(move || Ok(oidc.verify(&token))).await {
            Ok(Ok(principal)) => return Ok(principal),
            Ok(Err(error)) => refusal = error,
            Err(error) => {
                return Err(error.0.into_iter().next().unwrap_or_else(|| {
                    Diagnostic::invalid("authorization", "the token could not be checked")
                        .with_code("PLAT-API-503")
                }));
            }
        }
    }
    // A token from a client's own provider (E37-4). A client's issuer is never the platform's,
    // so a token the platform's provider refused stays refused.
    if let Some(issuer) = claimed.filter(|i| state.oidc.as_ref().is_none_or(|o| o.issuer() != i)) {
        return client_token(state, &presented, &issuer, refusal).await;
    }
    Err(refusal)
}

/// A token from a client's own provider (E37-4), checked against its directory (E39-6).
async fn client_token(
    state: &Shared,
    presented: &str,
    issuer: &str,
    mut refusal: Diagnostic,
) -> Result<Principal, Diagnostic> {
    // When the clients' providers cannot be read, the token is simply not one we know.
    let idps = client_idps(state, issuer).await.unwrap_or_else(|error| {
        eprintln!("warning: clients' identity providers cannot be read: {error}");
        Vec::new()
    });
    for idp in idps {
        let token = presented.to_owned();
        let (oidc, identity) = (idp.oidc.clone(), idp.identity.clone());
        let checked = blocking(move || {
            Ok(oidc
                .verify_person(&token, &identity.name_claim)
                .map(|(name, role)| (name, role, oidc.roles_claim().to_owned())))
        })
        .await
        .map_err(|e| {
            e.0.into_iter().next().unwrap_or_else(|| {
                Diagnostic::invalid("authorization", "the token could not be checked")
                    .with_code("PLAT-API-503")
            })
        })?;
        match checked {
            Ok((name, role, claim)) => {
                return directory_check(state, &idp.identity, &name, role, &claim).await;
            }
            Err(error) => refusal = error,
        }
    }
    Err(refusal)
}

/// With SCIM on for the client (E39-6), its directory decides: the person must be provisioned
/// and active, and their SCIM groups, mapped through the client's role map, give the role
/// (engineer at most). A person in no SCIM group keeps the role their token's claim gives.
async fn directory_check(
    state: &Shared,
    identity: &control::client_identity::ClientIdentity,
    name: &str,
    token_role: Option<crate::auth::Role>,
    roles_claim: &str,
) -> Result<Principal, Diagnostic> {
    let workspace = identity.workspace.clone();
    let (ws, person) = (workspace.clone(), name.to_owned());
    let standing = with_control(state, move |c| c.scim_standing(&ws, &person))
        .await
        .map_err(|e| {
            e.0.into_iter().next().unwrap_or_else(|| {
                Diagnostic::invalid("authorization", "the token could not be checked")
                    .with_code("PLAT-API-503")
            })
        })?;
    let by_token = || crate::auth::client_principal(&workspace, name, token_role, roles_claim);
    match standing {
        None => by_token(),
        Some(control::scim::Standing::NotProvisioned) => Err(Diagnostic::invalid(
            "authorization",
            format!("{name} is not provisioned for {workspace}"),
        )
        .with_code("PLAT-API-401")),
        Some(control::scim::Standing::Inactive) => Err(Diagnostic::invalid(
            "authorization",
            format!("{name} is deactivated in {workspace}'s directory"),
        )
        .with_code("PLAT-API-401")),
        Some(control::scim::Standing::Active { groups }) if groups.is_empty() => by_token(),
        Some(control::scim::Standing::Active { groups }) => {
            let role = groups
                .iter()
                .filter_map(|g| {
                    if identity.role_map.is_empty() {
                        crate::auth::Role::parse(g)
                    } else {
                        identity
                            .role_map
                            .iter()
                            .find(|(from, _)| from == g)
                            .and_then(|(_, role)| crate::auth::Role::parse(role))
                    }
                })
                .max()
                .map(|r| r.min(crate::auth::Role::Engineer))
                .ok_or_else(|| {
                    Diagnostic::invalid(
                        "authorization",
                        format!("{name} is in no group that has a role in {workspace}"),
                    )
                    .with_code("PLAT-API-403")
                })?;
            crate::auth::client_principal(&workspace, name, Some(role), roles_claim)
        }
    }
}

/// The providers of the active clients whose tokens name `issuer`, discovered on first use and
/// kept until the client's identity changes (E37-4).
async fn client_idps(state: &Shared, issuer: &str) -> Result<Vec<ClientIdp>, Diagnostic> {
    let wanted = issuer.to_owned();
    let identities = with_control(state, move |c| {
        let mut active = Vec::new();
        for identity in c.client_identity_by_issuer(&wanted)? {
            if c.account(&identity.workspace)?
                .is_some_and(|a| a.status == control::accounts::Status::Active)
            {
                active.push(identity);
            }
        }
        Ok(active)
    })
    .await
    .map_err(|e| {
        e.0.into_iter().next().unwrap_or_else(|| {
            Diagnostic::invalid("authorization", "the token could not be checked")
                .with_code("PLAT-API-503")
        })
    })?;
    let mut ready = Vec::new();
    for identity in identities {
        let cached = state
            .client_idps
            .lock()
            .ok()
            .and_then(|m| m.get(&identity.workspace).cloned())
            .filter(|idp| idp.identity == identity);
        if let Some(idp) = cached {
            ready.push(idp);
            continue;
        }
        let config = crate::auth::OidcConfig::for_client(&identity);
        let login = identity
            .client_id
            .clone()
            .map(|client_id| crate::auth::LoginClient {
                client_id,
                client_secret: None,
                scope: "openid profile email".into(),
            });
        let discovered = blocking(move || {
            let oidc = Oidc::discover(config)?;
            Ok(match login {
                Some(login) => oidc.with_login(login)?,
                None => oidc,
            })
        })
        .await;
        match discovered {
            Ok(oidc) => {
                let idp = ClientIdp {
                    identity: identity.clone(),
                    oidc: Arc::new(oidc),
                };
                if let Ok(mut m) = state.client_idps.lock() {
                    m.insert(identity.workspace.clone(), idp.clone());
                }
                ready.push(idp);
            }
            // One client's unreachable provider does not stop another's.
            Err(error) => eprintln!(
                "warning: the identity provider of {} cannot be used: {}",
                identity.workspace,
                error.0.first().map(ToString::to_string).unwrap_or_default()
            ),
        }
    }
    Ok(ready)
}

#[path = "scim_api.rs"]
mod scim;

const WRITE_KEY_PREFIX: &str = "cdpw_";
/// Customer API keys (E36-18): a role inside one customer's workspace.
const CUSTOMER_KEY_PREFIX: &str = "cdpk_";
/// A client agent's token (E36-24): one customer's jobs, nothing else.
const AGENT_KEY_PREFIX: &str = "cdpa_";
/// A one-time enrolment token (E36-25): traded once for an agent token.
const ENROL_KEY_PREFIX: &str = "cdpe_";
/// How long a write key stays trusted without asking the database again.
const KEY_CACHE: Duration = Duration::from_secs(5);

fn hash_key(key: &str) -> String {
    use sha2::{Digest, Sha256};
    Sha256::digest(key.as_bytes())
        .iter()
        .fold(String::new(), |mut out, b| {
            let _ = write!(out, "{b:02x}");
            out
        })
}

async fn write_key_principal(state: &Shared, presented: &str) -> Result<Principal, Diagnostic> {
    let hash = hash_key(presented);
    let cached = state.keys.lock().ok().and_then(|keys| {
        keys.get(&hash)
            .filter(|(_, at)| at.elapsed() < KEY_CACHE)
            .map(|(k, _)| k.clone())
    });
    let key = if let Some(key) = cached {
        key
    } else {
        {
            let looked = with_control(state, {
                let hash = hash.clone();
                move |c| c.write_key_by_hash(&hash)
            })
            .await
            .map_err(|e| {
                e.0.into_iter().next().unwrap_or_else(|| {
                    Diagnostic::invalid("authorization", "the key could not be checked")
                        .with_code("PLAT-API-503")
                })
            })?;
            let Some(key) = looked else {
                if let Ok(mut keys) = state.keys.lock() {
                    keys.remove(&hash);
                }
                return Err(Diagnostic::invalid(
                    "authorization",
                    "the write key is not valid or was revoked",
                )
                .with_code("PLAT-API-401"));
            };
            if let Ok(mut keys) = state.keys.lock() {
                if keys.len() > 10_000 {
                    keys.clear();
                }
                keys.insert(hash, (key.clone(), Instant::now()));
            }
            key
        }
    };
    Ok(Principal {
        subject: format!("writekey:{}", key.id),
        role: Role::Collector,
        workspace: Some(key.workspace),
        kinds: key.kinds,
        customers: None,
    })
}

async fn agent_principal(state: &Shared, presented: &str) -> Result<Principal, Diagnostic> {
    let hash = hash_key(presented);
    let found = with_control(state, move |c| c.agent_by_hash(&hash))
        .await
        .map_err(|e| {
            e.0.into_iter().next().unwrap_or_else(|| {
                Diagnostic::invalid("authorization", "the agent token could not be checked")
                    .with_code("PLAT-API-503")
            })
        })?;
    let Some(agent) = found else {
        return Err(Diagnostic::invalid(
            "authorization",
            "the agent token is not valid, was revoked, or its customer is not active",
        )
        .with_code("PLAT-API-401"));
    };
    Ok(Principal {
        subject: format!("agent:{}", agent.id),
        role: Role::Agent,
        workspace: Some(agent.workspace.clone()),
        kinds: Vec::new(),
        customers: Some(vec![agent.workspace]),
    })
}

async fn customer_key_principal(state: &Shared, presented: &str) -> Result<Principal, Diagnostic> {
    let hash = hash_key(presented);
    let found = with_control(state, move |c| c.customer_key_by_hash(&hash))
        .await
        .map_err(|e| {
            e.0.into_iter().next().unwrap_or_else(|| {
                Diagnostic::invalid("authorization", "the key could not be checked")
                    .with_code("PLAT-API-503")
            })
        })?;
    let Some(key) = found else {
        return Err(Diagnostic::invalid(
            "authorization",
            "the customer key is not valid, was revoked, or its customer is not active",
        )
        .with_code("PLAT-API-401"));
    };
    let role = Role::parse(&key.role).ok_or_else(|| {
        Diagnostic::invalid("authorization", "the key has an unknown role")
            .with_code("PLAT-API-401")
    })?;
    Ok(Principal {
        subject: format!("customerkey:{}", key.id),
        role,
        workspace: Some(key.workspace.clone()),
        kinds: Vec::new(),
        customers: Some(vec![key.workspace]),
    })
}

/// Takes `cost` events from the key's bucket: the rate per second, with a
/// burst of two seconds. Returns how many seconds to wait when it is empty.
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss)] // a small positive number of seconds
fn take_events(state: &Shared, key_id: &str, rate: f64, cost: f64) -> Result<(), u64> {
    let capacity = rate * 2.0;
    let now = Instant::now();
    let Ok(mut buckets) = state.buckets.lock() else {
        return Ok(());
    };
    if buckets.len() > 10_000 {
        buckets.clear();
    }
    let entry = buckets.entry(key_id.to_owned()).or_insert((capacity, now));
    let refilled = (entry.0 + now.duration_since(entry.1).as_secs_f64() * rate).min(capacity);
    // A batch larger than the burst can never fit; it is refused by the batch size cap anyway.
    if refilled >= cost.min(capacity) {
        *entry = (refilled - cost.min(capacity), now);
        Ok(())
    } else {
        *entry = (refilled, now);
        let wait = ((cost.min(capacity) - refilled) / rate).ceil();
        Err(if wait < 1.0 { 1 } else { wait as u64 })
    }
}

fn audit_entry(
    principal: Option<&Principal>,
    action: &str,
    resource: &str,
    outcome: AuditOutcome,
    detail: Option<String>,
) -> AuditEntry {
    AuditEntry {
        actor: principal.map_or_else(|| "anonymous".to_owned(), |p| p.subject.clone()),
        role: principal.map(|p| p.role.as_str().to_owned()),
        action: action.to_owned(),
        resource: resource.to_owned(),
        outcome,
        detail,
        source: "api".to_owned(),
    }
}

/// Writes an entry; reports (but does not fail on) an outcome that cannot be written.
async fn record(state: &Shared, workspace: &str, entry: AuditEntry) -> Result<(), ApiError> {
    let workspace = workspace.to_owned();
    with_control(state, move |c| c.audit_in(&workspace, &entry))
        .await
        .map(|_| ())
}

/// Authenticates, authorises and audits every routed request.
#[allow(clippy::too_many_lines)]
async fn guard(
    State(state): State<Shared>,
    matched: MatchedPath,
    mut request: Request,
    next: Next,
) -> Response {
    let method = request.method().as_str().to_ascii_lowercase();
    let Some(route) = ROUTES
        .iter()
        .find(|r| r.method == method && r.path == matched.as_str())
    else {
        // Every routed path is in ROUTES (tested); refuse rather than guess.
        return ApiError::from(
            Diagnostic::invalid("path", "route has no permission").with_code("PLAT-API-500"),
        )
        .into_response();
    };
    if route.permission == Permission::Public {
        return next.run(request).await;
    }
    let resource = request.uri().path().to_owned();
    let action = route.action.unwrap_or("request");
    let ws = named_workspace(None, request.uri().query()).unwrap_or_else(|| "default".to_owned());
    let address = request
        .extensions()
        .get::<axum::extract::ConnectInfo<std::net::SocketAddr>>()
        .map(|c| c.0.ip().to_string());
    let principal = match principal(&state, request.headers()).await {
        Ok(principal) if principal.role.allows(route.permission) => principal,
        Ok(principal) => {
            let refusal = Diagnostic::invalid(
                "authorization",
                format!(
                    "{} is {} and {} {} needs {}",
                    principal.subject,
                    principal.role.as_str(),
                    method.to_uppercase(),
                    route.path,
                    route.permission.least_role().map_or("", Role::as_str)
                ),
            )
            .with_code("PLAT-API-403");
            return refuse(&state, &ws, Some(&principal), action, &resource, refusal).await;
        }
        Err(refusal) => {
            // An address that keeps failing to sign in gets 429 and is no longer written to the
            // audit log, so a flood of bad tokens cannot fill it (E37-6). A good token from the
            // same address still works: behind a proxy, every caller shares one address.
            if let (Some(address), Some(limit)) = (&address, state.limits.failures)
                && let Err(wait) =
                    take_limited(&state, &state.failures, &format!("addr:{address}"), limit).await
            {
                return too_many(
                    format!("too many failed sign-ins from this address: retry in {wait} s"),
                    wait,
                );
            }
            return refuse(&state, &ws, None, action, &resource, refusal).await;
        }
    };
    // Each caller has its own budget of requests (E37-6). Write keys have their own event rate,
    // and agents are bounded by their concurrency, so neither is counted here.
    if let Some(limit) = state.limits.caller
        && route.permission != Permission::AgentWork
        && !principal.subject.starts_with("writekey:")
        && let Err(wait) = take_limited(
            &state,
            &state.callers,
            &format!("caller:{}", principal.subject),
            limit,
        )
        .await
    {
        return too_many(
            format!(
                "{} made more than {} requests a second: retry in {wait} s",
                principal.subject, limit.0
            ),
            wait,
        );
    }
    let ws = named_workspace(Some(&principal), request.uri().query())
        .unwrap_or_else(|| "default".to_owned());
    // A key tied to one customer works in that customer when the request names none: the route
    // would otherwise fall back to the default customer.
    if let Some(own) = &principal.workspace
        && named_workspace(None, request.uri().query()).is_none()
    {
        let uri = request.uri().clone();
        let query = uri.query().map_or_else(
            || format!("workspace={own}"),
            |q| format!("{q}&workspace={own}"),
        );
        let mut parts = uri.into_parts();
        if let Ok(pq) = format!(
            "{}?{query}",
            parts.path_and_query.as_ref().map_or("/", |p| p.path())
        )
        .parse()
        {
            parts.path_and_query = Some(pq);
            if let Ok(rewritten) = axum::http::Uri::from_parts(parts) {
                *request.uri_mut() = rewritten;
            }
        }
    }
    // A caller limited to some customers works only in those (E36-5); account management is for
    // platform admins, who are not limited.
    let platform_route = matched.as_str().starts_with("/v1/accounts");
    // `/v1/me` names no customer: the console asks it to learn which ones to offer.
    let allowed = matched.as_str() == "/v1/me"
        || (principal.may_use(&ws) && !(platform_route && principal.customers.is_some()));
    if !allowed {
        let refusal = Diagnostic::invalid(
            "workspace",
            format!("{} may not work in the workspace {ws}", principal.subject),
        )
        .with_code("PLAT-ACCT-005");
        return refuse(&state, &ws, Some(&principal), action, &resource, refusal).await;
    }
    if state.require_accounts
        && !matched.as_str().starts_with("/v1/accounts")
        && let Some(refusal) = workspace_refusal(&state, &principal, request.uri().query()).await
    {
        return refuse(&state, &ws, Some(&principal), action, &resource, refusal).await;
    }
    if route.action.is_some() {
        let intent = audit_entry(
            Some(&principal),
            action,
            &resource,
            AuditOutcome::Allowed,
            None,
        );
        if let Err(error) = record(&state, &ws, intent).await {
            // Never act without a record of it.
            return error.into_response();
        }
    }
    request.extensions_mut().insert(principal.clone());
    let response = next.run(request).await;
    if route.action.is_some() {
        let outcome = if response.status().is_success() {
            AuditOutcome::Succeeded
        } else {
            AuditOutcome::Failed
        };
        let detail = response
            .extensions()
            .get::<AuditDetail>()
            .map_or_else(|| response.status().as_str().to_owned(), |d| d.0.clone());
        let entry = audit_entry(Some(&principal), action, &resource, outcome, Some(detail));
        if let Err(error) = record(&state, &ws, entry).await {
            eprintln!(
                "warning: {action} on {resource} ran but its outcome was not audited: {}",
                error.0.first().map(ToString::to_string).unwrap_or_default()
            );
        }
    }
    response
}

/// Audits a refused request and answers it.
async fn refuse(
    state: &Shared,
    workspace: &str,
    principal: Option<&Principal>,
    action: &str,
    resource: &str,
    refusal: Diagnostic,
) -> Response {
    let entry = audit_entry(
        principal,
        action,
        resource,
        AuditOutcome::Denied,
        Some(refusal.code.clone()),
    );
    if let Err(error) = record(state, workspace, entry).await {
        eprintln!(
            "warning: a refused request to {resource} was not audited: {}",
            error.0.first().map(ToString::to_string).unwrap_or_default()
        );
    }
    ApiError::from(refusal).into_response()
}

#[derive(serde::Deserialize)]
struct DatasetParams {
    search: Option<String>,
    owner: Option<String>,
    tag: Option<String>,
    classification: Option<String>,
    limit: Option<i64>,
    workspace: Option<String>,
}

async fn datasets(State(state): State<Shared>, Query(params): Query<DatasetParams>) -> ApiResult {
    let query = control::catalog::DatasetQuery {
        search: params.search,
        owner: params.owner,
        tag: params.tag,
        classification: params.classification,
        workspace: Some(workspace(params.workspace)),
        limit: params.limit.unwrap_or(100).clamp(1, MAX_LIMIT),
    };
    let list = with_control(&state, move |c| c.datasets(&query)).await?;
    Ok(ok(list.iter().map(views::dataset).collect()))
}

/// A dataset of another customer's workspace is answered as if it did not exist.
fn dataset_visible(c: &mut control::Control, id: i64, workspace: &str) -> Result<(), Diagnostic> {
    if c.dataset_in_workspace(id, workspace)? {
        Ok(())
    } else {
        Err(
            Diagnostic::invalid("dataset", format!("there is no dataset {id}"))
                .with_code("PLAT-CTL-005"),
        )
    }
}

async fn dataset(
    State(state): State<Shared>,
    Path(id): Path<i64>,
    Query(scope): Query<Scope>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    Ok(ok(with_control(&state, move |c| {
        dataset_visible(c, id, &ws)?;
        views::dataset_detail(c, id)
    })
    .await?))
}

#[derive(serde::Deserialize)]
struct LineageParams {
    depth: Option<i32>,
    workspace: Option<String>,
}

async fn lineage(
    State(state): State<Shared>,
    Path(id): Path<i64>,
    Query(params): Query<LineageParams>,
) -> ApiResult {
    let depth = params.depth.unwrap_or(3);
    let ws = workspace(params.workspace);
    let graph = with_control(&state, move |c| {
        dataset_visible(c, id, &ws)?;
        c.lineage(id, depth)
    })
    .await?;
    Ok(ok(views::graph(&graph)))
}

/// The datasets a pipeline reads and writes (E13-2).
async fn pipeline_lineage(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let name = control::pipeline_key(&workspace(scope.workspace), &name);
    let graph = with_control(&state, move |c| c.pipeline_lineage(&name)).await?;
    Ok(ok(views::graph(&graph)))
}

#[derive(serde::Deserialize)]
struct DiffParams {
    workspace: Option<String>,
    from: i32,
    to: i32,
}

/// The most lines of a version the diff compares.
const MAX_DIFF_LINES: usize = 3000;

/// A line diff of two lists of lines: (marker, line), marker one of ' ', '+', '-'.
fn line_diff(old: &[&str], new: &[&str]) -> Vec<(char, String)> {
    // Longest common subsequence by dynamic programming over the lines.
    let (rows, cols) = (old.len(), new.len());
    let mut table = vec![vec![0_u16; cols + 1]; rows + 1];
    for r in (0..rows).rev() {
        for c in (0..cols).rev() {
            table[r][c] = if old[r] == new[c] {
                table[r + 1][c + 1] + 1
            } else {
                table[r + 1][c].max(table[r][c + 1])
            };
        }
    }
    let (mut r, mut c) = (0, 0);
    let mut out = Vec::new();
    while r < rows && c < cols {
        if old[r] == new[c] {
            out.push((' ', old[r].to_owned()));
            r += 1;
            c += 1;
        } else if table[r + 1][c] >= table[r][c + 1] {
            out.push(('-', old[r].to_owned()));
            r += 1;
        } else {
            out.push(('+', new[c].to_owned()));
            c += 1;
        }
    }
    out.extend(old[r..].iter().map(|l| ('-', (*l).to_owned())));
    out.extend(new[c..].iter().map(|l| ('+', (*l).to_owned())));
    out
}

/// What changed between two registered versions of a pipeline's document (E13-2).
async fn pipeline_diff(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<DiffParams>,
) -> ApiResult {
    let (from, to) = (params.from, params.to);
    let name = control::pipeline_key(&workspace(params.workspace), &name);
    let (a, b) = with_control(&state, move |c| {
        Ok((c.version(&name, from)?, c.version(&name, to)?))
    })
    .await?;
    let (la, lb): (Vec<&str>, Vec<&str>) = (a.yaml.lines().collect(), b.yaml.lines().collect());
    if la.len() > MAX_DIFF_LINES || lb.len() > MAX_DIFF_LINES {
        return Err(ApiError::from(
            Diagnostic::invalid(
                "diff",
                format!("a version longer than {MAX_DIFF_LINES} lines is not compared"),
            )
            .with_code("PLAT-API-501"),
        ));
    }
    let changes = line_diff(&la, &lb);
    let added = changes.iter().filter(|(m, _)| *m == '+').count();
    let removed = changes.iter().filter(|(m, _)| *m == '-').count();
    Ok(ok(json!({
        "from": from, "to": to, "added": added, "removed": removed,
        "changes": changes.iter().map(|(m, l)| json!({ "op": m.to_string(), "line": l })).collect::<Vec<_>>(),
    })))
}

#[derive(serde::Deserialize)]
struct CustomerParams {
    workspace: Option<String>,
    limit: Option<i64>,
    /// Look-back period of the privacy report (E30-7).
    days: Option<i64>,
    after: Option<String>,
    /// The reason for seeing personal data unmasked (admin only, audited).
    reveal: Option<String>,
    /// Saved-search list filters (E23-3).
    folder: Option<String>,
    tag: Option<String>,
    /// Evaluate every profile instead of only those written since the last pass.
    full: Option<bool>,
    /// The consent purpose a change feed is read for (E29-2).
    purpose: Option<String>,
    /// The attributes a change feed keeps, comma separated.
    fields: Option<String>,
    /// The group key whose members are listed (E33-1).
    key: Option<String>,
}

fn workspace(param: Option<String>) -> String {
    param.unwrap_or_else(|| "default".to_owned())
}

const ACCOUNT_CACHE: Duration = Duration::from_secs(3);

/// The status of an account, from the cache or the database. `None`: there is no such account.
async fn account_status(
    state: &Shared,
    id: &str,
) -> Result<Option<control::accounts::Status>, ApiError> {
    if let Some(found) = state
        .accounts
        .lock()
        .ok()
        .and_then(|cache| cache.get(id).copied())
        .filter(|(_, at)| at.elapsed() < ACCOUNT_CACHE)
    {
        return Ok(found.0);
    }
    let name = id.to_owned();
    let status = with_control(state, move |c| Ok(c.account(&name)?.map(|a| a.status))).await?;
    if let Ok(mut cache) = state.accounts.lock() {
        cache.insert(id.to_owned(), (status, Instant::now()));
    }
    Ok(status)
}

/// The workspace a request names: its `workspace` query parameter, or a write key's own.
fn named_workspace(principal: Option<&Principal>, query: Option<&str>) -> Option<String> {
    let from_query = query.and_then(|q| {
        q.split('&')
            .find_map(|pair| pair.strip_prefix("workspace="))
            .map(str::to_owned)
    });
    from_query.or_else(|| principal.and_then(|p| p.workspace.clone()))
}

/// A refusal when the request names a workspace that no active customer account owns.
/// A request that names none is left to the route (it uses the default account).
async fn workspace_refusal(
    state: &Shared,
    principal: &Principal,
    query: Option<&str>,
) -> Option<Diagnostic> {
    let name = named_workspace(Some(principal), query)?;
    let refusal = |message: String| {
        Some(Diagnostic::invalid("workspace", message).with_code("PLAT-ACCT-002"))
    };
    match account_status(state, &name).await {
        Ok(Some(control::accounts::Status::Active)) => None,
        Ok(Some(status)) => refusal(format!(
            "the customer account {name} is {}",
            status.as_str()
        )),
        Ok(None) => refusal(format!("no customer account owns the workspace {name}")),
        Err(error) => error.0.into_iter().next(),
    }
}

#[derive(serde::Deserialize)]
struct AccountBody {
    id: Option<String>,
    name: Option<String>,
}

async fn list_accounts(State(state): State<Shared>) -> ApiResult {
    let (rows, usage) = with_control(&state, |c| Ok((c.accounts()?, c.account_usage()?))).await?;
    Ok(ok(Value::Array(
        rows.iter()
            .map(|a| {
                let mut view = a.view();
                let u = usage.get(&a.id).cloned().unwrap_or_default();
                view["usage"] = json!({
                    "pipelines": u.pipelines, "runs_24h": u.runs_24h, "failed_24h": u.failed_24h,
                    "running": u.running, "agents": u.agents,
                    "queued": u.queued, "rows_24h": u.rows_24h,
                });
                view
            })
            .collect(),
    )))
}

/// The platform's workers, every client's agents and the queue (E36-27).
async fn fleet(State(state): State<Shared>) -> ApiResult {
    Ok(ok(with_control(&state, Control::fleet).await?))
}

/// What this installation is set up with, by presence only: no address that holds a
/// credential, no token and no secret value is shown (E36-27).
async fn platform_settings(State(state): State<Shared>) -> ApiResult {
    let isolation = with_control(&state, Control::isolation_enforced).await?;
    let present = |name: &str| std::env::var(name).is_ok_and(|v| !v.trim().is_empty());
    let vault_host = std::env::var("VAULT_ADDR").ok().and_then(|a| {
        a.split("://")
            .nth(1)
            .map(|rest| rest.split(['/', '@']).next().unwrap_or("").to_owned())
            .filter(|h| !h.is_empty())
    });
    let oidc = state.oidc.as_ref().and_then(|o| o.login_start());
    let channels = crate::notify::activity_channels();
    Ok(ok(json!({
        "version": env!("CARGO_PKG_VERSION"),
        "control_database": { "ready": true, "isolation_enforced": isolation },
        "secret_store": {
            "configured": vault_host.is_some(),
            "kind": vault_host.as_ref().map(|_| "OpenBao or Vault (KV v2)"),
            "host": vault_host,
            "writes_enabled": present("CDP_SECRETS_WRITE_TOKEN") || present("CDP_SECRETS_WRITE_TOKEN_FILE"),
        },
        "sign_in": {
            "organisation_accounts": oidc.is_some(),
            "authorization_endpoint": oidc.map(|(endpoint, _, _)| endpoint),
            "api_token_set": present("CDP_API_TOKEN"),
        },
        "notifications": {
            "webhook": channels.contains(&crate::notify::CHANNEL_WEBHOOK),
            "email": channels.contains(&crate::notify::CHANNEL_EMAIL),
        },
        "approvals": { "second_approver_required": present("CDP_REQUIRE_SECOND_APPROVER") },
        "customer_accounts_required": present("CDP_CUSTOMER_ACCOUNTS"),
    })))
}

// --- Jobs (E36-28) ------------------------------------------------------------------------------

async fn list_jobs(State(state): State<Shared>, Query(scope): Query<Scope>) -> ApiResult {
    let ws = workspace(scope.workspace);
    Ok(ok(Value::Array(
        with_control(&state, move |c| c.job_defs(&ws)).await?,
    )))
}

async fn get_job(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    Ok(ok(
        with_control(&state, move |c| c.job_def(&ws, &name)).await?
    ))
}

/// Creates or replaces a job: `{description, stages: [["a"], ["b", "c"], ["d"]], schedule: {cron, timezone}}`.
async fn save_job(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-JOB-001")?;
    let spec = control::job_defs::JobSpec::parse(&document)?;
    let ws = workspace(scope.workspace);
    let by = principal.subject;
    Ok(ok(with_control(&state, move |c| {
        c.save_job(&ws, &name, &spec, &by)
    })
    .await?))
}

async fn delete_job(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    with_control(&state, move |c| c.delete_job(&ws, &name)).await?;
    Ok(ok(json!({ "deleted": true })))
}

/// Starts a job; `{"from_stage": n}` (counted from 0) starts it part-way.
async fn start_job(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
    body: String,
) -> ApiResult {
    let from = if body.trim().is_empty() {
        0
    } else {
        body_json(&body, "PLAT-JOB-001")?["from_stage"]
            .as_u64()
            .and_then(|n| usize::try_from(n).ok())
            .unwrap_or(0)
    };
    let ws = workspace(scope.workspace);
    let by = principal.subject;
    Ok(ok(with_control(&state, move |c| {
        c.start_job(&ws, &name, from, "trigger", &by)
    })
    .await?))
}

async fn list_job_runs(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    Ok(ok(Value::Array(
        with_control(&state, move |c| c.job_runs(&ws, &name, 50)).await?,
    )))
}

async fn pause_job(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    Ok(ok(with_control(&state, move |c| {
        c.set_job_enabled(&ws, &name, false)
    })
    .await?))
}

async fn resume_job(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    Ok(ok(with_control(&state, move |c| {
        c.set_job_enabled(&ws, &name, true)
    })
    .await?))
}

async fn get_job_run(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(id): Path<i64>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    Ok(ok(with_control(&state, move |c| c.job_run(&ws, id)).await?))
}

/// `cancel` stops a running job run; `resume` starts a failed one again from its failed stage.
async fn job_run_action(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    Path((id, action)): Path<(i64, String)>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    let by = principal.subject;
    Ok(ok(with_control(&state, move |c| match action.as_str() {
        "cancel" => c.cancel_job_run(&ws, id),
        "resume" => c.resume_job_run(&ws, id, &by),
        _ => Err(
            Diagnostic::invalid("action", "the action is cancel or resume")
                .with_code("PLAT-JOB-001"),
        ),
    })
    .await?))
}

/// A Kettle job (`.kjb`) converts to pipelines whose `schedule.depends_on` gives their order.
/// That order becomes a job (E36-28): stages in dependency order, the job's schedule taken from
/// the pipelines', and each pipeline's own schedule removed so it runs only as part of the job.
/// Pipelines with no dependencies between them are returned as they are, with no job.
fn kettle_as_job(
    converted: Vec<(String, String, String)>,
    name: Option<String>,
) -> (Vec<Value>, Value) {
    let docs: Vec<(String, String, String, Option<serde_yaml_ng::Value>)> = converted
        .into_iter()
        .map(|(n, f, y)| {
            let doc = serde_yaml_ng::from_str(&y).ok();
            (n, f, y, doc)
        })
        .collect();
    let deps = |doc: &Option<serde_yaml_ng::Value>| -> Vec<String> {
        doc.as_ref()
            .and_then(|d| {
                d.get("spec")?
                    .get("schedule")?
                    .get("depends_on")?
                    .as_sequence()
                    .cloned()
            })
            .unwrap_or_default()
            .iter()
            .filter_map(|v| v.as_str().map(str::to_owned))
            .collect()
    };
    let plain = |docs: &[(String, String, String, Option<serde_yaml_ng::Value>)]| {
        docs.iter()
            .map(|(n, f, y, _)| json!({"name": n, "file": f, "yaml": y}))
            .collect::<Vec<_>>()
    };
    let names: Vec<String> = docs.iter().map(|d| d.0.clone()).collect();
    if name.is_none() || !docs.iter().any(|d| !deps(&d.3).is_empty()) {
        return (plain(&docs), Value::Null);
    }
    // Layer by dependency: a pipeline goes in the first stage after every pipeline it needs.
    let mut stage_of: std::collections::BTreeMap<String, usize> = std::collections::BTreeMap::new();
    for _ in 0..=docs.len() {
        for d in &docs {
            let needs: Vec<String> = deps(&d.3)
                .into_iter()
                .filter(|x| names.contains(x))
                .collect();
            if needs.iter().all(|x| stage_of.contains_key(x)) {
                let at = needs.iter().map(|x| stage_of[x] + 1).max().unwrap_or(0);
                stage_of.insert(d.0.clone(), at);
            }
        }
    }
    if stage_of.len() != docs.len() {
        return (plain(&docs), Value::Null); // a cycle: leave it to the person
    }
    let count = stage_of.values().max().map_or(0, |m| m + 1);
    let mut stages = vec![Vec::new(); count];
    for d in &docs {
        stages[stage_of[&d.0]].push(d.0.clone());
    }
    let mut schedule = Value::Null;
    let pipelines = docs
        .iter()
        .map(|(n, f, y, doc)| {
            let Some(mut doc) = doc.clone() else {
                return json!({"name": n, "file": f, "yaml": y});
            };
            if let Some(spec) = doc.get_mut("spec").and_then(serde_yaml_ng::Value::as_mapping_mut) {
                if let Some(sc) = spec.remove("schedule")
                    && schedule.is_null()
                {
                    schedule = json!({
                        "cron": sc.get("cron").and_then(serde_yaml_ng::Value::as_str),
                        "timezone": sc.get("timezone").and_then(serde_yaml_ng::Value::as_str).unwrap_or("UTC"),
                    });
                }
                if spec.get("lifecycle").and_then(serde_yaml_ng::Value::as_str) == Some("scheduled") {
                    spec.insert("lifecycle".into(), "one_time".into());
                }
            }
            let yaml = serde_yaml_ng::to_string(&doc).unwrap_or_else(|_| y.clone());
            json!({"name": n, "file": f, "yaml": yaml})
        })
        .collect();
    (
        pipelines,
        json!({ "name": name, "stages": stages, "schedule": schedule }),
    )
}

/// A pipeline's current version with each `ref` replaced by the connection it names, in the
/// client's own workspace. Its secrets stay references.
fn portable_document(
    c: &mut Control,
    ws: &str,
    name: &str,
) -> Result<(String, i32, String), Vec<Diagnostic>> {
    let key = control::pipeline_key(ws, name);
    let row = c.pipeline(&key).map_err(|e| vec![e])?;
    let version = c.version(&key, row.version).map_err(|e| vec![e])?;
    let yaml = crate::refs::expand(c, ws, &version.yaml)?;
    Ok((yaml, row.version, row.hash))
}

/// A pipeline to run on a machine of the client's own with `pipeline-cli run <file>`.
async fn portable_pipeline(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    let file = format!("{name}.yaml");
    let (yaml, version, hash) =
        with_control_many(&state, move |c| portable_document(c, &ws, &name)).await?;
    let secrets = crate::bundle::secret_references(&yaml);
    let text = format!(
        "# A Zorvek pipeline, version {version}: run it with `pipeline-cli run {file}`.\n# Secrets are references, read on the machine that runs it: {}.\n{yaml}",
        if secrets.is_empty() {
            "none".to_owned()
        } else {
            secrets.join(", ")
        }
    );
    Ok(ok(
        json!({ "file": file, "version": version, "hash": hash, "secrets": secrets, "yaml": text }),
    ))
}

/// A job's stages and each pipeline's portable document.
fn job_bundle(
    c: &mut Control,
    ws: &str,
    name: &str,
) -> Result<crate::bundle::JobBundle, Vec<Diagnostic>> {
    let job = c.job_def(ws, name).map_err(|e| vec![e])?;
    let stages: Vec<Vec<String>> =
        serde_json::from_value(job["stages"].clone()).unwrap_or_default();
    let mut pipelines = std::collections::BTreeMap::new();
    for p in stages.iter().flatten() {
        pipelines.insert(p.clone(), portable_document(c, ws, p)?.0);
    }
    Ok(crate::bundle::JobBundle {
        name: name.to_owned(),
        stages,
        pipelines,
    })
}

/// A client's machines, revoked ones included.
async fn list_machines(State(state): State<Shared>, Query(scope): Query<Scope>) -> ApiResult {
    let ws = workspace(scope.workspace);
    let found = with_control(&state, {
        let ws = ws.clone();
        move |c| c.machines(&ws)
    })
    .await?;
    Ok(ok(json!({ "workspace": ws, "machines": found })))
}

/// Adds a machine by its public key: `{"public_key": "zvk1:...", "description": "..."}`.
async fn add_machine(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-MACH-001")?;
    let text = document["public_key"]
        .as_str()
        .unwrap_or_default()
        .trim()
        .to_owned();
    let public = crate::sealed::parse_public(&text)?;
    let fingerprint = crate::sealed::fingerprint(&public);
    let description = document["description"].as_str().map(str::to_owned);
    let ws = workspace(scope.workspace);
    let detail = format!("{ws}: machine {name} key {fingerprint}");
    let by = principal.subject;
    let saved = with_control(&state, move |c| {
        c.save_machine(&ws, &name, &text, &fingerprint, description.as_deref(), &by)
    })
    .await?;
    Ok(with_detail(ok(saved), detail))
}

/// Revokes a machine: no new sealed download is made for it.
async fn revoke_machine(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    let detail = format!("{ws}: machine {name} revoked");
    let by = principal.subject;
    let done = with_control(&state, move |c| c.revoke_machine(&ws, &name, &by)).await?;
    Ok(with_detail(
        ok(
            json!({ "machine": done, "note": "Files already sealed for this machine stay readable on it until they expire: rotate the secrets they hold." }),
        ),
        detail,
    ))
}

async fn seal_pipeline(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
    body: String,
) -> ApiResult {
    seal_download(
        state,
        principal,
        workspace(scope.workspace),
        "pipeline",
        name,
        body,
    )
    .await
}

async fn seal_job(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
    body: String,
) -> ApiResult {
    seal_download(
        state,
        principal,
        workspace(scope.workspace),
        "job",
        name,
        body,
    )
    .await
}

/// Seals a pipeline or a job for one of the client's machines: `{"machine": "...", "days": 7}`.
/// The document is built here; the secret values are read and the file encrypted by the seal
/// service, so this process never holds a value.
async fn seal_download(
    state: Shared,
    principal: Principal,
    ws: String,
    kind: &'static str,
    name: String,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-SEAL-005")?;
    let bad = |m: &str| {
        ApiError::from(Diagnostic::invalid("seal", m.to_owned()).with_code("PLAT-SEAL-005"))
    };
    let machine = document["machine"].as_str().unwrap_or_default().to_owned();
    if machine.is_empty() {
        return Err(bad("name the machine to seal it for"));
    }
    let days = match &document["days"] {
        Value::Null => crate::sealed::DEFAULT_DAYS,
        v => v.as_i64().ok_or_else(|| bad("days is a whole number"))?,
    };
    if !(1..=crate::sealed::MAX_DAYS).contains(&days) {
        return Err(bad("a sealed download lasts 1 to 90 days"));
    }
    let (doc, version, hash, row) = with_control_many(&state, {
        let (ws, name, machine) = (ws.clone(), name.clone(), machine.clone());
        move |c| {
            let row = c.machine(&ws, &machine).map_err(|e| vec![e])?;
            if row["state"] != "active" {
                return Err(vec![
                    Diagnostic::invalid(
                        "machine",
                        format!("machine {machine} is revoked: add it again with a new key"),
                    )
                    .with_code("PLAT-MACH-002"),
                ]);
            }
            let (doc, version, hash) = if kind == "pipeline" {
                let (yaml, version, hash) = portable_document(c, &ws, &name)?;
                (yaml, Some(i64::from(version)), Some(hash))
            } else {
                (
                    crate::bundle::write(&job_bundle(c, &ws, &name)?).map_err(|e| vec![e])?,
                    None,
                    None,
                )
            };
            Ok((doc, version, hash, row))
        }
    })
    .await?;
    // The seal service checks this too; checking here gives the clearer answer first.
    crate::secret_scope::check(&ws, &doc, &std::collections::BTreeMap::new())?;
    let expires = (chrono::Utc::now() + chrono::Duration::days(days))
        .to_rfc3339_opts(chrono::SecondsFormat::Secs, true);
    let request = json!({
        "workspace": ws, "kind": kind, "name": name, "version": version, "hash": hash,
        "machine": machine, "public_key": row["public_key"], "document": doc,
        "expires_at": expires, "sealed_by": principal.subject,
    });
    let sealed =
        blocking(move || crate::sealer::request_seal(&request).map_err(ApiError::from)).await?;
    let secrets: Vec<String> = sealed["secrets"]
        .as_array()
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    with_control(&state, {
        let (ws, machine) = (ws.clone(), machine.clone());
        move |c| c.note_sealed(&ws, &machine)
    })
    .await?;
    let detail = format!(
        "{ws}: {kind} {name}{} for machine {machine} ({}) until {expires}; secrets: {}",
        version.map(|v| format!(" version {v}")).unwrap_or_default(),
        row["fingerprint"].as_str().unwrap_or(""),
        if secrets.is_empty() {
            "none".to_owned()
        } else {
            secrets.join(", ")
        }
    );
    let file = if kind == "pipeline" {
        format!("{name}.{machine}.sealed")
    } else {
        format!("{name}.job.{machine}.sealed")
    };
    Ok(with_detail(
        ok(json!({
            "file": file, "machine": machine, "fingerprint": row["fingerprint"], "version": version,
            "expires_at": expires, "secrets": secrets, "sealed": sealed["file"],
        })),
        detail,
    ))
}

/// A whole job as one file: its stages and each pipeline's portable document.
async fn portable_job(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    let job_name = name.clone();
    let bundle = with_control_many(&state, move |c| job_bundle(c, &ws, &job_name)).await?;
    let text = crate::bundle::write(&bundle)?;
    let secrets = crate::bundle::secret_references(&text);
    Ok(ok(
        json!({ "file": format!("{name}.job.yaml"), "secrets": secrets, "yaml": text, "pipelines": bundle.pipelines.len() }),
    ))
}

/// The most files one conversion takes.
const MAX_CONVERT_FILES: usize = 50;

/// Turns uploaded Kettle (`.ktr`, `.kjb`) or Talend (`.item`) files into pipeline documents.
/// The body is `{"kind": "kettle"|"talend", "files": [{"name", "text"}], "timezone"}`. Nothing
/// is registered: the console shows each document and its findings, and registers what the
/// person keeps.
async fn convert_files(body: String) -> ApiResult {
    let document = body_json(&body, "PLAT-CNV-001")?;
    let bad = |m: &str| ApiError::from(Diagnostic::invalid("convert", m).with_code("PLAT-CNV-001"));
    let kind = document["kind"].as_str().unwrap_or("").to_owned();
    let files: Vec<(String, String)> = document["files"]
        .as_array()
        .ok_or_else(|| bad("give files: [{name, text}]"))?
        .iter()
        .map(|f| {
            Some((
                f["name"]
                    .as_str()?
                    .chars()
                    .filter(|c| !matches!(c, '/' | '\\'))
                    .collect(),
                f["text"].as_str()?.to_owned(),
            ))
        })
        .collect::<Option<_>>()
        .ok_or_else(|| bad("each file needs a name and its text"))?;
    if files.is_empty() || files.len() > MAX_CONVERT_FILES {
        return Err(bad("give between 1 and 50 files"));
    }
    let timezone = document["timezone"].as_str().unwrap_or("UTC").to_owned();
    let out = blocking(move || match kind.as_str() {
        "kettle" => {
            let inputs: Vec<kettle::Input> = files
                .into_iter()
                .map(|(name, text)| kettle::Input { path: name.into(), text })
                .collect();
            let job_name = inputs
                .iter()
                .find(|i| i.path.extension().is_some_and(|e| e == "kjb"))
                .and_then(|i| i.path.file_stem())
                .map(|stem| crate::kettle_job_name(&stem.to_string_lossy()));
            let done = crate::kettle::convert_inputs(&inputs, &kettle::Options { timezone });
            let (pipelines, job) = kettle_as_job(
                done.pipelines.iter().map(|p| (p.name.clone(), p.file.clone(), p.yaml.clone())).collect(),
                job_name,
            );
            Ok(json!({
                "pipelines": pipelines,
                "job": job,
                "notes": done.findings.iter().map(|f| json!({
                    "file": f.file, "pipeline": f.pipeline, "step": f.step,
                    "severity": format!("{:?}", f.severity).to_lowercase(), "message": f.message,
                })).collect::<Vec<_>>(),
            }))
        }
        "talend" => {
            let mut notes = Vec::new();
            let mut pipelines = Vec::new();
            for (name, text) in &files {
                match crate::talend::convert_text(name, text, &mut notes) {
                    Ok(done) => {
                        if let Some(doc) = done.pipeline {
                            let yaml = serde_yaml_ng::to_string(&doc).map_err(|e| {
                                ApiError::from(Diagnostic::invalid("convert", e.to_string()).with_code("PLAT-CNV-001"))
                            })?;
                            pipelines.push(json!({
                                "name": doc["metadata"]["name"].as_str().unwrap_or("job"), "file": done.file, "yaml": yaml,
                            }));
                        }
                    }
                    Err(e) => notes.push(crate::talend::Note { job: name.clone(), component: None, manual: true, message: e.message }),
                }
            }
            Ok(json!({
                "pipelines": pipelines,
                "notes": notes.iter().map(|n| json!({
                    "file": n.job, "step": n.component, "severity": if n.manual { "manual" } else { "info" }, "message": n.message,
                })).collect::<Vec<_>>(),
            }))
        }
        _ => Err(ApiError::from(
            Diagnostic::invalid("kind", "kind is kettle or talend").with_code("PLAT-CNV-001"),
        )),
    })
    .await?;
    Ok(ok(out))
}

async fn get_account(State(state): State<Shared>, Path(id): Path<String>) -> ApiResult {
    let found = with_control(&state, move |c| c.account(&id)).await?;
    found.map_or_else(
        || {
            Err(Diagnostic::invalid("account", "no such customer account")
                .with_code("PLAT-API-404")
                .into())
        },
        |a| Ok(ok(a.view())),
    )
}

async fn create_account(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ACCT-001")?;
    let parsed: AccountBody = serde_json::from_value(document).map_err(|e| {
        ApiError::from(Diagnostic::invalid("body", e.to_string()).with_code("PLAT-ACCT-001"))
    })?;
    let id = parsed.id.unwrap_or_default();
    let name = parsed.name.unwrap_or_else(|| id.clone());
    let me = principal.subject;
    // A new client starts with the platform's default limits, if it sets any (E37-2).
    let defaults = control::accounts::Limits::defaults_from_env();
    let created = with_control(&state, move |c| {
        let created = c.create_account(&id, &name, &me)?;
        if defaults == control::accounts::Limits::default() {
            Ok(created)
        } else {
            c.set_account_limits(&created.id, defaults)
        }
    })
    .await?;
    let detail = format!("{} ({})", created.id, created.name);
    let mut response = (StatusCode::CREATED, axum::Json(created.view())).into_response();
    response.extensions_mut().insert(AuditDetail(detail));
    Ok(response)
}

async fn change_account(
    state: &Shared,
    id: String,
    status: control::accounts::Status,
) -> ApiResult {
    let name = id.clone();
    let changed = with_control(state, move |c| c.set_account_status(&name, status)).await?;
    if let Ok(mut cache) = state.accounts.lock() {
        cache.remove(&id);
    }
    Ok(with_detail(
        ok(changed.view()),
        format!("{id} is now {}", status.as_str()),
    ))
}

/// Accounts for the workspaces an install used before accounts existed (E36-9). A dry run by
/// default: `?dry_run=false` creates them.
async fn adopt_accounts(
    State(state): State<Shared>,
    Query(params): Query<AdoptParams>,
) -> ApiResult {
    let dry_run = params.dry_run.as_deref() != Some("false");
    let (found, skipped) = with_control(&state, move |c| {
        let listed = c.unclaimed_workspaces()?;
        let (created, skipped) = c.adopt_workspaces("adopt", dry_run)?;
        Ok((
            listed
                .into_iter()
                .filter(|(w, _)| created.contains(w))
                .map(|(w, tables)| json!({"workspace": w, "tables": tables}))
                .collect::<Vec<_>>(),
            skipped,
        ))
    })
    .await?;
    Ok(ok(json!({
        "dry_run": dry_run,
        "accounts": found,
        "skipped": skipped,
    })))
}

#[derive(serde::Deserialize)]
struct AdoptParams {
    dry_run: Option<String>,
}

/// `{"max_concurrent_runs": n, "max_queued_runs": n, "max_rows_per_day": n}`, each `null` for no
/// limit (E36-8, E37-2). A limit left out keeps its value.
async fn set_account_limits(
    State(state): State<Shared>,
    Path(id): Path<String>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ACCT-001")?;
    let read = |key: &str| -> Result<Option<Option<i64>>, ApiError> {
        match document.get(key) {
            None => Ok(None),
            Some(Value::Null) => Ok(Some(None)),
            Some(v) => v.as_i64().map(|n| Some(Some(n))).ok_or_else(|| {
                ApiError::from(
                    Diagnostic::invalid(key, "a whole number, or null").with_code("PLAT-ACCT-001"),
                )
            }),
        }
    };
    let small = |key: &str, n: Option<i64>| -> Result<Option<i32>, ApiError> {
        n.map(|n| {
            i32::try_from(n).map_err(|_| {
                ApiError::from(Diagnostic::invalid(key, "too large").with_code("PLAT-ACCT-001"))
            })
        })
        .transpose()
    };
    let (concurrent, queued, rows) = (
        read("max_concurrent_runs")?,
        read("max_queued_runs")?,
        read("max_rows_per_day")?,
    );
    let concurrent = concurrent
        .map(|n| small("max_concurrent_runs", n))
        .transpose()?;
    let queued = queued.map(|n| small("max_queued_runs", n)).transpose()?;
    let name = id.clone();
    let changed = with_control(&state, move |c| {
        let current = c.account(&name)?.ok_or_else(|| {
            Diagnostic::invalid("account", format!("{name} does not exist"))
                .with_code("PLAT-ACCT-004")
        })?;
        c.set_account_limits(
            &name,
            control::accounts::Limits {
                max_concurrent_runs: concurrent.unwrap_or(current.max_concurrent_runs),
                max_queued_runs: queued.unwrap_or(current.max_queued_runs),
                max_rows_per_day: rows.unwrap_or(current.max_rows_per_day),
            },
        )
    })
    .await?;
    Ok(with_detail(
        ok(changed.view()),
        format!(
            "limits of {id}: runs at once {}, waiting {}, rows a day {}",
            limit_text(changed.max_concurrent_runs.map(i64::from)),
            limit_text(changed.max_queued_runs.map(i64::from)),
            limit_text(changed.max_rows_per_day)
        ),
    ))
}

fn limit_text(limit: Option<i64>) -> String {
    limit.map_or_else(|| "none".to_owned(), |n| n.to_string())
}

/// A client's own identity provider (E37-4); `null` when it has none.
async fn client_identity(State(state): State<Shared>, Path(id): Path<String>) -> ApiResult {
    let found = with_control(&state, move |c| c.client_identity(&id)).await?;
    Ok(ok(found.map_or(Value::Null, |i| i.view())))
}

/// Records a client's own identity provider: `{"issuer", "audience", "roles_claim",
/// "role_map": [{"value", "role"}], "name_claim", "client_id"}` (E37-4). The provider is
/// reached first, so a wrong issuer is refused now rather than at its people's first sign-in.
async fn put_client_identity(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-IDP-001")?;
    let identity = control::client_identity::ClientIdentity::parse(&id, &document)?;
    if state
        .oidc
        .as_ref()
        .is_some_and(|o| o.issuer() == identity.issuer)
    {
        return Err(Diagnostic::invalid(
            "issuer",
            "this is the platform's own sign-in; a client's provider is another issuer (to limit the platform's people to clients, use CDP_OIDC_CUSTOMERS_CLAIM)",
        )
        .with_code("PLAT-IDP-001")
        .into());
    }
    let config = crate::auth::OidcConfig::for_client(&identity);
    blocking(move || Oidc::discover(config).map(|_| ()).map_err(ApiError::from)).await?;
    let me = principal.subject;
    let saved = with_control(&state, move |c| c.save_client_identity(&identity, &me)).await?;
    if let Ok(mut m) = state.client_idps.lock() {
        m.remove(&saved.workspace);
    }
    Ok(with_detail(
        ok(saved.view()),
        format!("{id} signs in with {} ({})", saved.issuer, saved.audience),
    ))
}

async fn delete_client_identity(State(state): State<Shared>, Path(id): Path<String>) -> ApiResult {
    let name = id.clone();
    let removed = with_control(&state, move |c| c.delete_client_identity(&name)).await?;
    if let Ok(mut m) = state.client_idps.lock() {
        m.remove(&id);
    }
    Ok(with_detail(
        ok(json!({ "removed": removed })),
        format!("{id}: own sign-in removed"),
    ))
}

#[derive(serde::Deserialize)]
struct UsageParams {
    workspace: Option<String>,
    /// First day, `YYYY-MM-DD` (default: 29 days before `to`).
    from: Option<String>,
    /// Last day (default: today, UTC).
    to: Option<String>,
}

/// The days asked for, as dates.
fn usage_range(params: &UsageParams) -> Result<(chrono::NaiveDate, chrono::NaiveDate), Diagnostic> {
    let parse = |text: &str| {
        chrono::NaiveDate::parse_from_str(text, "%Y-%m-%d").map_err(|_| {
            Diagnostic::invalid("range", format!("{text} is not a day like 2026-12-01"))
                .with_code("PLAT-USAGE-001")
        })
    };
    let to = params
        .to
        .as_deref()
        .map_or_else(|| Ok(chrono::Utc::now().date_naive()), parse)?;
    let from = params
        .from
        .as_deref()
        .map_or_else(|| Ok(to - chrono::Duration::days(29)), parse)?;
    Ok((from, to))
}

/// One client's usage by day (E38-4): its own workspace for a client's people.
async fn usage(State(state): State<Shared>, Query(params): Query<UsageParams>) -> ApiResult {
    let (from, to) = usage_range(&params)?;
    let ws = workspace(params.workspace);
    let days = with_control(&state, move |c| c.usage(Some(&ws), from, to)).await?;
    Ok(ok(json!({
        "from": from.to_string(),
        "to": to.to_string(),
        "days": days.iter().map(control::usage::Day::view).collect::<Vec<_>>(),
    })))
}

/// Every client's usage by day (platform administrators).
async fn usage_clients(
    State(state): State<Shared>,
    Query(params): Query<UsageParams>,
) -> ApiResult {
    let (from, to) = usage_range(&params)?;
    let days = with_control(&state, move |c| c.usage(None, from, to)).await?;
    Ok(ok(json!({
        "from": from.to_string(),
        "to": to.to_string(),
        "days": days.iter().map(control::usage::Day::view).collect::<Vec<_>>(),
    })))
}

/// The billing export: every client's usage by day as CSV (platform administrators).
async fn usage_export(
    State(state): State<Shared>,
    Query(params): Query<UsageParams>,
) -> Result<Response, ApiError> {
    let (from, to) = usage_range(&params)?;
    let days = with_control(&state, move |c| c.usage(None, from, to)).await?;
    Ok((
        [
            (header::CONTENT_TYPE, "text/csv; charset=utf-8".to_owned()),
            (
                header::CONTENT_DISPOSITION,
                format!("attachment; filename=\"usage-{from}-{to}.csv\""),
            ),
        ],
        control::usage::csv(&days),
    )
        .into_response())
}

#[derive(serde::Deserialize)]
struct AnomalyParams {
    workspace: Option<String>,
    /// `true`: only those not yet acknowledged.
    open: Option<bool>,
    limit: Option<i64>,
}

/// A client's anomalies, newest first (E38-5).
async fn list_anomalies(
    State(state): State<Shared>,
    Query(params): Query<AnomalyParams>,
) -> ApiResult {
    let ws = workspace(params.workspace);
    let (open, limit) = (params.open.unwrap_or(false), params.limit.unwrap_or(100));
    let found = with_control(&state, move |c| c.anomalies(&ws, open, limit)).await?;
    Ok(ok(json!({
        "anomalies": found.iter().map(control::anomalies::Anomaly::view).collect::<Vec<_>>(),
    })))
}

/// Marks an anomaly as seen.
async fn ack_anomaly(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    Path(id): Path<i64>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    let by = principal.subject;
    with_control(&state, move |c| c.acknowledge_anomaly(&ws, id, &by)).await?;
    Ok(with_detail(
        ok(json!({ "acknowledged": id })),
        format!("anomaly {id}"),
    ))
}

async fn suspend_account(State(state): State<Shared>, Path(id): Path<String>) -> ApiResult {
    change_account(&state, id, control::accounts::Status::Suspended).await
}

async fn resume_account(State(state): State<Shared>, Path(id): Path<String>) -> ApiResult {
    change_account(&state, id, control::accounts::Status::Active).await
}

async fn archive_account(State(state): State<Shared>, Path(id): Path<String>) -> ApiResult {
    change_account(&state, id, control::accounts::Status::Archived).await
}

/// A customer's API keys, never the keys themselves.
async fn list_customer_keys(State(state): State<Shared>, Path(id): Path<String>) -> ApiResult {
    let keys = with_control(&state, move |c| c.customer_keys(&id)).await?;
    Ok(ok(
        json!({ "keys": keys, "roles": control::customer_keys::ROLES }),
    ))
}

/// Makes a key for the customer: `{ "name": ..., "role": "viewer" | "operator" | "engineer",
/// "expires_in_days": 90 }` (the expiry is optional).
/// The key is in the answer once; only its hash is kept.
async fn create_customer_key(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(customer): Path<String>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ACCT-010")?;
    let text = |field: &str| {
        document
            .get(field)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let (name, role) = (text("name"), text("role"));
    let expires_in_days = match document.get("expires_in_days") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .and_then(|d| i32::try_from(d).ok())
                .ok_or_else(|| {
                    Diagnostic::invalid("customer_key", "expires_in_days: a whole number of days")
                        .with_code("PLAT-ACCT-010")
                })?,
        ),
    };
    let mut random = [0_u8; 24];
    getrandom::fill(&mut random).map_err(|e| {
        Diagnostic::invalid("customer_key", format!("no source of randomness: {e}"))
            .with_code("PLAT-API-500")
    })?;
    let secret = random.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    });
    let id = secret[..8].to_owned();
    let key = format!("{CUSTOMER_KEY_PREFIX}{id}_{}", &secret[8..]);
    let hash = hash_key(&key);
    let detail = format!("{customer}: key {id} ({name}) as {role}");
    let by = principal.subject;
    with_control(&state, {
        let (customer, id, name, role) = (customer.clone(), id.clone(), name.clone(), role.clone());
        move |c| c.create_customer_key(&customer, &id, &hash, &name, &role, &by, expires_in_days)
    })
    .await?;
    Ok(with_detail(
        (
            StatusCode::CREATED,
            axum::Json(json!({
                "id": id, "key": key, "customer": customer, "name": name, "role": role,
                "expires_in_days": expires_in_days,
                "note": "Keep this key now: it cannot be shown again.",
            })),
        )
            .into_response(),
        detail,
    ))
}

/// Whether the client's people come from SCIM, and how many there are (E39-6).
async fn scim_status(State(state): State<Shared>, Path(customer): Path<String>) -> ApiResult {
    let ws = customer.clone();
    let (on, people, groups) = with_control(&state, move |c| {
        let on = c.scim_standing(&ws, "")?.is_some();
        let (people, _) = c.scim_users(&ws, None, 1, 0)?;
        let (groups, _) = c.scim_groups(&ws, None, 1, 0)?;
        Ok((on, people, groups))
    })
    .await?;
    Ok(ok(json!({
        "customer": customer,
        "enabled": on,
        "people": people,
        "groups": groups,
        "endpoint": format!("/scim/v2/{customer}"),
    })))
}

/// Makes (or replaces) the client's SCIM token, shown once (E39-6). From then on the client's
/// sign-in needs its person provisioned and active.
async fn create_scim_token(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(customer): Path<String>,
) -> ApiResult {
    let ws = customer.clone();
    let exists = with_control(&state, move |c| c.account(&ws)).await?;
    if exists.is_none() {
        return Err(ApiError::from(
            Diagnostic::invalid("customer", format!("no customer {customer}"))
                .with_code("PLAT-ACCT-404"),
        ));
    }
    let (_, token) = new_token(scim::SCIM_KEY_PREFIX, None)?;
    let hash = hash_key(&token);
    let by = principal.subject;
    let ws = customer.clone();
    with_control(&state, move |c| c.set_scim_token(&ws, &hash, &by)).await?;
    Ok(with_detail(
        (
            StatusCode::CREATED,
            axum::Json(json!({
                "customer": customer,
                "token": token,
                "endpoint": format!("/scim/v2/{customer}"),
                "note": "Keep this token now: it cannot be shown again. A new token replaces it.",
            })),
        )
            .into_response(),
        format!("{customer}: SCIM token made"),
    ))
}

/// Turns SCIM off for the client: sign-in works from the provider's tokens alone again.
async fn delete_scim_token(State(state): State<Shared>, Path(customer): Path<String>) -> ApiResult {
    let ws = customer.clone();
    let removed = with_control(&state, move |c| c.delete_scim_token(&ws)).await?;
    if !removed {
        return Err(ApiError::from(
            Diagnostic::invalid("scim", format!("{customer} has no SCIM token"))
                .with_code("PLAT-SCIM-404"),
        ));
    }
    Ok(with_detail(
        StatusCode::NO_CONTENT.into_response(),
        format!("{customer}: SCIM off"),
    ))
}

async fn revoke_customer_key(
    State(state): State<Shared>,
    Path((customer, key_id)): Path<(String, String)>,
) -> ApiResult {
    let detail = format!("{customer}: key {key_id}");
    let revoked = with_control(&state, {
        let key_id = key_id.clone();
        move |c| c.revoke_customer_key(&customer, &key_id)
    })
    .await?;
    if !revoked {
        return Err(Diagnostic::invalid(
            "customer_key",
            format!("there is no live key {key_id} for this customer"),
        )
        .with_code("PLAT-ACCT-010")
        .into());
    }
    Ok(with_detail(ok(json!({ "revoked": key_id })), detail))
}

/// The secret store, or the reason there is none.
fn secret_store(state: &Shared) -> Result<Arc<connectors::secret_store::SecretStore>, ApiError> {
    match &state.secret_store {
        Some(Ok(store)) => Ok(store.clone()),
        Some(Err(error)) => Err(error.clone().into()),
        None => Err(Diagnostic::invalid(
            "secret",
            "no secret store is configured: set VAULT_ADDR and CDP_SECRETS_WRITE_TOKEN (OpenBao or Vault KV v2)",
        )
        .with_code("PLAT-SECRET-011")
        .into()),
    }
}

// ---- Client agents (E36-24) ----

/// The customer's agents: name, when last seen, what each runs now and how many pipelines are set
/// to run on it. Never a token.
async fn list_agents(State(state): State<Shared>, Query(params): Query<SourceParams>) -> ApiResult {
    let customer = workspace(params.workspace);
    let agents = with_control(&state, {
        let customer = customer.clone();
        move |c| c.agents(&customer)
    })
    .await?;
    Ok(ok(json!({ "workspace": customer, "agents": agents })))
}

/// Makes an agent for the customer: `{ "name": "acme-dc1" }`. The token is in the answer once;
/// only its hash is kept. The agent runs `pipeline-cli agent --server <url> --token-file <file>`.
async fn create_agent(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-AGENT-001")?;
    let name = document
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let customer = workspace(params.workspace);
    let (id, token) = new_token(AGENT_KEY_PREFIX, None)?;
    let hash = hash_key(&token);
    let detail = format!("{customer}: agent {id} ({name})");
    let by = principal.subject;
    with_control(&state, {
        let (customer, id, name) = (customer.clone(), id.clone(), name.clone());
        move |c| c.create_agent(&customer, &id, &hash, &name, &by)
    })
    .await?;
    Ok(with_detail(
        (
            StatusCode::CREATED,
            axum::Json(json!({
                "id": id, "name": name, "workspace": customer, "token": token,
                "note": "Keep this token now: it cannot be shown again. Give it to the agent in a file, not on a command line.",
            })),
        )
            .into_response(),
        detail,
    ))
}

async fn revoke_agent(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let customer = workspace(params.workspace);
    let detail = format!("{customer}: agent {name}");
    let revoked = with_control(&state, {
        let (customer, name) = (customer.clone(), name.clone());
        move |c| c.revoke_agent(&customer, &name)
    })
    .await?;
    if !revoked {
        return Err(Diagnostic::invalid(
            "agent",
            format!("there is no live agent {name} for this customer"),
        )
        .with_code("PLAT-AGENT-001")
        .into());
    }
    Ok(with_detail(
        ok(json!({ "revoked": name, "workspace": customer })),
        detail,
    ))
}

/// Sets where a pipeline runs: `{ "agent": "acme-dc1" }`, or `{ "agent": null }` for the cloud
/// workers. A job already running finishes where it is.
async fn set_runs_on(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-AGENT-001")?;
    let agent = match document.get("agent") {
        None | Some(Value::Null) => None,
        Some(Value::String(a)) => Some(a.clone()),
        Some(_) => {
            return Err(
                Diagnostic::invalid("agent", "agent: a name, or null for the cloud")
                    .with_code("PLAT-AGENT-001")
                    .into(),
            );
        }
    };
    let customer = workspace(params.workspace);
    let detail = format!(
        "{customer}: {name} runs on {}",
        agent.as_deref().unwrap_or("cloud")
    );
    with_control(&state, {
        let (customer, name, agent) = (customer.clone(), name.clone(), agent.clone());
        move |c| c.set_pipeline_agent(&customer, &name, agent.as_deref())
    })
    .await?;
    Ok(with_detail(
        ok(json!({ "pipeline": name, "workspace": customer, "runs_on": agent })),
        detail,
    ))
}

fn agent_id(principal: &Principal) -> String {
    principal
        .subject
        .strip_prefix("agent:")
        .unwrap_or_default()
        .to_owned()
}

/// An agent asks for work: `{ "lease_seconds": 60 }`. The answer is `{ "job": null }` when nothing
/// is runnable, else the job and its pipeline as the agent must run it. The pipeline names
/// secrets by reference only; the agent reads them in its own environment.
async fn agent_claim(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    body: String,
) -> ApiResult {
    let lease = serde_json::from_str::<Value>(&body)
        .ok()
        .and_then(|d| d.get("lease_seconds").and_then(Value::as_i64))
        .and_then(|n| i32::try_from(n).ok())
        .unwrap_or(60)
        .clamp(15, 3600);
    let id = agent_id(&principal);
    let worker = principal.subject.clone();
    let claimed = with_control(&state, move |c| {
        let Some(job) = c.claim_for_agent(&id, &worker, lease)? else {
            return Ok(None);
        };
        let workspace = control::key_workspace(&job.pipeline).to_owned();
        let prepared = c
            .version(&job.pipeline, job.version)
            .map_err(|e| vec![e])
            .and_then(|v| crate::refs::expand(c, &workspace, &v.yaml));
        match prepared {
            Ok(yaml) => Ok(Some((job, yaml))),
            Err(errors) => {
                // The job cannot be handed out: fail it here so it does not wait for its lease.
                let error = errors
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ");
                c.complete(&job, &worker, &control::queue::Outcome::Failed { error })?;
                Ok(None)
            }
        }
    })
    .await?;
    let Some((job, yaml)) = claimed else {
        return Ok(ok(json!({ "job": null })));
    };
    Ok(ok(json!({
        "job": {
            "id": job.id,
            "pipeline": control::key_name(&job.pipeline),
            "workspace": control::key_workspace(&job.pipeline),
            "version": job.version,
            "attempt": job.attempt,
            "max_attempts": job.max_attempts,
            "scheduled_for": job.scheduled_for.to_rfc3339(),
            "parameters": job.parameters,
            "lease_seconds": lease,
            "yaml": yaml,
        }
    })))
}

/// Keeps the lease: `{ "lease_seconds": 60 }`. `{ "held": false }` means the job was taken back
/// (the lease ran out); `"stop"` (who asked, possibly empty) means the job was cancelled and the
/// agent should stop the run before its sink commits (E37-1).
async fn agent_heartbeat(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    body: String,
) -> ApiResult {
    let lease = serde_json::from_str::<Value>(&body)
        .ok()
        .and_then(|d| d.get("lease_seconds").and_then(Value::as_i64))
        .and_then(|n| i32::try_from(n).ok())
        .unwrap_or(60)
        .clamp(15, 3600);
    let worker = principal.subject;
    let lease = with_control(&state, move |c| c.heartbeat_lease(id, &worker, lease)).await?;
    Ok(ok(match lease {
        control::queue::Lease::Held => json!({ "held": true }),
        control::queue::Lease::Stop { by } => json!({ "held": true, "stop": by }),
        control::queue::Lease::Lost => json!({ "held": false }),
    }))
}

/// One log line of the run: `{ "level": "info", "message": "..." }`, for a job the agent holds.
async fn agent_log(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-AGENT-001")?;
    let level = match document.get("level").and_then(Value::as_str) {
        Some(l @ ("info" | "warn" | "error")) => l.to_owned(),
        _ => "info".to_owned(),
    };
    let message: String = document
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .chars()
        .take(4000)
        .collect();
    let worker = principal.subject;
    let held = with_control(&state, move |c| {
        if c.leased_job(id, &worker)?.is_none() {
            return Ok(false);
        }
        c.append_log(id, &level, &message)?;
        Ok(true)
    })
    .await?;
    Ok(ok(json!({ "held": held })))
}

/// How the run ended: `{ "state": "succeeded", "run_id", "rows_read", "rows_written",
/// "bytes_written", "artifacts": [{ "name", "media_type", "content" }], "lineage": { "inputs",
/// "outputs" } }` or `{ "state": "failed", "error": "..." }`. A failed run with attempts left is
/// queued again, as for a worker. The evidence files are kept with the job and the lineage goes
/// to the catalog, as for a worker; lineage naming a dataset another customer's runs catalogued
/// is left out (and said so in the job's log), because an agent speaks for its own customer only.
#[allow(clippy::too_many_lines)] // one report: parse, check, store, count
async fn agent_complete(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-AGENT-001")?;
    let number = |field: &str| {
        document
            .get(field)
            .and_then(Value::as_u64)
            .unwrap_or_default()
    };
    let mut failure = None;
    let mut lineage_in = None;
    let outcome = match document.get("state").and_then(Value::as_str) {
        Some("succeeded") => {
            lineage_in = parse_lineage(&document)?;
            control::queue::Outcome::Succeeded {
                run_id: document
                    .get("run_id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .chars()
                    .take(128)
                    .collect(),
                rows_read: number("rows_read"),
                rows_written: number("rows_written"),
                bytes_written: number("bytes_written"),
                artifacts: parse_artifacts(&document)?,
                lineage: None,
            }
        }
        Some("failed") => {
            let error: String = document
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("the agent reported a failure")
                .chars()
                .take(4000)
                .collect();
            failure = Some(error.clone());
            control::queue::Outcome::Failed { error }
        }
        _ => {
            return Err(Diagnostic::invalid("state", "state: succeeded or failed")
                .with_code("PLAT-AGENT-001")
                .into());
        }
    };
    let worker = principal.subject.clone();
    let customer = principal.workspace.clone().unwrap_or_default();
    let agent = agent_id(&principal);
    let accepted = with_control(&state, move |c| {
        let Some(job) = c.leased_job(id, &worker)? else {
            return Ok(false);
        };
        let mut outcome = outcome;
        if let (Some(lineage), control::queue::Outcome::Succeeded { lineage: slot, .. }) =
            (lineage_in, &mut outcome)
        {
            let clashes = c.lineage_conflicts(&customer, &lineage)?;
            if clashes.is_empty() {
                *slot = Some(lineage);
            } else {
                c.append_log(
                    id,
                    "warn",
                    &format!(
                        "lineage not recorded: {} already belong to another customer's catalog",
                        clashes.join(", ")
                    ),
                )?;
            }
        }
        let done = c.complete(&job, &worker, &outcome)?;
        if done {
            c.record_agent_run(&agent, failure.as_deref())?;
        }
        Ok(done)
    })
    .await?;
    Ok(ok(json!({ "accepted": accepted })))
}

const MAX_AGENT_ARTIFACTS: usize = 8;
const MAX_AGENT_ARTIFACT_BYTES: usize = 2 * 1024 * 1024;
const MAX_AGENT_DATASETS: usize = 200;

/// The evidence files of a report: at most eight, named with letters, digits, `.`, `_`, `-`.
fn parse_artifacts(document: &Value) -> Result<Vec<control::queue::Artifact>, ApiError> {
    let bad =
        |m: String| ApiError::from(Diagnostic::invalid("artifacts", m).with_code("PLAT-AGENT-001"));
    let Some(list) = document.get("artifacts") else {
        return Ok(Vec::new());
    };
    let list = list
        .as_array()
        .ok_or_else(|| bad("artifacts: a list of { name, media_type, content }".into()))?;
    if list.len() > MAX_AGENT_ARTIFACTS {
        return Err(bad(format!("artifacts: at most {MAX_AGENT_ARTIFACTS}")));
    }
    list.iter()
        .map(|item| {
            let text = |f: &str| item.get(f).and_then(Value::as_str).unwrap_or_default();
            let name = text("name");
            if name.is_empty()
                || name.len() > 64
                || !name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
            {
                return Err(bad(
                    "artifacts: name is 1-64 letters, digits, '.', '_' or '-'".into(),
                ));
            }
            let content = text("content");
            if content.len() > MAX_AGENT_ARTIFACT_BYTES {
                return Err(bad(format!("artifacts: {name} is over 2 MiB")));
            }
            let media_type = text("media_type");
            Ok(control::queue::Artifact {
                name: name.to_owned(),
                media_type: if media_type.is_empty() || media_type.len() > 100 {
                    "application/octet-stream".to_owned()
                } else {
                    media_type.to_owned()
                },
                content: content.to_owned(),
            })
        })
        .collect()
}

/// The datasets a run read and wrote, if the report has them.
fn parse_lineage(document: &Value) -> Result<Option<control::catalog::RunLineage>, ApiError> {
    let Some(value) = document.get("lineage").filter(|v| !v.is_null()) else {
        return Ok(None);
    };
    let lineage: control::catalog::RunLineage =
        serde_json::from_value(value.clone()).map_err(|e| {
            ApiError::from(
                Diagnostic::invalid(
                    "lineage",
                    format!("lineage: use {{ inputs, outputs }}: {e}"),
                )
                .with_code("PLAT-AGENT-001"),
            )
        })?;
    if lineage.inputs.len() + lineage.outputs.len() > MAX_AGENT_DATASETS {
        return Err(Diagnostic::invalid(
            "lineage",
            format!("lineage: at most {MAX_AGENT_DATASETS} datasets"),
        )
        .with_code("PLAT-AGENT-001")
        .into());
    }
    Ok(Some(lineage))
}

/// A random token `<prefix><id>_<secret>`: with an id it keeps that id (a rotated agent token),
/// without one it makes a new one. Returns `(id, token)`.
fn new_token(prefix: &str, id: Option<&str>) -> Result<(String, String), Diagnostic> {
    let mut random = [0_u8; 24];
    getrandom::fill(&mut random).map_err(|e| {
        Diagnostic::invalid("token", format!("no source of randomness: {e}"))
            .with_code("PLAT-API-500")
    })?;
    let secret = random.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    });
    if let Some(id) = id {
        return Ok((id.to_owned(), format!("{prefix}{id}_{secret}")));
    }
    let id = secret[..8].to_owned();
    let token = format!("{prefix}{id}_{}", &secret[8..]);
    Ok((id, token))
}

fn agent_facts(document: &Value) -> control::agents::AgentFacts {
    let text = |f: &str, n: usize| -> String {
        document
            .get(f)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .chars()
            .filter(|c| !c.is_control())
            .take(n)
            .collect()
    };
    control::agents::AgentFacts {
        version: text("version", 64),
        host: text("host", 128),
        os: text("os", 64),
        concurrency: document
            .get("concurrency")
            .and_then(Value::as_i64)
            .and_then(|n| i32::try_from(n).ok())
            .unwrap_or(1)
            .clamp(1, 1024),
        started_at: document
            .get("started_at")
            .and_then(Value::as_str)
            .and_then(|t| chrono::DateTime::parse_from_rfc3339(t).ok())
            .map(|t| t.with_timezone(&chrono::Utc)),
    }
}

/// An enrolment for a new agent: `{ "name": "acme-dc1", "expires_minutes": 60 }`. The enrolment
/// token is in the answer once; it works once, until it expires. The agent trades it for its own
/// token with `pipeline-cli agent --enrol-token-file ... --token-file ...`.
async fn create_enrolment(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-AGENT-001")?;
    let name = document
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let minutes = document
        .get("expires_minutes")
        .and_then(Value::as_i64)
        .unwrap_or(60);
    let customer = workspace(params.workspace);
    let (id, token) = new_token(ENROL_KEY_PREFIX, None)?;
    let hash = hash_key(&token);
    let detail = format!("{customer}: enrolment {id} for agent {name}");
    let by = principal.subject;
    let expires = with_control(&state, {
        let (customer, id, name) = (customer.clone(), id.clone(), name.clone());
        move |c| c.create_enrolment(&customer, &id, &hash, &name, &by, minutes)
    })
    .await?;
    Ok(with_detail(
        (
            StatusCode::CREATED,
            axum::Json(json!({
                "id": id, "name": name, "workspace": customer, "enrol_token": token,
                "expires_at": expires.to_rfc3339(),
                "note": "Keep this token now: it cannot be shown again, works once, and stops working at the time shown. Give it to the agent in a file.",
            })),
        )
            .into_response(),
        detail,
    ))
}

async fn list_enrolments(
    State(state): State<Shared>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let customer = workspace(params.workspace);
    let rows = with_control(&state, {
        let customer = customer.clone();
        move |c| c.enrolments(&customer)
    })
    .await?;
    Ok(ok(json!({ "workspace": customer, "enrolments": rows })))
}

async fn withdraw_enrolment(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let customer = workspace(params.workspace);
    let detail = format!("{customer}: enrolment {id}");
    let done = with_control(&state, {
        let (customer, id) = (customer.clone(), id.clone());
        move |c| c.withdraw_enrolment(&customer, &id)
    })
    .await?;
    if !done {
        return Err(Diagnostic::invalid(
            "enrolment",
            format!("there is no unused enrolment {id} for this customer"),
        )
        .with_code("PLAT-AGENT-001")
        .into());
    }
    Ok(with_detail(ok(json!({ "withdrawn": id })), detail))
}

/// Gives a live agent a new token: `{ "grace_minutes": 60 }` (0 to 1440, default 60). The token is
/// in the answer once; the old one works until the grace period ends.
async fn rotate_agent(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let grace = serde_json::from_str::<Value>(&body)
        .ok()
        .and_then(|d| d.get("grace_minutes").and_then(Value::as_i64))
        .unwrap_or(60);
    let customer = workspace(params.workspace);
    let detail = format!("{customer}: agent {name}");
    let found = with_control(&state, {
        let (customer, name) = (customer.clone(), name.clone());
        move |c| c.agent_id_by_name(&customer, &name)
    })
    .await?;
    let Some(id) = found else {
        return Err(Diagnostic::invalid(
            "agent",
            format!("there is no live agent {name} for this customer"),
        )
        .with_code("PLAT-AGENT-001")
        .into());
    };
    let (_, token) = new_token(AGENT_KEY_PREFIX, Some(&id))?;
    let hash = hash_key(&token);
    with_control(&state, {
        let (customer, name) = (customer.clone(), name.clone());
        move |c| c.rotate_agent(&customer, &name, false, &hash, grace)
    })
    .await?;
    Ok(with_detail(
        ok(json!({
            "name": name, "workspace": customer, "token": token, "grace_minutes": grace,
            "note": "Keep this token now: it cannot be shown again. The old token stops working when the grace period ends.",
        })),
        detail,
    ))
}

/// An agent trades its enrolment token (the bearer token of this call) for its own:
/// `{ "version", "host", "os", "concurrency" }`. Public to the guard, because the token is the
/// proof; it works once.
async fn agent_enrol(State(state): State<Shared>, headers: HeaderMap, body: String) -> ApiResult {
    let presented = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|t| t.starts_with(ENROL_KEY_PREFIX))
        .ok_or_else(|| {
            ApiError::from(
                Diagnostic::invalid(
                    "authorization",
                    "send the enrolment token as a bearer token",
                )
                .with_code("PLAT-API-401"),
            )
        })?
        .to_owned();
    let facts = agent_facts(&serde_json::from_str(&body).unwrap_or(Value::Null));
    let (id, token) = new_token(AGENT_KEY_PREFIX, None)?;
    let (enrol_hash, agent_hash) = (hash_key(&presented), hash_key(&token));
    let (customer, name) = with_control(&state, {
        let id = id.clone();
        move |c| c.redeem_enrolment(&enrol_hash, &id, &agent_hash, &facts)
    })
    .await
    .map_err(|e| {
        // One answer for every way an enrolment can be unusable.
        let diagnostic = e.0.into_iter().next();
        match diagnostic {
            Some(d) if d.code == "PLAT-AGENT-001" => ApiError::from(
                Diagnostic::invalid("authorization", d.message.clone()).with_code("PLAT-API-401"),
            ),
            Some(d) => ApiError::from(d),
            None => ApiError::from(Diagnostic::invalid("enrolment", "could not enrol")),
        }
    })?;
    // The enrolment token is the proof, so there is no signed-in person: the entry names the
    // agent that was made, and the enrolment's own entry names who made the enrolment.
    record(
        &state,
        &customer,
        AuditEntry {
            actor: format!("agent:{id}"),
            role: Some("agent".to_owned()),
            action: "agent.enrolled".to_owned(),
            resource: "/v1/agent/enrol".to_owned(),
            outcome: AuditOutcome::Succeeded,
            detail: Some(format!("{customer}: agent {id} ({name})")),
            source: "api".to_owned(),
        },
    )
    .await?;
    Ok(ok(
        json!({ "id": id, "name": name, "workspace": customer, "token": token }),
    ))
}

/// The agent says what it is: `{ "version", "host", "os", "concurrency", "started_at" }`.
async fn agent_ping(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    body: String,
) -> ApiResult {
    let facts = agent_facts(&serde_json::from_str(&body).unwrap_or(Value::Null));
    let id = agent_id(&principal);
    with_control(&state, move |c| c.record_agent_facts(&id, &facts)).await?;
    Ok(ok(
        json!({ "ok": true, "server_time": chrono::Utc::now().to_rfc3339() }),
    ))
}

/// The agent rotates its own token: `{ "grace_minutes": 10 }` (0 to 1440). The new token is in
/// the answer once, and the agent must keep it; the old one works for the grace period.
async fn agent_rotate(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    body: String,
) -> ApiResult {
    let grace = serde_json::from_str::<Value>(&body)
        .ok()
        .and_then(|d| d.get("grace_minutes").and_then(Value::as_i64))
        .unwrap_or(10);
    let id = agent_id(&principal);
    let customer = principal.workspace.clone().unwrap_or_default();
    let workspace_of = customer.clone();
    let (_, token) = new_token(AGENT_KEY_PREFIX, Some(&id))?;
    let hash = hash_key(&token);
    let rotated = with_control(&state, {
        let id = id.clone();
        move |c| c.rotate_agent(&customer, &id, true, &hash, grace)
    })
    .await?;
    if rotated.is_none() {
        return Err(Diagnostic::invalid("agent", "this agent is no longer live")
            .with_code("PLAT-AGENT-001")
            .into());
    }
    record(
        &state,
        &workspace_of,
        AuditEntry {
            actor: principal.subject.clone(),
            role: Some("agent".to_owned()),
            action: "agent.rotated_self".to_owned(),
            resource: "/v1/agent/rotate".to_owned(),
            outcome: AuditOutcome::Succeeded,
            detail: Some(format!("{workspace_of}: agent {id}")),
            source: "api".to_owned(),
        },
    )
    .await?;
    Ok(ok(json!({ "token": token, "grace_minutes": grace })))
}

async fn list_secrets(
    State(state): State<Shared>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let store = secret_store(&state)?;
    let customer = workspace(params.workspace);
    let found = blocking({
        let customer = customer.clone();
        let store = store.clone();
        move || store.list(&customer).map_err(ApiError::from)
    })
    .await?;
    let rows: Vec<Value> = found
        .iter()
        .map(|s| {
            json!({
                "name": s.name,
                "version": s.version,
                "updated_at": s.updated_at,
                "reference": store.reference(&customer, &s.name, "<field>"),
            })
        })
        .collect();
    Ok(ok(json!({ "workspace": customer, "secrets": rows })))
}

/// Writes a new version. The body is `{"value": "..."}` (stored as the field `value`) or
/// `{"fields": {"url": "...", "user": "..."}}`. The answer names the versions and references only.
async fn put_secret(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let store = secret_store(&state)?;
    let bad = |message: &str| {
        ApiError::from(Diagnostic::invalid("secret", message).with_code("PLAT-SECRET-010"))
    };
    // The parse error is not shown: serde's text can quote part of the value.
    let document: Value = serde_json::from_str(&body).map_err(|_| {
        bad("the body is not JSON: send {\"value\": \"...\"} or {\"fields\": {...}}")
    })?;
    let mut fields = std::collections::BTreeMap::new();
    match (document.get("value"), document.get("fields")) {
        (Some(Value::String(v)), None) => {
            fields.insert("value".to_owned(), v.clone());
        }
        (None, Some(Value::Object(map))) => {
            for (key, value) in map {
                let Value::String(v) = value else {
                    return Err(bad("every field value must be a string"));
                };
                fields.insert(key.clone(), v.clone());
            }
        }
        _ => {
            return Err(bad(
                "send either \"value\" (a string) or \"fields\" (an object of strings)",
            ));
        }
    }
    let customer = workspace(params.workspace);
    let names: Vec<String> = fields.keys().cloned().collect();
    let (version, store2) = blocking({
        let (customer, name, store) = (customer.clone(), name.clone(), store.clone());
        move || {
            store
                .put(&customer, &name, &fields)
                .map(|v| (v, store))
                .map_err(ApiError::from)
        }
    })
    .await?;
    let references: serde_json::Map<String, Value> = names
        .iter()
        .map(|f| {
            (
                f.clone(),
                Value::String(store2.reference(&customer, &name, f)),
            )
        })
        .collect();
    Ok(with_detail(
        ok(json!({
            "name": name,
            "workspace": customer,
            "version": version,
            "references": references,
        })),
        format!("{customer}/{name} v{version}"),
    ))
}

async fn delete_secret(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let store = secret_store(&state)?;
    let customer = workspace(params.workspace);
    blocking({
        let (customer, name) = (customer.clone(), name.clone());
        move || store.delete(&customer, &name).map_err(ApiError::from)
    })
    .await?;
    Ok(with_detail(
        ok(json!({ "deleted": name })),
        format!("{customer}/{name}"),
    ))
}

async fn customer_model(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let attributes: Vec<Value> = control::customers::ATTRIBUTES
        .iter()
        .map(|(name, kind, class)| {
            json!({
                "name": name,
                "type": format!("{kind:?}").to_lowercase(),
                "classification": if *class == control::customers::Class::Pii { "pii" } else { "open" },
            })
        })
        .collect();
    let workspace = workspace(params.workspace);
    let custom = with_control(&state, move |c| c.custom_attributes(&workspace)).await?;
    let all: Vec<Value> = attributes.into_iter().chain(custom).collect();
    Ok(ok(
        json!({ "model": "customer", "version": 1, "attributes": all }),
    ))
}

/// Defines a custom attribute of the workspace (E20-7).
async fn define_attribute(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-CUST-001")?;
    let kind = document
        .get("type")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let description = document
        .get("description")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}: {kind}");
    let me = principal.subject;
    let (out, created) = with_control(&state, move |c| {
        c.define_custom_attribute(&workspace, &me, &name, &kind, description.as_deref())
    })
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(with_detail(
        (status, axum::Json(out)).into_response(),
        detail,
    ))
}

/// Removes an attribute nothing uses (there is no rename).
async fn remove_attribute(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let removed = name.clone();
    with_control_many(&state, move |c| {
        c.remove_custom_attribute(&workspace, &name)
    })
    .await?;
    Ok(with_detail(
        ok(json!({ "removed": removed })).into_response(),
        detail,
    ))
}

async fn customers(State(state): State<Shared>, Query(params): Query<CustomerParams>) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(100);
    let page = with_control(&state, move |c| {
        c.profiles(&workspace, params.after.as_deref(), limit)
    })
    .await?;
    Ok(ok(json!({
        "profiles": page.profiles.iter().map(control::customers::Profile::view).collect::<Vec<_>>(),
        "next": page.next,
    })))
}

/// Customer search (E23-2): a filter, a sort and a cursor. Personal data
/// comes back masked, and personal fields can only be tested for presence.
/// `"count": true` is an exact total, `"count": "estimate"` an exact one while small and the
/// planner's estimate once big (E23-2); anything else is none.
fn count_mode(document: &Value) -> control::query::Count {
    match document.get("count") {
        Some(Value::Bool(true)) => control::query::Count::Exact,
        Some(Value::String(s)) if s == "estimate" => control::query::Count::Estimate,
        _ => control::query::Count::None,
    }
}

/// A search that tests personal data for its value (E23-2) needs the admin role and a reason,
/// and goes on the audit log before it runs, with the attribute names and never the values.
/// What comes back is masked as always.
async fn reveal_for_search(
    state: &Shared,
    principal: &Principal,
    document: &Value,
    params: &CustomerParams,
) -> Result<bool, ApiError> {
    let Some(reason) = document.get("reveal").filter(|r| !r.is_null()) else {
        return Ok(false);
    };
    let resource = format!("{}/search", workspace(params.workspace.clone()));
    if !principal.role.allows(Permission::RevealPii) {
        record(
            state,
            &workspace(params.workspace.clone()),
            audit_entry(
                Some(principal),
                "customer.search.reveal",
                &resource,
                AuditOutcome::Denied,
                None,
            ),
        )
        .await?;
        return Err(Diagnostic::invalid(
            "authorization",
            "searching on personal data needs the admin role",
        )
        .with_code("PLAT-API-403")
        .into());
    }
    let reason = reason.as_str().map_or("", str::trim);
    if reason.chars().count() < 8 {
        return Err(Diagnostic::invalid(
            "reveal",
            "give the reason for searching on personal data (at least 8 characters)",
        )
        .with_code("PLAT-CUST-001")
        .into());
    }
    let fields = document
        .get("filter")
        .map(control::query::filter_attribute_names)
        .unwrap_or_default()
        .join(", ");
    let reason: String = reason.chars().take(150).collect();
    record(
        state,
        &workspace(params.workspace.clone()),
        audit_entry(
            Some(principal),
            "customer.search.reveal",
            &resource,
            AuditOutcome::Succeeded,
            Some(format!("{reason} (fields: {fields})")),
        ),
    )
    .await?;
    Ok(true)
}

async fn search_customers(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-QRY-001")?
    };
    let reveal = reveal_for_search(&state, &principal, &document, &params).await?;
    let sort = control::query::Sort::parse(document.get("sort"))?;
    let filter = document.get("filter").filter(|f| !f.is_null()).cloned();
    let limit = document.get("limit").and_then(Value::as_i64).unwrap_or(50);
    let cursor = document
        .get("cursor")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let count = count_mode(&document);
    let workspace = workspace(params.workspace);
    let page = with_control(&state, move |c| {
        c.search_customers_as(
            &workspace,
            filter.as_ref(),
            &sort,
            limit,
            cursor.as_deref(),
            count,
            reveal,
        )
    })
    .await?;
    Ok(ok(json!({
        "profiles": page.profiles.iter().map(control::customers::Profile::view).collect::<Vec<_>>(),
        "next": page.next,
        "total": page.total,
        "total_exact": page.total_exact,
        "unindexed": page.unindexed,
    })))
}

/// Saves a filter as a segment, and optionally an audience (E23-6). The
/// selection is the filter, not customer ids.
async fn bulk_customers(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-QRY-001")?;
    let text = |key: &str| document.get(key).and_then(Value::as_str).map(str::to_owned);
    let bad = |message: &str| {
        ApiError::from(Diagnostic::invalid("bulk", message).with_code("PLAT-QRY-001"))
    };
    if document.get("ids").is_some() {
        return Err(bad(
            "select by filter: a list of ids does not scale and is not accepted",
        ));
    }
    let filter = document
        .get("filter")
        .filter(|f| f.is_object())
        .cloned()
        .ok_or_else(|| bad("filter: the selection, as in the explorer"))?;
    let segment =
        text("segment").ok_or_else(|| bad("segment: the name to save the selection as"))?;
    let audience = match document.get("audience") {
        None | Some(Value::Null) => None,
        Some(a) => Some((
            a.get("name").and_then(Value::as_str).map(str::to_owned),
            a.get("purpose").and_then(Value::as_str).map(str::to_owned),
        )),
    };
    let audience = match audience {
        None => None,
        Some((Some(name), Some(purpose))) => Some((name, purpose)),
        Some(_) => return Err(bad("audience: needs a name and a purpose")),
    };
    let description = text("description");
    let add = match document.get("mode").and_then(Value::as_str) {
        None | Some("replace") => false,
        Some("add") => true,
        Some(_) => {
            return Err(bad(
                "mode: 'replace' (default) or 'add' to an existing segment",
            ));
        }
    };
    let review = second_approver_required(&state);
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{segment}");
    let me = principal.subject;
    let out = with_control(&state, move |c| {
        c.bulk_to_segment(
            &workspace,
            &me,
            &filter,
            &segment,
            description.as_deref(),
            audience.as_ref().map(|(n, p)| (n.as_str(), p.as_str())),
            add,
            !review,
        )
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

/// How many customers a filter matches, from a sample, with a 95% interval
/// (E25-3). Small workspaces are counted exactly.
async fn estimate_customers(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-QRY-001")?
    };
    let filter = document.get("filter").cloned().unwrap_or(Value::Null);
    let sample = document.get("sample_size").and_then(Value::as_i64);
    let seed = document
        .get("seed")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok());
    // A precision (default 5%) makes the sample grow until the interval is that narrow; a
    // plain `sample_size` with `"precision": null` reads that one sample only.
    let precision = match document.get("precision") {
        Some(Value::Null) => None,
        Some(v) => Some(v.as_f64().ok_or_else(|| {
            ApiError::from(
                Diagnostic::invalid("estimate", "precision: a number such as 0.05")
                    .with_code("PLAT-QRY-001"),
            )
        })?),
        None => Some(0.05),
    };
    let workspace = workspace(params.workspace);
    let (e, met) = with_control(&state, move |c| match precision {
        Some(p) => c.estimate_customers_to(&workspace, &filter, sample, seed, p),
        None => c
            .estimate_customers(&workspace, &filter, sample, seed)
            .map(|e| (e, true)),
    })
    .await?;
    let half = control::query::relative_half_width(&e);
    Ok(ok(json!({
        "estimate": e.estimate, "low": e.low, "high": e.high, "confidence": 0.95,
        "exact": e.exact, "workspace_total": e.total, "sampled": e.sampled, "matched_in_sample": e.matched,
        "relative_half_width": half, "precision": precision, "precision_met": precision.map(|_| met),
    })))
}

/// The query a filter runs as, read-only (E25-6).
async fn customers_sql(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-QRY-001")?
    };
    let filter = document.get("filter").cloned().unwrap_or(Value::Null);
    let workspace = workspace(params.workspace);
    let (sql, params) = with_control(&state, move |c| c.explain_in(&workspace, &filter)).await?;
    Ok(ok(json!({ "sql": sql, "params": params })))
}

fn no_search(name: &str) -> ApiError {
    Diagnostic::invalid("search", format!("no saved search '{name}'"))
        .with_code("PLAT-CTL-003")
        .into()
}

async fn list_searches(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let (folder, tag) = (params.folder, params.tag);
    let found = with_control(&state, move |c| {
        c.searches_in(&workspace, &me, folder.as_deref(), tag.as_deref())
    })
    .await?;
    Ok(ok(
        json!({ "searches": found.iter().map(control::searches::SavedSearch::view).collect::<Vec<_>>() }),
    ))
}

async fn get_search(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.search(&workspace, &name, &me)
    })
    .await?;
    found.map(|f| ok(f.view())).ok_or_else(|| no_search(&name))
}

async fn put_search(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-QRY-001")?;
    let definition = document.get("definition").cloned().unwrap_or(json!({}));
    let shared = document.get("shared").and_then(Value::as_bool) == Some(true);
    let description = document
        .get("description")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let admin = principal.role.allows(Permission::Audit);
    let me = principal.subject;
    let (saved, created) = with_control(&state, move |c| {
        c.put_search(
            &workspace,
            &name,
            &me,
            admin,
            shared,
            description.as_deref(),
            &definition,
        )
    })
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(with_detail(
        (status, axum::Json(saved.view())).into_response(),
        detail,
    ))
}

async fn delete_search(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let admin = principal.role.allows(Permission::Audit);
    let me = principal.subject;
    let removed = with_control(&state, {
        let name = name.clone();
        move |c| c.delete_search(&workspace, &name, &me, admin)
    })
    .await?;
    if !removed {
        return Err(no_search(&name));
    }
    Ok(with_detail(ok(json!({ "deleted": name })), detail))
}

/// Runs a saved search a page at a time; the body may carry `limit`, `cursor` and `count`.
async fn run_search(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-QRY-001")?
    };
    let limit = document.get("limit").and_then(Value::as_i64).unwrap_or(50);
    let cursor = document
        .get("cursor")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let want_total = document.get("count").and_then(Value::as_bool) == Some(true);
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let page = with_control(&state, {
        let name = name.clone();
        move |c| {
            let Some(found) = c.search(&workspace, &name, &me)? else {
                return Ok(None);
            };
            let (filter, sort) = found.plan()?;
            c.search_customers(
                &workspace,
                filter.as_ref(),
                &sort,
                limit,
                cursor.as_deref(),
                want_total,
            )
            .map(Some)
        }
    })
    .await?;
    let page = page.ok_or_else(|| no_search(&name))?;
    Ok(ok(json!({
        "profiles": page.profiles.iter().map(control::customers::Profile::view).collect::<Vec<_>>(),
        "next": page.next,
        "total": page.total,
    })))
}

/// The entity tag of a profile version.
fn etag(version: i32) -> String {
    format!("\"v{version}\"")
}

fn profile_response(status: StatusCode, profile: &control::customers::Profile) -> Response {
    let mut response = (status, axum::Json(profile.view())).into_response();
    if let Ok(value) = header::HeaderValue::from_str(&etag(profile.version)) {
        response.headers_mut().insert(header::ETAG, value);
    }
    response
}

async fn customer(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
    headers: HeaderMap,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let reveal = params.reveal.map(|r| r.trim().to_owned());
    let resource = format!("{workspace}/{id}");
    if reveal.is_some() && !principal.role.allows(Permission::RevealPii) {
        record(
            &state,
            &workspace,
            audit_entry(
                Some(&principal),
                "customer.reveal",
                &resource,
                AuditOutcome::Denied,
                None,
            ),
        )
        .await?;
        return Err(Diagnostic::invalid(
            "authorization",
            "revealing personal data needs the admin role",
        )
        .with_code("PLAT-API-403")
        .into());
    }
    if let Some(reason) = &reveal
        && reason.chars().count() < 8
    {
        return Err(Diagnostic::invalid(
            "reveal",
            "give the reason for seeing personal data (at least 8 characters)",
        )
        .with_code("PLAT-CUST-001")
        .into());
    }
    let found = with_control(&state, {
        let id = id.clone();
        move |c| c.profile(&workspace, &id)
    })
    .await?;
    let Some(profile) = found else {
        return Err(
            Diagnostic::invalid("customer", format!("no customer '{id}'"))
                .with_code("PLAT-CTL-003")
                .into(),
        );
    };
    if let Some(reason) = reveal {
        // The reveal is on the log before any clear value leaves.
        let detail: String = reason.chars().take(200).collect();
        record(
            &state,
            resource.split('/').next().unwrap_or("default"),
            audit_entry(
                Some(&principal),
                "customer.reveal",
                &resource,
                AuditOutcome::Succeeded,
                Some(detail),
            ),
        )
        .await?;
        let mut response = ok(profile.view_revealed());
        response.headers_mut().insert(
            header::CACHE_CONTROL,
            header::HeaderValue::from_static("no-store"),
        );
        return Ok(response);
    }
    let current = etag(profile.version);
    if headers
        .get(header::IF_NONE_MATCH)
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v.split(',').any(|t| t.trim() == current))
    {
        let mut response = StatusCode::NOT_MODIFIED.into_response();
        if let Ok(value) = header::HeaderValue::from_str(&current) {
            response.headers_mut().insert(header::ETAG, value);
        }
        return Ok(response);
    }
    Ok(profile_response(StatusCode::OK, &profile))
}

async fn put_customer(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document: Value = serde_json::from_str(&body).map_err(|e| {
        Diagnostic::invalid("customer", format!("the body is not JSON: {e}"))
            .with_code("PLAT-CUST-001")
    })?;
    let Some(attributes) = document
        .get("attributes")
        .and_then(Value::as_object)
        .cloned()
    else {
        return Err(
            Diagnostic::invalid("customer", "the body must be {\"attributes\": {...}}")
                .with_code("PLAT-CUST-001")
                .into(),
        );
    };
    let workspace = workspace(params.workspace);
    let state2 = state.clone();
    let (profile, created) = blocking({
        let id = id.clone();
        move || {
            state2
                .pool
                .with(|c| Ok(c.put_profile(&workspace, &id, &attributes)))
                .map_err(ApiError::from)?
                .map_err(ApiError::from)
        }
    })
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    // The audit detail names the profile, never its values.
    Ok(with_detail(
        profile_response(status, &profile),
        format!("{}/{} v{}", profile.workspace, profile.id, profile.version),
    ))
}

#[derive(serde::Deserialize)]
struct SourceParams {
    workspace: Option<String>,
    /// Schema discovery: only this database schema.
    schema: Option<String>,
    /// Schema discovery: the table to give shape samples for.
    table: Option<String>,
    /// Schema discovery: how many sample rows (shapes, never values), at most 5.
    samples: Option<usize>,
    /// Mapping: this version instead of the latest.
    version: Option<i32>,
    /// Ingestion promote: resolve rows into clusters (ADR-0014).
    resolve: Option<bool>,
}

fn no_source(name: &str) -> ApiError {
    Diagnostic::invalid("source", format!("no source '{name}'"))
        .with_code("PLAT-CTL-003")
        .into()
}

async fn sources(State(state): State<Shared>, Query(params): Query<SourceParams>) -> ApiResult {
    let workspace = workspace(params.workspace);
    let list = with_control(&state, move |c| c.sources(&workspace)).await?;
    Ok(ok(list
        .iter()
        .map(control::sources::Source::view)
        .collect()))
}

async fn source(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.source(&workspace, &name)
    })
    .await?;
    found.map(|s| ok(s.view())).ok_or_else(|| no_source(&name))
}

async fn put_source(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let bad = |message: String| {
        ApiError::from(Diagnostic::invalid("source", message).with_code("PLAT-DSRC-001"))
    };
    let document: Value =
        serde_json::from_str(&body).map_err(|e| bad(format!("the body is not JSON: {e}")))?;
    let text = |key: &str| document.get(key).and_then(Value::as_str).map(str::to_owned);
    let input = control::sources::SourceInput {
        connector: text("connector").ok_or_else(|| bad("the body needs a connector".to_owned()))?,
        config: document.get("config").cloned().unwrap_or(Value::Null),
        description: text("description"),
        owner: text("owner"),
    };
    let workspace = workspace(params.workspace);
    let state2 = state.clone();
    let (saved, created) = blocking({
        let name = name.clone();
        move || {
            state2
                .pool
                .with(|c| Ok(c.put_source(&workspace, &name, &input)))
                .map_err(ApiError::from)?
                .map_err(ApiError::from)
        }
    })
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(with_detail(
        (status, axum::Json(saved.view())).into_response(),
        format!("{}/{} ({})", saved.workspace, saved.name, saved.connector),
    ))
}

async fn delete_source(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let removed = with_control(&state, {
        let name = name.clone();
        move |c| c.delete_source(&workspace, &name)
    })
    .await?;
    if !removed {
        return Err(no_source(&name));
    }
    Ok(with_detail(ok(json!({ "deleted": name })), detail))
}

/// Recent happenings: audit, failed syncs, quarantined records (E17-7).
async fn activity_feed(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<AuditParams>,
    Query(w): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(w.workspace);
    let limit = usize::try_from(params.limit.unwrap_or(30).clamp(1, 200)).unwrap_or(30);
    let subject = principal.subject;
    let feed = with_control(&state, move |c| c.activity_for(&workspace, &subject, limit)).await?;
    Ok(ok(feed))
}

/// Marks the feed as seen by the caller, so only newer items count as unread.
async fn activity_seen(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(w): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(w.workspace);
    let subject = principal.subject;
    let at = with_control(&state, move |c| c.mark_activity_seen(&workspace, &subject)).await?;
    Ok(ok(json!({ "seen_at": at.to_rfc3339() })))
}

async fn sources_health(
    State(state): State<Shared>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let sources = with_control(&state, move |c| c.source_health(&workspace)).await?;
    Ok(ok(json!({ "sources": sources })))
}

/// What disconnecting (or pausing) a source stops, before it happens (E18-7).
async fn source_impact(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.source_dependents(&workspace, &name)
    })
    .await?;
    let jobs: i64 = found
        .iter()
        .filter_map(|d| d["queued_or_running_jobs"].as_i64())
        .sum();
    Ok(ok(json!({
        "source": name,
        "pipelines": found,
        "queued_or_running_jobs": jobs,
        "note": "Disconnecting deletes the source and its mappings; the pipelines stay registered and fail on their next run. Pausing stops their schedules and can be undone.",
    })))
}

async fn set_paused(
    state: Shared,
    principal: Principal,
    name: String,
    params: SourceParams,
    paused: bool,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let by = principal.subject;
    let result = with_control(&state, move |c| {
        c.set_source_paused(&workspace, &name, paused, &by)
    })
    .await?;
    Ok(with_detail(ok(result), detail))
}

/// Sets or clears the hours a source may go without data (E22-8).
async fn set_freshness(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-DSRC-001")?;
    let hours = match document.get("hours") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .and_then(|h| i32::try_from(h).ok())
                .ok_or_else(|| {
                    ApiError::from(
                        Diagnostic::invalid(
                            "freshness",
                            "hours: a whole number, or null for the default",
                        )
                        .with_code("PLAT-DSRC-001"),
                    )
                })?,
        ),
    };
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}: {hours:?}");
    let done = with_control(&state, move |c| {
        c.set_freshness_sla(&workspace, &name, hours)
    })
    .await?;
    Ok(with_detail(ok(done), detail))
}

/// Sets or clears the volume floor of a source (E31-1).
async fn set_volume(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-DSRC-001")?;
    let percent = match document.get("min_percent") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .and_then(|p| i32::try_from(p).ok())
                .ok_or_else(|| {
                    ApiError::from(
                        Diagnostic::invalid(
                            "volume",
                            "min_percent: a whole number 0-100, or null for the default",
                        )
                        .with_code("PLAT-DSRC-001"),
                    )
                })?,
        ),
    };
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}: {percent:?}");
    let done = with_control(&state, move |c| {
        c.set_volume_floor(&workspace, &name, percent)
    })
    .await?;
    Ok(with_detail(ok(done), detail))
}

async fn pause_source(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    set_paused(state, principal, name, params, true).await
}

async fn resume_source(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    set_paused(state, principal, name, params, false).await
}

async fn test_source(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let state2 = state.clone();
    let (result, detail) = blocking({
        let name = name.clone();
        move || {
            let source = state2
                .pool
                .with(|c| c.source(&workspace, &name))
                .map_err(ApiError::from)?
                .ok_or_else(|| no_source(&name))?;
            let result =
                crate::sources::test(&source, &connectors::secrets::PlatformSecrets::from_env());
            state2
                .pool
                .with(|c| c.record_source_test(&workspace, &name, &result))
                .map_err(ApiError::from)?;
            let outcome = if result["ok"] == true { "ok" } else { "failed" };
            Ok((result, format!("{workspace}/{name}: {outcome}")))
        }
    })
    .await?;
    Ok(with_detail(ok(result), detail))
}

async fn source_schema(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let state2 = state.clone();
    let (schema, table, samples) = (params.schema, params.table, params.samples);
    let (found, detail) = blocking({
        let name = name.clone();
        move || {
            let source = state2
                .pool
                .with(|c| c.source(&workspace, &name))
                .map_err(ApiError::from)?
                .ok_or_else(|| no_source(&name))?;
            let found = crate::sources::discover_with(
                &source,
                &crate::sources::Discovery {
                    schema: schema.as_deref(),
                    table: table.as_deref(),
                    samples: samples.unwrap_or(0),
                    max_tables: 0,
                },
                &connectors::secrets::PlatformSecrets::from_env(),
            )?;
            Ok((found, format!("{workspace}/{name}")))
        }
    })
    .await?;
    Ok(with_detail(ok(found), detail))
}

async fn overview(State(state): State<Shared>, Query(params): Query<SourceParams>) -> ApiResult {
    let workspace = workspace(params.workspace);
    Ok(ok(
        with_control(&state, move |c| c.overview(&workspace)).await?
    ))
}

/// The vector writer's own status view, relayed (E29-17). The writer is a separate service that
/// depends on nothing here; this only reads its `/v1/status` with the token set for it.
async fn vector_writer(State(_state): State<Shared>) -> ApiResult {
    Ok(ok(blocking(|| Ok(read_vector_writer())).await?))
}

fn read_vector_writer() -> Value {
    let url = std::env::var("CDP_VECTOR_WRITER_URL")
        .ok()
        .filter(|u| !u.trim().is_empty());
    let token = std::env::var("CDP_VECTOR_WRITER_TOKEN_FILE")
        .ok()
        .and_then(|f| std::fs::read_to_string(f).ok())
        .or_else(|| std::env::var("CDP_VECTOR_WRITER_TOKEN").ok())
        .map(|t| t.trim().to_owned())
        .unwrap_or_default();
    relay_vector_writer(url.as_deref(), &token)
}

fn relay_vector_writer(url: Option<&str>, token: &str) -> Value {
    let Some(url) = url else {
        return json!({"configured": false});
    };
    let down = |reason: &str| json!({"configured": true, "reachable": false, "reason": reason});
    let call = connectors::http::builder()
        .timeout(std::time::Duration::from_secs(5))
        .redirects(0)
        .build()
        .get(&format!("{}/v1/status", url.trim_end_matches('/')))
        .set("Authorization", &format!("Bearer {token}"))
        .call();
    match call {
        Ok(resp) => match resp
            .into_string()
            .ok()
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
        {
            Some(mut v) => {
                v["configured"] = true.into();
                v["reachable"] = true.into();
                v
            }
            None => down("the writer's answer was not understood"),
        },
        Err(ureq::Error::Status(401, _)) => down("the writer refused the token"),
        Err(ureq::Error::Status(404, _)) => down("the writer has no status token set"),
        Err(ureq::Error::Status(code, _)) => down(&format!("the writer answered {code}")),
        Err(ureq::Error::Transport(_)) => down("cannot reach the writer"),
    }
}

#[derive(serde::Deserialize)]
struct EventParams {
    workspace: Option<String>,
    limit: Option<i64>,
    /// The `ts` of the last event of the previous page.
    before: Option<String>,
    /// The `id` of the last event of the previous page (with `before`).
    before_id: Option<String>,
    /// Only events at or after this time.
    after: Option<String>,
    /// Only this event type.
    #[serde(rename = "type")]
    kind: Option<String>,
    /// Only events from this source.
    source: Option<String>,
}

fn body_json(body: &str, code: &str) -> Result<Value, ApiError> {
    serde_json::from_str(body).map_err(|e| {
        Diagnostic::invalid("body", format!("the body is not JSON: {e}"))
            .with_code(code)
            .into()
    })
}

#[allow(clippy::too_many_lines)] // one request: parse, scope, limit, store, record
async fn append_events(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<EventParams>,
    body: String,
) -> ApiResult {
    let bad = |message: String| {
        ApiError::from(Diagnostic::invalid("events", message).with_code("PLAT-EVT-001"))
    };
    let document = body_json(&body, "PLAT-EVT-001")?;
    let list = document
        .get("events")
        .and_then(Value::as_array)
        .ok_or_else(|| bad("the body must be {\"events\": [...]}".to_owned()))?;
    let mut events = Vec::new();
    for (i, e) in list.iter().enumerate() {
        let text = |k: &str| e.get(k).and_then(Value::as_str).map(str::to_owned);
        let ts = match text("ts") {
            Some(t) => Some(
                chrono::DateTime::parse_from_rfc3339(&t)
                    .map_err(|_| bad(format!("events[{i}] ts: expected an RFC 3339 time")))?
                    .with_timezone(&chrono::Utc),
            ),
            None => None,
        };
        events.push(control::events::EventInput {
            id: text("id"),
            profile_id: text("profile_id")
                .ok_or_else(|| bad(format!("events[{i}] profile_id is required")))?,
            kind: text("type").ok_or_else(|| bad(format!("events[{i}] type is required")))?,
            ts,
            properties: e.get("properties").cloned().unwrap_or(Value::Null),
            source: text("source"),
        });
    }
    let actor = principal.subject.clone();
    let mut workspace = workspace(params.workspace.clone());
    if let Some(only) = &principal.workspace {
        // A write key writes to its own workspace and no other.
        if params.workspace.as_deref().is_some_and(|w| w != only) {
            return Err(Diagnostic::invalid(
                "workspace",
                "this write key belongs to another workspace",
            )
            .with_code("PLAT-API-403")
            .into());
        }
        workspace.clone_from(only);
        let key_id = principal.subject.trim_start_matches("writekey:").to_owned();
        let allowed = &principal.kinds;
        if let Some(bad_kind) = events
            .iter()
            .find(|e| !allowed.is_empty() && !allowed.contains(&e.kind))
        {
            return Err(Diagnostic::invalid(
                "type",
                format!(
                    "this write key may not send '{}' events (allowed: {})",
                    bad_kind.kind,
                    allowed.join(", ")
                ),
            )
            .with_code("PLAT-API-403")
            .into());
        }
        let rate = state
            .keys
            .lock()
            .ok()
            .and_then(|k| {
                k.values()
                    .find(|(key, _)| key.id == key_id)
                    .map(|(key, _)| f64::from(key.rate_per_sec))
            })
            .unwrap_or(1000.0);
        #[allow(clippy::cast_precision_loss)] // a batch is at most a thousand
        if let Err(wait) = take_rate(&state, &key_id, rate, events.len() as f64).await {
            let mut response = ApiError::from(
                Diagnostic::invalid(
                    "rate",
                    format!("this key may send {rate} events a second: retry in {wait} s"),
                )
                .with_code("PLAT-API-429"),
            )
            .into_response();
            if let Ok(value) = header::HeaderValue::from_str(&wait.to_string()) {
                response.headers_mut().insert(header::RETRY_AFTER, value);
            }
            let refused = i64::try_from(events.len()).unwrap_or(0);
            let _ = with_control(&state, {
                let (workspace, actor) = (workspace.clone(), actor.clone());
                move |c| {
                    c.record_ingest(
                        &workspace,
                        "events_api",
                        &actor,
                        control::ingestlog::Delta {
                            batches: 1,
                            rate_limited: 1,
                            refused_events: refused,
                            ..Default::default()
                        },
                    )
                }
            })
            .await;
            return Ok(response);
        }
    }
    let state2 = state.clone();
    let ws_name = workspace.clone();
    let count = i64::try_from(events.len()).unwrap_or(0);
    let done = blocking(move || {
        state2
            .pool
            .with(|c| {
                let result = c.append_events(&workspace, &events);
                // What was taken in, or why not, goes to the monitor. A record
                // that cannot be written never fails the request.
                let delta = match &result {
                    Ok(d) => control::ingestlog::Delta {
                        batches: 1,
                        accepted: i64::try_from(d.accepted).unwrap_or(0),
                        duplicates: i64::try_from(d.duplicates).unwrap_or(0),
                        ..Default::default()
                    },
                    Err(problems) if problems.iter().all(|p| p.code == "PLAT-EVT-001") => {
                        control::ingestlog::Delta {
                            batches: 1,
                            invalid_batches: 1,
                            refused_events: count,
                            ..Default::default()
                        }
                    }
                    Err(_) => control::ingestlog::Delta::default(),
                };
                if delta != control::ingestlog::Delta::default()
                    && let Err(e) = c.record_ingest(&workspace, "events_api", &actor, delta)
                {
                    eprintln!("warning: ingestion was not recorded: {e}");
                }
                Ok(result)
            })
            .map_err(ApiError::from)?
            .map_err(ApiError::from)
    })
    .await?;
    Ok(with_detail(
        (
            StatusCode::ACCEPTED,
            axum::Json(json!({ "accepted": done.accepted, "duplicates": done.duplicates })),
        )
            .into_response(),
        format!(
            "{ws_name}: {} accepted, {} duplicate",
            done.accepted, done.duplicates
        ),
    ))
}

fn event_time(name: &str, text: &str) -> Result<chrono::DateTime<chrono::Utc>, ApiError> {
    chrono::DateTime::parse_from_rfc3339(text)
        .map(|t| t.with_timezone(&chrono::Utc))
        .map_err(|_| {
            ApiError::from(
                Diagnostic::invalid(name, "expected an RFC 3339 time").with_code("PLAT-EVT-001"),
            )
        })
}

/// A profile's timeline: newest first, filtered by type and time, paged by
/// `(ts, id)` so events that share a time are neither skipped nor repeated.
async fn customer_events(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<EventParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let before = match &params.before {
        Some(t) => Some((
            event_time("before", t)?,
            params.before_id.clone().unwrap_or_default(),
        )),
        None => None,
    };
    let after = params
        .after
        .as_deref()
        .map(|t| event_time("after", t))
        .transpose()?;
    let query = control::events::EventQuery {
        before,
        after,
        kind: params.kind,
        source: params.source,
        limit: params.limit.unwrap_or(100),
    };
    let limit = query.limit.clamp(1, 500);
    let events = with_control(&state, move |c| c.profile_events(&workspace, &id, &query)).await?;
    let next = i64::try_from(events.len()).is_ok_and(|n| n == limit);
    Ok(ok(json!({
        "events": events.iter().map(control::events::Event::view).collect::<Vec<_>>(),
        "next_before": events.last().filter(|_| next).map(|e| e.ts),
        "next_before_id": events.last().filter(|_| next).map(|e| e.id.clone()),
    })))
}

/// The directory archives are written to (E16-4).
fn archive_dir() -> Result<std::path::PathBuf, ApiError> {
    std::env::var("CDP_ARCHIVE_DIR")
        .ok()
        .filter(|d| !d.is_empty())
        .map(std::path::PathBuf::from)
        .ok_or_else(|| {
            ApiError::from(
                Diagnostic::invalid(
                    "archive",
                    "event archiving is off: CDP_ARCHIVE_DIR is not set",
                )
                .with_code("PLAT-ARC-003")
                .with_remediation("set it to a directory on durable storage"),
            )
        })
}

/// Moves a workspace's events before a day into Parquet files (E16-4).
async fn archive_events(
    State(state): State<Shared>,
    Query(params): Query<EventParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-ARC-001")?;
    let before = d
        .get("before")
        .and_then(Value::as_str)
        .and_then(|t| chrono::NaiveDate::parse_from_str(t, "%Y-%m-%d").ok())
        .ok_or_else(|| {
            ApiError::from(
                Diagnostic::invalid("archive", "before: a day, as YYYY-MM-DD")
                    .with_code("PLAT-ARC-001"),
            )
        })?;
    // Only complete days: today and the future are never archived.
    if before > chrono::Utc::now().date_naive() {
        return Err(ApiError::from(
            Diagnostic::invalid("archive", "before: not after today").with_code("PLAT-ARC-001"),
        ));
    }
    let dir = archive_dir()?;
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace} before {before}");
    let days = with_control(&state, move |c| c.archive_events(&workspace, &dir, before)).await?;
    Ok(with_detail(ok(json!({ "archived": days })), detail))
}

async fn list_archives(
    State(state): State<Shared>,
    Query(params): Query<EventParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let out = with_control(&state, move |c| c.event_archives(&workspace)).await?;
    Ok(ok(json!({ "archives": out })))
}

/// A customer's events that were moved to the archive, newest first.
async fn archived_events(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<EventParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = usize::try_from(params.limit.unwrap_or(100)).unwrap_or(100);
    let events = with_control(&state, move |c| c.archived_events(&workspace, &id, limit)).await?;
    Ok(ok(json!({
        "events": events.iter().map(control::events::Event::view).collect::<Vec<_>>(),
    })))
}

#[derive(serde::Deserialize)]
struct GraphParams {
    workspace: Option<String>,
    /// How far back to follow merges (1 to 4; default 1).
    hops: Option<u32>,
}

/// The identity graph of one customer (E24-3).
async fn customer_graph(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<GraphParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let hops = params.hops.unwrap_or(1).clamp(1, 4);
    let found = with_control(&state, {
        let id = id.clone();
        move |c| c.identity_graph(&workspace, &id, hops)
    })
    .await?;
    found.map(ok).ok_or_else(|| {
        Diagnostic::invalid("customer", format!("no identity for '{id}'"))
            .with_code("PLAT-CTL-003")
            .into()
    })
}

fn no_segment(name: &str) -> ApiError {
    Diagnostic::invalid("segment", format!("no segment '{name}'"))
        .with_code("PLAT-CTL-003")
        .into()
}

async fn list_segments(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let found = with_control(&state, move |c| c.segments(&workspace)).await?;
    Ok(ok(json!({ "segments": found })))
}

async fn get_segment(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.segment(&workspace, &name)
    })
    .await?;
    found.map(ok).ok_or_else(|| no_segment(&name))
}

async fn put_segment(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-QRY-001")?;
    let definition = document.get("definition").cloned().unwrap_or(json!({}));
    let description = document
        .get("description")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let me = principal.subject;
    let (saved, created) = with_control(&state, move |c| {
        c.put_segment(&workspace, &name, &me, description.as_deref(), &definition)
    })
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(with_detail(
        (status, axum::Json(saved)).into_response(),
        detail,
    ))
}

async fn publish_segment(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-QRY-001")?
    };
    let version = document
        .get("version")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok());
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let me = principal.subject;
    let review = second_approver_required(&state);
    let saved = with_control(&state, move |c| {
        if review {
            let r = c.segment_reviews(&workspace, &name, version)?;
            if r.is_some_and(|r| r["reviewed"] != true) {
                return Err(Diagnostic::invalid(
                    "segment",
                    "this version needs a review from someone other than its author before it goes live (POST /v1/segments/{name}/review)",
                )
                .with_code("PLAT-API-403"));
            }
        }
        c.publish_segment(&workspace, &name, &me, version)
    })
    .await?;
    Ok(with_detail(ok(saved), detail))
}

/// Records a review of a segment version (E25-7).
async fn review_segment(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-QRY-001")?
    };
    let version = document
        .get("version")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok());
    let note = document
        .get("note")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let me = principal.subject;
    let strict = second_approver_required(&state);
    let done = with_control(&state, move |c| {
        c.review_segment(&workspace, &name, &me, version, note.as_deref(), strict)
    })
    .await?;
    Ok(with_detail(ok(done), detail))
}

/// The reviews of a segment, and whether its newest version has one (E25-7).
async fn segment_reviews(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let review_required = second_approver_required(&state);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.segment_reviews(&workspace, &name, None)
    })
    .await?;
    found
        .map(|mut v| {
            v["required"] = json!(review_required);
            ok(v)
        })
        .ok_or_else(|| no_segment(&name))
}

async fn rollback_segment(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-QRY-001")?;
    let to = document
        .get("version")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| {
            ApiError::from(
                Diagnostic::invalid("segment", "version: the version to go back to")
                    .with_code("PLAT-QRY-001"),
            )
        })?;
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}: back to version {to}");
    let me = principal.subject;
    let saved = with_control(&state, move |c| {
        c.rollback_segment(&workspace, &name, &me, to)
    })
    .await?;
    Ok(with_detail(ok(saved), detail))
}

async fn evaluate_segment(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let full = params.full == Some(true);
    let by = principal.subject;
    let done = with_control(&state, move |c| {
        let mut result = c.evaluate_segment_mode(&workspace, &name, full)?;
        // Audiences set to follow this segment are synced when its members moved (E28-9). The key
        // is the second, so sending the same request twice at once syncs once.
        let key = format!("manual-{name}-{}", chrono::Utc::now().timestamp());
        let synced = c.sync_following(&workspace, &name, &result, &by, &key);
        if !synced.is_empty() {
            result["audiences_synced"] = synced
                .iter()
                .map(|r| json!({"audience": r.name, "error": r.error}))
                .collect();
        }
        Ok(result)
    })
    .await?;
    Ok(with_detail(ok(done), detail))
}

#[derive(serde::Deserialize)]
struct OverlapParams {
    workspace: Option<String>,
    /// The other segment.
    with: Option<String>,
}

/// How many members two segments share (E25-5).
async fn segment_overlap(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<OverlapParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let other = params.with.ok_or_else(|| {
        ApiError::from(
            Diagnostic::invalid("segment", "with: the other segment to compare with")
                .with_code("PLAT-QRY-001"),
        )
    })?;
    let found = with_control(&state, {
        let (name, other) = (name.clone(), other.clone());
        move |c| c.segment_overlap(&workspace, &name, &other)
    })
    .await?;
    found.map(ok).ok_or_else(|| no_segment(&name))
}

/// Records the segment's size and a digest of its members now (E25-8).
async fn take_segment_snapshot(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let me = principal.subject;
    let done = with_control(&state, move |c| c.snapshot_segment(&workspace, &name, &me)).await?;
    Ok(with_detail(
        (StatusCode::CREATED, axum::Json(done)).into_response(),
        detail,
    ))
}

/// The snapshots of a segment and a reconciliation of the newest one against the log.
async fn list_segment_snapshots(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(20);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.segment_snapshots(&workspace, &name, limit)
    })
    .await?;
    found.map(ok).ok_or_else(|| no_segment(&name))
}

async fn list_refresh_schedules(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let out = with_control(&state, move |c| c.refresh_schedules(&workspace)).await?;
    Ok(ok(json!({ "schedules": out })))
}

/// Sets how often a segment is evaluated or an audience synced (`{"cron", "timezone", "enabled"}`).
async fn put_refresh_schedule(
    State(state): State<Shared>,
    Path((kind, name)): Path<(String, String)>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-SCH-001")?;
    let cron = d
        .get("cron")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let timezone = d
        .get("timezone")
        .and_then(Value::as_str)
        .unwrap_or("UTC")
        .to_owned();
    let enabled = d.get("enabled").and_then(Value::as_bool).unwrap_or(true);
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{kind}/{name}: {cron} {timezone}");
    let out = with_control(&state, move |c| {
        c.put_refresh_schedule(&workspace, &kind, &name, &cron, &timezone, enabled)
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

async fn delete_refresh_schedule(
    State(state): State<Shared>,
    Path((kind, name)): Path<(String, String)>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{kind}/{name}");
    with_control(&state, move |c| {
        c.delete_refresh_schedule(&workspace, &kind, &name)
    })
    .await?;
    Ok(with_detail(ok(json!({ "removed": true })), detail))
}

async fn segment_members(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let (limit, after) = (params.limit.unwrap_or(100), params.after);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.segment_members(&workspace, &name, limit, after.as_deref())
    })
    .await?;
    found.map(ok).ok_or_else(|| no_segment(&name))
}

async fn segment_history(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(100);
    let before = params.after.and_then(|a| a.parse::<i64>().ok());
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.segment_history(&workspace, &name, limit, before)
    })
    .await?;
    found.map(ok).ok_or_else(|| no_segment(&name))
}

fn no_audience(name: &str) -> ApiError {
    Diagnostic::invalid("audience", format!("no audience '{name}'"))
        .with_code("PLAT-CTL-003")
        .into()
}

async fn list_audiences(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let found = with_control(&state, move |c| c.audiences(&workspace)).await?;
    Ok(ok(json!({ "audiences": found })))
}

async fn get_audience(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.audience(&workspace, &name)
    })
    .await?;
    found.map(ok).ok_or_else(|| no_audience(&name))
}

async fn put_audience(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-QRY-001")?;
    let text = |k: &str| document.get(k).and_then(Value::as_str).map(str::to_owned);
    let (segment, purpose, description) = (
        text("segment").unwrap_or_default(),
        text("purpose").unwrap_or_default(),
        text("description"),
    );
    let destination = document
        .get("destination")
        .cloned()
        .unwrap_or(json!({"kind": "pull"}));
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}: {segment} for {purpose}");
    let me = principal.subject;
    let (saved, created) = with_control(&state, move |c| {
        c.put_audience(
            &workspace,
            &name,
            &me,
            description.as_deref(),
            &segment,
            &purpose,
            &destination,
        )
    })
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(with_detail(
        (status, axum::Json(saved)).into_response(),
        detail,
    ))
}

async fn sync_audience(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-QRY-001")?
    };
    let key = document
        .get("key")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let me = principal.subject;
    let done = with_control(&state, move |c| {
        c.sync_audience(&workspace, &name, &me, key.as_deref())
    })
    .await?;
    Ok(with_detail(ok(done), detail))
}

async fn audience_syncs(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(50);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.audience_syncs(&workspace, &name, limit)
    })
    .await?;
    found
        .map(|s| ok(json!({ "syncs": s })))
        .ok_or_else(|| no_audience(&name))
}

async fn audience_changes(
    State(state): State<Shared>,
    Path((name, id)): Path<(String, i64)>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let (limit, after) = (params.limit.unwrap_or(1000), params.after);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.sync_changes(&workspace, &name, id, limit, after.as_deref())
    })
    .await?;
    found.map(ok).ok_or_else(|| no_audience(&name))
}

/// What became of each member change of a sync: sent, changed since, suppressed, capped (E28-10).
async fn audience_sync_members(
    State(state): State<Shared>,
    Path((name, id)): Path<(String, i64)>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let (limit, after) = (params.limit.unwrap_or(200), params.after);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.sync_member_status(&workspace, &name, id, after.as_deref(), limit)
    })
    .await?;
    found.map(ok).ok_or_else(|| no_audience(&name))
}

/// The deliveries of an audience, newest first (E26-3).
async fn audience_deliveries(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(50);
    let deliveries = with_control(&state, move |c| {
        c.audience_deliveries(&workspace, &name, limit)
    })
    .await?;
    Ok(ok(json!({ "deliveries": deliveries })))
}

async fn sync_delivery(
    State(state): State<Shared>,
    Path((name, id)): Path<(String, i64)>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.sync_delivery(&workspace, &name, id)
    })
    .await?;
    found.map(ok).ok_or_else(|| no_audience(&name))
}

/// Sends a sync's delivery now: one that is queued or waiting, or one that failed (its attempts
/// start again).
async fn run_sync_delivery(
    State(state): State<Shared>,
    Path((name, id)): Path<(String, i64)>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}: sync {id}");
    let out = with_control(&state, move |c| {
        crate::audience_delivery::deliver_now(
            c,
            &workspace,
            &name,
            id,
            &connectors::secrets::PlatformSecrets::from_env(),
        )
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

async fn sync_facts(
    state: &Shared,
    name: String,
    id: i64,
    params: CustomerParams,
) -> Result<Value, ApiError> {
    let workspace = workspace(params.workspace);
    let shown = name.clone();
    with_control(state, move |c| c.sync_facts(&workspace, &name, id))
        .await?
        .ok_or_else(|| no_audience(&shown))
}

async fn sync_plan(
    State(state): State<Shared>,
    Path((name, id)): Path<(String, i64)>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    Ok(ok(crate::audience_delivery::plan(
        &sync_facts(&state, name, id, params).await?,
    )))
}

async fn sync_lineage(
    State(state): State<Shared>,
    Path((name, id)): Path<(String, i64)>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    Ok(ok(crate::audience_delivery::lineage(
        &sync_facts(&state, name, id, params).await?,
    )))
}

async fn ack_audience(
    State(state): State<Shared>,
    Path((name, id)): Path<(String, i64)>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-QRY-001")?;
    let received = document
        .get("received")
        .and_then(Value::as_i64)
        .ok_or_else(|| {
            ApiError::from(
                Diagnostic::invalid(
                    "audience",
                    "received: how many members the destination holds",
                )
                .with_code("PLAT-QRY-001"),
            )
        })?;
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}/{id}: {received}");
    let done = with_control(&state, move |c| {
        c.acknowledge_sync(&workspace, &name, id, received)
    })
    .await?;
    Ok(with_detail(ok(done), detail))
}

/// A customer's consent and its history (E24-4).
async fn customer_consent(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let found = with_control(&state, {
        let id = id.clone();
        move |c| c.consent_of(&workspace, &id)
    })
    .await?;
    found.map(ok).ok_or_else(|| {
        Diagnostic::invalid("customer", format!("no customer '{id}'"))
            .with_code("PLAT-CTL-003")
            .into()
    })
}

/// Grants or withdraws one purpose; audited, and kept in the history.
async fn set_consent(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path((id, purpose)): Path<(String, String)>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-CUST-001")?;
    let status = document
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let reason = document
        .get("reason")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{id}: {purpose} {status}");
    let actor = principal.subject;
    let changed = with_control(&state, {
        let (id, purpose) = (id.clone(), purpose.clone());
        move |c| {
            c.set_consent(
                &workspace,
                &id,
                &purpose,
                &status,
                &actor,
                reason.as_deref(),
            )
        }
    })
    .await?;
    Ok(with_detail(
        ok(json!({ "purpose": purpose, "changed": changed })),
        detail,
    ))
}

/// Applies consent decisions from another system (E24-4): one audited call, each row kept in
/// the history with the source as its reason. A bad row is reported and the others still land.
async fn import_consent(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-CUST-001")?;
    let source = document
        .get("source")
        .and_then(Value::as_str)
        .unwrap_or("import")
        .to_owned();
    let text = |row: &Value, key: &str| {
        row.get(key)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let rows: Vec<(String, String, String)> = document
        .get("records")
        .and_then(Value::as_array)
        .map(|records| {
            records
                .iter()
                .map(|r| {
                    (
                        text(r, "customer_id"),
                        text(r, "purpose"),
                        text(r, "status"),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let workspace = workspace(params.workspace);
    let actor = principal.subject;
    let detail = format!("{workspace}: {} consent row(s) from {source}", rows.len());
    let (changed, unchanged, errors) = with_control(&state, move |c| {
        c.import_consent(&workspace, &actor, &source, &rows)
    })
    .await?;
    Ok(with_detail(
        ok(json!({
            "changed": changed,
            "unchanged": unchanged,
            "errors": errors.iter().map(|(row, message)| json!({ "row": row, "message": message })).collect::<Vec<_>>(),
        })),
        format!("{detail}: {changed} changed"),
    ))
}

/// One customer with where each attribute came from (E24-1).
/// What changed on a customer and when (E24-1). Personal attributes show only that they changed.
async fn customer_changes(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(50);
    let found = with_control(&state, {
        let id = id.clone();
        move |c| c.profile_changes(&workspace, &id, limit)
    })
    .await?;
    found
        .map(|changes| ok(json!({ "changes": changes })))
        .ok_or_else(|| {
            Diagnostic::invalid("customer", format!("no customer '{id}'"))
                .with_code("PLAT-CTL-003")
                .into()
        })
}

async fn customer_aggregate(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let found = with_control(&state, {
        let id = id.clone();
        move |c| c.customer_aggregate(&workspace, &id)
    })
    .await?;
    found.map(ok).ok_or_else(|| {
        Diagnostic::invalid("customer", format!("no customer '{id}'"))
            .with_code("PLAT-CTL-003")
            .into()
    })
}

async fn batch_customers(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-CUST-001")?;
    let bad = |message: &str| {
        ApiError::from(Diagnostic::invalid("customers", message).with_code("PLAT-CUST-001"))
    };
    let list = document
        .get("profiles")
        .and_then(Value::as_array)
        .ok_or_else(|| bad("the body must be {\"profiles\": [{\"id\", \"attributes\"}...]}"))?;
    if list.is_empty() || list.len() > 1000 {
        return Err(bad("send 1 to 1000 profiles"));
    }
    let items: Vec<(String, serde_json::Map<String, Value>)> = list
        .iter()
        .map(|p| {
            (
                p.get("id")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned(),
                p.get("attributes")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default(),
            )
        })
        .collect();
    let workspace = workspace(params.workspace);
    let state2 = state.clone();
    let ws_name = workspace.clone();
    let result = blocking(move || {
        state2
            .pool
            .with(|c| {
                let (mut created, mut changed, mut errors) = (0u64, 0u64, Vec::new());
                for (index, (id, attributes)) in items.iter().enumerate() {
                    match c.put_profile(&workspace, id, attributes) {
                        Ok((_, true)) => created += 1,
                        Ok((_, false)) => changed += 1,
                        Err(diagnostics) => errors.push(json!({
                            "index": index, "id": id, "diagnostics": diagnostics,
                        })),
                    }
                }
                Ok(json!({ "created": created, "replaced_or_unchanged": changed, "errors": errors }))
            })
            .map_err(ApiError::from)
    })
    .await?;
    let detail = format!(
        "{ws_name}: {} created, {} replaced, {} refused",
        result["created"],
        result["replaced_or_unchanged"],
        result["errors"].as_array().map_or(0, Vec::len)
    );
    Ok(with_detail(ok(result), detail))
}

fn mapping_parts(
    document: &Value,
    code: &'static str,
) -> Result<(String, serde_json::Map<String, Value>), ApiError> {
    let bad =
        |message: &str| ApiError::from(Diagnostic::invalid("mapping", message).with_code(code));
    let id_column = document
        .get("id_column")
        .and_then(Value::as_str)
        .ok_or_else(|| bad("the body needs id_column"))?
        .to_owned();
    let mapping = document
        .get("mapping")
        .and_then(Value::as_object)
        .cloned()
        .ok_or_else(|| bad("the body needs mapping: {attribute: source column}"))?;
    Ok((id_column, mapping))
}

async fn put_mapping(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-MAP-001")?;
    let (id_column, mapping) = mapping_parts(&document, "PLAT-MAP-001")?;
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let (saved, created) = blocking({
        let state = state.clone();
        move || {
            state
                .pool
                .with(|c| Ok(c.put_mapping(&workspace, &name, &id_column, &mapping)))
                .map_err(ApiError::from)?
                .map_err(ApiError::from)
        }
    })
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(with_detail(
        (status, axum::Json(saved.view())).into_response(),
        format!("{detail} v{}", saved.version),
    ))
}

async fn get_mapping(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let version = params.version;
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.mapping(&workspace, &name, version)
    })
    .await?;
    found.map_or_else(
        || {
            Err(
                Diagnostic::invalid("mapping", format!("no mapping for '{name}'"))
                    .with_code("PLAT-CTL-003")
                    .into(),
            )
        },
        |m| Ok(ok(m.view())),
    )
}

async fn mapping_versions(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let list = with_control(&state, move |c| c.mapping_versions(&workspace, &name)).await?;
    Ok(ok(Value::Array(
        list.iter().map(control::mappings::Mapping::view).collect(),
    )))
}

#[derive(serde::Deserialize)]
struct MappingDiffParams {
    workspace: Option<String>,
    from: Option<i32>,
    to: Option<i32>,
    version: Option<i32>,
}

fn version_param(value: Option<i32>, what: &str) -> Result<i32, ApiError> {
    value.ok_or_else(|| {
        ApiError::from(
            Diagnostic::invalid("mapping", format!("{what}: a mapping version number"))
                .with_code("PLAT-MAP-001"),
        )
    })
}

/// The difference between two mapping versions (E20-6).
async fn mapping_diff(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<MappingDiffParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let from = version_param(params.from, "from")?;
    let to = version_param(params.to, "to")?;
    let out = with_control(&state, move |c| c.mapping_diff(&workspace, &name, from, to)).await?;
    Ok(ok(out))
}

/// What a rollback to `version` would change and which pipelines read it.
async fn mapping_impact(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<MappingDiffParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let version = version_param(params.version, "version")?;
    let out = with_control(&state, move |c| {
        c.mapping_impact(&workspace, &name, version)
    })
    .await?;
    Ok(ok(out))
}

/// Goes back to an earlier mapping as a new version; the history stays.
async fn rollback_mapping(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-MAP-001")?;
    let version = document
        .get("version")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok());
    let version = version_param(version, "version")?;
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}: back to version {version}");
    let (saved, created) = blocking({
        let state = state.clone();
        move || {
            state
                .pool
                .with(|c| Ok(c.rollback_mapping(&workspace, &name, version)))
                .map_err(ApiError::from)?
                .map_err(ApiError::from)
        }
    })
    .await?;
    let mut view = saved.view();
    view["created"] = json!(created);
    Ok(with_detail(
        (StatusCode::OK, axum::Json(view)).into_response(),
        detail,
    ))
}

async fn preview_mapping(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-MAP-001")?;
    let (id_column, mapping) = mapping_parts(&document, "PLAT-MAP-001")?;
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let state2 = state.clone();
    let out = blocking({
        let name = name.clone();
        move || {
            let custom = state2
                .pool
                .with(|c| c.custom_kinds(&workspace))
                .map_err(ApiError::from)?;
            let problems = control::ingest::check_mapping(&id_column, &mapping, &custom);
            if !problems.is_empty() {
                return Err(ApiError::from(
                    problems
                        .into_iter()
                        .map(|d| {
                            Diagnostic::invalid("mapping", d.message).with_code("PLAT-MAP-001")
                        })
                        .collect::<Vec<_>>(),
                ));
            }
            let source = state2
                .pool
                .with(|c| c.source(&workspace, &name))
                .map_err(ApiError::from)?
                .ok_or_else(|| no_source(&name))?;
            let rules = state2
                .pool
                .with(|c| c.source_rules(&workspace, &name))
                .map_err(ApiError::from)?;
            let warn_rules = state2
                .pool
                .with(|c| c.source_warn_rules(&workspace, &name))
                .map_err(ApiError::from)?;
            let expressions = state2
                .pool
                .with(|c| c.custom_rule_map(&workspace))
                .map_err(ApiError::from)?;
            let today = chrono::Utc::now().date_naive();
            let rows = crate::sources::preview_rows(
                &source,
                &id_column,
                &mapping,
                5,
                &connectors::secrets::PlatformSecrets::from_env(),
            )?;
            // The same checks a promotion applies, then masked: a preview
            // never shows a personal value in the clear.
            let shown: Vec<Value> = rows
                .iter()
                .map(|(id, values)| {
                    let (attributes, mut reasons) = control::ingest::check_row(&custom, |n| {
                        values.get(n).and_then(Value::as_str).map(str::to_owned)
                    });
                    if reasons.is_empty() {
                        reasons.extend(control::rules::check_custom(
                            &rules,
                            &expressions,
                            &attributes,
                            today,
                        ));
                    }
                    // Rules in warn mode: the row would land, and these are the warnings it would keep.
                    let warnings = if reasons.is_empty() {
                        control::rules::check_custom(&warn_rules, &expressions, &attributes, today)
                    } else {
                        Vec::new()
                    };
                    if id.as_deref().is_none_or(str::is_empty) {
                        reasons.push("profile_id: missing".to_owned());
                    }
                    json!({
                        "profile_id": id,
                        "ok": reasons.is_empty(),
                        "attributes": control::customers::mask_attributes(&attributes),
                        "reasons": reasons,
                        "warnings": warnings,
                    })
                })
                .collect();
            Ok(json!({ "preview": true, "rows": shown }))
        }
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

const XLSX: &str = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet";

async fn export_mapping(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let version = params.version;
    let found = with_control(&state, {
        let name = name.clone();
        move |c| c.mapping(&workspace, &name, version)
    })
    .await?;
    let Some(mapping) = found else {
        return Err(
            Diagnostic::invalid("mapping", format!("no mapping for '{name}'"))
                .with_code("PLAT-CTL-003")
                .into(),
        );
    };
    let bytes = crate::mapping::export_customer_mapping(&mapping).map_err(ApiError::from)?;
    let disposition = format!(
        "attachment; filename=\"{name}-mapping-v{}.xlsx\"",
        mapping.version
    );
    Ok((
        [
            (header::CONTENT_TYPE, XLSX.to_owned()),
            (header::CONTENT_DISPOSITION, disposition),
        ],
        bytes,
    )
        .into_response())
}

async fn import_mapping(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: axum::body::Bytes,
) -> ApiResult {
    use std::io::Write as _;
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let state2 = state.clone();
    let (saved, created) = blocking(move || {
        // The workbook reader takes a path: a private temporary file, removed
        // whatever happens.
        static COUNTER: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
        let path = std::env::temp_dir().join(format!(
            "cdp-mapping-{}-{}.xlsx",
            std::process::id(),
            COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
        ));
        let write = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)
            .and_then(|mut f| f.write_all(&body));
        let parsed = write
            .map_err(|e| {
                vec![Diagnostic::invalid("workbook", e.to_string()).with_code("PLAT-MAP-001")]
            })
            .and_then(|()| crate::mapping::import_customer_mapping(&path));
        let _ = std::fs::remove_file(&path);
        let (id_column, mapping) = parsed.map_err(ApiError::from)?;
        state2
            .pool
            .with(|c| Ok(c.put_mapping(&workspace, &name, &id_column, &mapping)))
            .map_err(ApiError::from)?
            .map_err(ApiError::from)
    })
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(with_detail(
        (status, axum::Json(saved.view())).into_response(),
        format!("{detail} v{} (workbook)", saved.version),
    ))
}

/// How suggestions have fared against the mappings people saved (E20-3), on this workspace's
/// own use.
async fn suggestion_accuracy(
    State(state): State<Shared>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    Ok(ok(with_control(&state, move |c| {
        c.suggestion_accuracy(&workspace)
    })
    .await?))
}

async fn suggest_mapping(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let state2 = state.clone();
    let out = blocking({
        let name = name.clone();
        move || {
            let source = state2
                .pool
                .with(|c| c.source(&workspace, &name))
                .map_err(ApiError::from)?
                .ok_or_else(|| no_source(&name))?;
            let columns = crate::sources::sample_columns(
                &source,
                &connectors::secrets::PlatformSecrets::from_env(),
            )?;
            let answer = control::suggest::suggest(&columns);
            // Remembered so the next save can be compared with it (E20-3); never fails the call.
            let _ = state2
                .pool
                .with(|c| c.record_suggestion(&workspace, &name, &answer));
            Ok(answer)
        }
    })
    .await?;
    let links = out["links"].as_array().map_or(0, Vec::len);
    Ok(with_detail(ok(out), format!("{detail}: {links} suggested")))
}

#[allow(clippy::too_many_lines)] // one request, read top to bottom
async fn plan_ingestion(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ING-001")?;
    // A mapping in the body is saved first (a new version only if it
    // differs); without one, the stored version in `mapping_version`, or the
    // latest, is used.
    let inline = if document.get("mapping").is_some() {
        Some(mapping_parts(&document, "PLAT-ING-001")?)
    } else {
        None
    };
    let wanted = document
        .get("mapping_version")
        .and_then(Value::as_i64)
        .and_then(|v| i32::try_from(v).ok());
    // `{"incremental": {"column": "updated_at"}}` loads only rows past the stored watermark.
    let incremental = document
        .pointer("/incremental/column")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let landing_secret = document
        .get("landing_secret")
        .and_then(Value::as_str)
        .unwrap_or("cdp-control")
        .to_owned();
    // `{"register": true}` also puts the pipeline in the registry; `{"schedule": {"cron": ...}}`
    // makes it a scheduled pipeline (E19-1), so the scheduler runs it with no CLI step.
    let register_it = document
        .get("register")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let schedule = document.get("schedule").filter(|v| !v.is_null()).cloned();
    if schedule.is_some() && !register_it {
        return Err(Diagnostic::invalid(
            "schedule",
            "a schedule needs \"register\": true: only a registered pipeline is scheduled",
        )
        .with_code("PLAT-ING-001")
        .into());
    }
    let workspace = workspace(params.workspace);
    let state2 = state.clone();
    let ws_name = workspace.clone();
    let (mut pipeline, table, version) = blocking({
        let name = name.clone();
        move || {
            let source = state2
                .pool
                .with(|c| c.source(&workspace, &name))
                .map_err(ApiError::from)?
                .ok_or_else(|| no_source(&name))?;
            // A paused source builds no new ingestion pipeline either (E18-7).
            state2
                .pool
                .with(|c| c.ensure_source_active(&workspace, &name))
                .map_err(ApiError::from)?;
            let stored = if let Some((id_column, mapping)) = inline {
                state2
                    .pool
                    .with(|c| Ok(c.put_mapping(&workspace, &name, &id_column, &mapping)))
                    .map_err(ApiError::from)?
                    .map_err(ApiError::from)?
                    .0
            } else {
                state2
                    .pool
                    .with(|c| c.mapping(&workspace, &name, wanted))
                    .map_err(ApiError::from)?
                    .ok_or_else(|| {
                        ApiError::from(
                            Diagnostic::invalid(
                                "ingestion",
                                "no mapping: save one with PUT /v1/sources/{name}/mapping or send it in the body",
                            )
                            .with_code("PLAT-ING-001"),
                        )
                    })?
            };
            let custom = state2
                .pool
                .with(|c| c.custom_kinds(&workspace))
                .map_err(ApiError::from)?;
            let table = state2
                .pool
                .with(|c| c.ensure_landing(&workspace, &name))
                .map_err(ApiError::from)?;
            if incremental.is_some() {
                state2
                    .pool
                    .with(|c| c.key_landing(&workspace, &name))
                    .map_err(ApiError::from)?;
            }
            // A file source reads only under the file root, and the pipeline names the file by
            // its canonical path (E19-1).
            let mut source = source;
            // An object-store URL (s3://, gs://, az://) is read through the store's own
            // credentials, so it has no local root to stay under.
            if matches!(source.connector.as_str(), "csv" | "parquet" | "delta")
                && let Some(path) = source.config.get("path").and_then(Value::as_str)
                && !path.starts_with("secret://")
                && !connectors::formats::is_object_url(path)
            {
                source.config["path"] = json!(
                    crate::sources::allowed_file(path).map_err(ApiError::from)?
                );
            }
            let doc = control::ingest::ingest_pipeline(
                &workspace,
                &name,
                &source,
                &stored.id_column,
                &stored.mapping,
                &custom,
                &landing_secret,
                &table,
                incremental.as_deref(),
            )
            .map_err(ApiError::from)?;
            state2
                .pool
                .with(|c| c.mark_mapping_used(&workspace, &name, stored.version))
                .map_err(ApiError::from)?;
            Ok((doc, table, stored.version))
        }
    })
    .await?;
    if let Some(schedule) = schedule {
        pipeline["spec"]["lifecycle"] = json!("scheduled");
        pipeline["spec"]["schedule"] = schedule;
    }
    let yaml = serde_yaml_ng::to_string(&pipeline).map_err(|e| {
        ApiError::from(Diagnostic::invalid("ingestion", e.to_string()).with_code("PLAT-ING-001"))
    })?;
    let mut answer =
        json!({ "pipeline": yaml, "landing_table": table, "mapping_version": version });
    let mut detail = format!("{ws_name}/{name} mapping v{version}");
    if register_it {
        let parsed = blocking({
            let yaml = yaml.clone();
            move || crate::validate_yaml(&yaml).map_err(ApiError::from)
        })
        .await?;
        let registered = with_control(&state, move |c| {
            c.register(&parsed, &yaml, chrono::Utc::now())
        })
        .await?;
        let _ = write!(
            detail,
            ", registered {} v{}{}",
            registered.name,
            registered.version,
            if registered.changed {
                ""
            } else {
                " (unchanged)"
            }
        );
        answer["registered"] = views::registered(&registered);
    }
    Ok(with_detail(ok(answer), detail))
}

/// The many-tables migration job: one pipeline per table, from this source to a registered
/// target. Without "tables" every base table the source shows (optionally of one "schema") is
/// planned. With "register": true each is registered, and one table that fails does not stop
/// the others.
#[allow(clippy::too_many_lines)] // one request, read top to bottom
async fn plan_migration(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-MIG-001")?;
    let text = |key: &str| document.get(key).and_then(Value::as_str).map(str::to_owned);
    let target = text("target").ok_or_else(|| {
        ApiError::from(
            Diagnostic::invalid("target", "name the registered source to write to")
                .with_code("PLAT-MIG-001"),
        )
    })?;
    let listed: Option<Vec<String>> = document.get("tables").and_then(Value::as_array).map(|t| {
        t.iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    });
    let keys: std::collections::BTreeMap<String, Vec<String>> = document
        .get("keys")
        .and_then(Value::as_object)
        .map(|k| {
            k.iter()
                .map(|(table, cols)| {
                    (
                        table.clone(),
                        cols.as_array()
                            .map(|c| {
                                c.iter()
                                    .filter_map(Value::as_str)
                                    .map(str::to_owned)
                                    .collect()
                            })
                            .unwrap_or_default(),
                    )
                })
                .collect()
        })
        .unwrap_or_default();
    let (mode, prefix, schema) = (
        text("mode"),
        text("prefix").unwrap_or_default(),
        text("schema"),
    );
    let create_table = document
        .get("create_table")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let schedule = document.get("schedule").filter(|v| !v.is_null()).cloned();
    let register_it = document
        .get("register")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let use_keys = document
        .get("use_primary_keys")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    let workspace = workspace(params.workspace);
    let ws = workspace.clone();
    let state2 = state.clone();
    let source_name = name.clone();
    let planned = blocking(move || {
        let source = state2
            .pool
            .with(|c| c.source(&workspace, &source_name))
            .map_err(ApiError::from)?
            .ok_or_else(|| no_source(&source_name))?;
        state2
            .pool
            .with(|c| c.ensure_source_active(&workspace, &source_name))
            .map_err(ApiError::from)?;
        let destination = state2
            .pool
            .with(|c| c.source(&workspace, &target))
            .map_err(ApiError::from)?
            .ok_or_else(|| no_source(&target))?;
        state2
            .pool
            .with(|c| c.ensure_source_active(&workspace, &target))
            .map_err(ApiError::from)?;
        // The source's tables and their primary keys, so a table with a key is upserted on it
        // without anyone typing the key (E36-27). A key given in the request wins.
        let found = crate::sources::discover_many(
            &source,
            schema.as_deref(),
            &connectors::secrets::PlatformSecrets::from_env(),
            crate::migration::MAX_TABLES,
        )
        .map_err(ApiError::from)?;
        let discovered: Vec<(String, Vec<String>)> = found["tables"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|t| t["type"].as_str().is_some_and(|k| k.contains("base table")))
            .filter_map(|t| {
                let table = t["table"].as_str()?;
                let name = match t["schema"].as_str().filter(|s| !s.is_empty()) {
                    Some(s) if schema.is_some() => format!("{s}.{table}"),
                    _ => table.to_owned(),
                };
                let key = t["primary_key"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect();
                Some((name, key))
            })
            .collect();
        let tables =
            listed.unwrap_or_else(|| discovered.iter().map(|(name, _)| name.clone()).collect());
        // Keys are named by the bare table name, as the generator names its pipelines.
        let unqualified = |t: &str| t.rsplit_once('.').map_or(t, |(_, b)| b).to_owned();
        let mut keys = keys;
        if use_keys {
            for (name, key) in &discovered {
                if !key.is_empty() && tables.contains(name) {
                    keys.entry(unqualified(name)).or_insert_with(|| key.clone());
                }
            }
        }
        crate::migration::pipelines(&crate::migration::Request {
            source: &source_name,
            target: &target,
            target_connector: &destination.connector,
            tables,
            keys,
            mode: mode.as_deref(),
            create_table,
            prefix: &prefix,
            schedule,
        })
        .map_err(ApiError::from)
    })
    .await?;
    let mut rows = Vec::new();
    let mut failed = 0;
    for (table, pipeline, doc) in planned {
        let yaml = serde_yaml_ng::to_string(&doc).map_err(|e| {
            ApiError::from(
                Diagnostic::invalid("migration", e.to_string()).with_code("PLAT-MIG-001"),
            )
        })?;
        let sink = &doc["spec"]["sink"]["config"];
        let mut row = json!({
            "table": table, "pipeline": pipeline,
            "mode": sink["mode"].as_str().unwrap_or("append"),
            "keys": sink["keys"].clone(),
        });
        if register_it {
            let outcome = async {
                let expanded = customer_document(&state, &ws, yaml.clone()).await?;
                let parsed =
                    blocking(move || crate::validate_yaml(&expanded).map_err(ApiError::from))
                        .await?;
                let (w, y) = (ws.clone(), yaml.clone());
                with_control(&state, move |c| {
                    c.register_in(&w, &parsed, &y, chrono::Utc::now(), None)
                })
                .await
            }
            .await;
            match outcome {
                Ok(registered) => row["registered"] = views::registered(&registered),
                Err(e) => {
                    failed += 1;
                    row["error"] = json!(
                        e.0.iter()
                            .map(|d| d.message.clone())
                            .collect::<Vec<_>>()
                            .join("; ")
                    );
                }
            }
        } else {
            row["yaml"] = json!(yaml);
        }
        rows.push(row);
    }
    let detail = format!(
        "{ws}/{name}: {} pipelines{}",
        rows.len(),
        if register_it {
            format!(", {failed} not registered")
        } else {
            String::new()
        }
    );
    Ok(with_detail(
        ok(json!({ "count": rows.len(), "failed": failed, "pipelines": rows })),
        detail,
    ))
}

async fn promote_ingestion(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<SourceParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let state2 = state.clone();
    let asked = params.resolve;
    // The call can still say so either way; without it the workspace's setting decides.
    let (resolve, result) = blocking(move || {
        state2
            .pool
            .with(|c| {
                c.ensure_source_active(&workspace, &name)?;
                let resolve = match asked {
                    Some(r) => r,
                    None => c.resolve_on_promote(&workspace)?,
                };
                Ok((resolve, c.promote_landing(&workspace, &name, resolve)?))
            })
            .map_err(ApiError::from)
    })
    .await?;
    let mut body = json!({
        "read": result.read, "created": result.created, "replaced": result.replaced,
        "unchanged": result.unchanged, "rejected": result.rejected, "warned": result.warned,
    });
    let mut summary = format!(
        "{detail}: {} created, {} replaced, {} unchanged, {} rejected",
        result.created, result.replaced, result.unchanged, result.rejected
    );
    if resolve {
        body["merged"] = json!(result.merged);
        body["blocked"] = json!(result.blocked);
        let _ = write!(
            summary,
            ", {} merged, {} blocked (resolved)",
            result.merged, result.blocked
        );
    }
    Ok(with_detail(ok(body), summary))
}

async fn customer_identity(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let found = with_control(&state, {
        let id = id.clone();
        move |c| {
            let target = c.resolve_alias(&workspace, &id)?.unwrap_or(id);
            c.identity_of(&workspace, &target)
        }
    })
    .await?;
    found.map_or_else(
        || {
            Err(
                Diagnostic::invalid("customer", format!("no identity record for '{id}'"))
                    .with_code("PLAT-CTL-003")
                    .into(),
            )
        },
        |v| Ok(ok(v)),
    )
}

async fn identity_stats(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let counts = with_control(&state, move |c| c.identity_stats(&workspace)).await?;
    Ok(ok(json!({
        "records": counts.records, "profiles": counts.profiles,
        "clusters_with_many_records": counts.clusters_with_many, "merges": counts.merges,
        "blocked": counts.blocked, "oversized_keys": counts.oversized_keys,
    })))
}

async fn get_survivorship(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let rules = with_control(&state, move |c| c.survivorship(&workspace)).await?;
    Ok(ok(json!({ "rules": rules })))
}

async fn put_survivorship(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ID-001")?;
    let bad = |m: &str| -> ApiError {
        Diagnostic::invalid("rules", m.to_owned())
            .with_code("PLAT-ID-001")
            .into()
    };
    let map = document
        .get("rules")
        .and_then(Value::as_object)
        .ok_or_else(|| bad("send {\"rules\": {attribute: {strategy, sources}}}"))?;
    let mut rules = Vec::new();
    for (attribute, rule) in map {
        let strategy = rule
            .get("strategy")
            .and_then(Value::as_str)
            .ok_or_else(|| bad(&format!("'{attribute}' needs a strategy")))?;
        let sources = rule
            .get("sources")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .filter_map(|v| v.as_str().map(str::to_owned))
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        rules.push((attribute.clone(), strategy.to_owned(), sources));
    }
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: {} rule(s)", rules.len());
    with_control(&state, {
        let workspace = workspace.clone();
        move |c| c.put_survivorship(&workspace, &rules)
    })
    .await?;
    let rules = with_control(&state, move |c| c.survivorship(&workspace)).await?;
    Ok(with_detail(ok(json!({ "rules": rules })), detail))
}

/// Rebuilds the profiles that have records by the current rules (E21-4).
async fn apply_survivorship(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: rules applied");
    let (looked_at, changed) =
        with_control_many(&state, move |c| c.apply_survivorship(&workspace)).await?;
    Ok(with_detail(
        ok(json!({ "profiles": looked_at, "changed": changed })),
        format!("{detail}, {changed} of {looked_at} profiles changed"),
    ))
}

async fn source_quality(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let scores = with_control(&state, move |c| c.quality(&workspace, &name)).await?;
    Ok(ok(scores))
}

#[derive(serde::Deserialize)]
struct HistoryParams {
    workspace: Option<String>,
    limit: Option<i64>,
}

/// The stored quality snapshots of a source, newest first (E22-2).
async fn source_quality_history(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<HistoryParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(30);
    let snapshots = with_control(&state, move |c| {
        if c.source(&workspace, &name)?.is_none() {
            return Err(Diagnostic::invalid("source", format!("no source '{name}'"))
                .with_code("PLAT-CTL-003"));
        }
        c.quality_history(&workspace, &name, limit)
    })
    .await?;
    Ok(ok(json!({ "snapshots": snapshots })))
}

/// Takes a quality snapshot of a source now, as the daily one would.
async fn source_quality_snapshot(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let scores = with_control(&state, move |c| {
        if c.source(&workspace, &name)?.is_none() {
            return Err(Diagnostic::invalid("source", format!("no source '{name}'"))
                .with_code("PLAT-CTL-003"));
        }
        c.snapshot_quality(&workspace, &name)
    })
    .await?;
    Ok(ok(scores))
}

#[derive(serde::Deserialize)]
struct MonitorParams {
    workspace: Option<String>,
    minutes: Option<i64>,
}

async fn ingestion_monitor(
    State(state): State<Shared>,
    Query(params): Query<MonitorParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let minutes = params.minutes.unwrap_or(60);
    let out = with_control(&state, move |c| c.ingestion_monitor(&workspace, minutes)).await?;
    Ok(ok(out))
}

async fn list_write_keys(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let keys = with_control(&state, move |c| c.write_keys(&workspace)).await?;
    Ok(ok(json!({ "keys": keys })))
}

async fn create_write_key(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-EVT-001")?;
    let name = document
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let rate = document
        .get("rate_per_sec")
        .and_then(Value::as_i64)
        .map_or(1000, |r| i32::try_from(r).unwrap_or(i32::MAX));
    let kinds: Vec<String> = document
        .get("kinds")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    let mut random = [0_u8; 24];
    getrandom::fill(&mut random).map_err(|e| {
        Diagnostic::invalid("write_key", format!("no source of randomness: {e}"))
            .with_code("PLAT-API-500")
    })?;
    let secret = random.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    });
    let id = secret[..8].to_owned();
    let key = format!("{WRITE_KEY_PREFIX}{id}_{}", &secret[8..]);
    let hash = hash_key(&key);
    let workspace = workspace(params.workspace);
    let detail = format!(
        "{workspace}: key {id} ({name}), {rate}/s, {}",
        if kinds.is_empty() {
            "any event type".to_owned()
        } else {
            format!("only {}", kinds.join(", "))
        }
    );
    let by = principal.subject;
    with_control(&state, {
        let (workspace, id, name, kinds) =
            (workspace.clone(), id.clone(), name.clone(), kinds.clone());
        move |c| {
            let scope = control::writekeys::KeyScope {
                name: &name,
                rate_per_sec: rate,
                kinds: &kinds,
            };
            c.create_write_key(&workspace, &id, &hash, &scope, &by)
        }
    })
    .await?;
    // The key is shown here, once: only its hash is stored.
    Ok(with_detail(
        (
            StatusCode::CREATED,
            axum::Json(json!({
                "id": id, "key": key, "workspace": workspace, "name": name, "rate_per_sec": rate,
                "kinds": kinds,
                "note": "Keep this key now: it cannot be shown again.",
            })),
        )
            .into_response(),
        detail,
    ))
}

async fn revoke_write_key(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: key {id}");
    let revoked = with_control(&state, {
        let id = id.clone();
        move |c| c.revoke_write_key(&workspace, &id)
    })
    .await?;
    if !revoked {
        return Err(
            Diagnostic::invalid("id", format!("no live write key '{id}'"))
                .with_code("PLAT-CTL-003")
                .into(),
        );
    }
    // The key stops working here at once, and everywhere within KEY_CACHE.
    if let Ok(mut keys) = state.keys.lock() {
        keys.retain(|_, (k, _)| k.id != id);
    }
    Ok(with_detail(ok(json!({ "revoked": id })), detail))
}

async fn rule_templates() -> ApiResult {
    Ok(ok(control::rules::catalogue()))
}

/// The workspace's event streams (E19-4).
/// The change feed (E29-2): profiles changed after a place, consent applied and personal values
/// masked before anything leaves.
async fn feed_profiles(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let purpose = params.purpose.clone().unwrap_or_default();
    let after = match params.after.as_deref() {
        None | Some("") => 0,
        Some(a) => a.parse::<i64>().map_err(|_| {
            platform_core::Diagnostic::invalid(
                "feed",
                "after: 0 or a place returned by an earlier call",
            )
            .with_code("PLAT-FED-001")
        })?,
    };
    let limit = params.limit.unwrap_or(100);
    let fields: Vec<String> = params
        .fields
        .as_deref()
        .unwrap_or("")
        .split(',')
        .filter(|f| !f.is_empty())
        .map(str::to_owned)
        .collect();
    let workspace = workspace(params.workspace);
    let out = with_control(&state, move |c| {
        c.feed_profiles(&workspace, &purpose, after, limit, &fields)
    })
    .await?;
    Ok(ok(out))
}

/// The ids eligible for a purpose now, so a reader can find the customers who are gone.
async fn feed_ids(State(state): State<Shared>, Query(params): Query<CustomerParams>) -> ApiResult {
    let purpose = params.purpose.clone().unwrap_or_default();
    let after = params.after.clone().unwrap_or_default();
    let limit = params.limit.unwrap_or(500);
    let workspace = workspace(params.workspace);
    let out = with_control(&state, move |c| {
        c.feed_ids(&workspace, &purpose, &after, limit)
    })
    .await?;
    Ok(ok(out))
}

async fn list_traits(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let traits = with_control(&state, move |c| c.list_traits(&workspace)).await?;
    Ok(ok(json!({ "traits": traits })))
}

async fn get_trait(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    Ok(ok(with_control(&state, move |c| {
        c.get_trait(&workspace, &name)
    })
    .await?))
}

/// Saves a trait: a value per profile worked out from its events (E27).
async fn put_trait(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-TRAIT-001")?;
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: trait {name}");
    let me = principal.subject;
    let (out, created) = with_control(&state, move |c| {
        c.put_trait(&workspace, &name, &me, &document)
    })
    .await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(with_detail(
        (status, axum::Json(out)).into_response(),
        detail,
    ))
}

async fn delete_trait(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: trait {name}");
    let shown = name.clone();
    with_control(&state, move |c| c.delete_trait(&workspace, &name)).await?;
    Ok(with_detail(ok(json!({ "deleted": shown })), detail))
}

async fn preview_trait(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(10);
    Ok(ok(with_control(&state, move |c| {
        c.preview_trait(&workspace, &name, limit)
    })
    .await?))
}

async fn compute_trait(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: trait {name}");
    let out = with_control(&state, move |c| c.compute_trait(&workspace, &name)).await?;
    Ok(with_detail(ok(out), detail))
}

async fn list_event_streams(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let streams = with_control(&state, move |c| c.event_streams(&workspace)).await?;
    Ok(ok(json!({ "streams": streams })))
}

async fn get_event_stream(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    Ok(ok(with_control(&state, move |c| {
        c.event_stream(&workspace, &name)
    })
    .await?))
}

async fn put_event_stream(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-STRM-001")?;
    let kind = document
        .get("kind")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let config = document.get("config").cloned().unwrap_or(Value::Null);
    let mapping = document.get("mapping").cloned().unwrap_or(Value::Null);
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: stream {name}");
    let me = principal.subject;
    let out = with_control_many(&state, move |c| {
        c.put_event_stream(&workspace, &name, &kind, &config, &mapping, &me)
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

async fn delete_event_stream(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: stream {name}");
    let shown = name.clone();
    with_control(&state, move |c| c.delete_event_stream(&workspace, &name)).await?;
    Ok(with_detail(ok(json!({ "deleted": shown })), detail))
}

/// Reads the stream once, now, instead of at the next beat.
async fn poll_event_stream(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: stream {name}");
    let out = with_control_many(&state, move |c| {
        let done = crate::event_streams::poll(
            c,
            &workspace,
            &name,
            &connectors::secrets::PlatformSecrets::from_env(),
        )?;
        Ok(json!({
            "read": done.read,
            "accepted": done.accepted,
            "duplicates": done.duplicates,
            "rejected": done.rejected,
            "stream": c.event_stream(&workspace, &name).map_err(|d| vec![d])?,
        }))
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

async fn pause_event_stream(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    set_stream_paused(&state, name, params, true).await
}

async fn resume_event_stream(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    set_stream_paused(&state, name, params, false).await
}

async fn set_stream_paused(
    state: &Shared,
    name: String,
    params: CustomerParams,
    paused: bool,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: stream {name}");
    let out = with_control(state, move |c| {
        c.set_stream_paused(&workspace, &name, paused)
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

/// Sets the checkpoint back (body: `from`, a position; absent for the start) so the stream reads
/// again from there. Events already stored are recognised and not stored twice.
async fn replay_event_stream(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-STRM-001")?
    };
    let from = match document.get("from") {
        None | Some(Value::Null) => None,
        Some(Value::String(t)) => Some(t.clone()),
        Some(Value::Number(n)) => Some(n.to_string()),
        Some(_) => {
            return Err(ApiError::from(
                Diagnostic::invalid("from", "a position (an offset or a sequence number)")
                    .with_code("PLAT-STRM-001"),
            ));
        }
    };
    let workspace = workspace(params.workspace);
    let detail = format!(
        "{workspace}: stream {name} replay from {}",
        from.as_deref().unwrap_or("the start")
    );
    let out = with_control(&state, move |c| {
        c.replay_event_stream(&workspace, &name, from.as_deref())
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

async fn event_stream_rejects(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let rejects = with_control(&state, move |c| c.event_stream_rejects(&workspace, &name)).await?;
    Ok(ok(json!({ "rejects": rejects })))
}

/// The workspace's own rules, written as expressions (E22-3).
async fn list_custom_rules(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let rules = with_control(&state, move |c| c.custom_rules(&workspace)).await?;
    Ok(ok(json!({ "rules": rules })))
}

async fn put_custom_rule(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-DSRC-001")?;
    let description = document
        .get("description")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let expression = document.get("expression").cloned().unwrap_or(Value::Null);
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: rule {name}");
    let me = principal.subject;
    let out = with_control(&state, move |c| {
        c.put_custom_rule(&workspace, &name, &description, &expression, &me)
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

async fn delete_custom_rule(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: rule {name}");
    let shown = name.clone();
    with_control(&state, move |c| c.delete_custom_rule(&workspace, &name)).await?;
    Ok(with_detail(ok(json!({ "deleted": shown })), detail))
}

async fn get_source_rules(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let (rules, warn) = with_control(&state, move |c| {
        Ok((
            c.source_rules(&workspace, &name)?,
            c.source_warn_rules(&workspace, &name)?,
        ))
    })
    .await?;
    Ok(ok(json!({ "rules": rules, "warn": warn })))
}

async fn put_source_rules(
    State(state): State<Shared>,
    Path(name): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-DSRC-001")?;
    let requested: Vec<String> = ["rules", "bundles"]
        .iter()
        .filter_map(|k| document.get(*k).and_then(Value::as_array))
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    let warn_requested: Vec<String> = document
        .get("warn")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    let workspace = workspace(params.workspace);
    let detail = format!(
        "{workspace}/{name}: {} rule(s), {} in warn mode",
        requested.len(),
        warn_requested.len()
    );
    let (rules, warn) = with_control(&state, move |c| {
        c.put_source_rules_modes(&workspace, &name, &requested, &warn_requested)
    })
    .await?;
    Ok(with_detail(
        ok(json!({ "rules": rules, "warn": warn })),
        detail,
    ))
}

/// Rows that landed but broke a rule in warn mode (E22-3). Record ids and rule names only.
async fn quality_warnings(
    State(state): State<Shared>,
    Query(params): Query<FailedParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let source = params.source.unwrap_or_default();
    let limit = params.limit.unwrap_or(100);
    let rows = with_control(&state, move |c| {
        c.source_warnings(&workspace, &source, limit)
    })
    .await?;
    Ok(ok(json!({ "warnings": rows })))
}

#[derive(serde::Deserialize)]
struct FailedParams {
    workspace: Option<String>,
    source: Option<String>,
    status: Option<String>,
    limit: Option<i64>,
    offset: Option<i64>,
}

#[derive(serde::Deserialize)]
struct ResultsParams {
    workspace: Option<String>,
    source: Option<String>,
    pipeline: Option<String>,
    /// Only this rule's outcomes.
    rule: Option<String>,
    limit: Option<i64>,
}

/// Undoes one merge from the decision log (E21-7).
/// Like [`with_control`], for operations that report several diagnostics.
async fn with_control_many<R: Send + 'static>(
    state: &Shared,
    f: impl FnOnce(&mut Control) -> Result<R, Vec<Diagnostic>> + Send + 'static,
) -> Result<R, ApiError> {
    let state = state.clone();
    blocking(move || {
        state
            .pool
            .with(|c| Ok(f(c)))
            .map_err(ApiError::from)?
            .map_err(ApiError::from)
    })
    .await
}

async fn get_match_config(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let config = with_control(&state, move |c| c.match_config_view(&workspace)).await?;
    Ok(ok(config))
}

/// The thresholds and weights of a body, over the workspace's current ones.
fn match_config_of(
    document: &Value,
    current: &control::matching::Config,
) -> Result<control::matching::Config, Diagnostic> {
    let bad = |m: &str| -> Diagnostic {
        Diagnostic::invalid("match", m.to_owned()).with_code("PLAT-ID-001")
    };
    let mut config = current.clone();
    if let Some(v) = document.get("review_threshold") {
        config.review = v
            .as_f64()
            .ok_or_else(|| bad("review_threshold: a number"))?;
    }
    if let Some(v) = document.get("auto_threshold") {
        config.auto = if v.is_null() {
            None
        } else {
            Some(
                v.as_f64()
                    .ok_or_else(|| bad("auto_threshold: a number or null"))?,
            )
        };
    }
    if let Some(weights) = document.get("weights") {
        for (name, w) in weights
            .as_object()
            .ok_or_else(|| bad("weights: an object"))?
        {
            let w = w.as_f64().ok_or_else(|| bad("weights: numbers"))?;
            match config.weights.iter_mut().find(|(n, _)| n == name) {
                Some(slot) => slot.1 = w,
                None => {
                    return Err(bad(&format!(
                        "weights.{name}: not a field that is compared"
                    )));
                }
            }
        }
    }
    Ok(config)
}

async fn put_match_config(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ID-001")?;
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let detail = format!("{workspace}: thresholds and weights");
    let out = with_control(&state, move |c| {
        let current = c.match_config(&workspace)?;
        let config = match_config_of(&document, &current)?;
        let weights: serde_json::Map<String, Value> = config
            .weights
            .iter()
            .map(|(n, w)| (n.clone(), json!(w)))
            .collect();
        c.put_match_config(&workspace, &me, config.review, config.auto, &weights)
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

#[derive(serde::Deserialize)]
struct FitParams {
    workspace: Option<String>,
    apply: Option<bool>,
}

/// Fits the match weights to the labelled pairs; saves them only with `?apply=true` (E21-5).
async fn fit_match(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<FitParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let apply = params.apply == Some(true);
    let me = principal.subject;
    let detail = format!(
        "{workspace}: weights fitted{}",
        if apply { " and applied" } else { "" }
    );
    let out = with_control(&state, move |c| c.fit_match_weights(&workspace, &me, apply)).await?;
    Ok(with_detail(ok(out), detail))
}

async fn preview_match(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-ID-001")?
    };
    let sample = document
        .get("sample")
        .and_then(Value::as_u64)
        .map_or(5000, |n| usize::try_from(n).unwrap_or(5000));
    let workspace = workspace(params.workspace);
    let out = with_control(&state, move |c| {
        let current = c.match_config(&workspace)?;
        let proposed = match_config_of(&document, &current)?;
        c.match_preview(&workspace, &proposed, sample)
    })
    .await?;
    Ok(ok(out))
}

async fn scan_matches(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-ID-001")?
    };
    let full = document.get("full").and_then(Value::as_bool) == Some(true);
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let detail = format!(
        "{workspace}: {}",
        if full {
            "full scan"
        } else {
            "incremental scan"
        }
    );
    let scan = with_control_many(&state, move |c| c.scan_matches(&workspace, &me, full)).await?;
    Ok(with_detail(
        ok(json!({
            "blocks": scan.blocks, "pairs_compared": scan.pairs_compared,
            "queued": scan.queued, "merged": scan.merged,
        })),
        detail,
    ))
}

#[derive(serde::Deserialize)]
struct CandidateParams {
    workspace: Option<String>,
    status: Option<String>,
    limit: Option<i64>,
    after: Option<String>,
}

async fn get_identity_settings(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let on = with_control(&state, move |c| c.resolve_on_promote(&workspace)).await?;
    Ok(ok(json!({ "resolve_on_promote": on })))
}

async fn put_identity_settings(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ID-001")?;
    let on = document
        .get("resolve_on_promote")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            ApiError::from(
                Diagnostic::invalid("settings", "resolve_on_promote: true or false")
                    .with_code("PLAT-ID-001"),
            )
        })?;
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: resolve_on_promote {on}");
    let me = principal.subject;
    with_control(&state, move |c| {
        c.set_resolve_on_promote(&workspace, &me, on)
    })
    .await?;
    Ok(with_detail(ok(json!({ "resolve_on_promote": on })), detail))
}

async fn list_candidates(
    State(state): State<Shared>,
    Query(params): Query<CandidateParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let status = params.status.unwrap_or_else(|| "pending".to_owned());
    let limit = params.limit.unwrap_or(50);
    let after = params.after;
    let (candidates, cursor, counts) = with_control(&state, move |c| {
        let (list, cursor) = c.match_candidates(&workspace, &status, limit, after.as_deref())?;
        Ok((list, cursor, c.match_stats(&workspace)?))
    })
    .await?;
    Ok(ok(
        json!({ "candidates": candidates, "next": cursor, "counts": counts }),
    ))
}

async fn decide_candidate(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ID-001")?;
    let Some(approve) = document.get("approve").and_then(Value::as_bool) else {
        return Err(Diagnostic::invalid(
            "decision",
            "send {\"approve\": true or false, \"note\": optional}",
        )
        .with_code("PLAT-ID-001")
        .into());
    };
    let note = document
        .get("note")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let detail = format!(
        "{workspace}: candidate {id} {}",
        if approve { "approved" } else { "rejected" }
    );
    let out = with_control_many(&state, move |c| {
        c.decide_candidate(&workspace, id, approve, &me, note.as_deref())
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

async fn put_labels(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ID-001")?;
    let bad = || -> ApiError {
        Diagnostic::invalid(
            "labels",
            "send {\"labels\": [{\"a\": id, \"b\": id, \"match\": true or false}]}",
        )
        .with_code("PLAT-ID-001")
        .into()
    };
    let mut labels = Vec::new();
    for l in document
        .get("labels")
        .and_then(Value::as_array)
        .ok_or_else(bad)?
    {
        match (
            l.get("a").and_then(Value::as_str),
            l.get("b").and_then(Value::as_str),
            l.get("match").and_then(Value::as_bool),
        ) {
            (Some(a), Some(b), Some(m)) => labels.push((a.to_owned(), b.to_owned(), m)),
            _ => return Err(bad()),
        }
    }
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let detail = format!("{workspace}: {} labelled pair(s)", labels.len());
    let saved = with_control_many(&state, move |c| {
        c.put_match_labels(&workspace, &me, &labels)
    })
    .await?;
    Ok(with_detail(ok(json!({ "saved": saved })), detail))
}

async fn match_quality(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let out = with_control(&state, move |c| c.match_quality(&workspace)).await?;
    Ok(ok(out))
}

async fn unmerge(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ID-001")?;
    let reason = document
        .get("reason")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: merge {id}");
    let me = principal.subject;
    let out = blocking({
        let state = state.clone();
        move || {
            state
                .pool
                .with(|c| Ok(c.unmerge(&workspace, id, &me, &reason)))
                .map_err(ApiError::from)?
                .map_err(ApiError::from)
        }
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

/// Undoes every merge that formed a customer, newest first, in one transaction (E21-7).
async fn unmerge_history(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-ID-001")?;
    let reason = document
        .get("reason")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    let out = blocking({
        let state = state.clone();
        move || {
            state
                .pool
                .with(|c| Ok(c.unmerge_history(&ws, &id, &me, &reason)))
                .map_err(ApiError::from)?
                .map_err(ApiError::from)
        }
    })
    .await?;
    let detail = format!("{workspace}: merges {}", out["undone"]);
    Ok(with_detail(ok(out), detail))
}

/// Replays the identity decision log and compares it with where records are now (E21-7).
async fn identity_replay(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    Ok(ok(with_control(&state, move |c| {
        c.replay_identity(&workspace)
    })
    .await?))
}

/// Runs a queued export on its own thread; the caller does not wait.
fn start_export(state: &Shared, workspace: String, id: i64) {
    let state = state.clone();
    std::thread::spawn(move || {
        let _ = state.pool.with(|c| c.run_export(&workspace, id));
    });
}

/// Asks for an export of the customers a filter matches (E23-5).
async fn create_export(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-QRY-001")?;
    let filter = document.get("filter").cloned().unwrap_or(Value::Null);
    let columns: Vec<String> = document
        .get("columns")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let format = document
        .get("format")
        .and_then(Value::as_str)
        .unwrap_or("csv")
        .to_owned();
    let include_pii = document.get("include_pii").and_then(Value::as_bool) == Some(true);
    let reason = document
        .get("reason")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    let out = with_control(&state, move |c| {
        c.create_export(&ws, &me, &filter, &columns, &format, include_pii, &reason)
    })
    .await?;
    let id = out["id"].as_i64().unwrap_or_default();
    if out["status"] == "queued" {
        start_export(&state, workspace.clone(), id);
    } else if out["status"] == "awaiting_approval" {
        crate::notify::approval_requested(
            "export",
            &workspace,
            id,
            out["requested_by"].as_str().unwrap_or_default(),
        );
    }
    let detail = format!(
        "{workspace}: export {id}{}",
        if include_pii {
            " with personal data"
        } else {
            ""
        }
    );
    Ok(with_detail(
        (StatusCode::ACCEPTED, axum::Json(out)).into_response(),
        detail,
    ))
}

async fn list_exports(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(50);
    let out = with_control(&state, move |c| c.exports(&workspace, limit)).await?;
    Ok(ok(json!({ "exports": out })))
}

/// What waits for an administrator: exports with personal data and backfill requests.
async fn list_approvals(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    Ok(ok(with_control(&state, move |c| {
        c.pending_approvals(&workspace)
    })
    .await?))
}

async fn get_export(
    State(state): State<Shared>,
    Path(id): Path<i64>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    Ok(ok(with_control(&state, move |c| {
        c.export_job(&workspace, id)
    })
    .await?))
}

/// Profiles the workspace's customer attributes from a bounded sample (E22-7).
async fn quality_profile(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let sample = params.limit.unwrap_or(control::profile::DEFAULT_SAMPLE);
    Ok(ok(with_control(&state, move |c| {
        c.profile_attributes(&workspace, sample)
    })
    .await?))
}

/// The kept profile snapshots with the drift between them (E22-7).
async fn quality_profile_history(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(30);
    let rows = with_control(&state, move |c| c.profile_history(&workspace, limit)).await?;
    Ok(ok(json!({ "snapshots": rows })))
}

/// Profiles the attributes now and keeps the shape of it (E22-7).
async fn quality_profile_snapshot(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let sample = params.limit.unwrap_or(control::profile::DEFAULT_SAMPLE);
    Ok(ok(with_control(&state, move |c| {
        c.snapshot_profile(&workspace, sample)
    })
    .await?))
}

/// Erases a customer from every store (E16-9). The body repeats the id and gives a reason.
async fn erase_customer(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-ERA-001")?;
    let text = |k: &str| {
        d.get(k)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let (confirm, reason) = (text("confirm"), text("reason"));
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    let out = with_control(&state, move |c| {
        c.erase_customer(&ws, &id, &confirm, &me, &reason)
    })
    .await?;
    // The audit entry names the erasure, never the id.
    let detail = format!("{workspace}: erasure {}", out["erasure_id"]);
    Ok(with_detail(ok(out), detail))
}

/// Erases many customers at once (E16-9). The caller confirms with the number of customers, so a
/// pasted list cannot be erased by accident; the audit entry holds counts, never ids.
async fn erase_customers(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-ERA-001")?;
    let ids: Vec<String> = d
        .get("ids")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_owned))
        .collect();
    let reason = d
        .get("reason")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let expected = format!("erase {} customers", ids.len());
    if d.get("confirm").and_then(Value::as_str) != Some(expected.as_str()) {
        return Err(Diagnostic::invalid(
            "confirm",
            format!("confirm: write exactly \"{expected}\""),
        )
        .with_code("PLAT-ERA-001")
        .into());
    }
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    let out = with_control(&state, move |c| c.erase_customers(&ws, &ids, &me, &reason)).await?;
    let detail = format!(
        "{workspace}: {} erased, {} not found, {} failed",
        out["erased"],
        out["not_found"].as_array().map_or(0, Vec::len),
        out["failed"].as_array().map_or(0, Vec::len)
    );
    Ok(with_detail(ok(out), detail))
}

/// Builds an index on one attribute of the customer store (E23-7).
async fn create_index(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-QRY-001")?;
    let name = d
        .get("attribute")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}/{name}");
    let out = with_control(&state, move |c| c.index_attribute(&workspace, &name)).await?;
    Ok(with_detail(ok(out), detail))
}

async fn suggest_indexes(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let out = with_control(&state, move |c| c.suggest_indexes(&workspace)).await?;
    Ok(ok(json!({ "suggestions": out })))
}

async fn list_indexes(State(state): State<Shared>) -> ApiResult {
    let out = with_control(&state, control::Control::indexed_attributes).await?;
    Ok(ok(json!({ "indexed": out })))
}

/// Queues an erasure for later (E16-9): the body repeats the id, gives a reason and `after_days`
/// (1-365). The audit entry names the request, never the id.
async fn schedule_erasure(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-ERA-002")?;
    let text = |k: &str| {
        d.get(k)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let (confirm, reason) = (text("confirm"), text("reason"));
    let days = d.get("after_days").and_then(Value::as_i64).unwrap_or(0);
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    let out = with_control(&state, move |c| {
        c.schedule_erasure(&ws, &id, &confirm, &me, &reason, days, chrono::Utc::now())
    })
    .await?;
    let detail = format!(
        "{workspace}: request {} due {}",
        out["request_id"], out["due_at"]
    );
    Ok(with_detail(ok(out), detail))
}

async fn list_erasure_requests(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(50);
    let out = with_control(&state, move |c| c.erasure_requests(&workspace, limit)).await?;
    Ok(ok(json!({ "requests": out })))
}

async fn cancel_erasure_request(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    with_control(&state, move |c| {
        c.cancel_erasure_request(&ws, id, &me, chrono::Utc::now())
    })
    .await?;
    Ok(with_detail(
        ok(json!({ "cancelled": id })),
        format!("{workspace}: request {id}"),
    ))
}

async fn create_subject_request(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-SUBJ-001")?;
    let text = |k: &str| {
        d.get(k)
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned()
    };
    let (kind, customer, reason) = (text("kind"), text("customer"), text("reason"));
    let days = d.get("due_days").and_then(Value::as_i64);
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    let out = with_control(&state, move |c| {
        c.create_subject_request(
            &ws,
            &kind,
            &customer,
            &me,
            &reason,
            days,
            chrono::Utc::now(),
        )
    })
    .await?;
    let detail = format!("{workspace}: request {} due {}", out["id"], out["due_at"]);
    Ok(with_detail(ok(out), detail))
}

async fn list_subject_requests(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(50);
    let out = with_control(&state, move |c| {
        c.subject_requests(&workspace, limit, chrono::Utc::now())
    })
    .await?;
    Ok(ok(out))
}

async fn decide_subject_request(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-SUBJ-001")?;
    let Some(approve) = d.get("approve").and_then(Value::as_bool) else {
        return Err(Diagnostic::invalid(
            "body",
            "send {\"approve\": true or false, \"note\": optional}",
        )
        .with_code("PLAT-SUBJ-001")
        .into());
    };
    let note = d.get("note").and_then(Value::as_str).map(str::to_owned);
    let strict = second_approver_required(&state);
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    let out = with_control(&state, move |c| {
        c.decide_subject_request(
            &ws,
            id,
            approve,
            &me,
            note.as_deref(),
            strict,
            chrono::Utc::now(),
        )
    })
    .await?;
    Ok(with_detail(ok(out), format!("{workspace}: request {id}")))
}

async fn cancel_subject_request(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    with_control(&state, move |c| {
        c.cancel_subject_request(&ws, id, &me, chrono::Utc::now())
    })
    .await?;
    Ok(with_detail(
        ok(json!({ "cancelled": id })),
        format!("{workspace}: request {id}"),
    ))
}

async fn subject_access_file(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    let out = with_control(&state, move |c| {
        c.subject_access_file(&ws, id, &me, chrono::Utc::now())
    })
    .await?;
    let detail = format!("{workspace}: request {id} checksum {}", out["checksum"]);
    Ok(with_detail(ok(out), detail))
}

async fn privacy_report(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let days = params.days.unwrap_or(30);
    let out = with_control(&state, move |c| {
        c.privacy_report(&workspace, days, chrono::Utc::now())
    })
    .await?;
    Ok(ok(out))
}

async fn list_event_refresh(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let rows = with_control(&state, move |c| c.event_refreshes(&workspace)).await?;
    Ok(ok(Value::Array(rows)))
}

async fn put_event_refresh(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(segment): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-EVR-001")?;
    let seconds = document
        .get("min_interval_seconds")
        .and_then(Value::as_i64)
        .unwrap_or(300);
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let detail = format!("{workspace}: {segment} follows events, at most every {seconds} s");
    let out = json!({ "segment": segment, "min_interval_seconds": seconds });
    with_control(&state, move |c| {
        c.put_event_refresh(&workspace, &segment, seconds, &me)
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

async fn delete_event_refresh(
    State(state): State<Shared>,
    Path(segment): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: {segment} no longer follows events");
    let name = segment.clone();
    let removed = with_control(&state, move |c| c.remove_event_refresh(&workspace, &name)).await?;
    Ok(with_detail(
        ok(json!({ "segment": segment, "removed": removed })),
        detail,
    ))
}

async fn list_group_kinds(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let kinds = with_control(&state, move |c| c.group_kinds(&workspace)).await?;
    Ok(ok(Value::Array(kinds)))
}

async fn put_group_kind(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(kind): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-GRP-001")?;
    let attribute = document
        .get("attribute")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let detail = format!("{workspace}: {kind} grouped by {attribute}");
    let out = json!({ "kind": kind, "attribute": attribute });
    with_control(&state, move |c| {
        c.put_group_kind(&workspace, &kind, &attribute, &me)
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

async fn remove_group_kind(
    State(state): State<Shared>,
    Path(kind): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: {kind} grouping removed");
    let k = kind.clone();
    let removed = with_control(&state, move |c| c.remove_group_kind(&workspace, &k)).await?;
    Ok(with_detail(
        ok(json!({ "kind": kind, "removed": removed })),
        detail,
    ))
}

async fn list_groups(
    State(state): State<Shared>,
    Path(kind): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(100);
    let groups = with_control(&state, move |c| c.groups(&workspace, &kind, limit)).await?;
    Ok(ok(Value::Array(groups)))
}

async fn group_members(
    State(state): State<Shared>,
    Path(kind): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(100);
    let key = params.key.unwrap_or_default();
    let ids = with_control(&state, move |c| {
        c.group_members(&workspace, &kind, &key, limit)
    })
    .await?;
    Ok(ok(json!({ "members": ids })))
}

async fn customer_devices(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let days = params.days.unwrap_or(90);
    Ok(ok(with_control(&state, move |c| {
        c.devices_of(&workspace, &id, days)
    })
    .await?))
}

async fn customer_groups(
    State(state): State<Shared>,
    Path(id): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let groups = with_control(&state, move |c| c.groups_of(&workspace, &id)).await?;
    Ok(ok(Value::Array(groups)))
}

async fn export_config(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    Ok(ok(with_control(&state, move |c| {
        c.export_config(&workspace)
    })
    .await?))
}

async fn apply_config(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-CFG-001")?;
    let dry_run = document.get("dry_run").and_then(Value::as_bool) == Some(true);
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let detail = format!(
        "{workspace}: {}",
        if dry_run { "dry run" } else { "applied" }
    );
    let report = with_control_many(&state, move |c| {
        c.apply_config(&workspace, &document, &me, dry_run)
    })
    .await?;
    Ok(with_detail(ok(report), detail))
}

async fn list_schema_changes(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let all = params.days == Some(0);
    let changes = with_control(&state, move |c| c.schema_changes(all)).await?;
    Ok(ok(Value::Array(changes)))
}

async fn dismiss_schema_change(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
) -> ApiResult {
    let me = principal.subject;
    with_control(&state, move |c| c.dismiss_schema_change(id, &me)).await?;
    Ok(with_detail(
        ok(json!({ "dismissed": id })),
        format!("schema change {id}"),
    ))
}

async fn get_tracking_plan(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    Ok(ok(with_control(&state, move |c| {
        c.tracking_plan(&workspace)
    })
    .await?))
}

async fn set_tracking_mode(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-TRK-001")?;
    let mode = d
        .get("mode")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let (ws, m) = (workspace.clone(), mode.clone());
    with_control(&state, move |c| c.set_tracking_mode(&ws, &m, &me)).await?;
    Ok(with_detail(
        ok(json!({ "mode": mode })),
        format!("{workspace}: tracking plan {mode}"),
    ))
}

async fn put_tracked_event(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(event): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-TRK-001")?;
    let required: Vec<String> = d
        .get("required")
        .and_then(Value::as_array)
        .map(|a| {
            a.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let (ws, ev) = (workspace.clone(), event.clone());
    let n = required.len();
    with_control(&state, move |c| {
        c.put_tracked_event(&ws, &ev, &required, &me)
    })
    .await?;
    Ok(with_detail(
        ok(json!({ "event": event, "required": n })),
        format!("{workspace}: {event} requires {n} fields"),
    ))
}

async fn remove_tracked_event(
    State(state): State<Shared>,
    Path(event): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let (ws, ev) = (workspace.clone(), event.clone());
    with_control(&state, move |c| c.remove_tracked_event(&ws, &ev)).await?;
    Ok(with_detail(
        ok(json!({ "removed": event })),
        format!("{workspace}: {event} left the plan"),
    ))
}

async fn get_retention(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(50);
    let out = with_control(&state, move |c| c.retention(&workspace, limit)).await?;
    Ok(ok(out))
}

async fn set_retention(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(class): Path<String>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-RET-001")?;
    let days = d.get("days").and_then(Value::as_i64).unwrap_or(0);
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let (ws, cl) = (workspace.clone(), class.clone());
    with_control(&state, move |c| {
        c.set_retention(&ws, &cl, days, &me, chrono::Utc::now())
    })
    .await?;
    Ok(with_detail(
        ok(json!({ "class": class, "days": days })),
        format!("{workspace}: {class} kept {days} days"),
    ))
}

async fn clear_retention(
    State(state): State<Shared>,
    Path(class): Path<String>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let (ws, cl) = (workspace.clone(), class.clone());
    with_control(&state, move |c| c.clear_retention(&ws, &cl)).await?;
    Ok(with_detail(
        ok(json!({ "cleared": class })),
        format!("{workspace}: {class} kept without limit"),
    ))
}

async fn run_retention(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let dry_run = if body.trim().is_empty() {
        true
    } else {
        body_json(&body, "PLAT-RET-001")?
            .get("dry_run")
            .and_then(Value::as_bool)
            .unwrap_or(true)
    };
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    let ws = workspace.clone();
    let out = with_control(&state, move |c| {
        c.run_retention(&ws, dry_run, "manual", &me, chrono::Utc::now())
    })
    .await?;
    let total: i64 = out.iter().filter_map(|x| x["removed"].as_i64()).sum();
    Ok(with_detail(
        ok(json!({ "dry_run": dry_run, "classes": out, "removed": total })),
        format!(
            "{workspace}: {} {total}",
            if dry_run { "would remove" } else { "removed" }
        ),
    ))
}

async fn list_erasures(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(50);
    let out = with_control(&state, move |c| c.erasures(&workspace, limit)).await?;
    Ok(ok(json!({ "erasures": out })))
}

/// Whether a decision must come from someone other than the requester
/// (`CDP_REQUIRE_SECOND_APPROVER`: `1` always, `0` never). Unset, it follows how people sign
/// in: on when OIDC is configured (a team, so there is a second person), off with a single
/// shared token (a one-person install must still be able to approve its own requests).
fn second_approver_required(state: &ApiState) -> bool {
    second_approver_default(
        std::env::var("CDP_REQUIRE_SECOND_APPROVER").ok().as_deref(),
        state.oidc.is_some(),
    )
}

fn second_approver_default(setting: Option<&str>, oidc: bool) -> bool {
    match setting {
        Some("1") => true,
        Some("0") => false,
        _ => oidc,
    }
}

fn own_request() -> ApiError {
    Diagnostic::invalid(
        "approval",
        "a second person must decide this request: the requester cannot approve or reject their own (CDP_REQUIRE_SECOND_APPROVER)",
    )
    .with_code("PLAT-API-403")
    .into()
}

async fn list_backfills(
    State(state): State<Shared>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let limit = params.limit.unwrap_or(50);
    let out = with_control(&state, move |c| c.backfill_requests(limit)).await?;
    Ok(ok(json!({ "requests": out })))
}

/// An operator asks for a backfill; it runs only after an administrator approves it.
async fn request_backfill(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-BKF-003")?;
    let text = |k: &str| d.get(k).and_then(Value::as_str).map(str::to_owned);
    let (Some(pipeline), Some(from), Some(reason)) =
        (text("pipeline"), text("from"), text("reason"))
    else {
        return Err(Diagnostic::invalid(
            "backfill",
            "give pipeline, from and reason (and optionally to)",
        )
        .with_code("PLAT-BKF-003")
        .into());
    };
    let to = text("to");
    let me = principal.subject;
    let out = with_control(&state, move |c| {
        let mut values = std::collections::BTreeMap::new();
        crate::Backfill {
            from: from.clone(),
            to: to.clone().filter(|t| !t.trim().is_empty()),
        }
        .put_into(&mut values);
        // A request that could never run is refused now, not after approval.
        if let Err(diagnostics) = crate::control_plane::check_trigger(c, &pipeline, &values) {
            return Ok(Err(diagnostics));
        }
        c.request_backfill(&pipeline, &from, to.as_deref(), &reason, &me)
            .map(Ok)
    })
    .await?
    .map_err(ApiError::from)?;
    crate::notify::approval_requested(
        "backfill",
        "all",
        out["id"].as_i64().unwrap_or_default(),
        out["requested_by"].as_str().unwrap_or_default(),
    );
    let detail = format!("request {} for {}", out["id"], out["pipeline"]);
    Ok(with_detail(
        (StatusCode::ACCEPTED, axum::Json(out)).into_response(),
        detail,
    ))
}

/// An administrator approves or rejects a backfill; approval queues the run.
async fn decide_backfill(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    body: String,
) -> ApiResult {
    let d = body_json(&body, "PLAT-BKF-003")?;
    let approve = d.get("approve").and_then(Value::as_bool).ok_or_else(|| {
        ApiError::from(
            Diagnostic::invalid("backfill", "approve: true or false").with_code("PLAT-BKF-003"),
        )
    })?;
    let me = principal.subject;
    if second_approver_required(&state) {
        let me = me.clone();
        let own = with_control(&state, move |c| {
            Ok(c.backfill_request(id)?["requested_by"] == me.as_str())
        })
        .await?;
        if own {
            return Err(own_request());
        }
    }
    let out = with_control(&state, move |c| {
        let decided = c.decide_backfill(id, &me, approve)?;
        if !approve {
            return Ok(decided);
        }
        let pipeline = decided["pipeline"].as_str().unwrap_or_default().to_owned();
        let mut values = std::collections::BTreeMap::new();
        crate::Backfill {
            from: decided["from"].as_str().unwrap_or_default().to_owned(),
            to: decided["to"].as_str().map(str::to_owned),
        }
        .put_into(&mut values);
        let started = match crate::control_plane::check_trigger(c, &pipeline, &values) {
            Ok(()) => c
                .trigger_with(&pipeline, chrono::Utc::now(), &values)
                .map_err(|e| e.message),
            Err(ds) => Err(ds.first().map(|d| d.message.clone()).unwrap_or_default()),
        };
        match started {
            Ok(job) => c.backfill_outcome(id, Some(job), None),
            Err(why) => c.backfill_outcome(id, None, Some(&why)),
        }
    })
    .await?;
    let verdict = if approve { "approved" } else { "rejected" };
    Ok(with_detail(ok(out), format!("request {id} {verdict}")))
}

/// An administrator approves or rejects an export that includes personal data.
async fn decide_export(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-QRY-001")?;
    let approve = document
        .get("approve")
        .and_then(Value::as_bool)
        .ok_or_else(|| {
            ApiError::from(
                Diagnostic::invalid("export", "approve: true or false").with_code("PLAT-QRY-001"),
            )
        })?;
    let workspace = workspace(params.workspace);
    let me = principal.subject;
    if second_approver_required(&state) {
        let (ws, me) = (workspace.clone(), me.clone());
        let own = with_control(&state, move |c| {
            Ok(c.export_job(&ws, id)?["requested_by"] == me.as_str())
        })
        .await?;
        if own {
            return Err(own_request());
        }
    }
    let ws = workspace.clone();
    let out = with_control(&state, move |c| c.decide_export(&ws, id, &me, approve)).await?;
    if approve {
        start_export(&state, workspace.clone(), id);
    }
    let verdict = if approve { "approved" } else { "rejected" };
    Ok(with_detail(
        ok(out),
        format!("{workspace}: export {id} {verdict}"),
    ))
}

/// The finished file. A file with clear personal data needs the admin role.
async fn download_export(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Path(id): Path<i64>,
    Query(params): Query<CustomerParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let ws = workspace.clone();
    let (content, format, pii) = with_control(&state, move |c| c.export_file(&ws, id)).await?;
    if pii && !principal.role.allows(Permission::RevealPii) {
        return Err(Diagnostic::invalid(
            "authorization",
            "downloading personal data needs the admin role",
        )
        .with_code("PLAT-API-403")
        .into());
    }
    let (media, ext) = if format == "csv" {
        ("text/csv; charset=utf-8", "csv")
    } else {
        ("application/x-ndjson", "jsonl")
    };
    let mut response = content.into_response();
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        header::HeaderValue::from_static(media),
    );
    headers.insert(
        header::CACHE_CONTROL,
        header::HeaderValue::from_static("no-store"),
    );
    if let Ok(v) =
        header::HeaderValue::from_str(&format!("attachment; filename=\"export-{id}.{ext}\""))
    {
        headers.insert(header::CONTENT_DISPOSITION, v);
    }
    Ok(with_detail(response, format!("{workspace}: export {id}")))
}

/// Rule outcomes per run, from the evidence each run kept (E22-1).
async fn quality_results(
    State(state): State<Shared>,
    Query(params): Query<ResultsParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let limit = params.limit.unwrap_or(20);
    let out = with_control(&state, move |c| {
        c.quality_results(
            &workspace,
            params.source.as_deref(),
            params.pipeline.as_deref(),
            params.rule.as_deref(),
            limit,
        )
    })
    .await?;
    Ok(ok(out))
}

async fn failed_records(
    State(state): State<Shared>,
    Query(params): Query<FailedParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let status = params.status.unwrap_or_else(|| "open".to_owned());
    let (limit, offset) = (params.limit.unwrap_or(100), params.offset.unwrap_or(0));
    let out = with_control(&state, move |c| {
        c.failed_records(&workspace, params.source.as_deref(), &status, limit, offset)
    })
    .await?;
    Ok(ok(out))
}

/// Reads the open failed records of one source again from that source and runs them through
/// the checks of a promotion (E22-6). No raw value was ever kept, so a fix is made at the
/// source (or in a rule) and picked up here.
async fn reprocess_failed(
    State(state): State<Shared>,
    Query(params): Query<ReprocessParams>,
) -> ApiResult {
    let workspace = workspace(params.workspace);
    let source_name = params.source.unwrap_or_default();
    let resolve = params.resolve.unwrap_or(false);
    let limit = params.limit.unwrap_or(500);
    let detail = format!("{workspace}/{source_name}");
    let state2 = state.clone();
    let out = blocking(move || {
        let no_mapping = || {
            ApiError::from(
                Diagnostic::invalid(
                    "reprocess",
                    "the source has no saved mapping to read the rows through",
                )
                .with_code("PLAT-ING-001"),
            )
        };
        let source = state2
            .pool
            .with(|c| c.source(&workspace, &source_name))
            .map_err(ApiError::from)?
            .ok_or_else(|| no_source(&source_name))?;
        let stored = state2
            .pool
            .with(|c| c.mapping(&workspace, &source_name, None))
            .map_err(ApiError::from)?
            .ok_or_else(no_mapping)?;
        let ids = state2
            .pool
            .with(|c| c.open_reject_ids(&workspace, &source_name, limit))
            .map_err(ApiError::from)?;
        let rows = crate::sources::reread_rows(
            &source,
            &stored.id_column,
            &stored.mapping,
            &ids,
            &connectors::secrets::PlatformSecrets::from_env(),
        )?;
        let found: std::collections::HashSet<String> =
            rows.iter().filter_map(|(id, _)| id.clone()).collect();
        let missing = ids.iter().filter(|i| !found.contains(*i)).count();
        let rows: Vec<(String, serde_json::Map<String, Value>)> = rows
            .into_iter()
            .filter_map(|(id, values)| id.map(|i| (i, values)))
            .collect();
        let result = state2
            .pool
            .with(|c| {
                c.ensure_source_active(&workspace, &source_name)?;
                c.reprocess_rows(&workspace, &source_name, resolve, &rows)
            })
            .map_err(ApiError::from)?;
        let still_failing = result.rejected;
        let fixed = result.read - still_failing;
        Ok(json!({
            "read": result.read,
            "fixed": fixed,
            "still_failing": still_failing,
            "not_found_in_source": missing,
            "created": result.created,
            "replaced": result.replaced,
            "unchanged": result.unchanged,
        }))
    })
    .await?;
    Ok(with_detail(ok(out), detail))
}

#[derive(serde::Deserialize)]
struct ReprocessParams {
    workspace: Option<String>,
    source: Option<String>,
    resolve: Option<bool>,
    limit: Option<i64>,
}

async fn dismiss_failed(
    State(state): State<Shared>,
    Path(id): Path<i64>,
    Query(params): Query<CustomerParams>,
    body: String,
) -> ApiResult {
    let document = if body.trim().is_empty() {
        json!({})
    } else {
        body_json(&body, "PLAT-DSRC-001")?
    };
    let note = document
        .get("note")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let workspace = workspace(params.workspace);
    let detail = format!("{workspace}: failed record {id}");
    with_control(&state, move |c| c.dismiss_failed(&workspace, id, &note)).await?;
    Ok(with_detail(ok(json!({ "dismissed": id })), detail))
}

async fn me(Extension(principal): Extension<Principal>) -> Response {
    // `customers` is the list a person is limited to, or null for every customer (E36-5).
    ok(json!({
        "subject": principal.subject,
        "role": principal.role.as_str(),
        "customers": principal.customers,
    }))
}

#[derive(serde::Deserialize)]
struct AuditParams {
    /// Only this customer's entries.
    workspace: Option<String>,
    actor: Option<String>,
    action: Option<String>,
    limit: Option<i64>,
}

async fn audit_log(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(params): Query<AuditParams>,
) -> ApiResult {
    // A caller limited to some customers reads their own log, never every customer's.
    let scoped = principal
        .customers
        .is_some()
        .then(|| workspace(params.workspace.clone()));
    let query = AuditQuery {
        actor: params.actor,
        action: params.action,
        workspace: scoped.or(params.workspace),
        limit: params.limit.unwrap_or(100).clamp(1, MAX_LIMIT),
    };
    let entries = with_control(&state, move |c| c.audit_log(&query)).await?;
    Ok(ok(entries.iter().map(views::audit).collect()))
}

async fn ready(State(state): State<Shared>) -> ApiResult {
    with_control(&state, Control::ping).await?;
    Ok(ok(json!({ "status": "ready" })))
}

/// Prometheus metrics from the control database (E10-2).
async fn metrics(State(state): State<Shared>) -> Response {
    let text = blocking(move || {
        let snapshot = state.pool.with(Control::metrics).ok();
        let checkpoints = crate::metrics::checkpoint_ages();
        Ok(crate::metrics::render(
            snapshot.as_ref(),
            checkpoints.as_ref(),
        ))
    })
    .await
    .unwrap_or_else(|_| crate::metrics::render(None, None));
    (
        [(
            header::CONTENT_TYPE,
            "text/plain; version=0.0.4; charset=utf-8",
        )],
        text,
    )
        .into_response()
}

async fn openapi() -> Response {
    ([(header::CONTENT_TYPE, "application/json")], OPENAPI).into_response()
}

/// A document as the customer's workspace reads it: a `ref` replaced by the registered source (E36-4,
/// E36-7), and its secrets checked against the customer (E36-3). A document without a `ref` needs
/// no database.
async fn customer_document(state: &Shared, ws: &str, body: String) -> Result<String, ApiError> {
    let expanded = if body.contains("ref:") {
        let (ws, text) = (ws.to_owned(), body);
        with_control_many(state, move |c| crate::refs::expand(c, &ws, &text)).await?
    } else {
        body
    };
    crate::secret_scope::check(ws, &expanded, &std::collections::BTreeMap::new())
        .map_err(ApiError::from)?;
    Ok(expanded)
}

async fn validate(
    Query(scope): Query<Scope>,
    State(state): State<Shared>,
    body: String,
) -> ApiResult {
    let body = customer_document(&state, &workspace(scope.workspace), body).await?;
    let (pipeline, warnings) =
        blocking(move || crate::validate_yaml_with_warnings(&body).map_err(ApiError::from)).await?;
    Ok(ok(views::validated(&pipeline, &warnings)))
}

async fn plan(Query(scope): Query<Scope>, State(state): State<Shared>, body: String) -> ApiResult {
    let body = customer_document(&state, &workspace(scope.workspace), body).await?;
    let text = blocking(move || crate::explain_yaml(&body).map_err(ApiError::from)).await?;
    let value: Value = serde_json::from_str(&text).map_err(|e| {
        ApiError::from(Diagnostic::invalid("explain", e.to_string()).with_code("PLAT-API-500"))
    })?;
    Ok(ok(value))
}

/// The customer a pipeline request is for (`?workspace=`, default `default`).
#[derive(serde::Deserialize)]
struct Scope {
    workspace: Option<String>,
}

async fn register(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    body: String,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    // A `ref` is read from the customer's registered sources; the document is stored as written.
    let expanded = customer_document(&state, &ws, body.clone()).await?;
    let pipeline =
        blocking(move || crate::validate_yaml(&expanded).map_err(ApiError::from)).await?;
    let registered = with_control(&state, move |c| {
        c.register_in(&ws, &pipeline, &body, chrono::Utc::now(), None)
    })
    .await?;
    let status = if registered.changed {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    let detail = format!(
        "{} v{}{}",
        registered.name,
        registered.version,
        if registered.changed {
            ""
        } else {
            " (unchanged)"
        }
    );
    Ok(with_detail(
        (status, axum::Json(views::registered(&registered))).into_response(),
        detail,
    ))
}

async fn list_pipelines(State(state): State<Shared>, Query(scope): Query<Scope>) -> ApiResult {
    let ws = workspace(scope.workspace);
    let (pipelines, summaries) = with_control(&state, move |c| {
        Ok((c.pipelines_in(&ws)?, c.pipeline_summaries(&ws)?))
    })
    .await?;
    let by_name: std::collections::HashMap<&str, &control::runs::PipelineSummary> =
        summaries.iter().map(|s| (s.name.as_str(), s)).collect();
    Ok(ok(pipelines
        .iter()
        .map(|p| {
            let mut value = views::pipeline(p, None);
            if let Some(summary) = by_name.get(p.name.as_str()) {
                views::add_summary(&mut value, summary);
            }
            value
        })
        .collect()))
}

async fn pipeline(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let name = control::pipeline_key(&workspace(scope.workspace), &name);
    let (row, versions) = with_control(&state, move |c| {
        Ok((c.pipeline(&name)?, c.versions(&name)?))
    })
    .await?;
    Ok(ok(views::pipeline(&row, Some(&versions))))
}

async fn version(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path((name, version)): Path<(String, i32)>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    let name = control::pipeline_key(&ws, &name);
    let v = with_control(&state, move |c| c.version(&name, version)).await?;
    Ok(ok(
        json!({ "name": control::key_name(&v.name), "version": v.version, "yaml": v.yaml }),
    ))
}

/// An optional trigger body: `{"parameters": {"name": "value"}}`, and for a
/// backfill `"backfill": {"from": "...", "to": "..."}`.
#[derive(Default, serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct TriggerBody {
    #[serde(default)]
    parameters: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    backfill: Option<BackfillBody>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BackfillBody {
    from: String,
    #[serde(default)]
    to: Option<String>,
}

async fn trigger(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
    body: axum::body::Bytes,
) -> ApiResult {
    let body = if body.iter().all(u8::is_ascii_whitespace) {
        TriggerBody::default()
    } else {
        serde_json::from_slice::<TriggerBody>(&body).map_err(|e| {
            Diagnostic::invalid(
                "body",
                format!(
                    "expected {{\"parameters\": {{...}}, \"backfill\": {{\"from\": ...}}}}: {e}"
                ),
            )
            .with_code("PLAT-PARAM-003")
        })?
    };
    let mut values = body.parameters;
    if body.backfill.is_some() && !principal.role.allows(Permission::Approve) {
        // A backfill reloads history; below administrator it goes through a request that an
        // administrator approves (POST /v1/backfills).
        return Err(Diagnostic::invalid(
            "backfill",
            "a backfill needs approval: ask for it with POST /v1/backfills, or use an administrator token",
        )
        .with_code("PLAT-API-403")
        .into());
    }
    if let Some(range) = body.backfill {
        if range.from.trim().is_empty() {
            return Err(
                Diagnostic::invalid("backfill.from", "give the start of the range")
                    .with_code("PLAT-BKF-003")
                    .into(),
            );
        }
        crate::Backfill {
            from: range.from,
            to: range.to.filter(|to| !to.trim().is_empty()),
        }
        .put_into(&mut values);
    }
    let name = control::pipeline_key(&workspace(scope.workspace), &name);
    let checked = with_control(&state, move |c| {
        if let Err(diagnostics) = crate::control_plane::check_trigger(c, &name, &values) {
            return Ok(Err(diagnostics));
        }
        let id = c.trigger_with(&name, chrono::Utc::now(), &values)?;
        c.job(id).map(Ok)
    })
    .await?;
    let job = checked.map_err(ApiError::from)?;
    Ok(with_detail(
        (StatusCode::ACCEPTED, axum::Json(views::job(&job, None))).into_response(),
        format!("job {} v{}", job.id, job.version),
    ))
}

/// A run on a machine of the client's own, reported afterwards (E39-8): `pipeline-cli run
/// <file> --report`. Body: `outcome` (`succeeded` or `failed`), `started_at`, `host`,
/// `version` (optional), and for a success `run_id`, `rows_read`, `rows_written`,
/// `bytes_written`, `lineage`, `evidence` (the evidence.json text); for a failure `error`.
async fn report_run(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
    text: String,
) -> ApiResult {
    let bad = |m: &str| ApiError::from(Diagnostic::invalid("report", m).with_code("PLAT-API-422"));
    let body: Value = serde_json::from_str(&text).map_err(|_| bad("the report is not JSON"))?;
    let started_at = body["started_at"]
        .as_str()
        .and_then(|t| t.parse::<chrono::DateTime<chrono::Utc>>().ok())
        .filter(|t| *t <= chrono::Utc::now() + chrono::Duration::minutes(5))
        .ok_or_else(|| bad("started_at: the time the run started (RFC 3339, not in the future)"))?;
    let host: String = body["host"]
        .as_str()
        .unwrap_or("unknown")
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || "-_.".contains(*c))
        .take(100)
        .collect();
    let host = if host.is_empty() {
        "unknown".to_owned()
    } else {
        host
    };
    let version = match &body["version"] {
        Value::Null => None,
        v => Some(
            v.as_i64()
                .and_then(|n| i32::try_from(n).ok())
                .ok_or_else(|| bad("version: a number"))?,
        ),
    };
    let count = |key: &str| body[key].as_u64().unwrap_or(0);
    let outcome = match body["outcome"].as_str() {
        Some("succeeded") => {
            let lineage = match &body["lineage"] {
                Value::Null => None,
                l => Some(
                    serde_json::from_value::<control::catalog::RunLineage>(l.clone())
                        .map_err(|_| bad("lineage: the run's inputs and outputs"))?,
                ),
            };
            let evidence = body["evidence"].as_str().filter(|e| e.len() <= 4 << 20);
            control::queue::Outcome::Succeeded {
                run_id: body["run_id"]
                    .as_str()
                    .unwrap_or_default()
                    .chars()
                    .take(100)
                    .collect(),
                rows_read: count("rows_read"),
                rows_written: count("rows_written"),
                bytes_written: count("bytes_written"),
                artifacts: evidence
                    .map(|content| control::queue::Artifact {
                        name: "evidence.json".into(),
                        media_type: "application/json".into(),
                        content: content.to_owned(),
                    })
                    .into_iter()
                    .collect(),
                lineage,
            }
        }
        Some("failed") => control::queue::Outcome::Failed {
            error: body["error"]
                .as_str()
                .unwrap_or("the run failed")
                .chars()
                .take(4000)
                .collect(),
        },
        _ => return Err(bad("outcome: succeeded or failed")),
    };
    let key = control::pipeline_key(&workspace(scope.workspace), &name);
    let detail = format!("{key} on own:{host}");
    let job = with_control(&state, move |c| {
        let id = c.record_external_run(&key, version, started_at, &host, &outcome)?;
        c.job(id)
    })
    .await?;
    Ok(with_detail(
        (StatusCode::CREATED, axum::Json(views::job(&job, None))).into_response(),
        detail,
    ))
}

async fn set_enabled(state: &Shared, name: String, enabled: bool) -> ApiResult {
    let row = with_control(state, move |c| {
        c.set_enabled(&name, enabled, chrono::Utc::now())?;
        c.pipeline(&name)
    })
    .await?;
    Ok(ok(views::pipeline(&row, None)))
}

async fn pause(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let name = control::pipeline_key(&workspace(scope.workspace), &name);
    set_enabled(&state, name, false).await
}

async fn resume(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(name): Path<String>,
) -> ApiResult {
    let name = control::pipeline_key(&workspace(scope.workspace), &name);
    set_enabled(&state, name, true).await
}

#[derive(serde::Deserialize)]
struct RunsQuery {
    workspace: Option<String>,
    pipeline: Option<String>,
    limit: Option<i64>,
}

async fn runs(State(state): State<Shared>, Query(query): Query<RunsQuery>) -> ApiResult {
    let limit = query.limit.unwrap_or(20).clamp(1, MAX_LIMIT);
    let ws = workspace(query.workspace);
    let jobs = with_control(&state, move |c| {
        c.jobs_in(&ws, query.pipeline.as_deref(), limit)
    })
    .await?;
    Ok(ok(jobs.iter().map(|j| views::job(j, None)).collect()))
}

async fn run(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path(id): Path<i64>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    let (job, artifacts) =
        with_control(&state, move |c| Ok((c.job_in(&ws, id)?, c.artifacts(id)?))).await?;
    Ok(ok(views::job(&job, Some(&artifacts))))
}

/// Cancels a queued run at once; a running one is asked to stop at its next batch, before its
/// sink commits (E37-1). The answer's `stop_requested_at` is set either way.
async fn cancel(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    Path(id): Path<i64>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    let by = principal.subject;
    let job = with_control(&state, move |c| {
        c.job_in(&ws, id)?;
        c.cancel_by(id, &by)?;
        c.job(id)
    })
    .await?;
    Ok(ok(views::job(&job, None)))
}

async fn artifact(
    State(state): State<Shared>,
    Query(scope): Query<Scope>,
    Path((id, name)): Path<(i64, String)>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    let artifact = with_control(&state, move |c| {
        c.job_in(&ws, id)?;
        c.artifact(id, &name)
    })
    .await?;
    Ok((
        [
            (header::CONTENT_TYPE, artifact.media_type),
            // Evidence pages are documents, not part of the API's origin.
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; style-src 'unsafe-inline'".to_owned(),
            ),
        ],
        artifact.content,
    )
        .into_response())
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LogQuery {
    workspace: Option<String>,
    /// Return lines after this line id (0 or absent: from the start).
    #[serde(default)]
    after: i64,
    #[serde(default)]
    limit: Option<i64>,
}

/// A run's log lines after a position. `next` is the position to ask for
/// next; `done` is true once the run has finished and everything is returned.
async fn run_logs(
    State(state): State<Shared>,
    Path(id): Path<i64>,
    axum::extract::Query(query): axum::extract::Query<LogQuery>,
) -> ApiResult {
    let ws = workspace(query.workspace.clone());
    let (job, lines, limit) = with_control(&state, move |c| {
        let job = c.job_in(&ws, id)?;
        let limit = query.limit.unwrap_or(500).clamp(1, 1000);
        let lines = c.logs(id, query.after, limit)?;
        Ok((job, lines, limit))
    })
    .await?;
    let next = lines.last().map_or(query.after, |l| l.id);
    let finished = matches!(job.state.as_str(), "succeeded" | "failed" | "cancelled");
    Ok(ok(serde_json::json!({
        "lines": lines.iter().map(|l| serde_json::json!({
            "id": l.id,
            "at": l.at.to_rfc3339(),
            "level": l.level,
            "message": l.message,
        })).collect::<Vec<_>>(),
        "next": next,
        "done": finished && i64::try_from(lines.len()).is_ok_and(|n| n < limit),
    })))
}

/// What the console needs to start a browser sign-in. Public: it holds the
/// provider's authorization endpoint and the client id, which a browser is
/// sent to anyway.
#[derive(serde::Deserialize)]
struct SignInFor {
    /// A client that signs in with its own provider (E37-4).
    client: Option<String>,
}

/// The provider a console sign-in goes to: the platform's, or a client's own (E37-4).
async fn sign_in_provider(state: &Shared, client: Option<&str>) -> Option<Arc<Oidc>> {
    let Some(client) = client.filter(|c| !c.is_empty()) else {
        return state.oidc.clone();
    };
    let wanted = client.to_owned();
    let issuer = with_control(state, move |c| c.client_identity(&wanted))
        .await
        .ok()
        .flatten()?
        .issuer;
    client_idps(state, &issuer)
        .await
        .ok()?
        .into_iter()
        .find(|idp| idp.identity.workspace == client)
        .map(|idp| idp.oidc)
}

async fn console_oidc(State(state): State<Shared>, Query(params): Query<SignInFor>) -> ApiResult {
    let provider = sign_in_provider(&state, params.client.as_deref()).await;
    let device = provider.as_ref().and_then(|o| o.device_start());
    Ok(ok(match provider.as_ref().and_then(|o| o.login_start()) {
        Some((authorization_endpoint, client_id, scope)) => serde_json::json!({
            "enabled": true,
            "authorization_endpoint": authorization_endpoint,
            "client_id": client_id,
            "scope": scope,
            // For `pipeline-cli remote login` (E39-7), when the provider has a device flow.
            "device_authorization_endpoint": device.as_ref().map(|d| d.0.clone()),
            "token_endpoint": device.as_ref().map(|d| d.1.clone()),
        }),
        None => serde_json::json!({ "enabled": false }),
    }))
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ExchangeBody {
    code: String,
    code_verifier: String,
    redirect_uri: String,
    /// Set when the sign-in went to a client's own provider (E37-4).
    #[serde(default)]
    client: Option<String>,
}

/// Trades the sign-in code for an access token, so the browser needs no
/// cross-origin call to the provider and a confidential client keeps its
/// secret here. The provider checks the code, the PKCE verifier and that the
/// redirect URI is one registered for the client; this route only forwards
/// them, and accepts a redirect that ends in `/console`.
async fn console_oidc_token(
    State(state): State<Shared>,
    axum::Json(body): axum::Json<ExchangeBody>,
) -> ApiResult {
    let oidc = sign_in_provider(&state, body.client.as_deref())
        .await
        .filter(|o| o.login_start().is_some());
    let Some(oidc) = oidc else {
        return Err(
            Diagnostic::invalid("oidc", "browser sign-in is not configured")
                .with_code("PLAT-API-404")
                .into(),
        );
    };
    let path_ok = body
        .redirect_uri
        .split(['?', '#'])
        .next()
        .is_some_and(|u| u.ends_with("/console"));
    if !path_ok || body.code.len() > 4096 || body.code_verifier.len() > 256 {
        return Err(Diagnostic::invalid("body", "not a console sign-in")
            .with_code("PLAT-API-400")
            .into());
    }
    let (token, expires_in) =
        blocking(move || Ok(oidc.exchange(&body.code, &body.code_verifier, &body.redirect_uri)))
            .await?
            .map_err(ApiError::from)?;
    Ok(ok(
        serde_json::json!({ "access_token": token, "expires_in": expires_in }),
    ))
}

const CONSOLE_HTML: &str = include_str!("console/index.html");
const CONSOLE_JS: &str = include_str!("console/app.js");
const CONSOLE_CSS: &str = include_str!("console/app.css");

/// A console file. Scripts may come only from this origin; evidence pages
/// are shown in a sandboxed frame from a blob made by the console.
/// The fonts the console offers (E36-32), served from the binary: the console loads nothing from
/// the internet. Latin subsets under the SIL Open Font License; see `console/fonts/LICENSES.md`.
const CONSOLE_FONTS: [(&str, &[u8]); 6] = [
    ("inter.woff2", include_bytes!("console/fonts/inter.woff2")),
    (
        "ibm-plex-sans.woff2",
        include_bytes!("console/fonts/ibm-plex-sans.woff2"),
    ),
    ("geist.woff2", include_bytes!("console/fonts/geist.woff2")),
    (
        "source-sans-3.woff2",
        include_bytes!("console/fonts/source-sans-3.woff2"),
    ),
    (
        "manrope.woff2",
        include_bytes!("console/fonts/manrope.woff2"),
    ),
    (
        "jetbrains-mono.woff2",
        include_bytes!("console/fonts/jetbrains-mono.woff2"),
    ),
];

/// The Zorvek Labs logo files, made from the logo the product owner supplied; see
/// `console/brand/README.md`.
const CONSOLE_BRAND: [(&str, &[u8]); 7] = [
    ("mark.png", include_bytes!("console/brand/mark.png")),
    (
        "mark-light.png",
        include_bytes!("console/brand/mark-light.png"),
    ),
    (
        "wordmark-dark.png",
        include_bytes!("console/brand/wordmark-dark.png"),
    ),
    (
        "wordmark-light.png",
        include_bytes!("console/brand/wordmark-light.png"),
    ),
    ("tile.png", include_bytes!("console/brand/tile.png")),
    ("favicon.png", include_bytes!("console/brand/favicon.png")),
    (
        "logo-full.png",
        include_bytes!("console/brand/logo-full.png"),
    ),
];

async fn console_brand(Path(file): Path<String>) -> Response {
    console_static(&CONSOLE_BRAND, &file, "image/png")
}

async fn console_font(Path(file): Path<String>) -> Response {
    console_static(&CONSOLE_FONTS, &file, "font/woff2")
}

/// One of the console's own files, cached for a day.
fn console_static(
    files: &[(&str, &'static [u8])],
    file: &str,
    media_type: &'static str,
) -> Response {
    files.iter().find(|(name, _)| *name == file).map_or_else(
        || StatusCode::NOT_FOUND.into_response(),
        |(_, bytes)| {
            (
                [
                    (header::CONTENT_TYPE, media_type),
                    (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
                    (header::CACHE_CONTROL, "public, max-age=86400"),
                ],
                *bytes,
            )
                .into_response()
        },
    )
}

/// The platform's admin, who is limited to no client: the only caller who sets the platform's look.
fn platform_admin(principal: &Principal) -> bool {
    principal.workspace.is_none() && principal.customers.is_none()
}

/// The look of a workspace: what is stored, what the console shows, and what may change.
async fn get_appearance(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
) -> ApiResult {
    let ws = workspace(scope.workspace);
    let is_platform = ws == "default";
    let (platform, own) = with_control(&state, {
        let ws = ws.clone();
        move |c| Ok((c.appearance("default")?, c.appearance(&ws)?))
    })
    .await?;
    let locks: Vec<Value> = platform["locks"].as_array().cloned().unwrap_or_default();
    let effective = crate::appearance::effective(is_platform, &platform, &own);
    let can_change = principal.role.allows(Permission::AgentManage)
        && (!is_platform || platform_admin(&principal));
    let (themes, fonts) = crate::appearance::catalogue();
    let mut body = json!({
        "workspace": ws,
        "settings": own["settings"],
        "effective": effective,
        "locks": locks,
        "can_change": can_change,
        "updated_by": own["updated_by"],
        "updated_at": own["updated_at"],
        "choices": {
            "themes": themes.iter().map(|t| json!({"id": t.id, "name": t.name, "mode": t.mode, "font": t.font, "menu": t.menu, "accents": t.accents})).collect::<Vec<_>>(),
            "fonts": fonts,
            "menus": crate::appearance::MENUS,
            "densities": crate::appearance::DENSITIES,
            "corners": crate::appearance::CORNERS,
        },
    });
    if is_platform {
        body["client_defaults"] = platform["client_defaults"].clone();
    }
    Ok(ok(body))
}

/// Sets a workspace's look: `{"settings": {...}}`; on the platform also `client_defaults` and
/// `locks`. A client's admin may change what the platform does not lock.
async fn put_appearance(
    State(state): State<Shared>,
    Extension(principal): Extension<Principal>,
    Query(scope): Query<Scope>,
    body: String,
) -> ApiResult {
    let document = body_json(&body, "PLAT-LOOK-001")?;
    let ws = workspace(scope.workspace);
    let is_platform = ws == "default";
    if is_platform && !platform_admin(&principal) {
        return Err(ApiError::from(
            Diagnostic::invalid(
                "workspace",
                "only a platform admin sets the platform's look",
            )
            .with_code("PLAT-API-403"),
        ));
    }
    let settings = crate::appearance::check(&document["settings"], None)?;
    let (client_defaults, locks) = if is_platform {
        let defaults = crate::appearance::check(&document["client_defaults"], None)?;
        let mut locks = Vec::new();
        for l in document["locks"].as_array().into_iter().flatten() {
            let key = l.as_str().unwrap_or_default();
            if !crate::appearance::KEYS.contains(&key) {
                return Err(ApiError::from(
                    Diagnostic::invalid("locks", format!("{key} is not a setting"))
                        .with_code("PLAT-LOOK-001"),
                ));
            }
            locks.push(json!(key));
        }
        (Value::Object(defaults), Value::Array(locks))
    } else {
        (json!({}), json!([]))
    };
    let detail = format!(
        "{ws}: {}",
        settings
            .iter()
            .map(|(k, v)| format!("{k}={}", v.as_str().unwrap_or("")))
            .collect::<Vec<_>>()
            .join(" ")
    );
    let by = principal.subject.clone();
    let saved = with_control(&state, {
        let ws = ws.clone();
        move |c| {
            if !is_platform {
                // A locked setting stays the platform's.
                let platform = c.appearance("default")?;
                let locked: Vec<&str> = platform["locks"]
                    .as_array()
                    .map(|a| a.iter().filter_map(Value::as_str).collect())
                    .unwrap_or_default();
                if let Some(k) = settings.keys().find(|k| locked.contains(&k.as_str())) {
                    return Err(Diagnostic::invalid(
                        k.as_str(),
                        format!("the platform admin has locked {k} for every client"),
                    )
                    .with_code("PLAT-LOOK-003"));
                }
            }
            c.save_appearance(&ws, &Value::Object(settings), &client_defaults, &locks, &by)?;
            let platform = c.appearance("default")?;
            let own = c.appearance(&ws)?;
            Ok(json!({
                "workspace": ws,
                "settings": own["settings"],
                "effective": crate::appearance::effective(is_platform, &platform, &own),
            }))
        }
    })
    .await?;
    Ok(with_detail(ok(saved), detail))
}

fn console(media_type: &'static str, body: &'static str) -> Response {
    (
        [
            (header::CONTENT_TYPE, media_type),
            (
                header::CONTENT_SECURITY_POLICY,
                "default-src 'none'; script-src 'self'; style-src 'self' 'unsafe-inline'; \
                 font-src 'self'; connect-src 'self'; frame-src blob:; img-src 'self' data:; base-uri 'none'; \
                 form-action 'none'; frame-ancestors 'none'",
            ),
            (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            (header::CACHE_CONTROL, "no-cache"),
        ],
        body,
    )
        .into_response()
}

/// Serves the API on `listen` until interrupted.
///
/// # Errors
/// Returns `PLAT-API-001` for a non-loopback address without a token, or a
/// control-database or listener diagnostic.
pub fn serve(listen: SocketAddr, options: &ApiOptions) -> Result<(), Diagnostic> {
    if !listen.ip().is_loopback() && options.token.is_none() && options.oidc.is_none() {
        // A metrics token alone would leave every other route open.
        return Err(Diagnostic::invalid(
            "listen",
            format!(
                "{listen} is not a loopback address; configure OIDC (CDP_OIDC_ISSUER) or CDP_API_TOKEN to serve it"
            ),
        )
        .with_code("PLAT-API-001"));
    }
    // Fail fast on a bad database (and migrate before the first request).
    options.db.connect()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| Diagnostic::invalid("api", e.to_string()).with_code("PLAT-API-002"))?;
    let app = router(options);
    runtime.block_on(async move {
        let listener = tokio::net::TcpListener::bind(listen).await.map_err(|e| {
            Diagnostic::invalid("listen", format!("{listen}: {e}")).with_code("PLAT-API-002")
        })?;
        let bound = listener
            .local_addr()
            .map_err(|e| Diagnostic::invalid("listen", e.to_string()).with_code("PLAT-API-002"))?;
        eprintln!("listening on http://{bound}");
        // The remote address is kept with each request, for the failed sign-in limit (E37-6).
        axum::serve(
            listener,
            app.into_make_service_with_connect_info::<std::net::SocketAddr>(),
        )
        .with_graceful_shutdown(shutdown())
        .await
        .map_err(|e| Diagnostic::invalid("api", e.to_string()).with_code("PLAT-API-002"))
    })
}

async fn shutdown() {
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {},
        () = terminate => {},
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_callers_bucket_refills_at_its_rate() {
        let buckets = Mutex::new(HashMap::new());
        let limit = (1.0, 3.0);
        for _ in 0..3 {
            assert!(take_request(&buckets, "alice", limit).is_ok());
        }
        assert_eq!(
            take_request(&buckets, "alice", limit),
            Err(1),
            "empty: wait a second"
        );
        assert!(
            take_request(&buckets, "bob", limit).is_ok(),
            "each caller has its own"
        );
        if let Ok(mut b) = buckets.lock()
            && let Some(entry) = b.get_mut("alice")
        {
            entry.1 = Instant::now()
                .checked_sub(std::time::Duration::from_secs(2))
                .unwrap_or_else(Instant::now);
        }
        assert!(
            take_request(&buckets, "alice", limit).is_ok(),
            "two seconds later"
        );
        let slow = (0.1, 1.0);
        assert!(take_request(&buckets, "carol", slow).is_ok());
        assert_eq!(take_request(&buckets, "carol", slow), Err(10));
    }

    #[test]
    fn the_second_approver_default_follows_how_people_sign_in() {
        assert!(!super::second_approver_default(None, false));
        assert!(super::second_approver_default(None, true));
        assert!(super::second_approver_default(Some("1"), false));
        assert!(!super::second_approver_default(Some("0"), true));
        assert!(super::second_approver_default(Some("yes"), true));
    }

    use super::*;

    #[test]
    fn the_openapi_document_lists_exactly_the_routes() {
        let document: Value = serde_json::from_str(OPENAPI).unwrap();
        assert_eq!(document["openapi"], "3.1.0");
        let mut documented: Vec<(String, String)> = document["paths"]
            .as_object()
            .unwrap()
            .iter()
            .flat_map(|(path, methods)| {
                methods
                    .as_object()
                    .unwrap()
                    .keys()
                    .map(|m| (m.clone(), path.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        documented.sort();
        let mut routed: Vec<(String, String)> = ROUTES
            .iter()
            .map(|r| (r.method.to_owned(), r.path.to_owned()))
            .collect();
        routed.sort();
        assert_eq!(documented, routed);
        assert_eq!(
            document["info"]["version"],
            env!("CARGO_PKG_VERSION"),
            "bump the OpenAPI version with the release"
        );
    }

    #[test]
    fn statuses_follow_the_failure_class() {
        let status = |code: &str| status_for(&[Diagnostic::invalid("x", "y").with_code(code)]);
        assert_eq!(status("PLAT-CTL-003"), StatusCode::NOT_FOUND);
        assert_eq!(status("PLAT-CTL-005"), StatusCode::NOT_FOUND);
        assert_eq!(status("PLAT-CTL-004"), StatusCode::CONFLICT);
        assert_eq!(status("PLAT-CTL-001"), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(status("PLAT-CONFIG-002"), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(status("PLAT-PG-001"), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(status("PLAT-STATE-001"), StatusCode::CONFLICT);
        assert_eq!(status("PLAT-API-401"), StatusCode::UNAUTHORIZED);
    }

    #[test]
    fn token_comparison() {
        assert!(same(b"secret", b"secret"));
        assert!(!same(b"secret", b"secreT"));
        assert!(!same(b"secret", b"secret2"));
    }
}

#[cfg(test)]
mod vector_writer_tests {
    use super::relay_vector_writer;
    use std::io::{Read, Write};

    /// Answers one request with `status` and `body`, and hands back what was asked.
    fn once(status: &str, body: &str) -> (String, std::thread::JoinHandle<String>) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let (status, body) = (status.to_owned(), body.to_owned());
        let seen = std::thread::spawn(move || {
            let (mut s, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let n = s.read(&mut buf).unwrap();
            let asked = String::from_utf8_lossy(&buf[..n]).to_string();
            write!(
                s,
                "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            )
            .unwrap();
            asked
        });
        (url, seen)
    }

    #[test]
    fn nothing_is_configured_until_a_url_is_set() {
        assert_eq!(
            relay_vector_writer(None, ""),
            serde_json::json!({"configured": false})
        );
    }

    #[test]
    fn the_writers_view_is_relayed_with_the_token_and_says_why_when_it_cannot_be() {
        let (url, seen) = once("200 OK", r#"{"passed":3,"blocked":{"deny_term":1}}"#);
        let v = relay_vector_writer(Some(&url), "tok");
        assert_eq!(v["configured"], true);
        assert_eq!(v["reachable"], true);
        assert_eq!(v["passed"], 3);
        let asked = seen.join().unwrap();
        assert!(asked.starts_with("GET /v1/status "), "{asked}");
        assert!(asked.to_lowercase().contains("authorization: bearer tok"));

        let (url, _) = once("401 Unauthorized", "{}");
        let v = relay_vector_writer(Some(&url), "bad");
        assert_eq!(v["reachable"], false);
        assert_eq!(v["reason"], "the writer refused the token");

        let (url, _) = once("404 Not Found", "{}");
        assert_eq!(
            relay_vector_writer(Some(&url), "")["reason"],
            "the writer has no status token set"
        );

        let v = relay_vector_writer(Some("http://127.0.0.1:1"), "t");
        assert_eq!(v["reason"], "cannot reach the writer");
    }
}
