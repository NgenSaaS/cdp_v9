//! SCIM 2.0 for a client's identity provider (E39-6): `/scim/v2/{client}/Users` and `/Groups`.
//!
//! The provider authenticates with the client's SCIM token (`cdps_...`, made on
//! `POST /v1/accounts/{client}/scim`), which works for that client's directory only. Answers
//! and errors follow RFC 7644 (`application/scim+json`). Every change is audited under
//! `scim:<client>`.
//!
//! Supported: Users and Groups create, read, replace, patch (`replace` of `active`,
//! `displayName`, `userName`, `externalId`, `emails`; group members `add`, `remove` and
//! `replace`), delete; list with `filter=<attr> eq "<value>"` on `userName`, `externalId` or
//! `displayName`, and `startIndex`/`count`. Not supported: bulk, sort, etag, `/Me`, other
//! filters (answered 400 `invalidFilter`).

use super::{Shared, hash_key, record, with_control};
use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use control::audit::{AuditEntry, AuditOutcome};
use control::scim::{GroupChange, ScimGroup, ScimUser, UserFields, flag};
use platform_core::Diagnostic;
use serde_json::{Value, json};
use std::collections::HashMap;

pub(super) const SCIM_KEY_PREFIX: &str = "cdps_";
const ERROR: &str = "urn:ietf:params:scim:api:messages:2.0:Error";
const LIST: &str = "urn:ietf:params:scim:api:messages:2.0:ListResponse";
const USER: &str = "urn:ietf:params:scim:schemas:core:2.0:User";
const GROUP: &str = "urn:ietf:params:scim:schemas:core:2.0:Group";
const PATCH: &str = "urn:ietf:params:scim:api:messages:2.0:PatchOp";

fn scim(status: StatusCode, body: &Value) -> Response {
    (
        status,
        [(header::CONTENT_TYPE, "application/scim+json")],
        body.to_string(),
    )
        .into_response()
}

fn error(status: StatusCode, kind: Option<&str>, detail: &str) -> Response {
    let mut body =
        json!({ "schemas": [ERROR], "status": status.as_u16().to_string(), "detail": detail });
    if let Some(kind) = kind {
        body["scimType"] = json!(kind);
    }
    scim(status, &body)
}

fn failed(d: &Diagnostic) -> Response {
    match d.code.as_str() {
        "PLAT-SCIM-400" => error(StatusCode::BAD_REQUEST, Some("invalidValue"), &d.message),
        "PLAT-SCIM-409" => error(StatusCode::CONFLICT, Some("uniqueness"), &d.message),
        _ => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            None,
            "the directory could not be changed",
        ),
    }
}

/// The client the request's SCIM token is for, which must be the client in the path.
async fn authorised(state: &Shared, headers: &HeaderMap, client: &str) -> Result<String, Response> {
    let presented = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .map(str::trim)
        .filter(|t| t.starts_with(SCIM_KEY_PREFIX))
        .map(str::to_owned);
    let refused = || {
        error(
            StatusCode::UNAUTHORIZED,
            None,
            "send this client's SCIM token as a bearer token",
        )
    };
    let Some(presented) = presented else {
        return Err(refused());
    };
    let hash = hash_key(&presented);
    let found = with_control(state, move |c| c.scim_workspace(&hash))
        .await
        .map_err(|_| {
            error(
                StatusCode::SERVICE_UNAVAILABLE,
                None,
                "the directory cannot be read now",
            )
        })?;
    match found {
        Some(workspace) if workspace == client => Ok(workspace),
        _ => Err(refused()),
    }
}

async fn audit(state: &Shared, client: &str, action: &str, resource: &str, detail: String) {
    let entry = AuditEntry {
        actor: format!("scim:{client}"),
        role: Some("scim".to_owned()),
        action: action.to_owned(),
        resource: resource.to_owned(),
        outcome: AuditOutcome::Succeeded,
        detail: Some(detail),
        source: "api".to_owned(),
    };
    if let Err(e) = record(state, client, entry).await {
        eprintln!(
            "warning: a SCIM change could not be audited: {:?}",
            e.0.first().map(ToString::to_string)
        );
    }
}

fn base(headers: &HeaderMap, client: &str) -> String {
    let host = headers
        .get(header::HOST)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("localhost");
    let scheme = headers
        .get("x-forwarded-proto")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("https");
    format!("{scheme}://{host}/scim/v2/{client}")
}

fn user_doc(user: &ScimUser, base: &str) -> Value {
    json!({
        "schemas": [USER],
        "id": user.id,
        "externalId": user.external_id,
        "userName": user.user_name,
        "displayName": user.display_name,
        "active": user.active,
        "emails": user.emails,
        "groups": user.groups.iter().map(|(id, name)| json!({ "value": id, "display": name, "$ref": format!("{base}/Groups/{id}") })).collect::<Vec<_>>(),
        "meta": {
            "resourceType": "User",
            "created": user.created.to_rfc3339(),
            "lastModified": user.modified.to_rfc3339(),
            "location": format!("{base}/Users/{}", user.id),
        },
    })
}

fn group_doc(group: &ScimGroup, base: &str) -> Value {
    json!({
        "schemas": [GROUP],
        "id": group.id,
        "externalId": group.external_id,
        "displayName": group.display_name,
        "members": group.members.iter().map(|(id, name)| json!({ "value": id, "display": name, "$ref": format!("{base}/Users/{id}") })).collect::<Vec<_>>(),
        "meta": {
            "resourceType": "Group",
            "created": group.created.to_rfc3339(),
            "lastModified": group.modified.to_rfc3339(),
            "location": format!("{base}/Groups/{}", group.id),
        },
    })
}

/// `attr eq "value"`, the one filter form providers send to find a resource.
fn filter(text: &str) -> Result<(String, String), Response> {
    let bad = || {
        error(
            StatusCode::BAD_REQUEST,
            Some("invalidFilter"),
            "only <attribute> eq \"<value>\" filters are supported",
        )
    };
    let mut parts = text.trim().splitn(3, ' ');
    let (Some(attr), Some(op), Some(value)) = (parts.next(), parts.next(), parts.next()) else {
        return Err(bad());
    };
    if !op.eq_ignore_ascii_case("eq") {
        return Err(bad());
    }
    let value = value.trim();
    let value = value
        .strip_prefix('"')
        .and_then(|v| v.strip_suffix('"'))
        .ok_or_else(bad)?
        .replace("\\\"", "\"");
    Ok((attr.to_owned(), value))
}

fn page(params: &HashMap<String, String>) -> (i64, i64) {
    let start = params
        .get("startIndex")
        .and_then(|v| v.parse().ok())
        .unwrap_or(1_i64)
        .max(1);
    let count = params
        .get("count")
        .and_then(|v| v.parse().ok())
        .unwrap_or(100_i64)
        .clamp(0, 1000);
    (start, count)
}

fn body(text: &str) -> Result<Value, Response> {
    serde_json::from_str(text).map_err(|_| {
        error(
            StatusCode::BAD_REQUEST,
            Some("invalidSyntax"),
            "the body is not JSON",
        )
    })
}

pub(super) async fn service_provider_config(
    Path(client): Path<String>,
    State(state): State<Shared>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    scim(
        StatusCode::OK,
        &json!({
            "schemas": ["urn:ietf:params:scim:schemas:core:2.0:ServiceProviderConfig"],
            "patch": { "supported": true },
            "bulk": { "supported": false, "maxOperations": 0, "maxPayloadSize": 0 },
            "filter": { "supported": true, "maxResults": 1000 },
            "changePassword": { "supported": false },
            "sort": { "supported": false },
            "etag": { "supported": false },
            "authenticationSchemes": [{ "type": "oauthbearertoken", "name": "Bearer token", "description": "The client's SCIM token", "primary": true }],
        }),
    )
}

pub(super) async fn list_users(
    Path(client): Path<String>,
    State(state): State<Shared>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let wanted = match params.get("filter").map(|f| filter(f)).transpose() {
        Ok(w) => w,
        Err(r) => return r,
    };
    let (start, count) = page(&params);
    let base = base(&headers, &client);
    let ws = client.clone();
    match with_control(&state, move |c| {
        c.scim_users(
            &ws,
            wanted.as_ref().map(|(a, v)| (a.as_str(), v.as_str())),
            start,
            count,
        )
    })
    .await
    {
        Ok((total, users)) => scim(
            StatusCode::OK,
            &json!({
                "schemas": [LIST], "totalResults": total, "startIndex": start, "itemsPerPage": users.len(),
                "Resources": users.iter().map(|u| user_doc(u, &base)).collect::<Vec<_>>(),
            }),
        ),
        Err(e) => e.0.first().map_or_else(
            || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
            failed,
        ),
    }
}

pub(super) async fn get_user(
    Path((client, id)): Path<(String, String)>,
    State(state): State<Shared>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let base = base(&headers, &client);
    match with_control(&state, move |c| c.scim_user(&client, &id)).await {
        Ok(Some(user)) => scim(StatusCode::OK, &user_doc(&user, &base)),
        Ok(None) => error(StatusCode::NOT_FOUND, None, "no such User"),
        Err(e) => e.0.first().map_or_else(
            || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
            failed,
        ),
    }
}

pub(super) async fn create_user(
    Path(client): Path<String>,
    State(state): State<Shared>,
    headers: HeaderMap,
    text: String,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let fields = match body(&text).and_then(|d| UserFields::parse(&d).map_err(|e| failed(&e))) {
        Ok(f) => f,
        Err(r) => return r,
    };
    let base = base(&headers, &client);
    let ws = client.clone();
    let made = with_control(&state, {
        let fields = fields.clone();
        move |c| c.create_scim_user(&ws, &fields)
    })
    .await;
    match made {
        Ok(Some(user)) => {
            audit(
                &state,
                &client,
                "scim.user.create",
                "/scim/v2/Users",
                format!("{client}: {} ({})", user.user_name, user.id),
            )
            .await;
            scim(StatusCode::CREATED, &user_doc(&user, &base))
        }
        Ok(None) => error(
            StatusCode::CONFLICT,
            Some("uniqueness"),
            "a User with that userName exists",
        ),
        Err(e) => e.0.first().map_or_else(
            || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
            failed,
        ),
    }
}

pub(super) async fn replace_user(
    Path((client, id)): Path<(String, String)>,
    State(state): State<Shared>,
    headers: HeaderMap,
    text: String,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let fields = match body(&text).and_then(|d| UserFields::parse(&d).map_err(|e| failed(&e))) {
        Ok(f) => f,
        Err(r) => return r,
    };
    save_user(&state, &headers, client, id, fields, "scim.user.replace").await
}

async fn save_user(
    state: &Shared,
    headers: &HeaderMap,
    client: String,
    id: String,
    fields: UserFields,
    action: &str,
) -> Response {
    let base = base(headers, &client);
    let ws = client.clone();
    let saved = with_control(state, move |c| c.replace_scim_user(&ws, &id, &fields)).await;
    match saved {
        Ok(Some(user)) => {
            let state_word = if user.active { "active" } else { "inactive" };
            audit(
                state,
                &client,
                action,
                "/scim/v2/Users",
                format!("{client}: {} ({}) {state_word}", user.user_name, user.id),
            )
            .await;
            scim(StatusCode::OK, &user_doc(&user, &base))
        }
        Ok(None) => error(StatusCode::NOT_FOUND, None, "no such User"),
        Err(e) => e.0.first().map_or_else(
            || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
            failed,
        ),
    }
}

/// The operations of a `PatchOp` body: (op, path, value).
fn operations(document: &Value) -> Result<Vec<(String, Option<String>, Value)>, Response> {
    let bad = |m: &str| error(StatusCode::BAD_REQUEST, Some("invalidSyntax"), m);
    if !document["schemas"]
        .as_array()
        .is_some_and(|s| s.iter().any(|v| v == PATCH))
    {
        return Err(bad("a PATCH body is a PatchOp message"));
    }
    document["Operations"]
        .as_array()
        .ok_or_else(|| bad("Operations is required"))?
        .iter()
        .map(|op| {
            let kind = op["op"]
                .as_str()
                .ok_or_else(|| bad("each operation needs op"))?
                .to_ascii_lowercase();
            Ok((
                kind,
                op["path"].as_str().map(str::to_owned),
                op["value"].clone(),
            ))
        })
        .collect()
}

pub(super) async fn patch_user(
    Path((client, id)): Path<(String, String)>,
    State(state): State<Shared>,
    headers: HeaderMap,
    text: String,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let ops = match body(&text).and_then(|d| operations(&d)) {
        Ok(o) => o,
        Err(r) => return r,
    };
    let (ws, wanted) = (client.clone(), id.clone());
    let current = match with_control(&state, move |c| c.scim_user(&ws, &wanted)).await {
        Ok(Some(u)) => u,
        Ok(None) => return error(StatusCode::NOT_FOUND, None, "no such User"),
        Err(e) => {
            return e.0.first().map_or_else(
                || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
                failed,
            );
        }
    };
    let mut fields = UserFields {
        user_name: current.user_name,
        external_id: current.external_id,
        display_name: current.display_name,
        active: current.active,
        emails: current.emails,
    };
    for (op, path, value) in ops {
        if op != "replace" && op != "add" {
            return error(
                StatusCode::BAD_REQUEST,
                Some("invalidValue"),
                "only replace and add are supported on Users",
            );
        }
        // A value object without a path sets each attribute it names.
        let pairs: Vec<(String, Value)> = match (&path, &value) {
            (Some(p), v) => vec![(p.clone(), v.clone())],
            (None, Value::Object(m)) => m.iter().map(|(k, v)| (k.clone(), v.clone())).collect(),
            _ => {
                return error(
                    StatusCode::BAD_REQUEST,
                    Some("noTarget"),
                    "an operation needs a path or a value object",
                );
            }
        };
        for (attr, v) in pairs {
            match attr.to_ascii_lowercase().as_str() {
                "active" => match flag(&v) {
                    Some(b) => fields.active = b,
                    None => {
                        return error(
                            StatusCode::BAD_REQUEST,
                            Some("invalidValue"),
                            "active is true or false",
                        );
                    }
                },
                "displayname" => fields.display_name = v.as_str().map(str::to_owned),
                "username" => match v.as_str().filter(|t| !t.trim().is_empty()) {
                    Some(t) => t.trim().clone_into(&mut fields.user_name),
                    None => {
                        return error(
                            StatusCode::BAD_REQUEST,
                            Some("invalidValue"),
                            "userName cannot be empty",
                        );
                    }
                },
                "externalid" => fields.external_id = v.as_str().map(str::to_owned),
                "emails" => fields.emails = v,
                // Name parts and other attributes the directory does not keep are accepted and
                // ignored, as providers send many of them.
                _ => {}
            }
        }
    }
    save_user(&state, &headers, client, id, fields, "scim.user.patch").await
}

pub(super) async fn delete_user(
    Path((client, id)): Path<(String, String)>,
    State(state): State<Shared>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let (ws, gone) = (client.clone(), id.clone());
    match with_control(&state, move |c| c.delete_scim_user(&ws, &gone)).await {
        Ok(true) => {
            audit(
                &state,
                &client,
                "scim.user.delete",
                "/scim/v2/Users",
                format!("{client}: {id}"),
            )
            .await;
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(false) => error(StatusCode::NOT_FOUND, None, "no such User"),
        Err(e) => e.0.first().map_or_else(
            || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
            failed,
        ),
    }
}

fn member_ids(v: &Value) -> Vec<String> {
    v.as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| m["value"].as_str().map(str::to_owned))
        .collect()
}

pub(super) async fn list_groups(
    Path(client): Path<String>,
    State(state): State<Shared>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let wanted = match params.get("filter").map(|f| filter(f)).transpose() {
        Ok(w) => w,
        Err(r) => return r,
    };
    let (start, count) = page(&params);
    let base = base(&headers, &client);
    let ws = client.clone();
    match with_control(&state, move |c| {
        c.scim_groups(
            &ws,
            wanted.as_ref().map(|(a, v)| (a.as_str(), v.as_str())),
            start,
            count,
        )
    })
    .await
    {
        Ok((total, groups)) => scim(
            StatusCode::OK,
            &json!({
                "schemas": [LIST], "totalResults": total, "startIndex": start, "itemsPerPage": groups.len(),
                "Resources": groups.iter().map(|g| group_doc(g, &base)).collect::<Vec<_>>(),
            }),
        ),
        Err(e) => e.0.first().map_or_else(
            || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
            failed,
        ),
    }
}

pub(super) async fn get_group(
    Path((client, id)): Path<(String, String)>,
    State(state): State<Shared>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let base = base(&headers, &client);
    match with_control(&state, move |c| c.scim_group(&client, &id)).await {
        Ok(Some(group)) => scim(StatusCode::OK, &group_doc(&group, &base)),
        Ok(None) => error(StatusCode::NOT_FOUND, None, "no such Group"),
        Err(e) => e.0.first().map_or_else(
            || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
            failed,
        ),
    }
}

pub(super) async fn create_group(
    Path(client): Path<String>,
    State(state): State<Shared>,
    headers: HeaderMap,
    text: String,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let document = match body(&text) {
        Ok(d) => d,
        Err(r) => return r,
    };
    let Some(name) = document["displayName"]
        .as_str()
        .map(str::trim)
        .filter(|n| !n.is_empty())
        .map(str::to_owned)
    else {
        return error(
            StatusCode::BAD_REQUEST,
            Some("invalidValue"),
            "displayName is required",
        );
    };
    let external = document["externalId"].as_str().map(str::to_owned);
    let members = member_ids(&document["members"]);
    let base = base(&headers, &client);
    let ws = client.clone();
    let made = with_control(&state, {
        let name = name.clone();
        move |c| c.create_scim_group(&ws, &name, external.as_deref(), &members)
    })
    .await;
    match made {
        Ok(Some(group)) => {
            audit(
                &state,
                &client,
                "scim.group.create",
                "/scim/v2/Groups",
                format!(
                    "{client}: {name} ({}) with {} member(s)",
                    group.id,
                    group.members.len()
                ),
            )
            .await;
            scim(StatusCode::CREATED, &group_doc(&group, &base))
        }
        Ok(None) => error(
            StatusCode::CONFLICT,
            Some("uniqueness"),
            "a Group with that displayName exists",
        ),
        Err(e) => e.0.first().map_or_else(
            || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
            failed,
        ),
    }
}

async fn change_group(
    state: &Shared,
    headers: &HeaderMap,
    client: String,
    id: String,
    change: GroupChange,
    action: &str,
) -> Response {
    let base = base(headers, &client);
    let ws = client.clone();
    match with_control(state, move |c| c.change_scim_group(&ws, &id, &change)).await {
        Ok(Some(group)) => {
            audit(
                state,
                &client,
                action,
                "/scim/v2/Groups",
                format!(
                    "{client}: {} ({}) has {} member(s)",
                    group.display_name,
                    group.id,
                    group.members.len()
                ),
            )
            .await;
            scim(StatusCode::OK, &group_doc(&group, &base))
        }
        Ok(None) => error(StatusCode::NOT_FOUND, None, "no such Group"),
        Err(e) => e.0.first().map_or_else(
            || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
            failed,
        ),
    }
}

pub(super) async fn replace_group(
    Path((client, id)): Path<(String, String)>,
    State(state): State<Shared>,
    headers: HeaderMap,
    text: String,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let document = match body(&text) {
        Ok(d) => d,
        Err(r) => return r,
    };
    let change = GroupChange {
        display_name: document["displayName"].as_str().map(str::to_owned),
        external_id: document["externalId"].as_str().map(str::to_owned),
        replace: Some(member_ids(&document["members"])),
        ..GroupChange::default()
    };
    change_group(&state, &headers, client, id, change, "scim.group.replace").await
}

/// `members[value eq "id"]`, the path providers use to remove one member.
fn member_in_path(path: &str) -> Option<String> {
    let inner = path.strip_prefix("members[")?.strip_suffix(']')?;
    filter(inner)
        .ok()
        .filter(|(a, _)| a.eq_ignore_ascii_case("value"))
        .map(|(_, v)| v)
}

pub(super) async fn patch_group(
    Path((client, id)): Path<(String, String)>,
    State(state): State<Shared>,
    headers: HeaderMap,
    text: String,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let ops = match body(&text).and_then(|d| operations(&d)) {
        Ok(o) => o,
        Err(r) => return r,
    };
    let mut change = GroupChange::default();
    for (op, path, value) in ops {
        let target = path.as_deref().map(str::to_ascii_lowercase);
        match (op.as_str(), target.as_deref()) {
            ("add", Some("members")) => change.add.extend(member_ids(&value)),
            ("remove", Some("members")) => change.remove.extend(member_ids(&value)),
            ("remove", Some(p)) if p.starts_with("members[") => {
                match path.as_deref().and_then(member_in_path) {
                    Some(member) => change.remove.push(member),
                    None => {
                        return error(
                            StatusCode::BAD_REQUEST,
                            Some("invalidPath"),
                            "remove members[value eq \"<id>\"]",
                        );
                    }
                }
            }
            ("replace", Some("members")) => change.replace = Some(member_ids(&value)),
            ("replace", Some("displayname")) => {
                change.display_name = value.as_str().map(str::to_owned)
            }
            ("replace", Some("externalid")) => {
                change.external_id = value.as_str().map(str::to_owned)
            }
            ("replace" | "add", None) => {
                if let Some(name) = value["displayName"].as_str() {
                    change.display_name = Some(name.to_owned());
                }
                if let Some(members) = value.get("members") {
                    if op == "add" {
                        change.add.extend(member_ids(members));
                    } else {
                        change.replace = Some(member_ids(members));
                    }
                }
            }
            _ => {
                return error(
                    StatusCode::BAD_REQUEST,
                    Some("invalidPath"),
                    "that change to a Group is not supported",
                );
            }
        }
    }
    change_group(&state, &headers, client, id, change, "scim.group.patch").await
}

pub(super) async fn delete_group(
    Path((client, id)): Path<(String, String)>,
    State(state): State<Shared>,
    headers: HeaderMap,
) -> Response {
    if let Err(r) = authorised(&state, &headers, &client).await {
        return r;
    }
    let (ws, gone) = (client.clone(), id.clone());
    match with_control(&state, move |c| c.delete_scim_group(&ws, &gone)).await {
        Ok(true) => {
            audit(
                &state,
                &client,
                "scim.group.delete",
                "/scim/v2/Groups",
                format!("{client}: {id}"),
            )
            .await;
            StatusCode::NO_CONTENT.into_response()
        }
        Ok(false) => error(StatusCode::NOT_FOUND, None, "no such Group"),
        Err(e) => e.0.first().map_or_else(
            || error(StatusCode::INTERNAL_SERVER_ERROR, None, "failed"),
            failed,
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn filters_and_member_paths_read_as_providers_send_them() {
        assert_eq!(
            filter(r#"userName eq "ada@acme.example""#).unwrap(),
            ("userName".into(), "ada@acme.example".into())
        );
        assert!(filter("userName sw \"a\"").is_err());
        assert!(filter("userName eq ada").is_err());
        assert_eq!(
            member_in_path(r#"members[value eq "abc"]"#).as_deref(),
            Some("abc")
        );
        assert_eq!(member_in_path("members"), None);
    }
}
