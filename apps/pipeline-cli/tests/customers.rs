//! Customer profiles (E16): the API stores profiles under the customer model,
//! returns personal data masked, pages by cursor, and answers `ETag`s.
#![cfg(feature = "it")]
use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use pipeline_cli::api::{ApiOptions, router};
use pipeline_cli::control_plane::ControlDb;
use serde_json::{Value, json};
use tower::ServiceExt;

const TOKEN: &str = "cust-token";

fn database() -> Option<String> {
    let url = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty());
    if url.is_none() {
        assert!(
            std::env::var("CDP_IT_REQUIRE_ALL").as_deref() != Ok("1"),
            "CDP_IT_PG_URL is required"
        );
    }
    url
}

fn app(url: &str, schema: &str) -> Router {
    router(&ApiOptions {
        db: ControlDb {
            url: url.to_owned(),
            schema: schema.to_owned(),
        },
        token: Some(TOKEN.to_owned()),
        metrics_token: None,
        oidc: None,
    })
}

async fn call(
    app: &Router,
    method: &str,
    uri: &str,
    body: &str,
    extra: &[(&str, &str)],
) -> (StatusCode, Value, axum::http::HeaderMap) {
    let mut request = Request::builder()
        .method(method)
        .uri(uri)
        .header("authorization", format!("Bearer {TOKEN}"));
    for (k, v) in extra {
        request = request.header(*k, *v);
    }
    let response = app
        .clone()
        .oneshot(request.body(Body::from(body.to_owned())).unwrap())
        .await
        .unwrap();
    let (status, headers) = (response.status(), response.headers().clone());
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8(bytes.to_vec()).unwrap();
    (
        status,
        serde_json::from_str(&text).unwrap_or(Value::String(text)),
        headers,
    )
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // one story: write, mask, version, page
async fn profiles_are_stored_masked_versioned_and_paged() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_cust_{}", std::process::id());
    let app = app(&url, &schema);
    let put = |id: &str, attrs: &Value| {
        let (uri, body) = (
            format!("/v1/customers/{id}?workspace=acme"),
            json!({ "attributes": attrs }).to_string(),
        );
        let app = app.clone();
        async move { call(&app, "PUT", &uri, &body, &[]).await }
    };

    let ada = json!({ "email": "Ada@Example.test", "first_name": "Ada", "country": "gb", "city": "London" });
    let (status, body, headers) = put("c1", &ada).await;
    assert_eq!(status, StatusCode::CREATED, "{body}");
    assert_eq!(headers["etag"], "\"v1\"");
    assert_eq!(body["attributes"]["email"], "a***@e***.test");
    assert_eq!(body["attributes"]["country"], "GB");
    assert_eq!(body["attributes"]["city"], "London");
    assert!(!body.to_string().contains("ada@example"), "no clear PII");

    // The same write changes nothing; a different one is version 2.
    let (status, body, _) = put("c1", &ada).await;
    assert_eq!(
        (status, body["version"].clone()),
        (StatusCode::OK, json!(1))
    );
    let (status, body, headers) = put(
        "c1",
        &json!({ "email": "ada@example.test", "city": "Leeds" }),
    )
    .await;
    assert_eq!(
        (status, body["version"].clone()),
        (StatusCode::OK, json!(2))
    );
    assert_eq!(headers["etag"], "\"v2\"");

    // ETag revalidation.
    let (status, _, _) = call(
        &app,
        "GET",
        "/v1/customers/c1?workspace=acme",
        "",
        &[("if-none-match", "\"v2\"")],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_MODIFIED);
    let (status, body, _) = call(
        &app,
        "GET",
        "/v1/customers/c1?workspace=acme",
        "",
        &[("if-none-match", "\"v1\"")],
    )
    .await;
    assert_eq!(
        (status, body["attributes"]["city"].clone()),
        (StatusCode::OK, json!("Leeds"))
    );

    // Refusals: unknown attribute, bad value, wrong body, bad workspace.
    let (status, body, _) = put("c2", &json!({ "shoe_size": 9, "email": "nope" })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["diagnostics"].as_array().unwrap().len(), 2);
    let (status, _, _) = call(&app, "PUT", "/v1/customers/c2", "[]", &[]).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _, _) = call(&app, "GET", "/v1/customers?workspace=Bad%20Name", "", &[]).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _, _) = call(&app, "GET", "/v1/customers/missing?workspace=acme", "", &[]).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Workspaces are separate.
    let (status, _, _) = call(&app, "GET", "/v1/customers/c1", "", &[]).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "c1 is in acme, not default");

    // Cursor paging over five profiles.
    for n in 2..=5 {
        let (status, _, _) = put(&format!("c{n}"), &json!({ "city": "Paris" })).await;
        assert_eq!(status, StatusCode::CREATED);
    }
    let mut seen = Vec::new();
    let mut after = String::new();
    loop {
        let uri = format!("/v1/customers?workspace=acme&limit=2&after={after}");
        let (status, page, _) = call(&app, "GET", &uri, "", &[]).await;
        assert_eq!(status, StatusCode::OK, "{page}");
        for p in page["profiles"].as_array().unwrap() {
            seen.push(p["id"].as_str().unwrap().to_owned());
        }
        match page["next"].as_str() {
            Some(next) => next.clone_into(&mut after),
            None => break,
        }
    }
    assert_eq!(seen, ["c1", "c2", "c3", "c4", "c5"]);

    let (_, model, _) = call(&app, "GET", "/v1/customer-model", "", &[]).await;
    assert!(
        model["attributes"]
            .as_array()
            .unwrap()
            .iter()
            .any(|a| a["name"] == "email" && a["classification"] == "pii")
    );

    // The audit log names the write, not its values.
    let (_, log, _) = call(&app, "GET", "/v1/audit?limit=50", "", &[]).await;
    let entries = log.as_array().unwrap();
    assert!(entries.iter().any(|e| e["action"] == "customer.write"
        && e["outcome"] == "succeeded"
        && e["detail"] == "acme/c1 v2"));
    assert!(!log.to_string().contains("ada@example"));
}

#[test]
fn the_generator_loads_the_same_customers_every_time() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_seed_{}", std::process::id());
    let mut control = control::Control::connect(&url, &schema).unwrap();
    assert_eq!(control.seed_synthetic("load", 9, 5000).unwrap(), 5000);
    assert_eq!(
        control.seed_synthetic("load", 9, 5000).unwrap(),
        0,
        "repeatable"
    );
    assert_eq!(control.count_profiles("load").unwrap(), 5000);
    let first = control
        .profile("load", "syn-9-0000000042")
        .unwrap()
        .unwrap();
    assert!(first.synthetic);
    assert_eq!(
        serde_json::Value::Object(first.attributes),
        control::customers::synthetic::attributes(9, 42)
    );
}

#[test]
fn the_database_itself_keeps_workspaces_apart() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_rls_{}", std::process::id());
    let mut control = control::Control::connect(&url, &schema).unwrap();
    let attrs = json!({ "city": "Rome" }).as_object().unwrap().clone();
    control.put_profile("a", "1", &attrs).unwrap();
    control.put_profile("b", "2", &attrs).unwrap();
    assert_eq!(control.count_profiles("a").unwrap(), 1);
    assert!(control.profile("a", "2").unwrap().is_none());

    // A raw connection, as a bug or an injected query would use it. A
    // superuser ignores row-level security (which `isolation_enforced`
    // reports), so the check runs as an ordinary role in that case.
    let (mut raw, _) = connectors::pg::connect(&url, &Value::Null).unwrap();
    if !control.isolation_enforced().unwrap() {
        raw.batch_execute(&format!(
            "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'cdp_rls_probe')
                 THEN CREATE ROLE cdp_rls_probe NOLOGIN; END IF; END $$;
             GRANT USAGE ON SCHEMA {schema} TO cdp_rls_probe;
             GRANT SELECT, INSERT ON {schema}.customer_profiles TO cdp_rls_probe;
             GRANT USAGE ON SEQUENCE {schema}.feed_seq TO cdp_rls_probe;
             SET ROLE cdp_rls_probe;"
        ))
        .unwrap();
    }
    let count = |raw: &mut postgres::Client| -> i64 {
        raw.query_one(
            &format!("SELECT count(*) FROM {schema}.customer_profiles"),
            &[],
        )
        .unwrap()
        .get(0)
    };
    assert_eq!(count(&mut raw), 0, "no workspace set: nothing is visible");
    raw.execute("SELECT set_config('cdp.workspace', 'a', false)", &[])
        .unwrap();
    assert_eq!(count(&mut raw), 1, "only workspace a");
    let refused = raw
        .execute(
            &format!(
                "INSERT INTO {schema}.customer_profiles (workspace, profile_id, attributes) VALUES ('b', '9', '{{}}')"
            ),
            &[],
        )
        .unwrap_err();
    assert!(
        refused.to_string().contains("row-level security")
            || refused
                .as_db_error()
                .is_some_and(|d| d.message().contains("row-level security")),
        "{refused}"
    );
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // one story: append, retry, page, isolate, retain
async fn events_are_appended_once_paged_and_kept_by_day() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_evt_{}", std::process::id());
    let app = app(&url, &schema);
    let post = |path: &str, body: &Value| {
        let (app, path, body) = (app.clone(), path.to_owned(), body.to_string());
        async move { call(&app, "POST", &path, &body, &[]).await }
    };

    let events = json!({ "events": [
        { "id": "e1", "profile_id": "p1", "type": "order.completed", "ts": "2026-12-09T10:00:00Z", "properties": { "total": 42.5 }, "source": "shop" },
        { "id": "e2", "profile_id": "p1", "type": "page.viewed", "ts": "2026-12-10T09:00:00Z" },
        { "id": "e3", "profile_id": "p1", "type": "page.viewed", "ts": "2026-12-11T08:00:00Z" },
        { "id": "e4", "profile_id": "p2", "type": "page.viewed", "ts": "2026-12-11T08:00:00Z" },
    ] });
    let (status, body, _) = post("/v1/events?workspace=acme", &events).await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");
    assert_eq!(body, json!({ "accepted": 4, "duplicates": 0 }));
    // A retry of the same batch adds nothing.
    let (_, body, _) = post("/v1/events?workspace=acme", &events).await;
    assert_eq!(body, json!({ "accepted": 0, "duplicates": 4 }));

    // Newest first, paged by time.
    let (_, page, _) = call(
        &app,
        "GET",
        "/v1/customers/p1/events?workspace=acme&limit=2",
        "",
        &[],
    )
    .await;
    let ids: Vec<&str> = page["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_str().unwrap())
        .collect();
    assert_eq!(ids, ["e3", "e2"]);
    let before = page["next_before"].as_str().unwrap();
    let (_, rest, _) = call(
        &app,
        "GET",
        &format!("/v1/customers/p1/events?workspace=acme&before={before}"),
        "",
        &[],
    )
    .await;
    assert_eq!(rest["events"][0]["id"], "e1");
    assert_eq!(rest["events"][0]["properties"]["total"], 42.5);
    assert_eq!(rest["events"].as_array().unwrap().len(), 1);

    // Another workspace sees none of it.
    let (_, other, _) = call(
        &app,
        "GET",
        "/v1/customers/p1/events?workspace=other",
        "",
        &[],
    )
    .await;
    assert_eq!(other["events"], json!([]));

    // An invalid event refuses the whole batch and names its position.
    let (status, body, _) = post(
        "/v1/events?workspace=acme",
        &json!({ "events": [
            { "profile_id": "p1", "type": "ok" },
            { "profile_id": "p1", "type": "Bad Type", "ts": "2999-01-01T00:00:00Z" },
        ] }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let messages = body["diagnostics"].to_string();
    assert!(
        messages.contains("events[1] type") && messages.contains("events[1] ts"),
        "{messages}"
    );
    let (_, page, _) = call(
        &app,
        "GET",
        "/v1/customers/p1/events?workspace=acme",
        "",
        &[],
    )
    .await;
    assert_eq!(
        page["events"].as_array().unwrap().len(),
        3,
        "nothing from the refused batch"
    );
    let (status, _, _) = post("/v1/events?workspace=acme", &json!({ "events": [] })).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // Retention drops whole days.
    let dropped = tokio::task::spawn_blocking(move || {
        let mut control = control::Control::connect(&url, &schema).unwrap();
        let day = chrono::NaiveDate::from_ymd_opt(2026, 12, 11).unwrap();
        control.drop_event_partitions_before(day).unwrap()
    })
    .await
    .unwrap();
    assert_eq!(dropped.len(), 2, "the 9th and the 10th");
    let (_, page, _) = call(
        &app,
        "GET",
        "/v1/customers/p1/events?workspace=acme",
        "",
        &[],
    )
    .await;
    assert_eq!(page["events"].as_array().unwrap().len(), 1);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_of_profiles_writes_the_valid_ones_and_lists_the_rest() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_batch_{}", std::process::id());
    let app = app(&url, &schema);
    let body = json!({ "profiles": [
        { "id": "b1", "attributes": { "city": "Oslo" } },
        { "id": "b2", "attributes": { "shoe_size": 9 } },
        { "id": "b3", "attributes": { "email": "x@example.test" } },
    ] })
    .to_string();
    let (status, answer, _) = call(
        &app,
        "POST",
        "/v1/customers/batch?workspace=acme",
        &body,
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{answer}");
    assert_eq!(answer["created"], 2);
    assert_eq!(answer["errors"].as_array().unwrap().len(), 1);
    assert_eq!(answer["errors"][0]["index"], 1);
    let (_, again, _) = call(
        &app,
        "POST",
        "/v1/customers/batch?workspace=acme",
        &body,
        &[],
    )
    .await;
    assert_eq!(again["created"], 0);
    assert_eq!(again["replaced_or_unchanged"], 2);
    let (status, _, _) = call(&app, "POST", "/v1/customers/batch", "{}", &[]).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test(flavor = "multi_thread")]
async fn search_returns_masked_pages_and_refuses_bad_requests() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_find_{}", std::process::id());
    let app = app(&url, &schema);
    for (id, city, ltv) in [
        ("c1", "Pune", 300),
        ("c2", "Pune", 100),
        ("c3", "Leeds", 200),
    ] {
        let body = json!({ "attributes": { "email": format!("{id}@mail.org"), "city": city, "lifetime_value": ltv } }).to_string();
        let (status, _, _) = call(
            &app,
            "PUT",
            &format!("/v1/customers/{id}?workspace=acme"),
            &body,
            &[],
        )
        .await;
        assert_eq!(status, StatusCode::CREATED);
    }
    let search = |body: Value| {
        let app = app.clone();
        async move {
            call(
                &app,
                "POST",
                "/v1/customers/search?workspace=acme",
                &body.to_string(),
                &[],
            )
            .await
        }
    };
    let (status, page, _) = search(json!({
        "filter": {"field": "city", "op": "eq", "value": "Pune"},
        "sort": {"field": "lifetime_value", "direction": "desc"},
        "limit": 1, "count": true,
    }))
    .await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["total"], 2);
    assert_eq!(page["profiles"][0]["id"], "c1");
    assert_eq!(page["total_exact"], true);
    // An estimated count is exact while the match set is small.
    let (_, est, _) = search(json!({
        "filter": {"field": "city", "op": "eq", "value": "Pune"},
        "count": "estimate",
    }))
    .await;
    assert_eq!(
        (est["total"].clone(), est["total_exact"].clone()),
        (json!(2), json!(true))
    );
    assert!(!page.to_string().contains("c1@mail.org"), "masked: {page}");
    let (_, second, _) = search(json!({
        "filter": {"field": "city", "op": "eq", "value": "Pune"},
        "sort": {"field": "lifetime_value", "direction": "desc"},
        "limit": 1, "cursor": page["next"],
    }))
    .await;
    assert_eq!(second["profiles"][0]["id"], "c2");
    assert!(second["next"].is_null());
    let (status, all, _) = search(json!({})).await;
    assert_eq!(
        (status, all["profiles"].as_array().map(Vec::len)),
        (StatusCode::OK, Some(3))
    );

    for bad in [
        json!({"filter": {"field": "email", "op": "eq", "value": "c1@mail.org"}}),
        json!({"filter": {"field": "city", "op": "sql", "value": "x"}}),
        json!({"sort": {"field": "email"}}),
        json!({"sort": {"field": "city", "direction": "sideways"}}),
        json!({"cursor": "zz"}),
    ] {
        let (status, refused, _) = search(bad.clone()).await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{bad}: {refused}");
        assert_eq!(
            refused["diagnostics"][0]["code"], "PLAT-QRY-001",
            "{refused}"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[allow(clippy::too_many_lines)] // one story, top to bottom
async fn the_timeline_pages_without_losing_events_and_the_aggregate_shows_origins() {
    let Some(url) = database() else {
        return;
    };
    let schema = format!("cdp_it_t360_{}", std::process::id());
    let app = app(&url, &schema);
    let (status, _, _) = call(
        &app,
        "PUT",
        "/v1/customers/c1?workspace=acme",
        &json!({"attributes": {"email": "c1@mail.org", "city": "Pune"}}).to_string(),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    // 7 events share one second; two of another type are older.
    let mut events = Vec::new();
    for i in 0..7 {
        events.push(json!({"id": format!("v{i}"), "profile_id": "c1", "type": "page_view", "ts": "2026-12-01T10:00:00Z"}));
    }
    for i in 0..2 {
        events.push(json!({"id": format!("o{i}"), "profile_id": "c1", "type": "order", "ts": format!("2026-11-30T10:00:0{i}Z"), "properties": {"total": 10}}));
    }
    let (status, body, _) = call(
        &app,
        "POST",
        "/v1/events?workspace=acme",
        &json!({"events": events}).to_string(),
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{body}");

    let mut seen: Vec<String> = Vec::new();
    let mut path = "/v1/customers/c1/events?workspace=acme&limit=2".to_owned();
    loop {
        let (_, page, _) = call(&app, "GET", &path, "", &[]).await;
        seen.extend(
            page["events"]
                .as_array()
                .unwrap()
                .iter()
                .map(|e| e["id"].as_str().unwrap().to_owned()),
        );
        match (
            page["next_before"].as_str(),
            page["next_before_id"].as_str(),
        ) {
            (Some(ts), Some(id)) => {
                path = format!(
                    "/v1/customers/c1/events?workspace=acme&limit=2&before={ts}&before_id={id}"
                )
            }
            _ => break,
        }
    }
    let mut once = seen.clone();
    once.sort();
    once.dedup();
    assert_eq!(
        (seen.len(), once.len()),
        (9, 9),
        "every event once: {seen:?}"
    );
    assert_eq!(
        seen[..7],
        ["v6", "v5", "v4", "v3", "v2", "v1", "v0"],
        "ties break on the id, newest first"
    );

    let (_, orders, _) = call(
        &app,
        "GET",
        "/v1/customers/c1/events?workspace=acme&type=order",
        "",
        &[],
    )
    .await;
    assert_eq!(orders["events"].as_array().unwrap().len(), 2);
    let (_, recent, _) = call(
        &app,
        "GET",
        "/v1/customers/c1/events?workspace=acme&after=2026-12-01T00:00:00Z",
        "",
        &[],
    )
    .await;
    assert_eq!(recent["events"].as_array().unwrap().len(), 7);
    let (status, _, _) = call(
        &app,
        "GET",
        "/v1/customers/c1/events?workspace=acme&type=BAD%20TYPE",
        "",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // The aggregate: every model attribute, masked, with its origin.
    let (status, agg, _) = call(
        &app,
        "GET",
        "/v1/customers/c1/aggregate?workspace=acme",
        "",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{agg}");
    let attrs = agg["attributes"].as_array().unwrap();
    assert_eq!(attrs.len(), 17);
    let by = |n: &str| attrs.iter().find(|a| a["name"] == n).unwrap().clone();
    assert_eq!(by("city")["value"], "Pune");
    assert_eq!(by("city")["provenance"]["origin"], "direct");
    assert_eq!(by("email")["classification"], "pii");
    assert!(!agg.to_string().contains("c1@mail.org"), "masked");
    assert!(by("country")["provenance"].is_null() && by("country")["value"].is_null());
    let (status, _, _) = call(
        &app,
        "GET",
        "/v1/customers/nobody/aggregate?workspace=acme",
        "",
        &[],
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
