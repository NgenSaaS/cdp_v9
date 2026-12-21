//! The guardrail engine (E29-5): each rule on its own, the order they apply in, the audit, and the
//! promise that a blocked record's content never reaches the audit or the report.
use serde_json::{Map, Value, json};
use vector_writer::guard::{Guard, GuardConfig, Reason, Record, Verdict};

fn guard(extra: &str) -> Guard {
    let cfg: GuardConfig = serde_yaml_ng::from_str(&format!(
        "text_fields: [bio, note]\nmetadata_fields: [city, contact]\n{extra}"
    ))
    .unwrap();
    Guard::new(cfg).unwrap()
}

fn rec(id: &str, v: &Value) -> Record {
    Record {
        id: id.to_owned(),
        attributes: v.as_object().cloned().unwrap_or_else(Map::new),
    }
}

fn pass(v: Verdict) -> (String, Map<String, Value>, String) {
    match v {
        Verdict::Pass {
            text,
            metadata,
            hash,
            ..
        } => (text, metadata, hash),
        other => panic!("expected a pass, got {other:?}"),
    }
}

fn blocked(v: Verdict) -> (Reason, String) {
    match v {
        Verdict::Blocked { reason, detail, .. } => (reason, detail),
        other => panic!("expected a block, got {other:?}"),
    }
}

#[test]
fn only_allowed_fields_get_through() {
    let mut g = guard("");
    let (text, meta, _) = pass(g.check(&rec(
        "c1",
        &json!({"bio": "Loves hiking", "note": "VIP", "city": "Oslo", "ssn_like": "secret", "salary": 99}),
    )));
    assert_eq!(text, "bio: Loves hiking\nnote: VIP");
    assert_eq!(
        meta.keys().collect::<Vec<_>>(),
        vec!["city"],
        "nothing outside the allowlist is stored"
    );
    let (r, _) = blocked(g.check(&rec("c2", &json!({"city": "Oslo", "salary": 5}))));
    assert_eq!(r, Reason::NoText, "no text field has a value");
}

#[test]
#[allow(clippy::too_many_lines)] // one story: every kind of personal data, found and masked
fn personal_data_is_redacted_or_blocks_the_record() {
    let mut g = guard("");
    let (text, meta, _) = pass(g.check(&rec(
        "c1",
        &json!({
            "bio": "Mail ana.k@example.com or call +47 22 33 44 55. Card 4111 1111 1111 1111, SSN 123-45-6789, \
                    IBAN GB82WEST12345698765432 from 192.168.1.20. Order 20240115 is fine, so is 4111 1111 1111 1112.",
            "city": "Oslo", "contact": "write to bo@corp.io"
        }),
    )));
    for gone in [
        "ana.k@example.com",
        "22 33 44 55",
        "4111 1111 1111 1111",
        "123-45-6789",
        "GB82WEST12345698765432",
        "192.168.1.20",
    ] {
        assert!(!text.contains(gone), "{gone} should be masked in: {text}");
    }
    for mask in ["[EMAIL]", "[PHONE]", "[CARD]", "[SSN]", "[IBAN]", "[IP]"] {
        assert!(text.contains(mask), "{mask} missing in: {text}");
    }
    assert!(
        text.contains("Order 20240115"),
        "a plain number is left alone: {text}"
    );
    assert!(
        text.contains("4111 1111 1111 1112"),
        "a number that fails the card check is left alone: {text}"
    );
    assert_eq!(
        meta["contact"], "write to [EMAIL]",
        "stored text is cleaned the same way"
    );
    assert_eq!(meta["city"], "Oslo");
    let r = g.report();
    assert_eq!(r.passed, 1);
    assert_eq!(
        r.redactions["email"], 2,
        "one in the text, one in the stored field"
    );

    // Block mode: the record does not go through, and the audit names the kind, not the value.
    let mut g = guard("pii: block\npii_detect: [email, ssn]");
    let (reason, detail) = blocked(g.check(&rec(
        "c9",
        &json!({"bio": "ana.k@example.com 123-45-6789 and 4111 1111 1111 1111"}),
    )));
    assert_eq!(reason, Reason::PersonalData);
    assert_eq!(
        detail, "email,ssn",
        "only the asked-for kinds are looked for"
    );
    assert!(
        !format!("{:?}", g.report()).contains("ana.k"),
        "no content in the audit"
    );
    // Off: left as it is.
    let mut g = guard("pii: off");
    let (text, _, _) = pass(g.check(&rec("c1", &json!({"bio": "ana.k@example.com"}))));
    assert!(text.contains("ana.k@example.com"));
}

#[test]
fn deny_rules_size_and_language_limits() {
    let mut g = guard(
        "deny_if: [{field: status, equals: draft}]\ndeny_terms: [Internal Only, do not share]\n\
         min_chars: 12\nmax_chars: 40\nallowed_scripts: [latin]\nmax_foreign_share: 0.25\n",
    );
    let ok = json!({"bio": "A perfectly fine line"});
    assert!(matches!(g.check(&rec("a", &ok)), Verdict::Pass { .. }));
    let (r, d) = blocked(g.check(&rec(
        "b",
        &json!({"bio": "fine text here", "status": "draft"}),
    )));
    assert_eq!((r, d.as_str()), (Reason::DenyIf, "deny_if[0] on status"));
    let (r, d) = blocked(g.check(&rec("c", &json!({"bio": "This is INTERNAL ONLY stuff"}))));
    assert_eq!(
        (r, d.as_str()),
        (Reason::DenyTerm, "deny_terms[0]"),
        "case does not matter"
    );
    assert_eq!(
        blocked(g.check(&rec("d", &json!({"bio": "hi"})))).0,
        Reason::TooShort
    );
    let long = "x".repeat(60);
    assert_eq!(
        blocked(g.check(&rec("e", &json!({"bio": long})))).0,
        Reason::TooLong
    );
    assert_eq!(
        blocked(g.check(&rec(
            "f",
            &json!({"bio": "Привет, как дела у тебя сегодня"})
        )))
        .0,
        Reason::Language
    );
    // A little foreign text is within the share; a number-only text has no letters to judge.
    assert!(matches!(
        g.check(&rec("g", &json!({"bio": "Café Мир is a fine place today"}))),
        Verdict::Pass { .. }
    ));
    assert!(matches!(
        g.check(&rec("h", &json!({"bio": "1234567 8901234"}))),
        Verdict::Pass { .. }
    ));
    // Truncate instead of block.
    let mut g = guard("max_chars: 20\non_too_long: truncate");
    let (text, _, _) = pass(g.check(&rec("t", &json!({"bio": "x".repeat(100)}))));
    assert_eq!(text.chars().count(), 20);
    // Scripts other than Latin work too.
    let mut g = guard("allowed_scripts: [han, kana]");
    assert!(matches!(
        g.check(&rec("j", &json!({"bio": "東京は大きな街です"}))),
        Verdict::Pass { .. }
    ));
    assert_eq!(
        blocked(g.check(&rec("k", &json!({"bio": "only latin letters"})))).0,
        Reason::Language
    );
}

#[test]
fn unchanged_and_duplicate_records_are_not_embedded_again() {
    let mut g = guard("block_duplicates: true");
    let (_, _, h1) = pass(g.check(&rec("a", &json!({"bio": "same words"}))));
    g.mark_written("a", &h1);
    assert_eq!(
        g.check(&rec("a", &json!({"bio": "same words", "city": "Rome"}))),
        Verdict::Unchanged { id: "a".into() }
    );
    let (r, d) = blocked(g.check(&rec("b", &json!({"bio": "same words"}))));
    assert_eq!((r, d.as_str()), (Reason::Duplicate, "same text as a"));
    // A change goes through; forgetting an id frees its text.
    let (_, _, h2) = pass(g.check(&rec("a", &json!({"bio": "new words"}))));
    g.mark_written("a", &h2);
    assert!(
        matches!(
            g.check(&rec("b", &json!({"bio": "same words"}))),
            Verdict::Pass { .. }
        ),
        "old text of a is free now"
    );
    g.forget("a");
    assert!(matches!(
        g.check(&rec("a", &json!({"bio": "new words"}))),
        Verdict::Pass { .. }
    ));
    // Without the option, the same text under two ids is fine.
    let mut g = guard("");
    let (_, _, h) = pass(g.check(&rec("a", &json!({"bio": "twin"}))));
    g.mark_written("a", &h);
    assert!(matches!(
        g.check(&rec("b", &json!({"bio": "twin"}))),
        Verdict::Pass { .. }
    ));
}

#[test]
fn the_audit_counts_by_reason_and_is_bounded() {
    let mut g = guard("deny_terms: [spam]\ndry_run: true");
    assert!(g.dry_run());
    for i in 0..1100 {
        let _ = g.check(&rec(&format!("r{i}"), &json!({"bio": "this is spam"})));
    }
    let _ = g.check(&rec("ok", &json!({"bio": "clean text"})));
    let r = g.report();
    assert_eq!(r.blocked["deny_term"], 1100);
    assert_eq!(r.passed, 1);
    assert_eq!(
        r.recent_blocks.len(),
        1000,
        "the list keeps the latest 1000"
    );
    assert_eq!(r.recent_blocks.front().unwrap().id, "r100");
    assert!(
        r.recent_blocks
            .iter()
            .all(|b| !b.detail.contains("spam is"))
    );
}

#[test]
fn the_rules_are_checked_when_loaded() {
    let bad = |y: &str| {
        let cfg: Result<GuardConfig, _> = serde_yaml_ng::from_str(y);
        match cfg {
            Err(e) => e.to_string(),
            Ok(c) => Guard::new(c)
                .err()
                .map(|e| e.to_string())
                .unwrap_or_default(),
        }
    };
    assert!(bad("text_fields: []").contains("text_fields"));
    assert!(bad("text_fields: [a b]").contains("field names"));
    assert!(bad("text_fields: [a]\nmin_chars: 50\nmax_chars: 10").contains("min_chars"));
    assert!(bad("text_fields: [a]\nmax_foreign_share: 2").contains("max_foreign_share"));
    assert!(bad("text_fields: [a]\ndeny_terms: ['']").contains("deny_terms"));
    assert!(bad("text_fields: [a]\ncolour: red").contains("colour"));
    assert!(bad("text_fields: [a]\npii: sometimes").contains("pii"));
    let base =
        "platform:\n  url: https://cdp.example.com\n  token: secret://env/T\n  workspace: acme\n";
    assert!(vector_writer::Config::parse(&format!("{base}guard:\n  text_fields: [bio]\n")).is_ok());
    assert!(vector_writer::Config::parse(&format!("{base}guard:\n  text_fields: []\n")).is_err());
}
