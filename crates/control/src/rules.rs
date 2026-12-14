//! The rule library for customer sources (E22-3): named checks a source can
//! switch on in one step. They run on the typed, normalised attributes, after
//! the model's own checks, and a row that breaks one goes to quarantine with
//! the rule's name as the reason (never the value).

use crate::customers::valid_workspace;
use crate::sources::valid_name;
use crate::{Control, db_error, normalise};
use platform_core::Diagnostic;
use serde_json::{Map, Value, json};
use std::collections::BTreeMap;

/// A rule template: its name, what it checks and the attributes it reads.
pub struct Template {
    pub name: &'static str,
    pub description: &'static str,
    pub attributes: &'static [&'static str],
}

pub const TEMPLATES: [Template; 6] = [
    Template {
        name: "email_present",
        description: "The row has an e-mail address",
        attributes: &["email"],
    },
    Template {
        name: "email_valid",
        description: "The e-mail address is well formed and is not a placeholder (noreply, test, example)",
        attributes: &["email"],
    },
    Template {
        name: "phone_valid",
        description: "The phone number parses (the country attribute gives the default region) and is not a placeholder",
        attributes: &["phone", "country"],
    },
    Template {
        name: "country_known",
        description: "The country is an assigned ISO 3166-1 alpha-2 code",
        attributes: &["country"],
    },
    Template {
        name: "birth_date_plausible",
        description: "The birth date is not in the future and is not more than 120 years ago",
        attributes: &["birth_date"],
    },
    Template {
        name: "contactable",
        description: "The row has an e-mail address or a phone number",
        attributes: &["email", "phone"],
    },
];

/// Bundles: one name that switches on several rules.
pub const BUNDLES: [(&str, &[&str]); 2] = [
    (
        "customer_basics",
        &[
            "email_valid",
            "phone_valid",
            "country_known",
            "birth_date_plausible",
        ],
    ),
    (
        "contactable_customers",
        &["contactable", "email_valid", "phone_valid"],
    ),
];

/// The assigned ISO 3166-1 alpha-2 codes.
const COUNTRIES: &str = "AD AE AF AG AI AL AM AO AQ AR AS AT AU AW AX AZ BA BB BD BE BF BG BH BI BJ BL BM BN BO BQ BR BS BT BV BW BY BZ CA CC CD CF CG CH CI CK CL CM CN CO CR CU CV CW CX CY CZ DE DJ DK DM DO DZ EC EE EG EH ER ES ET FI FJ FK FM FO FR GA GB GD GE GF GG GH GI GL GM GN GP GQ GR GS GT GU GW GY HK HM HN HR HT HU ID IE IL IM IN IO IQ IR IS IT JE JM JO JP KE KG KH KI KM KN KP KR KW KY KZ LA LB LC LI LK LR LS LT LU LV LY MA MC MD ME MF MG MH MK ML MM MN MO MP MQ MR MS MT MU MV MW MX MY MZ NA NC NE NF NG NI NL NO NP NR NU NZ OM PA PE PF PG PH PK PL PM PN PR PS PT PW PY QA RE RO RS RU RW SA SB SC SD SE SG SH SI SJ SK SL SM SN SO SR SS ST SV SX SY SZ TC TD TF TG TH TJ TK TL TM TN TO TR TT TV TW TZ UA UG UM US UY UZ VA VC VE VG VI VN VU WF WS YE YT ZA ZM ZW";

fn text<'a>(attributes: &'a Map<String, Value>, name: &str) -> Option<&'a str> {
    attributes
        .get(name)
        .and_then(Value::as_str)
        .filter(|t| !t.trim().is_empty())
}

/// The rule names a request means: a bundle expands, anything else must be a
/// template. Returns the sorted, de-duplicated list.
///
/// # Errors
/// Names that are neither a template nor a bundle.
pub fn expand(names: &[String]) -> Result<Vec<String>, Vec<String>> {
    let mut out = Vec::new();
    let mut unknown = Vec::new();
    for name in names {
        if let Some((_, members)) = BUNDLES.iter().find(|(b, _)| b == name) {
            out.extend(members.iter().map(|m| (*m).to_owned()));
        } else if TEMPLATES.iter().any(|t| t.name == name) {
            out.push(name.clone());
        } else {
            unknown.push(name.clone());
        }
    }
    if !unknown.is_empty() {
        return Err(unknown);
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// The reasons these rules fail for one row's typed attributes. Empty when it passes.
#[must_use]
pub fn check(
    rules: &[String],
    attributes: &Map<String, Value>,
    today: chrono::NaiveDate,
) -> Vec<String> {
    let mut reasons = Vec::new();
    for rule in rules {
        let failed = match rule.as_str() {
            "email_present" => text(attributes, "email").is_none().then_some("email"),
            "email_valid" => text(attributes, "email")
                .is_some_and(|e| normalise::email(e).is_err())
                .then_some("email"),
            "phone_valid" => text(attributes, "phone")
                .is_some_and(|p| normalise::phone(p, text(attributes, "country")).is_err())
                .then_some("phone"),
            "country_known" => text(attributes, "country")
                .is_some_and(|c| !COUNTRIES.split(' ').any(|k| k == c))
                .then_some("country"),
            "birth_date_plausible" => text(attributes, "birth_date")
                .and_then(|d| chrono::NaiveDate::parse_from_str(d, "%Y-%m-%d").ok())
                .is_some_and(|d| d > today || today.years_since(d).is_none_or(|years| years > 120))
                .then_some("birth_date"),
            "contactable" => (text(attributes, "email").is_none()
                && text(attributes, "phone").is_none())
            .then_some("email"),
            _ => None,
        };
        if let Some(attribute) = failed {
            reasons.push(format!("{attribute}: breaks rule {rule}"));
        }
    }
    reasons
}

/// Like [`check`], and a rule that is one of the workspace's own expressions (E22-3) is judged by
/// its condition: the reason names the attributes the condition reads, never a value.
#[must_use]
pub fn check_custom(
    rules: &[String],
    custom: &BTreeMap<String, Value>,
    attributes: &Map<String, Value>,
    today: chrono::NaiveDate,
) -> Vec<String> {
    let (own, templates): (Vec<&String>, Vec<&String>) =
        rules.iter().partition(|r| custom.contains_key(*r));
    let templates: Vec<String> = templates.into_iter().cloned().collect();
    let mut reasons = check(&templates, attributes, today);
    for rule in own {
        let expression = &custom[rule];
        if !crate::rule_expr::holds(expression, attributes) {
            reasons.push(format!(
                "{}: breaks rule {rule}",
                crate::rule_expr::fields(expression).join(", ")
            ));
        }
    }
    reasons
}

impl Control {
    /// The workspace's own rules, by name, with their conditions (E22-3).
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad workspace; a database diagnostic.
    pub fn custom_rule_map(
        &mut self,
        workspace: &str,
    ) -> Result<BTreeMap<String, Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT name, expression FROM {s}.custom_rules WHERE workspace = $1"),
                &[&workspace],
            )
            .map_err(|e| db_error("read custom rules", &e))?;
        Ok(rows.iter().map(|r| (r.get(0), r.get(1))).collect())
    }

    /// The workspace's own rules as JSON, with the sources that switch each one on.
    ///
    /// # Errors
    /// As [`Self::custom_rule_map`].
    pub fn custom_rules(&mut self, workspace: &str) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT c.name, c.description, c.expression, c.updated_by, c.updated_at,
                            COALESCE((SELECT array_agg(DISTINCT r.source ORDER BY r.source) FROM {s}.source_rules r
                                      WHERE r.workspace = c.workspace AND r.rule = c.name), '{{}}')
                     FROM {s}.custom_rules c WHERE c.workspace = $1 ORDER BY c.name"
                ),
                &[&workspace],
            )
            .map_err(|e| db_error("list custom rules", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                let at: chrono::DateTime<chrono::Utc> = r.get(4);
                json!({
                    "name": r.get::<_, String>(0),
                    "description": r.get::<_, String>(1),
                    "expression": r.get::<_, Value>(2),
                    "updated_by": r.get::<_, String>(3),
                    "updated_at": at.to_rfc3339(),
                    "used_by": r.get::<_, Vec<String>>(5),
                })
            })
            .collect())
    }

    /// Creates or replaces one of the workspace's own rules. The name may not be a template or a
    /// bundle; the expression must be well formed against the customer model.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name or expression; a database diagnostic.
    pub fn put_custom_rule(
        &mut self,
        workspace: &str,
        name: &str,
        description: &str,
        expression: &Value,
        actor: &str,
    ) -> Result<Value, Diagnostic> {
        if !valid_workspace(workspace) {
            return Err(bad("workspace: lower-case letters, digits, '-' or '_'"));
        }
        if !valid_name(name)
            || name.len() > 64
            || TEMPLATES.iter().any(|t| t.name == name)
            || BUNDLES.iter().any(|(b, _)| *b == name)
        {
            return Err(bad(
                "rule name: lower-case letters, digits, '-' or '_', not the name of a template or bundle",
            ));
        }
        if description.chars().count() > 200 {
            return Err(bad("description: at most 200 characters"));
        }
        self.scope(workspace)?;
        crate::rule_expr::validate(expression)?;
        let s = self.s().to_owned();
        self.client
            .execute(
                &format!(
                    "INSERT INTO {s}.custom_rules (workspace, name, description, expression, updated_by)
                     VALUES ($1, $2, $3, $4, $5)
                     ON CONFLICT (workspace, name) DO UPDATE
                       SET description = EXCLUDED.description, expression = EXCLUDED.expression,
                           updated_by = EXCLUDED.updated_by, updated_at = now()"
                ),
                &[&workspace, &name, &description, expression, &actor],
            )
            .map_err(|e| db_error("write custom rule", &e))?;
        Ok(json!({"name": name, "description": description, "expression": expression}))
    }

    /// Removes one of the workspace's own rules, unless a source still has it switched on.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name, an unknown rule or a rule in use; a database diagnostic.
    pub fn delete_custom_rule(&mut self, workspace: &str, name: &str) -> Result<(), Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(name) {
            return Err(bad(
                "workspace and rule: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let used: Vec<String> = self
            .client
            .query(
                &format!("SELECT DISTINCT source FROM {s}.source_rules WHERE workspace = $1 AND rule = $2 ORDER BY 1"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("check rule use", &e))?
            .iter()
            .map(|r| r.get(0))
            .collect();
        if !used.is_empty() {
            return Err(bad(&format!(
                "rule {name} is switched on for: {}; switch it off there first",
                used.join(", ")
            )));
        }
        let gone = self
            .client
            .execute(
                &format!("DELETE FROM {s}.custom_rules WHERE workspace = $1 AND name = $2"),
                &[&workspace, &name],
            )
            .map_err(|e| db_error("delete custom rule", &e))?;
        if gone == 0 {
            return Err(bad(&format!("no rule named {name}")));
        }
        Ok(())
    }

    /// Replaces the rules switched on for a source. Names may be templates or bundles.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name or an unknown rule; a database diagnostic.
    pub fn put_source_rules(
        &mut self,
        workspace: &str,
        source: &str,
        names: &[String],
    ) -> Result<Vec<String>, Diagnostic> {
        self.put_source_rules_modes(workspace, source, names, &[])
            .map(|(rules, _)| rules)
    }

    /// Replaces the rules for a source in two modes (E22-3): `names` reject a row that breaks
    /// them (the row goes to the failed records), `warn_names` let the row land and keep a
    /// warning. A rule named in both is enforced. Returns the enforced and the warn rules.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name or an unknown rule; a database diagnostic.
    pub fn put_source_rules_modes(
        &mut self,
        workspace: &str,
        source: &str,
        names: &[String],
        warn_names: &[String],
    ) -> Result<(Vec<String>, Vec<String>), Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(bad(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        let own = self.custom_rule_map(workspace)?;
        let split = |wanted: &[String]| -> Result<Vec<String>, Diagnostic> {
            let (mine, templates): (Vec<String>, Vec<String>) =
                wanted.iter().cloned().partition(|n| own.contains_key(n));
            let mut out = expand(&templates).map_err(|unknown| {
                bad(&format!("unknown rule or bundle: {}", unknown.join(", ")))
            })?;
            out.extend(mine);
            out.sort();
            out.dedup();
            Ok(out)
        };
        let rules = split(names)?;
        let warn: Vec<String> = split(warn_names)?
            .into_iter()
            .filter(|r| !rules.contains(r))
            .collect();
        let s = self.s().to_owned();
        let db = |e: postgres::Error| db_error("write source rules", &e);
        let mut tx = self.client.transaction().map_err(db)?;
        tx.execute(
            "SELECT set_config('cdp.workspace', $1, true)",
            &[&workspace],
        )
        .map_err(db)?;
        tx.execute(
            &format!("DELETE FROM {s}.source_rules WHERE workspace = $1 AND source = $2"),
            &[&workspace, &source],
        )
        .map_err(db)?;
        for (rule, mode) in rules
            .iter()
            .map(|r| (r, "fail"))
            .chain(warn.iter().map(|r| (r, "warn")))
        {
            tx.execute(
                &format!(
                    "INSERT INTO {s}.source_rules (workspace, source, rule, mode) VALUES ($1, $2, $3, $4)"
                ),
                &[&workspace, &source, rule, &mode],
            )
            .map_err(db)?;
        }
        tx.commit().map_err(db)?;
        Ok((rules, warn))
    }

    /// The rules in warn mode for a source, sorted (E22-3).
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name; a database diagnostic.
    pub fn source_warn_rules(
        &mut self,
        workspace: &str,
        source: &str,
    ) -> Result<Vec<String>, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(bad(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT rule FROM {s}.source_rules WHERE workspace = $1 AND source = $2 AND mode = 'warn' ORDER BY rule"),
                &[&workspace, &source],
            )
            .map_err(|e| db_error("read source warn rules", &e))?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    /// The warnings kept for a source, newest first: the record id and the rules it broke.
    /// No value is stored with a warning.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name; a database diagnostic.
    pub fn source_warnings(
        &mut self,
        workspace: &str,
        source: &str,
        limit: i64,
    ) -> Result<Vec<Value>, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(bad(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT profile_id, reasons, at FROM {s}.customer_warnings WHERE workspace = $1 AND source = $2 ORDER BY at DESC, profile_id LIMIT $3"),
                &[&workspace, &source, &limit.clamp(1, 500)],
            )
            .map_err(|e| db_error("read warnings", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                let at: chrono::DateTime<chrono::Utc> = r.get(2);
                json!({"record": r.get::<_, String>(0), "reasons": r.get::<_, Value>(1), "at": at.to_rfc3339()})
            })
            .collect())
    }

    /// The enforced rules for a source (a row that breaks one is rejected), sorted.
    ///
    /// # Errors
    /// `PLAT-DSRC-001` for a bad name; a database diagnostic.
    pub fn source_rules(
        &mut self,
        workspace: &str,
        source: &str,
    ) -> Result<Vec<String>, Diagnostic> {
        if !valid_workspace(workspace) || !valid_name(source) {
            return Err(bad(
                "workspace and source: lower-case letters, digits, '-' or '_'",
            ));
        }
        self.scope(workspace)?;
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!("SELECT rule FROM {s}.source_rules WHERE workspace = $1 AND source = $2 AND mode = 'fail' ORDER BY rule"),
                &[&workspace, &source],
            )
            .map_err(|e| db_error("read source rules", &e))?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }
}

/// The catalogue as JSON.
#[must_use]
pub fn catalogue() -> Value {
    json!({
        "rules": TEMPLATES.iter().map(|t| json!({
            "name": t.name, "description": t.description, "attributes": t.attributes,
        })).collect::<Vec<_>>(),
        "bundles": BUNDLES.iter().map(|(n, m)| json!({"name": n, "rules": m})).collect::<Vec<_>>(),
    })
}

fn bad(message: &str) -> Diagnostic {
    Diagnostic::invalid("rules", message.to_owned()).with_code("PLAT-DSRC-001")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(pairs: &[(&str, &str)]) -> Map<String, Value> {
        pairs
            .iter()
            .map(|(k, v)| ((*k).to_owned(), json!(v)))
            .collect()
    }
    fn today() -> chrono::NaiveDate {
        chrono::NaiveDate::from_ymd_opt(2026, 12, 12).unwrap()
    }
    fn names(n: &[&str]) -> Vec<String> {
        n.iter().map(|s| (*s).to_owned()).collect()
    }

    #[test]
    fn bundles_expand_and_unknown_names_are_refused() {
        let all = expand(&names(&["customer_basics", "email_valid"])).unwrap();
        assert_eq!(
            all,
            names(&[
                "birth_date_plausible",
                "country_known",
                "email_valid",
                "phone_valid"
            ])
        );
        assert_eq!(
            expand(&names(&["nope", "email_valid"])).unwrap_err(),
            names(&["nope"])
        );
    }

    #[test]
    fn each_rule_passes_good_rows_and_names_the_attribute_when_it_fails() {
        let good = row(&[
            ("email", "ada@mail.org"),
            ("phone", "+44 20 7946 0958"),
            ("country", "GB"),
            ("birth_date", "1990-01-02"),
        ]);
        let all: Vec<String> = TEMPLATES.iter().map(|t| t.name.to_owned()).collect();
        assert_eq!(check(&all, &good, today()), Vec::<String>::new());
        let cases = [
            ("email_present", row(&[("city", "Leeds")]), "email"),
            (
                "email_valid",
                row(&[("email", "noreply@shop.test")]),
                "email",
            ),
            ("phone_valid", row(&[("phone", "12345")]), "phone"),
            ("country_known", row(&[("country", "ZZ")]), "country"),
            (
                "birth_date_plausible",
                row(&[("birth_date", "2031-01-01")]),
                "birth_date",
            ),
            (
                "birth_date_plausible",
                row(&[("birth_date", "1850-05-05")]),
                "birth_date",
            ),
            ("contactable", row(&[("city", "Leeds")]), "email"),
        ];
        for (rule, bad_row, attribute) in cases {
            let reasons = check(&names(&[rule]), &bad_row, today());
            assert_eq!(
                reasons,
                vec![format!("{attribute}: breaks rule {rule}")],
                "{rule}"
            );
        }
        // Absent optional values are not failures for the value rules.
        assert_eq!(
            check(
                &names(&["email_valid", "phone_valid", "country_known"]),
                &row(&[("city", "x")]),
                today()
            ),
            Vec::<String>::new()
        );
    }

    #[test]
    fn known_countries_are_recognised() {
        for c in ["IN", "GB", "US", "DE", "NO", "NA", "SS", "XK"] {
            let known = COUNTRIES.split(' ').any(|k| k == c);
            assert_eq!(known, c != "XK", "{c}");
        }
        assert_eq!(COUNTRIES.split(' ').count(), 249);
    }
}
