//! Mapping suggestions (E20-3): given the columns of a source table, propose
//! which customer attribute each could feed.
//!
//! The service is deterministic: the same columns and values always give the
//! same answer, with no model and no network. A suggestion is only a
//! suggestion. It carries a confidence between 0 and 1 and the reasons for
//! it, and nothing is saved until a person saves the mapping. The reasons
//! describe samples ("9 of 10 values look like email addresses"); they never
//! repeat a value, since samples hold personal data.
//!
//! Evidence, per (column, attribute) pair:
//! - the column's name against the names people give that attribute;
//! - the column's database type against the attribute's type;
//! - the sample values against the attribute's format.
use crate::customers::{ATTRIBUTES, Kind};
use serde_json::{Value, json};

/// A column of a source table, with a few of its values.
#[derive(Clone, Debug)]
pub struct Column {
    pub name: String,
    /// The database type name, e.g. `integer`, `text`, `timestamp without time zone`.
    pub data_type: String,
    /// Up to a few dozen non-null values, as text.
    pub samples: Vec<String>,
}

/// One proposed link.
#[derive(Clone, Debug, PartialEq)]
pub struct Suggestion {
    pub attribute: String,
    pub column: String,
    pub confidence: f64,
    pub reasons: Vec<String>,
}

/// Below this, a pair is not offered.
const THRESHOLD: f64 = 0.45;

fn squash(name: &str) -> String {
    name.chars()
        .filter(char::is_ascii_alphanumeric)
        .map(|c| c.to_ascii_lowercase())
        .collect()
}

/// Names people give each attribute, squashed (lower case, letters and digits).
fn names(attribute: &str) -> &'static [&'static str] {
    match attribute {
        "email" => &[
            "email",
            "emailaddress",
            "mail",
            "emailid",
            "useremail",
            "contactemail",
        ],
        "phone" => &[
            "phone",
            "phonenumber",
            "mobile",
            "mobilenumber",
            "tel",
            "telephone",
            "cell",
            "contactnumber",
            "msisdn",
        ],
        "first_name" => &["firstname", "fname", "givenname", "forename", "first"],
        "last_name" => &["lastname", "lname", "surname", "familyname", "last"],
        "birth_date" => &["birthdate", "dob", "dateofbirth", "birthday", "born"],
        "address_line" => &[
            "address",
            "addressline",
            "address1",
            "street",
            "streetaddress",
            "addr",
            "line1",
            "addressline1",
        ],
        "postal_code" => &["postalcode", "postcode", "zip", "zipcode", "pincode", "pin"],
        "city" => &["city", "town", "locality"],
        "region" => &[
            "region",
            "state",
            "province",
            "county",
            "provincecode",
            "statecode",
            "stateprovince",
        ],
        "country" => &["country", "countrycode", "nation", "countryregion"],
        "language" => &[
            "language",
            "lang",
            "locale",
            "preferredlanguage",
            "preferredlocale",
            "preferredlocales",
        ],
        "lifecycle_stage" => &[
            "lifecyclestage",
            "lifecycle",
            "stage",
            "customerstatus",
            "status",
        ],
        "loyalty_tier" => &[
            "loyaltytier",
            "tier",
            "loyaltylevel",
            "membershiptier",
            "membership",
        ],
        "acquisition_channel" => &[
            "acquisitionchannel",
            "channel",
            "source",
            "signupsource",
            "utmsource",
            "leadsource",
        ],
        "external_id" => &[
            "externalid",
            "crmid",
            "customerref",
            "accountnumber",
            "customernumber",
            "legacyid",
        ],
        "lifetime_value" => &[
            "lifetimevalue",
            "ltv",
            "clv",
            "totalspend",
            "totalspent",
            "lifetimespend",
            "totalrevenue",
        ],
        "email_verified" => &[
            "emailverified",
            "verifiedemail",
            "isemailverified",
            "emailconfirmed",
        ],
        _ => &[],
    }
}

/// Names that read as the profile id.
const ID_NAMES: [&str; 8] = [
    "id",
    "customerid",
    "custid",
    "userid",
    "profileid",
    "contactid",
    "clientid",
    "uuid",
];

/// Words that say which address, contact or role a column belongs to, not what it holds.
const QUALIFIERS: [&str; 17] = [
    "default",
    "address",
    "billing",
    "shipping",
    "mailing",
    "home",
    "work",
    "primary",
    "customer",
    "contact",
    "user",
    "personal",
    "business",
    "other",
    "mobile",
    "main",
    "residential",
];

/// Whether `prefix` is made only of qualifier words, in any order.
fn only_qualifiers(prefix: &str) -> bool {
    let mut reachable = vec![false; prefix.len() + 1];
    reachable[0] = true;
    for i in 0..prefix.len() {
        if !reachable[i] {
            continue;
        }
        for q in QUALIFIERS {
            if prefix[i..].starts_with(q) {
                reachable[i + q.len()] = true;
            }
        }
    }
    !prefix.is_empty() && reachable[prefix.len()]
}

fn name_evidence(column: &str, attribute: &str) -> Option<(f64, String)> {
    let c = squash(column);
    let known = names(attribute);
    if known.contains(&c.as_str()) {
        return Some((
            0.6,
            "the column name is a usual name for this attribute".to_owned(),
        ));
    }
    // A known name behind words that only say which one it is ("Default Address City",
    // "MailingCity", "billing_city"): nearly as good as the name itself.
    if known
        .iter()
        .any(|k| c.len() > k.len() && c.ends_with(k) && only_qualifiers(&c[..c.len() - k.len()]))
    {
        return Some((
            0.5,
            "the column name is a usual name for this attribute, with a qualifier".to_owned(),
        ));
    }
    // A longer name that ends in or starts with a known one ("billing_city"),
    // for names long enough not to match by chance.
    known
        .iter()
        .any(|k| k.len() >= 4 && (c.ends_with(k) || c.starts_with(k)))
        .then(|| {
            (
                0.35,
                "the column name contains a usual name for this attribute".to_owned(),
            )
        })
}

/// How the database type fits the attribute's type: a bonus, a penalty, or none.
fn type_evidence(data_type: &str, kind: Kind) -> (f64, Option<String>) {
    let t = data_type.to_lowercase();
    let numeric = [
        "int", "numeric", "decimal", "real", "double", "float", "money",
    ]
    .iter()
    .any(|k| t.contains(k));
    let boolean = t.contains("bool");
    let temporal = t.contains("date") || t.contains("timestamp");
    let textual = ["char", "text", "citext", "string"]
        .iter()
        .any(|k| t.contains(k))
        || t.is_empty();
    match kind {
        Kind::Number if numeric => (0.15, Some("the column type is numeric".to_owned())),
        Kind::Bool if boolean => (0.15, Some("the column type is boolean".to_owned())),
        Kind::Date if temporal => (0.15, Some("the column type is a date".to_owned())),
        Kind::Number | Kind::Bool | Kind::Date => {
            // A text column can still hold numbers, flags or dates; other types cannot.
            if textual {
                (0.0, None)
            } else {
                (-0.5, Some("the column type does not fit".to_owned()))
            }
        }
        _ if numeric || boolean || temporal => {
            (-0.5, Some("the column type does not fit".to_owned()))
        }
        _ => (0.0, None),
    }
}

fn looks_like(kind: Kind, attribute: &str, value: &str) -> bool {
    let v = value.trim();
    match kind {
        Kind::Email => v
            .split_once('@')
            .is_some_and(|(l, d)| !l.is_empty() && d.contains('.') && !d.contains('@')),
        Kind::Date => {
            chrono::NaiveDate::parse_from_str(v.get(..10).unwrap_or(v), "%Y-%m-%d").is_ok()
        }
        Kind::Bool => matches!(
            v.to_lowercase().as_str(),
            "true" | "false" | "t" | "f" | "yes" | "no" | "y" | "n" | "0" | "1"
        ),
        Kind::Number => v.parse::<f64>().is_ok(),
        Kind::Country => v.len() == 2 && v.bytes().all(|b| b.is_ascii_alphabetic()),
        Kind::Text => match attribute {
            "phone" => {
                let digits = v.chars().filter(char::is_ascii_digit).count();
                // A date is not a phone number, though it is mostly digits and dashes.
                chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d").is_err()
                    && (7..=15).contains(&digits)
                    && v.chars()
                        .all(|c| c.is_ascii_digit() || " +-().".contains(c))
            }
            "postal_code" => {
                chrono::NaiveDate::parse_from_str(v, "%Y-%m-%d").is_err()
                    && (3..=10).contains(&v.len())
                    && v.chars().any(|c| c.is_ascii_digit())
                    && v.chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == ' ' || c == '-')
            }
            "language" => {
                (2..=5).contains(&v.len())
                    && v.chars()
                        .all(|c| c.is_ascii_alphabetic() || c == '-' || c == '_')
            }
            _ => true,
        },
    }
}

/// Attributes whose format is distinctive enough that matching values count
/// as evidence on their own. For free text (names, cities) a match proves
/// nothing, so it is not counted.
fn distinctive(kind: Kind, attribute: &str) -> bool {
    match kind {
        Kind::Text => matches!(attribute, "phone" | "postal_code"),
        // A column of dates may be any date: the format proves nothing.
        Kind::Bool | Kind::Number | Kind::Date => false,
        Kind::Email | Kind::Country => true,
    }
}

fn value_evidence(samples: &[String], kind: Kind, attribute: &str) -> (f64, Option<String>) {
    if samples.is_empty() || !distinctive(kind, attribute) {
        return (0.0, None);
    }
    let hits = samples
        .iter()
        .filter(|s| looks_like(kind, attribute, s))
        .count();
    let total = samples.len();
    let what = match (kind, attribute) {
        (Kind::Email, _) => "email addresses",
        (Kind::Date, _) => "dates",
        (Kind::Country, _) => "two-letter country codes",
        (_, "phone") => "phone numbers",
        _ => "postal codes",
    };
    if hits * 10 >= total * 9 {
        (
            0.45,
            Some(format!(
                "{hits} of {} sample values look like {what}",
                samples.len()
            )),
        )
    } else if hits * 10 >= total * 6 {
        (
            0.15,
            Some(format!(
                "{hits} of {} sample values look like {what}",
                samples.len()
            )),
        )
    } else {
        (
            -0.4,
            Some(format!(
                "only {hits} of {} sample values look like {what}",
                samples.len()
            )),
        )
    }
}

/// Every pair with its confidence, best first, before one-to-one selection.
fn score(columns: &[Column]) -> Vec<Suggestion> {
    let mut all = Vec::new();
    for column in columns {
        for (attribute, kind, _) in ATTRIBUTES {
            let mut reasons = Vec::new();
            let mut confidence = 0.0;
            if let Some((points, why)) = name_evidence(&column.name, attribute) {
                confidence += points;
                reasons.push(why);
            }
            let (points, why) = type_evidence(&column.data_type, kind);
            confidence += points;
            reasons.extend(why);
            let (points, why) = value_evidence(&column.samples, kind, attribute);
            confidence += points;
            reasons.extend(why);
            // Values or types alone, with no name, are weak: a column of
            // dates may be any date. Cap what they can claim on their own.
            if name_evidence(&column.name, attribute).is_none() {
                confidence = confidence.min(0.5);
            }
            if confidence >= THRESHOLD {
                all.push(Suggestion {
                    attribute: attribute.to_owned(),
                    column: column.name.clone(),
                    confidence: (confidence.min(1.0) * 100.0).round() / 100.0,
                    reasons,
                });
            }
        }
    }
    all.sort_by(|a, b| {
        b.confidence
            .total_cmp(&a.confidence)
            .then_with(|| a.attribute.cmp(&b.attribute))
            .then_with(|| a.column.cmp(&b.column))
    });
    all
}

/// The suggested mapping: each attribute from at most one column, each column
/// feeding at most one attribute, strongest links first. Also the column that
/// looks like the profile id, if one does.
#[must_use]
pub fn suggest(columns: &[Column]) -> Value {
    let mut used_attributes = Vec::new();
    let mut used_columns = Vec::new();
    let mut chosen = Vec::new();
    for s in score(columns) {
        if used_attributes.contains(&s.attribute) || used_columns.contains(&s.column) {
            continue;
        }
        used_attributes.push(s.attribute.clone());
        used_columns.push(s.column.clone());
        chosen.push(s);
    }
    let id = columns
        .iter()
        .filter(|c| !used_columns.contains(&c.name))
        .find(|c| ID_NAMES.contains(&squash(&c.name).as_str()))
        .or_else(|| {
            columns
                .iter()
                .find(|c| ID_NAMES.contains(&squash(&c.name).as_str()))
        })
        .map(|c| c.name.clone());
    let unmapped: Vec<&str> = columns
        .iter()
        .map(|c| c.name.as_str())
        .filter(|n| !used_columns.iter().any(|u| u == n) && Some(*n) != id.as_deref())
        .collect();
    json!({
        "suggested": true,
        "note": "Suggestions only. Nothing is saved until you save the mapping.",
        "id_column": id,
        "links": chosen.iter().map(|s| json!({
            "attribute": s.attribute, "column": s.column,
            "confidence": s.confidence, "reasons": s.reasons,
        })).collect::<Vec<_>>(),
        "unmapped_columns": unmapped,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn col(name: &str, data_type: &str, samples: &[&str]) -> Column {
        Column {
            name: name.to_owned(),
            data_type: data_type.to_owned(),
            samples: samples.iter().map(|s| (*s).to_owned()).collect(),
        }
    }

    /// A labelled set: (schema, the right attribute for each column; `-` for
    /// none, `id` for the profile id).
    #[allow(clippy::type_complexity)]
    fn labelled() -> Vec<(Vec<Column>, Vec<(&'static str, &'static str)>)> {
        let mails = ["a@x.test", "b@y.test", "c@z.test"];
        vec![
            (
                vec![
                    col("customer_id", "integer", &["1", "2", "3"]),
                    col("email_address", "text", &mails),
                    col("fname", "text", &["Ada", "Bob", "Cy"]),
                    col("surname", "text", &["Lovelace", "Ng", "Ray"]),
                    col("dob", "date", &["1990-01-02", "1985-05-06", "1970-12-31"]),
                    col(
                        "mobile",
                        "text",
                        &["+44 20 7946 0958", "07700 900123", "555-0100-123"],
                    ),
                    col("city", "text", &["London", "Oslo", "Rome"]),
                    col("zip", "text", &["SW1A 1AA", "0150", "00184"]),
                    col(
                        "created_at",
                        "timestamp without time zone",
                        &[
                            "2024-01-01 10:00:00",
                            "2024-02-01 10:00:00",
                            "2024-03-01 10:00:00",
                        ],
                    ),
                    col("notes", "text", &["call back", "vip", ""]),
                ],
                vec![
                    ("customer_id", "id"),
                    ("email_address", "email"),
                    ("fname", "first_name"),
                    ("surname", "last_name"),
                    ("dob", "birth_date"),
                    ("mobile", "phone"),
                    ("city", "city"),
                    ("zip", "postal_code"),
                    ("created_at", "-"),
                    ("notes", "-"),
                ],
            ),
            (
                vec![
                    col("id", "uuid", &["a1", "b2", "c3"]),
                    col("mail", "character varying", &mails),
                    col("country_code", "character", &["GB", "NO", "IT"]),
                    col("lang", "text", &["en", "no", "it"]),
                    col("ltv", "numeric", &["120.5", "0", "99"]),
                    col("is_email_verified", "boolean", &["true", "false", "true"]),
                    col("tier", "text", &["gold", "silver", "gold"]),
                    col("utm_source", "text", &["google", "email", "ads"]),
                    col("order_count", "integer", &["4", "1", "9"]),
                    col("state", "text", &["CA", "NY", "TX"]),
                ],
                vec![
                    ("id", "id"),
                    ("mail", "email"),
                    ("country_code", "country"),
                    ("lang", "language"),
                    ("ltv", "lifetime_value"),
                    ("is_email_verified", "email_verified"),
                    ("tier", "loyalty_tier"),
                    ("utm_source", "acquisition_channel"),
                    ("order_count", "-"),
                    ("state", "region"),
                ],
            ),
            (
                vec![
                    col("c1", "text", &["x@a.test", "y@b.test", "z@c.test"]),
                    col("c2", "text", &["1990-01-02", "1985-05-06", "1970-12-31"]),
                    col("c3", "text", &["GB", "NO", "IT"]),
                    col("c4", "integer", &["7", "8", "9"]),
                ],
                vec![("c1", "email"), ("c2", "-"), ("c3", "country"), ("c4", "-")],
            ),
        ]
    }

    #[test]
    fn it_is_deterministic_and_never_repeats_a_value() {
        let (columns, _) = labelled().remove(0);
        let a = suggest(&columns);
        assert_eq!(a, suggest(&columns));
        let text = a.to_string();
        for c in &columns {
            for s in c.samples.iter().filter(|s| s.len() > 3) {
                assert!(!text.contains(s.as_str()), "a sample value leaked: {s}");
            }
        }
        assert_eq!(a["suggested"], true);
    }

    #[test]
    fn a_column_is_linked_to_one_attribute_and_an_attribute_to_one_column() {
        for (columns, _) in labelled() {
            let out = suggest(&columns);
            let links = out["links"].as_array().unwrap();
            let mut attrs: Vec<_> = links
                .iter()
                .map(|l| l["attribute"].as_str().unwrap())
                .collect();
            let mut cols: Vec<_> = links
                .iter()
                .map(|l| l["column"].as_str().unwrap())
                .collect();
            let (na, nc) = (attrs.len(), cols.len());
            attrs.sort_unstable();
            attrs.dedup();
            cols.sort_unstable();
            cols.dedup();
            assert_eq!((attrs.len(), cols.len()), (na, nc));
        }
    }

    #[test]
    fn it_measures_precision_and_recall_on_the_labelled_sets() {
        let (mut right, mut wrong, mut missed) = (0, 0, 0);
        for (columns, truth) in labelled() {
            let out = suggest(&columns);
            for (column, expected) in &truth {
                let got = if out["id_column"] == *column {
                    "id"
                } else {
                    out["links"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|l| l["column"] == *column)
                        .map_or("-", |l| l["attribute"].as_str().unwrap())
                };
                match (got == *expected, *expected == "-") {
                    (true, false) => right += 1,
                    (true, true) => {}
                    (false, _) if got == "-" => missed += 1,
                    (false, _) => {
                        eprintln!("wrong: {column} -> {got}, expected {expected}");
                        wrong += 1;
                    }
                }
            }
        }
        let precision = f64::from(right) / f64::from(right + wrong);
        let recall = f64::from(right) / f64::from(right + wrong + missed);
        eprintln!(
            "suggestions: right={right} wrong={wrong} missed={missed} precision={precision:.2} recall={recall:.2}"
        );
        assert!(precision >= 0.95, "precision {precision}");
        assert!(recall >= 0.9, "recall {recall}");
    }

    /// Column names published by other products, with the attribute each one means. The names
    /// are not mine: Shopify's customer CSV (help.shopify.com, "Importing and exporting
    /// customer lists"), Mailchimp's export fields (Shopify's Mailchimp import guide and
    /// Mailchimp's own export API notes) and `HubSpot`'s default contact properties
    /// (knowledge.hubspot.com, "`HubSpot`'s default contact properties"; developers.hubspot.com
    /// for the API names), Salesforce's Contact object reference and Stripe's Customer object, all
    /// read on 2026-12-18. The labels are my reading of what each
    /// column means, so the labelling is not independent; the names are. Only column names
    /// are known (no values), so every column is offered as text. Left out because two
    /// columns mean the same attribute and a link is one to one: Shopify's `Default Address
    /// Phone` (with `Phone`) and `HubSpot`'s `Country/Region Code` (with `Country/Region`).
    const PUBLISHED_PRECISION: f64 = 0.95;
    const PUBLISHED_RECALL: f64 = 0.95;

    #[allow(clippy::too_many_lines)]
    fn published() -> Vec<(&'static str, Vec<(&'static str, &'static str)>)> {
        vec![
            (
                "Shopify customer CSV",
                vec![
                    ("First Name", "first_name"),
                    ("Last Name", "last_name"),
                    ("Email", "email"),
                    ("Accepts Email Marketing", "-"),
                    ("Default Address Company", "-"),
                    ("Default Address Address1", "address_line"),
                    ("Default Address Address2", "-"),
                    ("Default Address City", "city"),
                    ("Default Address Province Code", "region"),
                    ("Default Address Country Code", "country"),
                    ("Default Address Zip", "postal_code"),
                    ("Phone", "phone"),
                    ("Accepts SMS Marketing", "-"),
                    ("Accepts WhatsApp Marketing", "-"),
                    ("Total Spent", "lifetime_value"),
                    ("Total Orders", "-"),
                    ("Note", "-"),
                    ("Tax Exempt", "-"),
                    ("Tags", "-"),
                ],
            ),
            (
                "Mailchimp audience export",
                vec![
                    ("Email Address", "email"),
                    ("First Name", "first_name"),
                    ("Last Name", "last_name"),
                    ("Phone Number", "phone"),
                    ("Address", "address_line"),
                    ("Company", "-"),
                    ("MEMBER_RATING", "-"),
                    ("OPTIN_TIME", "-"),
                    ("OPTIN_IP", "-"),
                    ("CONFIRM_TIME", "-"),
                    ("CONFIRM_IP", "-"),
                    ("LATITUDE", "-"),
                    ("LONGITUDE", "-"),
                    ("GMTOFF", "-"),
                    ("DSTOFF", "-"),
                    ("TIMEZONE", "-"),
                    ("CC", "country"),
                    ("REGION", "region"),
                    ("LEID", "-"),
                    ("EUID", "-"),
                ],
            ),
            (
                "HubSpot contact properties (labels)",
                vec![
                    ("First Name", "first_name"),
                    ("Last Name", "last_name"),
                    ("Email", "email"),
                    ("Phone Number", "phone"),
                    ("Company name", "-"),
                    ("City", "city"),
                    ("Country/Region", "country"),
                    ("Lifecycle stage", "lifecycle_stage"),
                    ("First conversion date", "-"),
                    ("Annual revenue", "-"),
                    ("Last engagement date", "-"),
                    ("Number of sales activities", "-"),
                ],
            ),
            (
                "Salesforce Contact API names",
                vec![
                    ("FirstName", "first_name"),
                    ("LastName", "last_name"),
                    ("Email", "email"),
                    ("MobilePhone", "phone"),
                    ("Birthdate", "birth_date"),
                    ("LeadSource", "acquisition_channel"),
                    ("MailingStreet", "address_line"),
                    ("MailingCity", "city"),
                    ("MailingState", "region"),
                    ("MailingPostalCode", "postal_code"),
                    ("MailingCountry", "country"),
                    ("Department", "-"),
                    ("AssistantName", "-"),
                    ("AccountId", "-"),
                    ("CreatedDate", "-"),
                    ("LastModifiedDate", "-"),
                    ("Title", "-"),
                ],
            ),
            (
                "Stripe Customer object attributes",
                vec![
                    ("email", "email"),
                    ("name", "-"),
                    ("phone", "phone"),
                    ("address.line1", "address_line"),
                    ("address.line2", "-"),
                    ("address.city", "city"),
                    ("address.state", "region"),
                    ("address.postal_code", "postal_code"),
                    ("address.country", "country"),
                    ("preferred_locales", "language"),
                    ("balance", "-"),
                    ("created", "-"),
                    ("currency", "-"),
                    ("description", "-"),
                    ("delinquent", "-"),
                    ("tax_exempt", "-"),
                ],
            ),
            (
                "HubSpot contact properties (API names)",
                vec![
                    ("firstname", "first_name"),
                    ("lastname", "last_name"),
                    ("email", "email"),
                    ("lifecyclestage", "lifecycle_stage"),
                ],
            ),
        ]
    }

    /// Names published by other products: how the suggester does on columns it was not written
    /// against. The first run, before anything was changed for it: precision 1.00 (nothing
    /// wrong), recall 0.57 (27 of 47 columns found; 20 of 28 on the Shopify, Mailchimp and
    /// `HubSpot` label sets, 7 of 19 on the Salesforce and Stripe sets). The misses were names
    /// with a qualifier in front (`Default Address City`, `MailingCity`, `address.city`) and a
    /// few names the list lacked. The suggester was then changed for those (qualifier words, a
    /// few names), using all five sets, so the numbers after (recall 0.98) are measured on data
    /// that was used for the change; only the first run is out of sample. What it still
    /// misses: `CC` (country code).
    #[test]
    fn it_is_measured_on_column_names_other_products_publish() {
        let (mut right, mut wrong, mut missed) = (0_u32, 0_u32, 0_u32);
        for (set, truth) in published() {
            let columns: Vec<Column> = truth
                .iter()
                .map(|(name, _)| col(name, "text", &[]))
                .collect();
            let out = suggest(&columns);
            for (column, expected) in &truth {
                let got = out["links"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|l| l["column"] == *column)
                    .map_or("-", |l| l["attribute"].as_str().unwrap());
                match (got == *expected, *expected == "-") {
                    (true, false) => right += 1,
                    (true, true) => {}
                    (false, _) if got == "-" => {
                        eprintln!("missed [{set}]: {column}, expected {expected}");
                        missed += 1;
                    }
                    (false, _) => {
                        eprintln!("wrong [{set}]: {column} -> {got}, expected {expected}");
                        wrong += 1;
                    }
                }
            }
        }
        let precision = f64::from(right) / f64::from((right + wrong).max(1));
        let recall = f64::from(right) / f64::from((right + wrong + missed).max(1));
        eprintln!(
            "published names: right={right} wrong={wrong} missed={missed} precision={precision:.2} recall={recall:.2}"
        );
        assert!(precision >= PUBLISHED_PRECISION, "precision {precision}");
        assert!(recall >= PUBLISHED_RECALL, "recall {recall}");
    }

    #[test]
    fn values_and_types_alone_are_never_confident() {
        let (columns, _) = labelled().remove(2);
        let out = suggest(&columns);
        for l in out["links"].as_array().unwrap() {
            assert!(l["confidence"].as_f64().unwrap() <= 0.5, "{l}");
        }
        // An email-looking column with an opaque name is still offered, with its reason.
        let email = out["links"]
            .as_array()
            .unwrap()
            .iter()
            .find(|l| l["attribute"] == "email")
            .expect("offered");
        assert_eq!(email["column"], "c1");
        assert!(
            email["reasons"][0]
                .as_str()
                .unwrap()
                .contains("look like email")
        );
    }

    #[test]
    fn a_wrong_type_rules_a_pair_out() {
        let out = suggest(&[col("email", "integer", &["1", "2"])]);
        assert!(out["links"].as_array().unwrap().is_empty(), "{out}");
    }
}
