//! Scored matching of two customer profiles (E21-5): how alike are these two,
//! and why. Pure functions, no database, so a labelled set can test them in CI.
//!
//! The score is the weighted average of how alike each field is, over the
//! fields both profiles have. Two guards keep it honest, in line with ADR-0014:
//! too little evidence scores zero (a shared first name proves nothing), and a
//! different birth date caps the score no matter what else agrees.
use serde_json::{Map, Value, json};

/// The fields compared, their default weight and how they are compared.
pub const FIELDS: [(&str, f64); 8] = [
    ("first_name", 1.0),
    ("last_name", 2.0),
    ("birth_date", 3.0),
    ("email", 3.0),
    ("phone", 3.0),
    ("postal_code", 1.5),
    ("address_line", 1.5),
    ("city", 0.5),
];

/// Comparable weight below which two profiles are not scored at all.
pub const MIN_EVIDENCE: f64 = 4.0;

/// The most a score can be when the birth dates differ.
pub const CONFLICT_CAP: f64 = 0.4;

/// Thresholds and weights. `auto` is `None` unless a workspace chooses to
/// merge without a person looking (the default is review only).
#[derive(Clone, Debug, PartialEq)]
pub struct Config {
    pub review: f64,
    pub auto: Option<f64>,
    pub weights: Vec<(String, f64)>,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            review: 0.75,
            auto: None,
            weights: FIELDS.iter().map(|(n, w)| ((*n).to_owned(), *w)).collect(),
        }
    }
}

impl Config {
    fn weight(&self, field: &str) -> f64 {
        self.weights
            .iter()
            .find(|(n, _)| n == field)
            .map_or(0.0, |(_, w)| *w)
    }

    /// Checks a proposed configuration.
    ///
    /// # Errors
    /// The first thing wrong with it: a threshold outside 0 to 1, an auto
    /// threshold below the review one, an unknown field or a bad weight.
    pub fn check(&self) -> Result<(), String> {
        if !(0.5..=1.0).contains(&self.review) {
            return Err("review_threshold: between 0.5 and 1".to_owned());
        }
        if let Some(a) = self.auto
            && (!(0.5..=1.0).contains(&a) || a < self.review)
        {
            return Err("auto_threshold: between the review threshold and 1".to_owned());
        }
        for (name, w) in &self.weights {
            if !FIELDS.iter().any(|(n, _)| n == name) {
                return Err(format!("weights.{name}: not a field that is compared"));
            }
            if !(0.0..=10.0).contains(w) {
                return Err(format!("weights.{name}: between 0 and 10"));
            }
        }
        Ok(())
    }
}

/// One field's comparison.
#[derive(Clone, Debug, PartialEq)]
pub struct FieldScore {
    pub field: &'static str,
    pub weight: f64,
    pub similarity: f64,
}

/// A scored pair: the score and what it was made of.
#[derive(Clone, Debug, PartialEq)]
pub struct Scored {
    pub score: f64,
    pub fields: Vec<FieldScore>,
    /// Why the score was cut short, if it was.
    pub note: Option<&'static str>,
}

impl Scored {
    /// The comparison as JSON, without any value: only names, weights and
    /// how alike each field was.
    #[must_use]
    pub fn evidence(&self) -> Value {
        json!({
            "score": round(self.score),
            "note": self.note,
            "fields": self.fields.iter().map(|f| json!({
                "field": f.field,
                "weight": f.weight,
                "similarity": round(f.similarity),
                "verdict": verdict(f.similarity),
            })).collect::<Vec<_>>(),
        })
    }
}

fn round(x: f64) -> f64 {
    (x * 1000.0).round() / 1000.0
}

fn verdict(similarity: f64) -> &'static str {
    if similarity >= 0.999 {
        "same"
    } else if similarity >= 0.8 {
        "close"
    } else {
        "different"
    }
}

fn text<'a>(a: &'a Map<String, Value>, field: &str) -> Option<&'a str> {
    a.get(field)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
}

/// Lower case letters and digits only, so case, spaces and punctuation do not matter.
fn plain(s: &str) -> String {
    s.chars()
        .filter(|c| c.is_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

const NICKNAMES: [(&str, &str); 12] = [
    ("bob", "robert"),
    ("rob", "robert"),
    ("bill", "william"),
    ("will", "william"),
    ("liz", "elizabeth"),
    ("beth", "elizabeth"),
    ("jim", "james"),
    ("mike", "michael"),
    ("kate", "katherine"),
    ("katie", "katherine"),
    ("dave", "david"),
    ("tom", "thomas"),
];

fn canonical_first(name: &str) -> String {
    let p = plain(name);
    NICKNAMES
        .iter()
        .find(|(short, _)| *short == p)
        .map_or(p, |(_, long)| (*long).to_owned())
}

/// Jaro-Winkler similarity, 0 (nothing alike) to 1 (the same).
#[must_use]
#[allow(clippy::many_single_char_names)] // the textbook names
pub fn jaro_winkler(a: &str, b: &str) -> f64 {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    if a.is_empty() && b.is_empty() {
        return 1.0;
    }
    if a.is_empty() || b.is_empty() {
        return 0.0;
    }
    let window = (a.len().max(b.len()) / 2).saturating_sub(1);
    let (mut a_hit, mut b_hit) = (vec![false; a.len()], vec![false; b.len()]);
    let mut matches = 0usize;
    for (i, ca) in a.iter().enumerate() {
        let from = i.saturating_sub(window);
        let to = (i + window + 1).min(b.len());
        for j in from..to {
            if !b_hit[j] && b[j] == *ca {
                a_hit[i] = true;
                b_hit[j] = true;
                matches += 1;
                break;
            }
        }
    }
    if matches == 0 {
        return 0.0;
    }
    let (mut transposed, mut k) = (0usize, 0usize);
    for (i, hit) in a_hit.iter().enumerate() {
        if *hit {
            while !b_hit[k] {
                k += 1;
            }
            if a[i] != b[k] {
                transposed += 1;
            }
            k += 1;
        }
    }
    #[allow(clippy::cast_precision_loss)] // names are short
    let (m, t) = (matches as f64, (transposed / 2) as f64);
    #[allow(clippy::cast_precision_loss)]
    let jaro = (m / a.len() as f64 + m / b.len() as f64 + (m - t) / m) / 3.0;
    let prefix = a.iter().zip(&b).take(4).take_while(|(x, y)| x == y).count();
    #[allow(clippy::cast_precision_loss)]
    let boost = prefix as f64 * 0.1 * (1.0 - jaro);
    (jaro + boost).min(1.0)
}

fn tokens(s: &str) -> Vec<String> {
    s.split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(str::to_lowercase)
        .collect()
}

fn jaccard(a: &str, b: &str) -> f64 {
    let (ta, tb) = (tokens(a), tokens(b));
    if ta.is_empty() || tb.is_empty() {
        return 0.0;
    }
    let both = ta.iter().filter(|t| tb.contains(t)).count();
    let all = ta.len() + tb.iter().filter(|t| !ta.contains(t)).count();
    #[allow(clippy::cast_precision_loss)]
    let r = both as f64 / all as f64;
    r
}

fn digits(s: &str) -> String {
    s.chars().filter(char::is_ascii_digit).collect()
}

/// How alike one field is in the two profiles, or `None` when either lacks it.
#[allow(clippy::many_single_char_names)] // two values, compared two ways
fn compare(field: &str, a: &Map<String, Value>, b: &Map<String, Value>) -> Option<f64> {
    let (x, y) = (text(a, field)?, text(b, field)?);
    Some(match field {
        "first_name" => {
            let (p, q) = (canonical_first(x), canonical_first(y));
            if p == q { 1.0 } else { jaro_winkler(&p, &q) }
        }
        "last_name" => jaro_winkler(&plain(x), &plain(y)),
        "birth_date" => {
            if x == y {
                1.0
            } else if x.len() >= 7 && y.len() >= 7 && x[..7] == y[..7] {
                0.5
            } else {
                0.0
            }
        }
        "email" => {
            let (x, y) = (x.to_lowercase(), y.to_lowercase());
            if x == y {
                1.0
            } else {
                // People have several addresses, so different ones prove nothing.
                match (x.split_once('@'), y.split_once('@')) {
                    (Some((lx, dx)), Some((ly, dy))) if dx == dy => {
                        0.9 * jaro_winkler(&plain(lx), &plain(ly))
                    }
                    _ => return None,
                }
            }
        }
        "phone" => {
            let (p, q) = (digits(x), digits(y));
            // Likewise phones: the same number is strong evidence, a different one is none.
            if p.len() >= 7 && q.len() >= 7 && p[p.len() - 7..] == q[q.len() - 7..] {
                1.0
            } else {
                return None;
            }
        }
        "address_line" => jaccard(x, y),
        // Postal code and city: the same once case, spaces and punctuation are gone.
        _ => f64::from(plain(x) == plain(y)),
    })
}

/// Scores two profiles' attributes.
#[must_use]
pub fn score_pair(a: &Map<String, Value>, b: &Map<String, Value>, config: &Config) -> Scored {
    let mut fields = Vec::new();
    for (name, _) in FIELDS {
        let weight = config.weight(name);
        if weight <= 0.0 {
            continue;
        }
        if let Some(similarity) = compare(name, a, b) {
            fields.push(FieldScore {
                field: name,
                weight,
                similarity,
            });
        }
    }
    let evidence: f64 = fields.iter().map(|f| f.weight).sum();
    if evidence < MIN_EVIDENCE {
        return Scored {
            score: 0.0,
            fields,
            note: Some("not enough fields in common to compare"),
        };
    }
    let mut score = fields.iter().map(|f| f.weight * f.similarity).sum::<f64>() / evidence;
    let mut note = None;
    if fields
        .iter()
        .any(|f| f.field == "birth_date" && f.similarity == 0.0)
        && score > CONFLICT_CAP
    {
        score = CONFLICT_CAP;
        note = Some("the birth dates differ");
    }
    Scored {
        score,
        fields,
        note,
    }
}

/// Which fields agree for a pair, in the order of [`FIELDS`]: comparable and alike (0.8 or
/// more). A field one side lacks, or one that proves nothing (different e-mails), does not
/// agree.
#[must_use]
pub fn agreement(a: &Map<String, Value>, b: &Map<String, Value>) -> Vec<bool> {
    FIELDS
        .iter()
        .map(|(name, _)| compare(name, a, b).is_some_and(|s| s >= 0.8))
        .collect()
}

/// The fewest labelled matches, and labelled non-matches, a fit needs.
pub const MIN_LABELS_PER_CLASS: usize = 10;

/// The weights that best tell the labelled matches from the labelled non-matches.
///
/// Fellegi-Sunter: a field's weight is the log of how much likelier it is to agree in a match
/// than in a non-match (counts smoothed by one), nothing for a field that agrees no more often
/// in matches, scaled so the strongest field weighs 3 (the scale of the hand-set weights) and
/// rounded to a tenth.
///
/// `examples` is each labelled pair's [`agreement`] and its label.
///
/// # Errors
/// Too few labels of either kind, or labels in which no field tells them apart.
pub fn fit_weights(examples: &[(Vec<bool>, bool)]) -> Result<Vec<(String, f64)>, String> {
    let matches = examples.iter().filter(|(_, m)| *m).count();
    let others = examples.len() - matches;
    if matches < MIN_LABELS_PER_CLASS || others < MIN_LABELS_PER_CLASS {
        return Err(format!(
            "need at least {MIN_LABELS_PER_CLASS} labelled matches and {MIN_LABELS_PER_CLASS} labelled non-matches; there are {matches} and {others}"
        ));
    }
    #[allow(clippy::cast_precision_loss)] // label counts are far below 2^52
    let raw: Vec<f64> = (0..FIELDS.len())
        .map(|i| {
            let agree = |class: bool| {
                examples
                    .iter()
                    .filter(|(a, m)| *m == class && a.get(i).copied().unwrap_or(false))
                    .count()
            };
            let m = (agree(true) + 1) as f64 / (matches + 2) as f64;
            let u = (agree(false) + 1) as f64 / (others + 2) as f64;
            (m / u).ln().max(0.0)
        })
        .collect();
    let top = raw.iter().copied().fold(0.0_f64, f64::max);
    if top <= 0.0 {
        return Err("no field agrees more often in the labelled matches than in the others".into());
    }
    Ok(FIELDS
        .iter()
        .zip(&raw)
        .map(|((name, _), r)| ((*name).to_owned(), ((r / top) * 30.0).round() / 10.0))
        .collect())
}

/// The threshold with the best F1 over labelled pairs `(score, is_match)`, checked at every
/// hundredth: `(threshold, precision, recall)`.
#[must_use]
pub fn best_threshold(labelled: &[(f64, bool)]) -> Option<(f64, f64, f64)> {
    let mut best: Option<(f64, f64, f64, f64)> = None;
    for step in 30..=99 {
        let t = f64::from(step) / 100.0;
        if let (Some(p), Some(r)) = precision_recall(labelled, t)
            && p + r > 0.0
        {
            let f1 = 2.0 * p * r / (p + r);
            if best.is_none_or(|b| f1 > b.3 + 1e-12) {
                best = Some((t, p, r, f1));
            }
        }
    }
    best.map(|(t, p, r, _)| (t, p, r))
}

/// Precision and recall of a threshold over labelled pairs: `(score, is_match)`.
#[must_use]
pub fn precision_recall(labelled: &[(f64, bool)], threshold: f64) -> (Option<f64>, Option<f64>) {
    let found = labelled.iter().filter(|(s, _)| *s >= threshold).count();
    let right = labelled
        .iter()
        .filter(|(s, m)| *m && *s >= threshold)
        .count();
    let truth = labelled.iter().filter(|(_, m)| *m).count();
    #[allow(clippy::cast_precision_loss)]
    let ratio = |n: usize, d: usize| (d > 0).then(|| n as f64 / d as f64);
    (ratio(right, found), ratio(right, truth))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn p(v: &Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }

    #[test]
    fn weights_follow_how_much_likelier_a_field_agrees_in_matches() {
        // Field 0 agrees only in matches, field 1 everywhere, field 2 only in non-matches.
        let mut examples = Vec::new();
        for _ in 0..12 {
            examples.push((
                vec![true, true, false, false, false, false, false, false],
                true,
            ));
            examples.push((
                vec![false, true, true, false, false, false, false, false],
                false,
            ));
        }
        let w = fit_weights(&examples).unwrap();
        let of = |n: &str| w.iter().find(|(f, _)| f == n).unwrap().1;
        assert!(
            (of("first_name") - 3.0).abs() < 1e-9,
            "the strongest field weighs 3: {w:?}"
        );
        assert!(
            of("last_name").abs() < 1e-9,
            "agrees as often in both: {w:?}"
        );
        assert!(
            of("birth_date").abs() < 1e-9,
            "never helps tell them apart: {w:?}"
        );
        assert!(fit_weights(&examples[..8]).is_err(), "too few labels");
        let flat: Vec<_> = (0..24).map(|i| (vec![true; 8], i % 2 == 0)).collect();
        assert!(fit_weights(&flat).is_err(), "nothing tells them apart");
    }

    #[test]
    fn the_best_threshold_is_the_one_with_the_best_balance() {
        let labelled = [
            (0.9, true),
            (0.8, true),
            (0.7, true),
            (0.6, false),
            (0.4, false),
        ];
        let (t, p, r) = best_threshold(&labelled).unwrap();
        assert!((0.61..=0.7).contains(&t), "{t}");
        assert!((p - 1.0).abs() < 1e-9 && (r - 1.0).abs() < 1e-9);
        assert!(best_threshold(&[(0.2, true)]).is_none());
    }

    #[test]
    fn jaro_winkler_matches_known_values() {
        assert!((jaro_winkler("martha", "marhta") - 0.9611).abs() < 0.001);
        assert!((jaro_winkler("dixon", "dicksonx") - 0.8133).abs() < 0.001);
        assert!(jaro_winkler("abc", "xyz") < 0.01);
        assert!((jaro_winkler("same", "same") - 1.0).abs() < f64::EPSILON);
    }

    #[test]
    fn the_same_person_with_typos_scores_high_and_strangers_low() {
        let c = Config::default();
        let a = p(
            &json!({"first_name": "Robert", "last_name": "Johnson", "birth_date": "1985-03-02",
                          "postal_code": "N1 9GU", "email": "rob.johnson@mail.org"}),
        );
        let b = p(
            &json!({"first_name": "Bob", "last_name": "Jonhson", "birth_date": "1985-03-02",
                          "postal_code": "n19gu", "email": "robjohnson@mail.org"}),
        );
        let s = score_pair(&a, &b, &c);
        assert!(s.score > 0.9, "{s:?}");
        let other = p(
            &json!({"first_name": "Alice", "last_name": "Nguyen", "birth_date": "1991-07-19",
                              "postal_code": "SW1A 1AA", "email": "alice@elsewhere.net"}),
        );
        let s = score_pair(&a, &other, &c);
        assert!(s.score < 0.4, "{s:?}");
    }

    #[test]
    fn too_little_evidence_scores_zero_and_a_birth_date_conflict_caps_the_score() {
        let c = Config::default();
        let a = p(&json!({"first_name": "Ana", "last_name": "Silva"}));
        let b = p(&json!({"first_name": "Ana", "last_name": "Silva"}));
        let s = score_pair(&a, &b, &c);
        assert!(s.score.abs() < f64::EPSILON, "{s:?}");
        assert!(s.note.is_some());
        let a = p(
            &json!({"first_name": "Ana", "last_name": "Silva", "birth_date": "1980-01-01",
                          "phone": "+351 912 345 678", "email": "ana@x.pt"}),
        );
        let b = p(
            &json!({"first_name": "Ana", "last_name": "Silva", "birth_date": "1999-09-09",
                          "phone": "912345678", "email": "ana@x.pt"}),
        );
        let s = score_pair(&a, &b, &c);
        assert!((s.score - CONFLICT_CAP).abs() < f64::EPSILON, "{s:?}");
        assert_eq!(s.note, Some("the birth dates differ"));
    }

    #[test]
    fn evidence_holds_no_values() {
        let a = p(
            &json!({"first_name": "Zed", "last_name": "Quill", "birth_date": "1970-01-01", "phone": "0123456789"}),
        );
        let text = score_pair(&a, &a, &Config::default())
            .evidence()
            .to_string();
        assert!(
            !text.contains("Quill") && !text.contains("0123456789") && !text.contains("1970"),
            "{text}"
        );
    }

    #[test]
    fn a_config_is_checked() {
        assert!(Config::default().check().is_ok());
        let bad = |c: Config| c.check().unwrap_err();
        assert!(
            bad(Config {
                review: 0.2,
                ..Config::default()
            })
            .contains("review")
        );
        assert!(
            bad(Config {
                auto: Some(0.7),
                ..Config::default()
            })
            .contains("auto")
        );
        assert!(
            bad(Config {
                weights: vec![("shoe_size".into(), 1.0)],
                ..Config::default()
            })
            .contains("shoe_size")
        );
        assert!(
            bad(Config {
                weights: vec![("city".into(), 99.0)],
                ..Config::default()
            })
            .contains("city")
        );
    }

    /// The quality gate (E21-9): a labelled set of pairs, scored with the
    /// default configuration. If a change to the scoring drops precision or
    /// recall below these floors, this test, and so the build, fails. The
    /// set is synthetic (made up for the test, no real person).
    #[test]
    fn precision_and_recall_on_the_labelled_set_stay_above_the_floor() {
        let set: Value =
            serde_json::from_str(include_str!("../testdata/match_labelled.json")).unwrap();
        let c = Config::default();
        let labelled: Vec<(f64, bool)> = set["pairs"]
            .as_array()
            .unwrap()
            .iter()
            .map(|pair| {
                let s = score_pair(&p(&pair["a"]), &p(&pair["b"]), &c);
                (s.score, pair["match"].as_bool().unwrap())
            })
            .collect();
        assert!(labelled.len() >= 60, "{}", labelled.len());
        let (precision, recall) = precision_recall(&labelled, c.review);
        let (precision, recall) = (precision.unwrap(), recall.unwrap());
        println!(
            "labelled pairs {}: precision {precision:.3}, recall {recall:.3} at {}",
            labelled.len(),
            c.review
        );
        assert!(precision >= 0.95, "precision {precision}");
        assert!(recall >= 0.9, "recall {recall}");
    }
}
