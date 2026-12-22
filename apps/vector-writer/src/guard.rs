//! The guardrail engine (E29-5): what a record must pass before it is embedded or written.
//!
//! Every record is run through the same ordered rules, and the outcome is one of: pass (with the
//! text to embed and the fields to store beside the vector), unchanged (same text as last written,
//! so nothing to do), or blocked with a reason. The rules, in order:
//!
//! 1. `deny_if`: a field with a named value (for example `status: draft`).
//! 2. The allowlist: only `text_fields` make the text and only `metadata_fields` are stored; every
//!    other field never leaves the guard.
//! 3. `deny_terms`: words or phrases that must not appear (case-insensitive).
//! 4. Personal data (email, phone, card, SSN, IBAN, IPv4): redacted in place, or the record is
//!    blocked, as configured. Stored fields get the same treatment.
//! 5. Size: too short, or too long (blocked or cut, as configured).
//! 6. Language: the share of letters outside the allowed scripts.
//! 7. De-duplication by SHA-256 of the final text.
//!
//! A blocked record is counted by reason and kept in a bounded audit list with its id and the
//! reason, never its content. `dry_run` says the caller should report and not write.
use crate::ConfigError;
use serde::Deserialize;
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};

/// The personal-data kinds that can be found.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Hash, PartialOrd, Ord)]
#[serde(rename_all = "snake_case")]
pub enum Detector {
    Email,
    Phone,
    Card,
    Ssn,
    Iban,
    Ipv4,
}

impl Detector {
    const ALL: [Self; 6] = [
        Self::Card,
        Self::Ssn,
        Self::Iban,
        Self::Email,
        Self::Phone,
        Self::Ipv4,
    ];
    fn name(self) -> &'static str {
        match self {
            Self::Email => "email",
            Self::Phone => "phone",
            Self::Card => "card",
            Self::Ssn => "ssn",
            Self::Iban => "iban",
            Self::Ipv4 => "ipv4",
        }
    }
    fn mask(self) -> &'static str {
        match self {
            Self::Email => "[EMAIL]",
            Self::Phone => "[PHONE]",
            Self::Card => "[CARD]",
            Self::Ssn => "[SSN]",
            Self::Iban => "[IBAN]",
            Self::Ipv4 => "[IP]",
        }
    }
}

/// What to do on finding personal data.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum PiiMode {
    /// Replace each find with a mask and go on.
    #[default]
    Redact,
    /// Block the record.
    Block,
    /// Leave it alone (only for text already known to be free of it).
    Off,
}

/// What to do with text over the limit.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum TooLong {
    #[default]
    Block,
    /// Cut it at the limit.
    Truncate,
}

/// Scripts a language limit can allow.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum Script {
    Latin,
    Cyrillic,
    Greek,
    Arabic,
    Hebrew,
    Devanagari,
    Thai,
    Han,
    Kana,
    Hangul,
}

/// A field that must not have a value.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DenyIf {
    pub field: String,
    pub equals: Value,
}

/// The rules.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GuardConfig {
    /// Fields that make the text to embed, in this order (1 to 20).
    pub text_fields: Vec<String>,
    /// Fields stored beside the vector (0 to 50).
    #[serde(default)]
    pub metadata_fields: Vec<String>,
    #[serde(default)]
    pub deny_if: Vec<DenyIf>,
    /// Phrases that block a record (case-insensitive, up to 200 of up to 100 characters).
    #[serde(default)]
    pub deny_terms: Vec<String>,
    #[serde(default)]
    pub pii: PiiMode,
    /// Which kinds to look for; all when left out.
    #[serde(default)]
    pub pii_detect: Vec<Detector>,
    #[serde(default = "min_chars")]
    pub min_chars: usize,
    #[serde(default = "max_chars")]
    pub max_chars: usize,
    #[serde(default)]
    pub on_too_long: TooLong,
    /// Scripts the text may be written in; any when left out.
    #[serde(default)]
    pub allowed_scripts: Vec<Script>,
    /// The share of letters allowed outside those scripts, 0 to 1.
    #[serde(default = "foreign")]
    pub max_foreign_share: f64,
    /// Skip a record whose text is the same as what was last written for its id.
    #[serde(default = "yes")]
    pub skip_unchanged: bool,
    /// Block a record whose text equals that of another id.
    #[serde(default)]
    pub block_duplicates: bool,
    /// Report what would happen and write nothing.
    #[serde(default)]
    pub dry_run: bool,
}

fn min_chars() -> usize {
    1
}
fn max_chars() -> usize {
    8000
}
fn foreign() -> f64 {
    0.2
}
fn yes() -> bool {
    true
}

impl GuardConfig {
    /// Checks the rules.
    ///
    /// # Errors
    /// With the setting at fault.
    pub fn check(&self) -> Result<(), ConfigError> {
        let bad = |m: &str| Err(ConfigError(format!("guard: {m}")));
        let name_ok = |n: &str| {
            !n.is_empty()
                && n.len() <= 64
                && n.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'.' || b == b'-')
        };
        if !(1..=20).contains(&self.text_fields.len()) {
            return bad("text_fields: 1 to 20 field names");
        }
        if self.metadata_fields.len() > 50 {
            return bad("metadata_fields: at most 50");
        }
        if !self
            .text_fields
            .iter()
            .chain(&self.metadata_fields)
            .chain(self.deny_if.iter().map(|d| &d.field))
            .all(|n| name_ok(n))
        {
            return bad("field names: letters, digits, '_', '.', '-', up to 64");
        }
        if self.deny_if.len() > 50 {
            return bad("deny_if: at most 50");
        }
        if self.deny_terms.len() > 200
            || self
                .deny_terms
                .iter()
                .any(|t| t.trim().is_empty() || t.chars().count() > 100)
        {
            return bad("deny_terms: up to 200 phrases of 1 to 100 characters");
        }
        if self.min_chars == 0 || self.min_chars > self.max_chars || self.max_chars > 1_000_000 {
            return bad("min_chars and max_chars: 1 <= min <= max <= 1000000");
        }
        if !(0.0..=1.0).contains(&self.max_foreign_share) {
            return bad("max_foreign_share: 0 to 1");
        }
        Ok(())
    }
}

/// A record offered to the guard.
#[derive(Clone, Debug)]
pub struct Record {
    pub id: String,
    pub attributes: Map<String, Value>,
}

/// Why a record was blocked.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reason {
    NoText,
    DenyIf,
    DenyTerm,
    PersonalData,
    TooShort,
    TooLong,
    Language,
    Duplicate,
}

impl Reason {
    #[must_use]
    pub fn name(self) -> &'static str {
        match self {
            Self::NoText => "no_text",
            Self::DenyIf => "deny_if",
            Self::DenyTerm => "deny_term",
            Self::PersonalData => "personal_data",
            Self::TooShort => "too_short",
            Self::TooLong => "too_long",
            Self::Language => "language",
            Self::Duplicate => "duplicate",
        }
    }
}

/// The outcome for one record.
#[derive(Clone, Debug, PartialEq)]
pub enum Verdict {
    /// Embed `text` and write it with `metadata`; call [`Guard::mark_written`] once written.
    Pass {
        id: String,
        text: String,
        metadata: Map<String, Value>,
        hash: String,
        /// How many finds were masked, by kind.
        redactions: BTreeMap<&'static str, usize>,
    },
    /// The same text as last written for this id: nothing to do.
    Unchanged { id: String },
    /// Not allowed through.
    Blocked {
        id: String,
        reason: Reason,
        detail: String,
    },
}

/// One line of the audit: who and why, never what.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Blocked {
    pub id: String,
    pub reason: Reason,
    pub detail: String,
}

/// Counts since the guard began.
#[derive(Clone, Debug, Default)]
pub struct Report {
    pub passed: u64,
    pub unchanged: u64,
    pub blocked: BTreeMap<&'static str, u64>,
    pub redactions: BTreeMap<&'static str, u64>,
    /// The most recent blocks (at most 1000), oldest first.
    pub recent_blocks: VecDeque<Blocked>,
}

/// The engine.
pub struct Guard {
    config: GuardConfig,
    detect: Vec<Detector>,
    deny: Vec<String>,
    scripts: HashSet<Script>,
    /// id -> hash of the text last written.
    known: HashMap<String, String>,
    /// hash -> the id that holds it, for `block_duplicates`.
    owners: HashMap<String, String>,
    report: Report,
}

const AUDIT_KEEP: usize = 1000;

impl Guard {
    /// Checks the rules and builds the engine.
    ///
    /// # Errors
    /// When the rules are not valid.
    pub fn new(config: GuardConfig) -> Result<Self, ConfigError> {
        config.check()?;
        let mut detect = if config.pii_detect.is_empty() {
            Detector::ALL.to_vec()
        } else {
            config.pii_detect.clone()
        };
        // Longer, more specific patterns win an overlap.
        detect.sort_by_key(|d| Detector::ALL.iter().position(|x| x == d));
        detect.dedup();
        Ok(Self {
            deny: config.deny_terms.iter().map(|t| t.to_lowercase()).collect(),
            scripts: config.allowed_scripts.iter().copied().collect(),
            detect,
            config,
            known: HashMap::new(),
            owners: HashMap::new(),
            report: Report::default(),
        })
    }

    #[must_use]
    pub fn dry_run(&self) -> bool {
        self.config.dry_run
    }

    #[must_use]
    pub fn report(&self) -> &Report {
        &self.report
    }

    /// Tells the guard what was written for an id (after a restart, from the checkpoint).
    pub fn mark_written(&mut self, id: &str, hash: &str) {
        if let Some(old) = self.known.insert(id.to_owned(), hash.to_owned())
            && old != hash
            && self.owners.get(&old).is_some_and(|o| o == id)
        {
            self.owners.remove(&old);
        }
        self.owners.insert(hash.to_owned(), id.to_owned());
    }

    /// Forgets an id (it was deleted from the target).
    pub fn forget(&mut self, id: &str) {
        if let Some(h) = self.known.remove(id)
            && self.owners.get(&h).is_some_and(|o| o == id)
        {
            self.owners.remove(&h);
        }
    }

    /// The rules in force, for display: settings and counts, never the phrases or values that
    /// the rules look for.
    #[must_use]
    pub fn summary(&self) -> Value {
        let c = &self.config;
        serde_json::json!({
            "text_fields": c.text_fields,
            "metadata_fields": c.metadata_fields,
            "deny_if_rules": c.deny_if.len(),
            "deny_terms": c.deny_terms.len(),
            "pii": format!("{:?}", c.pii).to_lowercase(),
            "pii_kinds": if c.pii_detect.is_empty() { Value::Null } else { Value::from(c.pii_detect.len()) },
            "min_chars": c.min_chars,
            "max_chars": c.max_chars,
            "on_too_long": format!("{:?}", c.on_too_long).to_lowercase(),
            "allowed_scripts": c.allowed_scripts.len(),
            "max_foreign_share": c.max_foreign_share,
            "skip_unchanged": c.skip_unchanged,
            "block_duplicates": c.block_duplicates,
            "dry_run": c.dry_run,
        })
    }

    /// Runs one record through the rules.
    pub fn check(&mut self, record: &Record) -> Verdict {
        let v = self.decide(record);
        match &v {
            Verdict::Pass { redactions, .. } => {
                self.report.passed += 1;
                for (k, n) in redactions {
                    *self.report.redactions.entry(k).or_default() += *n as u64;
                }
            }
            Verdict::Unchanged { .. } => self.report.unchanged += 1,
            Verdict::Blocked { id, reason, detail } => {
                *self.report.blocked.entry(reason.name()).or_default() += 1;
                if self.report.recent_blocks.len() >= AUDIT_KEEP {
                    self.report.recent_blocks.pop_front();
                }
                self.report.recent_blocks.push_back(Blocked {
                    id: id.clone(),
                    reason: *reason,
                    detail: detail.clone(),
                });
            }
        }
        v
    }

    fn block(record: &Record, reason: Reason, detail: impl Into<String>) -> Verdict {
        Verdict::Blocked {
            id: record.id.clone(),
            reason,
            detail: detail.into(),
        }
    }

    /// Masks personal data in the text and in every stored string. Returns the kinds found when
    /// the rules say to block instead.
    fn redact(
        &self,
        text: &mut String,
        metadata: &mut Map<String, Value>,
        redactions: &mut BTreeMap<&'static str, usize>,
    ) -> Option<String> {
        if self.config.pii == PiiMode::Off {
            return None;
        }
        let (t, found) = scrub(text, &self.detect);
        *text = t;
        tally(redactions, &found);
        for v in metadata.values_mut() {
            if let Value::String(s) = v {
                let (t, found) = scrub(s, &self.detect);
                *s = t;
                tally(redactions, &found);
            }
        }
        if self.config.pii == PiiMode::Block && !redactions.is_empty() {
            let kinds: Vec<_> = redactions.keys().copied().collect();
            return Some(kinds.join(","));
        }
        None
    }

    fn decide(&mut self, record: &Record) -> Verdict {
        let c = &self.config;
        for (i, d) in c.deny_if.iter().enumerate() {
            if record.attributes.get(&d.field) == Some(&d.equals) {
                return Self::block(
                    record,
                    Reason::DenyIf,
                    format!("deny_if[{i}] on {}", d.field),
                );
            }
        }
        // The allowlist: assemble text and metadata from named fields only.
        let mut text = String::new();
        // The values alone, for the language check: field names are not the customer's words.
        let mut body = String::new();
        for f in &c.text_fields {
            if let Some(s) = record.attributes.get(f).and_then(scalar) {
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(f);
                text.push_str(": ");
                text.push_str(&s);
                body.push_str(&s);
                body.push(' ');
            }
        }
        if text.is_empty() {
            return Self::block(
                record,
                Reason::NoText,
                "none of the text fields has a value",
            );
        }
        let lower = text.to_lowercase();
        if let Some(i) = self.deny.iter().position(|t| lower.contains(t.as_str())) {
            return Self::block(record, Reason::DenyTerm, format!("deny_terms[{i}]"));
        }
        let mut metadata = Map::new();
        for f in &c.metadata_fields {
            if let Some(v) = record.attributes.get(f) {
                metadata.insert(f.clone(), v.clone());
            }
        }
        let mut redactions: BTreeMap<&'static str, usize> = BTreeMap::new();
        if let Some(reason) = self.redact(&mut text, &mut metadata, &mut redactions) {
            return Self::block(record, Reason::PersonalData, reason);
        }
        let len = text.chars().count();
        if len < c.min_chars {
            return Self::block(record, Reason::TooShort, format!("{len} < {}", c.min_chars));
        }
        if len > c.max_chars {
            match c.on_too_long {
                TooLong::Block => {
                    return Self::block(
                        record,
                        Reason::TooLong,
                        format!("{len} > {}", c.max_chars),
                    );
                }
                TooLong::Truncate => text = text.chars().take(c.max_chars).collect(),
            }
        }
        if !self.scripts.is_empty() {
            let share = foreign_share(&body, &self.scripts);
            if share > c.max_foreign_share {
                return Self::block(
                    record,
                    Reason::Language,
                    format!(
                        "{:.0}% of letters outside the allowed scripts",
                        share * 100.0
                    ),
                );
            }
        }
        let hash = hex(&Sha256::digest(text.as_bytes()));
        if c.skip_unchanged && self.known.get(&record.id) == Some(&hash) {
            return Verdict::Unchanged {
                id: record.id.clone(),
            };
        }
        if c.block_duplicates
            && let Some(owner) = self.owners.get(&hash)
            && owner != &record.id
        {
            return Self::block(record, Reason::Duplicate, format!("same text as {owner}"));
        }
        Verdict::Pass {
            id: record.id.clone(),
            text,
            metadata,
            hash,
            redactions,
        }
    }
}

fn tally(into: &mut BTreeMap<&'static str, usize>, found: &[Detector]) {
    for d in found {
        *into.entry(d.name()).or_default() += 1;
    }
}

fn hex(b: &[u8]) -> String {
    use std::fmt::Write;
    b.iter().fold(String::new(), |mut s, x| {
        let _ = write!(s, "{x:02x}");
        s
    })
}

/// A value that can be part of the text: strings, numbers and booleans.
fn scalar(v: &Value) -> Option<String> {
    match v {
        Value::String(s) if !s.trim().is_empty() => Some(s.trim().to_owned()),
        Value::Number(n) => Some(n.to_string()),
        Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

fn script_of(c: char) -> Option<Script> {
    let u = c as u32;
    if !c.is_alphabetic() {
        return None;
    }
    Some(match u {
        0x41..=0x5A | 0x61..=0x7A | 0xC0..=0x24F | 0x1E00..=0x1EFF => Script::Latin,
        0x370..=0x3FF | 0x1F00..=0x1FFF => Script::Greek,
        0x400..=0x52F => Script::Cyrillic,
        0x590..=0x5FF => Script::Hebrew,
        0x600..=0x6FF | 0x750..=0x77F => Script::Arabic,
        0x900..=0x97F => Script::Devanagari,
        0xE00..=0xE7F => Script::Thai,
        0x3040..=0x30FF => Script::Kana,
        0x3400..=0x4DBF | 0x4E00..=0x9FFF => Script::Han,
        0x1100..=0x11FF | 0xAC00..=0xD7AF => Script::Hangul,
        // A letter of a script this guard does not name counts as outside every allowed one.
        _ => return None,
    })
}

fn foreign_share(text: &str, allowed: &HashSet<Script>) -> f64 {
    let (mut letters, mut outside) = (0u32, 0u32);
    for c in text.chars().filter(|c| c.is_alphabetic()) {
        letters += 1;
        match script_of(c) {
            Some(s) if allowed.contains(&s) => {}
            _ => outside += 1,
        }
    }
    if letters == 0 {
        0.0
    } else {
        f64::from(outside) / f64::from(letters)
    }
}

/// Finds personal data in `text` and returns it with each find replaced by its mask.
fn scrub(text: &str, detect: &[Detector]) -> (String, Vec<Detector>) {
    let chars: Vec<char> = text.chars().collect();
    let mut spans: Vec<(usize, usize, Detector)> = Vec::new();
    for d in detect {
        let found = match d {
            Detector::Email => emails(&chars),
            Detector::Card | Detector::Ssn | Detector::Phone => digit_runs(&chars, *d),
            Detector::Iban => ibans(&chars),
            Detector::Ipv4 => ipv4s(&chars),
        };
        for (a, b) in found {
            // The detectors run most specific first; an overlapping later find is dropped.
            if !spans.iter().any(|(x, y, _)| a < *y && *x < b) {
                spans.push((a, b, *d));
            }
        }
    }
    if spans.is_empty() {
        return (text.to_owned(), Vec::new());
    }
    spans.sort_by_key(|s| s.0);
    let mut out = String::with_capacity(text.len());
    let mut at = 0;
    for (a, b, d) in &spans {
        out.extend(&chars[at..*a]);
        out.push_str(d.mask());
        at = *b;
    }
    out.extend(&chars[at..]);
    (out, spans.into_iter().map(|s| s.2).collect())
}

fn emails(c: &[char]) -> Vec<(usize, usize)> {
    let local = |x: char| x.is_ascii_alphanumeric() || "._%+-".contains(x);
    let domain = |x: char| x.is_ascii_alphanumeric() || x == '.' || x == '-';
    let mut out = Vec::new();
    for (i, _) in c.iter().enumerate().filter(|(_, x)| **x == '@') {
        let mut a = i;
        while a > 0 && local(c[a - 1]) {
            a -= 1;
        }
        let mut b = i + 1;
        while b < c.len() && domain(c[b]) {
            b += 1;
        }
        // A trailing dot is the end of a sentence, not part of the address.
        while b > i + 1 && c[b - 1] == '.' {
            b -= 1;
        }
        let host: String = c[i + 1..b].iter().collect();
        let tld_ok = host
            .rsplit('.')
            .next()
            .is_some_and(|t| t.len() >= 2 && t.chars().all(|x| x.is_ascii_alphabetic()));
        if a < i && host.contains('.') && !host.starts_with('.') && tld_ok {
            out.push((a, b));
        }
    }
    out
}

fn luhn(digits: &[u32]) -> bool {
    let mut sum = 0;
    for (i, d) in digits.iter().rev().enumerate() {
        let mut v = *d;
        if i % 2 == 1 {
            v *= 2;
            if v > 9 {
                v -= 9;
            }
        }
        sum += v;
    }
    sum % 10 == 0
}

/// Runs of digits joined by single spaces, dashes, dots or brackets: cards, SSNs and phones.
fn digit_runs(c: &[char], want: Detector) -> Vec<(usize, usize)> {
    let sep = |x: char| " -().".contains(x);
    let mut out = Vec::new();
    let mut i = 0;
    while i < c.len() {
        let starts = c[i].is_ascii_digit()
            || (c[i] == '+' && c.get(i + 1).is_some_and(char::is_ascii_digit));
        // A digit glued to a letter or another digit before it belongs to a longer word.
        if !starts || (i > 0 && c[i - 1].is_alphanumeric()) {
            i += 1;
            continue;
        }
        let mut j = i + 1;
        let mut end = i + 1;
        let more = |k: usize| {
            c[k].is_ascii_digit()
                || (sep(c[k])
                    && c.get(k + 1).is_some_and(|n| {
                        n.is_ascii_digit()
                            || (sep(*n) && c.get(k + 2).is_some_and(char::is_ascii_digit))
                    }))
        };
        while j < c.len() && more(j) {
            if c[j].is_ascii_digit() {
                end = j + 1;
            }
            j += 1;
        }
        if j < c.len() && c[j].is_alphanumeric() {
            i = j;
            continue;
        }
        let run = &c[i..end];
        let digits: Vec<u32> = run.iter().filter_map(|x| x.to_digit(10)).collect();
        let plus = run[0] == '+';
        let has_sep = run.iter().any(|x| sep(*x)) || plus;
        let shape: String = run
            .iter()
            .map(|x| if x.is_ascii_digit() { '9' } else { *x })
            .collect();
        let hit = match want {
            Detector::Ssn => shape == "999-99-9999",
            Detector::Card => {
                (13..=19).contains(&digits.len())
                    && run
                        .iter()
                        .all(|x| x.is_ascii_digit() || *x == ' ' || *x == '-')
                    && luhn(&digits)
            }
            Detector::Phone => {
                (10..=15).contains(&digits.len()) && has_sep && shape != "999-99-9999"
            }
            _ => false,
        };
        if hit {
            out.push((i, end));
        }
        i = end.max(i + 1);
    }
    out
}

fn ibans(c: &[char]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < c.len() {
        if !c[i].is_ascii_uppercase() || (i > 0 && c[i - 1].is_alphanumeric()) {
            i += 1;
            continue;
        }
        let mut j = i;
        while j < c.len() && c[j].is_ascii_alphanumeric() {
            j += 1;
        }
        let tok: Vec<char> = c[i..j].to_vec();
        if (15..=34).contains(&tok.len())
            && tok[0].is_ascii_uppercase()
            && tok[1].is_ascii_uppercase()
            && tok[2].is_ascii_digit()
            && tok[3].is_ascii_digit()
            && tok
                .iter()
                .all(|x| x.is_ascii_uppercase() || x.is_ascii_digit())
            && iban_ok(&tok)
        {
            out.push((i, j));
        }
        i = j.max(i + 1);
    }
    out
}

fn iban_ok(tok: &[char]) -> bool {
    let rotated = tok[4..].iter().chain(&tok[..4]);
    let mut rem: u64 = 0;
    for ch in rotated {
        let v = ch.to_digit(36).map(u64::from);
        let Some(v) = v else { return false };
        rem = if v >= 10 {
            (rem * 100 + v) % 97
        } else {
            (rem * 10 + v) % 97
        };
    }
    rem == 1
}

fn ipv4s(c: &[char]) -> Vec<(usize, usize)> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < c.len() {
        if !c[i].is_ascii_digit() || (i > 0 && (c[i - 1].is_alphanumeric() || c[i - 1] == '.')) {
            i += 1;
            continue;
        }
        let mut j = i;
        while j < c.len() && (c[j].is_ascii_digit() || c[j] == '.') {
            j += 1;
        }
        let mut end = j;
        while end > i && c[end - 1] == '.' {
            end -= 1;
        }
        let tok: String = c[i..end].iter().collect();
        let parts: Vec<&str> = tok.split('.').collect();
        let glued = j < c.len() && c[j].is_alphanumeric();
        if !glued
            && parts.len() == 4
            && parts
                .iter()
                .all(|p| !p.is_empty() && p.len() <= 3 && p.parse::<u16>().is_ok_and(|n| n <= 255))
        {
            out.push((i, end));
        }
        i = j.max(i + 1);
    }
    out
}
