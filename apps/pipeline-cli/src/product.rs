//! Data-product manifests (E12-3): a dataset that can be regenerated
//! identically.
//!
//! `publish` runs a pipeline once and writes a manifest that records
//!
//! - the document that ran, and its hash, the plan hash and the parameters
//!   (with the as-of time fixed, so `${run.date}` renders the same again);
//! - the **pinned inputs**: the SHA-256 and size of every source file;
//! - the **output**: row count, SHA-256, size and columns of the sink file;
//! - the **quality gate**: every rule checked and none failed.
//!
//! `verify` checks that the inputs are still the pinned ones, runs the
//! recorded document again into a scratch directory with no state, and
//! compares the plan hash, the row count and the output digest. A match is
//! the proof that the dataset regenerates identically.
//!
//! A manifest is only made when it can keep that promise, so `publish`
//! refuses (with `PLAT-PRODUCT-*`) a quality failure, an input it cannot pin
//! (a database, a directory, a URL), an output that is not one file, an
//! incremental run that resumed from a checkpoint, and an environment overlay.

use crate::{RunOptions, RunParameters, StateLocation, run_yaml_with, validate_yaml_with_params};
use platform_core::Diagnostic;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::Read;
use std::path::{Path, PathBuf};

/// The manifest format.
pub const VERSION: &str = "platform/product/v1";

/// A file with its content digest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Pinned {
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
}

/// The dataset a pipeline produced.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Output {
    pub path: String,
    pub sha256: String,
    pub bytes: u64,
    pub rows: u64,
}

/// A quality rule and how it did.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Gate {
    pub rule: String,
    pub checked: u64,
    pub failed: u64,
}

/// Everything needed to regenerate the dataset and to check that it matches.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Manifest {
    pub version: String,
    pub product: String,
    /// The run that produced the published dataset.
    pub run_id: String,
    /// The pipeline document that ran, verbatim.
    pub document: String,
    pub document_hash: String,
    pub plan_hash: String,
    pub parameters: BTreeMap<String, String>,
    /// The as-of time the document was rendered with (UTC).
    pub as_of: String,
    pub inputs: Vec<Pinned>,
    pub output: Output,
    pub quality: Vec<Gate>,
}

const GATE: &str = "PLAT-PRODUCT-001";
const UNPINNED: &str = "PLAT-PRODUCT-002";
const OUTPUT: &str = "PLAT-PRODUCT-003";
const NOT_SNAPSHOT: &str = "PLAT-PRODUCT-004";
const OVERLAY: &str = "PLAT-PRODUCT-005";
const BAD_MANIFEST: &str = "PLAT-PRODUCT-006";
/// An input is not the one that was pinned.
pub const INPUT_CHANGED: &str = "PLAT-PRODUCT-010";
/// The dataset did not regenerate identically.
pub const DIFFERS: &str = "PLAT-PRODUCT-011";

fn problem(code: &str, path: &str, message: impl Into<String>) -> Vec<Diagnostic> {
    vec![Diagnostic::invalid(path, message).with_code(code)]
}

/// SHA-256 and size of a file, read in chunks.
fn digest(path: &Path) -> Result<(String, u64), String> {
    let mut file = std::fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1 << 20];
    let mut total = 0u64;
    loop {
        let n = file
            .read(&mut buffer)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        if n == 0 {
            break;
        }
        hasher.update(&buffer[..n]);
        total += n as u64;
    }
    Ok((hex(&hasher.finalize()), total))
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

fn text_hash(text: &str) -> String {
    hex(&Sha256::digest(text.as_bytes()))
}

/// The file a source or sink names, made absolute.
fn file_of(config: &Value, role: &str, code: &str) -> Result<PathBuf, Vec<Diagnostic>> {
    let path = config.get("path").and_then(Value::as_str).ok_or_else(|| {
        problem(
            code,
            &format!("spec.{role}.config.path"),
            format!("the {role} has no file path, so it cannot be pinned"),
        )
    })?;
    let path = Path::new(path);
    let absolute = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()
            .map_err(|e| problem(code, role, e.to_string()))?
            .join(path)
    };
    Ok(absolute)
}

fn pin(path: &Path) -> Result<Pinned, Vec<Diagnostic>> {
    if !path.is_file() {
        return Err(problem(
            UNPINNED,
            "spec.source.config.path",
            format!(
                "{} is not a single file; only file inputs can be pinned",
                path.display()
            ),
        ));
    }
    let (sha256, bytes) = digest(path).map_err(|e| problem(UNPINNED, "spec.source", e))?;
    Ok(Pinned {
        path: path.display().to_string(),
        sha256,
        bytes,
    })
}

fn as_of_text(parameters: &RunParameters) -> String {
    parameters
        .as_of
        .unwrap_or_else(|| chrono::Utc::now().naive_utc())
        .format("%Y-%m-%dT%H:%M:%S")
        .to_string()
}

fn evidence_json(directory: Option<&Path>) -> Result<Value, Vec<Diagnostic>> {
    let path = directory.map(|d| d.join("evidence.json"));
    path.and_then(|p| std::fs::read_to_string(p).ok())
        .and_then(|t| serde_json::from_str(&t).ok())
        .ok_or_else(|| problem(GATE, "evidence", "the run's evidence could not be read"))
}

/// Every quality rule the run checked, or the failure that stops publishing.
fn quality_gate(evidence: &Value, quarantined: u64) -> Result<Vec<Gate>, Vec<Diagnostic>> {
    let gates: Vec<Gate> = evidence
        .get("quality")
        .and_then(Value::as_array)
        .map(|rules| {
            rules
                .iter()
                .map(|r| Gate {
                    rule: r["name"].as_str().unwrap_or("").to_owned(),
                    checked: r["checked"].as_u64().unwrap_or(0),
                    failed: r["failed"].as_u64().unwrap_or(0),
                })
                .collect()
        })
        .unwrap_or_default();
    if let Some(bad) = gates.iter().find(|g| g.failed > 0) {
        return Err(problem(
            GATE,
            "quality",
            format!(
                "rule '{}' failed on {} of {} rows; a data product needs a clean run",
                bad.rule, bad.failed, bad.checked
            ),
        ));
    }
    if quarantined > 0 {
        return Err(problem(
            GATE,
            "quality",
            format!("{quarantined} rows were quarantined; a data product needs a clean run"),
        ));
    }
    Ok(gates)
}

/// Runs the pipeline and builds its manifest.
///
/// # Errors
/// Returns the run's own diagnostics, or a `PLAT-PRODUCT-*` one when the
/// result cannot be reproduced or did not pass its quality gate.
pub fn publish(
    document: &str,
    options: &RunOptions,
    parameters: &RunParameters,
) -> Result<Manifest, Vec<Diagnostic>> {
    if parameters.overlay.is_some() {
        return Err(problem(
            OVERLAY,
            "overlay",
            "publish without an environment overlay: the manifest records the document as written",
        ));
    }
    let mut fixed = parameters.clone();
    let as_of = as_of_text(&fixed);
    fixed.as_of = Some(RunParameters::parse_as_of(&as_of).map_err(|d| vec![d])?);
    let (pipeline, _) = validate_yaml_with_params(document, &fixed)?;
    let input = file_of(&pipeline.spec.source.config, "source", UNPINNED)?;
    let output_path = file_of(&pipeline.spec.sink.config, "sink", OUTPUT)?;
    // Pin the input before the run: a pipeline that archives its source
    // would otherwise hide what it read.
    let inputs = vec![pin(&input)?];

    let mut run_options = options.clone();
    run_options.parameters = fixed.clone();
    let report = run_yaml_with(document, &run_options)?;
    let evidence = evidence_json(report.evidence.as_deref())?;
    if evidence["previous_checkpoint"].is_string() {
        return Err(problem(
            NOT_SNAPSHOT,
            "spec.source.incremental",
            "this run resumed from a checkpoint, so it read only part of the source",
        ));
    }
    let quality = quality_gate(&evidence, report.quarantined)?;
    if !output_path.is_file() {
        return Err(problem(
            OUTPUT,
            "spec.sink.config.path",
            format!("{} is not a single file", output_path.display()),
        ));
    }
    let (sha256, bytes) = digest(&output_path).map_err(|e| problem(OUTPUT, "spec.sink", e))?;
    Ok(Manifest {
        version: VERSION.into(),
        product: pipeline.metadata.name.to_string(),
        run_id: report.run_id,
        document: document.to_owned(),
        document_hash: text_hash(document),
        plan_hash: evidence["plan_hash"].as_str().unwrap_or("").to_owned(),
        parameters: fixed.values,
        as_of,
        inputs,
        output: Output {
            path: output_path.display().to_string(),
            sha256,
            bytes,
            rows: report.rows_written as u64,
        },
        quality,
    })
}

/// What a successful verification found.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Verified {
    pub product: String,
    pub rows: u64,
    pub sha256: String,
    pub inputs_checked: usize,
}

/// Rewrites the document so the sink writes to `path`.
fn redirect_sink(document: &str, path: &Path) -> Result<String, Vec<Diagnostic>> {
    let mut value: serde_yaml_ng::Value = serde_yaml_ng::from_str(document)
        .map_err(|e| problem(BAD_MANIFEST, "document", e.to_string()))?;
    let config = value
        .get_mut("spec")
        .and_then(|s| s.get_mut("sink"))
        .and_then(|s| s.get_mut("config"))
        .and_then(serde_yaml_ng::Value::as_mapping_mut)
        .ok_or_else(|| problem(BAD_MANIFEST, "document", "the document has no sink config"))?;
    config.insert(
        "path".into(),
        serde_yaml_ng::Value::String(path.display().to_string()),
    );
    serde_yaml_ng::to_string(&value).map_err(|e| problem(BAD_MANIFEST, "document", e.to_string()))
}

/// Checks the manifest against the inputs on disk and by running it again.
///
/// `scratch` must be an empty directory the check may fill: the re-run writes
/// its output, state and evidence there and touches nothing else.
///
/// # Errors
/// `PLAT-PRODUCT-006` for a manifest that does not hold together,
/// `PLAT-PRODUCT-010` when an input changed, `PLAT-PRODUCT-011` when the
/// regenerated dataset differs, or the run's own diagnostics.
pub fn verify(manifest: &Manifest, scratch: &Path) -> Result<Verified, Vec<Diagnostic>> {
    if manifest.version != VERSION {
        return Err(problem(
            BAD_MANIFEST,
            "version",
            format!("unsupported manifest version '{}'", manifest.version),
        ));
    }
    if text_hash(&manifest.document) != manifest.document_hash {
        return Err(problem(
            BAD_MANIFEST,
            "document_hash",
            "the document in the manifest does not match its hash",
        ));
    }
    for pinned in &manifest.inputs {
        let now =
            digest(Path::new(&pinned.path)).map_err(|e| problem(INPUT_CHANGED, "inputs", e))?;
        if now.0 != pinned.sha256 {
            return Err(problem(
                INPUT_CHANGED,
                "inputs",
                format!(
                    "{} is not the file that was pinned (sha256 {} then, {} now)",
                    pinned.path, pinned.sha256, now.0
                ),
            ));
        }
    }
    let name = Path::new(&manifest.output.path)
        .file_name()
        .map_or_else(|| "output".into(), std::ffi::OsStr::to_os_string);
    let regenerated = scratch.join("out").join(name);
    std::fs::create_dir_all(scratch.join("out"))
        .map_err(|e| problem(BAD_MANIFEST, "scratch", e.to_string()))?;
    let document = redirect_sink(&manifest.document, &regenerated)?;
    let mut parameters = RunParameters {
        values: manifest.parameters.clone(),
        ..RunParameters::default()
    };
    parameters.as_of = Some(RunParameters::parse_as_of(&manifest.as_of).map_err(|d| vec![d])?);
    let options = RunOptions {
        state: StateLocation::Directory(scratch.join("state")),
        evidence_dir: scratch.join("evidence"),
        parameters,
        ..RunOptions::default()
    };
    let report = run_yaml_with(&document, &options)?;
    let evidence = evidence_json(report.evidence.as_deref())?;
    let (sha256, _) = digest(&regenerated).map_err(|e| problem(DIFFERS, "output", e))?;
    let plan = evidence["plan_hash"].as_str().unwrap_or("");
    if plan != manifest.plan_hash {
        return Err(problem(
            DIFFERS,
            "plan_hash",
            "the plan differs from the published one; the engine or the transformation changed",
        ));
    }
    if report.rows_written as u64 != manifest.output.rows || sha256 != manifest.output.sha256 {
        return Err(problem(
            DIFFERS,
            "output",
            format!(
                "regenerated {} rows with sha256 {sha256}; the manifest has {} rows and {}",
                report.rows_written, manifest.output.rows, manifest.output.sha256
            ),
        ));
    }
    Ok(Verified {
        product: manifest.product.clone(),
        rows: manifest.output.rows,
        sha256,
        inputs_checked: manifest.inputs.len(),
    })
}
