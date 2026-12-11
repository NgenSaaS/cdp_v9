//! `pipeline-cli convert-kettle`: Kettle files to pipelines and a report (E14-1).

use platform_core::Diagnostic;
use std::path::{Path, PathBuf};

pub use kettle::{Conversion, Options};

fn collect(path: &Path, out: &mut Vec<PathBuf>) -> std::io::Result<()> {
    if path.is_dir() {
        let mut entries: Vec<PathBuf> = std::fs::read_dir(path)?
            .map(|e| e.map(|e| e.path()))
            .collect::<Result<_, _>>()?;
        entries.sort();
        for entry in entries {
            collect(&entry, out)?;
        }
    } else if path
        .extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("ktr") || e.eq_ignore_ascii_case("kjb"))
    {
        out.push(path.to_owned());
    }
    Ok(())
}

fn io_error(path: &Path, error: &std::io::Error) -> Diagnostic {
    Diagnostic::invalid(path.display().to_string(), error.to_string()).with_code("PLAT-KTL-001")
}

/// Converts the .ktr and .kjb files under `paths`; each generated pipeline is
/// checked by planning it.
///
/// # Errors
/// Returns a diagnostic when a file cannot be read.
pub fn convert(paths: &[PathBuf], options: &Options) -> Result<Conversion, Diagnostic> {
    let inputs = read_inputs(paths)?;
    Ok(convert_inputs(&inputs, options))
}

/// Reads the .ktr and .kjb files under `paths`.
///
/// # Errors
/// Returns a diagnostic when nothing is found or a file cannot be read.
pub fn read_inputs(paths: &[PathBuf]) -> Result<Vec<kettle::Input>, Diagnostic> {
    let mut files = Vec::new();
    for path in paths {
        collect(path, &mut files).map_err(|e| io_error(path, &e))?;
    }
    if files.is_empty() {
        return Err(
            Diagnostic::invalid("files", "no .ktr or .kjb files were found")
                .with_code("PLAT-KTL-001"),
        );
    }
    let inputs = files
        .into_iter()
        .map(|path| {
            std::fs::read_to_string(&path)
                .map(|text| kettle::Input {
                    path: path.clone(),
                    text,
                })
                .map_err(|e| io_error(&path, &e))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(inputs)
}

/// Converts files already read; each generated pipeline is checked by
/// planning it.
#[must_use]
pub fn convert_inputs(inputs: &[kettle::Input], options: &Options) -> Conversion {
    let check = |yaml: &str| {
        // Kettle variables become parameters whose values come at run time;
        // a sample value lets the rest of the document be checked now.
        let parameters = sample_parameters(yaml);
        // Planning needs the DataFusion executor for relational steps; a
        // build without it can only validate.
        crate::validate_yaml_with_params(yaml, &parameters)
            .and_then(|_| {
                if cfg!(feature = "datafusion") {
                    crate::explain_yaml_with(yaml, &parameters).map(|_| ())
                } else {
                    Ok(())
                }
            })
            .map_err(|diagnostics| {
                diagnostics
                    .into_iter()
                    .filter(Diagnostic::is_error)
                    .map(|d| format!("{}: {}", d.code, d.message))
                    .collect()
            })
    };
    kettle::convert(inputs, options, &check)
}

/// Assesses the estate under `paths`, converting it first so each file's
/// status and remaining manual edits count towards its score.
///
/// # Errors
/// Returns a diagnostic when nothing is found or a file cannot be read.
pub fn assess(
    paths: &[PathBuf],
    options: &kettle::assess::Options,
    timezone: &str,
) -> Result<kettle::assess::Assessment, Diagnostic> {
    let inputs = read_inputs(paths)?;
    let conversion = convert_inputs(
        &inputs,
        &Options {
            timezone: timezone.to_owned(),
        },
    );
    Ok(kettle::assess::assess(&inputs, options, Some(&conversion)))
}

/// Writes `assessment.md`, `assessment.json` and `assessment.csv` into `out`.
///
/// # Errors
/// Returns a diagnostic when a file cannot be written.
pub fn write_assessment(
    assessment: &kettle::assess::Assessment,
    out: &Path,
) -> Result<(), Diagnostic> {
    std::fs::create_dir_all(out).map_err(|e| io_error(out, &e))?;
    let write = |name: &str, text: &str| {
        let path = out.join(name);
        std::fs::write(&path, text).map_err(|e| io_error(&path, &e))
    };
    write("assessment.md", &kettle::assess::markdown(assessment))?;
    write(
        "assessment.json",
        &serde_json::to_string_pretty(assessment).unwrap_or_default(),
    )?;
    write("assessment.csv", &kettle::assess::csv(assessment))
}

/// A value for each parameter a generated document declares.
fn sample_parameters(yaml: &str) -> crate::RunParameters {
    let document: serde_json::Value = serde_yaml_ng::from_str(yaml).unwrap_or_default();
    let values = document
        .pointer("/spec/parameters")
        .and_then(serde_json::Value::as_object)
        .map(|declared| {
            declared
                .keys()
                .map(|name| (name.clone(), "sample".to_owned()))
                .collect()
        })
        .unwrap_or_default();
    crate::RunParameters {
        values,
        ..crate::RunParameters::default()
    }
}

/// Writes each pipeline as `<name>.yaml` and the report as
/// `conversion-report.md` and `.json` into `out`.
///
/// # Errors
/// Returns a diagnostic when a file cannot be written.
pub fn write(conversion: &Conversion, out: &Path) -> Result<(), Diagnostic> {
    std::fs::create_dir_all(out).map_err(|e| io_error(out, &e))?;
    let write = |name: &str, text: &str| {
        let path = out.join(name);
        std::fs::write(&path, text).map_err(|e| io_error(&path, &e))
    };
    for pipeline in &conversion.pipelines {
        write(&format!("{}.yaml", pipeline.name), &pipeline.yaml)?;
    }
    write(
        "conversion-report.md",
        &kettle::report::markdown(conversion),
    )?;
    let json = serde_json::json!({
        "transformations": kettle::report::tally(conversion, "transformation"),
        "jobs": kettle::report::tally(conversion, "job"),
        "blockers": kettle::report::blockers(conversion),
        "outcomes": conversion.outcomes,
        "findings": conversion.findings,
    });
    write(
        "conversion-report.json",
        &serde_json::to_string_pretty(&json).unwrap_or_default(),
    )
}
