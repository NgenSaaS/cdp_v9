//! A pipeline names a customer's registered connection instead of repeating it (E36-4).
//!
//! `source: { ref: warehouse, config: { table: orders } }` takes the connector and configuration
//! (with its `secret://` references) of the source `warehouse` registered in the pipeline's
//! workspace; keys under `config` here are added to, or replace, the registered ones. The same
//! works for `sink`. The registered document keeps the `ref`, so changing the registered source
//! changes what the pipeline connects to on its next run. A pipeline without a `ref` is left
//! exactly as written.
use control::Control;
use platform_core::Diagnostic;
use serde_yaml_ng::Value;

fn problem(path: &str, code: &str, message: String) -> Diagnostic {
    Diagnostic::invalid(path, message).with_code(code)
}

/// The document with every `ref` replaced by the registered connector and configuration.
///
/// # Errors
/// `PLAT-DSRC-020` for a source that is not registered in the workspace, `PLAT-DSRC-021` for one
/// that is paused, `PLAT-DSRC-022` for a malformed `ref`.
pub fn expand(
    control: &mut Control,
    workspace: &str,
    yaml: &str,
) -> Result<String, Vec<Diagnostic>> {
    // Cheap exit: most documents have no ref, and are returned as written.
    if !yaml.contains("ref:") && !yaml.contains("ref\":") {
        return Ok(yaml.to_owned());
    }
    let Ok(mut document) = serde_yaml_ng::from_str::<Value>(yaml) else {
        return Ok(yaml.to_owned()); // the validator reports the syntax error
    };
    let mut changed = false;
    for side in ["source", "sink"] {
        let Some(endpoint) = document
            .get_mut("spec")
            .and_then(|spec| spec.get_mut(side))
            .and_then(Value::as_mapping_mut)
        else {
            continue;
        };
        let Some(reference) = endpoint.remove("ref") else {
            continue;
        };
        let path = format!("spec.{side}.ref");
        let Some(name) = reference.as_str() else {
            return Err(vec![problem(
                &path,
                "PLAT-DSRC-022",
                "ref must be the name of a registered source".into(),
            )]);
        };
        let found = control
            .source(workspace, name)
            .map_err(|e| vec![e])?
            .ok_or_else(|| {
                vec![problem(
                    &path,
                    "PLAT-DSRC-020",
                    format!("no source '{name}' is registered for the customer {workspace}"),
                )]
            })?;
        if found.paused {
            return Err(vec![problem(
                &path,
                "PLAT-DSRC-021",
                format!("the source '{name}' is paused"),
            )]);
        }
        if endpoint.contains_key("connector") {
            return Err(vec![problem(
                &path,
                "PLAT-DSRC-022",
                "give either ref or connector, not both".into(),
            )]);
        }
        let registered: Value = serde_yaml_ng::to_value(&found.config).unwrap_or(Value::Null);
        let mut config = match registered {
            Value::Mapping(m) => m,
            _ => serde_yaml_ng::Mapping::new(),
        };
        if let Some(Value::Mapping(own)) = endpoint.remove("config") {
            for (key, value) in own {
                config.insert(key, value);
            }
        }
        endpoint.insert("connector".into(), Value::String(found.connector));
        endpoint.insert("config".into(), Value::Mapping(config));
        changed = true;
    }
    if !changed {
        return Ok(yaml.to_owned());
    }
    serde_yaml_ng::to_string(&document)
        .map_err(|e| vec![problem("document", "PLAT-DSRC-022", e.to_string())])
}
