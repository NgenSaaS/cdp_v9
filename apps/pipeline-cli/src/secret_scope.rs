//! Which secrets a customer's pipeline may name (E36-3).
//!
//! A pipeline of a customer workspace may only use `secret://` references that belong to that
//! customer: `secret://vault/<mount>/<workspace>/...` (where the secret store writes them),
//! `secret://aws|gcp|azure/<workspace>/...`, `secret://file/<workspace>.<name>`, and `secret://env/<NAME>` only for names the
//! operator lists in `CDP_CUSTOMER_ENV_ALLOW` (exact names or `PREFIX*`). The `default`
//! workspace is the operator's own and is not restricted. The check reads the document text and
//! the run parameters, so it also covers a reference passed in as a parameter.
//!
//! The same rule holds again where a run resolves a reference (E37-3): [`enter`] marks the
//! thread as running for a customer, and every `secret://` value a run's connectors read is
//! checked as it is resolved, after parameters and the worker's overlay are filled in. So a
//! reference put together at run time is held to the customer too. A reference whose path
//! could mean another path once it is in a URL (`..`, `.`, an empty segment, `%`, `?`) is
//! never a customer's.
use platform_core::Diagnostic;
use std::cell::RefCell;

const PREFIX: &str = "secret://";

/// The `secret://` references in a text, as (provider, rest).
fn references(text: &str) -> Vec<(String, String)> {
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(at) = rest.find(PREFIX) {
        let after = &rest[at + PREFIX.len()..];
        let end = after
            .find(|c: char| c.is_whitespace() || matches!(c, '\'' | '"' | ',' | '}' | ')' | ']'))
            .unwrap_or(after.len());
        let token = &after[..end];
        match token.split_once('/') {
            Some((provider, path)) => found.push((provider.to_ascii_lowercase(), path.to_owned())),
            // `secret://crm` is the short form of `secret://env/CDP_SECRET_CRM`.
            None => found.push((
                "env".to_owned(),
                format!(
                    "CDP_SECRET_{}",
                    token
                        .split('#')
                        .next()
                        .unwrap_or(token)
                        .to_ascii_uppercase()
                        .replace(['-', '.'], "_")
                ),
            )),
        }
        rest = &after[end..];
    }
    found
}

fn env_allowed(name: &str, list: &str) -> bool {
    list.split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .any(|p| {
            p.strip_suffix('*')
                .map_or(p == name, |pre| name.starts_with(pre))
        })
}

fn refusal(workspace: &str, provider: &str, path: &str) -> Diagnostic {
    Diagnostic::invalid(
        "secrets",
        format!(
            "secret://{provider}/{path} does not belong to the customer {workspace}: a customer's pipeline may only use its own secrets (add them with PUT /v1/secrets/<name>?workspace={workspace})"
        ),
    )
    .with_code("PLAT-SECRET-020")
}

/// Refuses a reference that is not the customer's. `mount` is the secret store's mount and
/// `env_allow` the `CDP_CUSTOMER_ENV_ALLOW` list.
///
/// # Errors
/// Returns `PLAT-SECRET-020` naming the first reference outside the customer's scope.
pub fn check_text(
    workspace: &str,
    text: &str,
    mount: &str,
    env_allow: &str,
) -> Result<(), Diagnostic> {
    if workspace == "default" {
        return Ok(());
    }
    for (provider, path) in references(text) {
        let location = path.split('#').next().unwrap_or(&path);
        if !connectors::secrets::plain_path(location) {
            return Err(refusal(workspace, &provider, &path));
        }
        let own = |root: &str| path.starts_with(&format!("{root}{workspace}/"));
        let ok = match provider.as_str() {
            "vault" => own(&format!("{mount}/")),
            "env" => env_allowed(path.split('#').next().unwrap_or(&path), env_allow),
            // A file secret's name may hold no slash, so it carries the customer as a prefix:
            // `acme.hook-url`. A workspace name has no dot, so the prefix cannot be forged.
            "file" => path.starts_with(&format!("{workspace}.")),
            "aws" | "gcp" | "azure" => own(""),
            _ => false,
        };
        if !ok {
            return Err(refusal(workspace, &provider, &path));
        }
    }
    Ok(())
}

/// [`check_text`] for a pipeline document and the values of a run, with the deployment's settings.
///
/// # Errors
/// As [`check_text`].
pub fn check(
    workspace: &str,
    yaml: &str,
    values: &std::collections::BTreeMap<String, String>,
) -> Result<(), Diagnostic> {
    let mount = std::env::var("CDP_SECRETS_MOUNT").unwrap_or_else(|_| "cdp".to_owned());
    let allow = std::env::var("CDP_CUSTOMER_ENV_ALLOW").unwrap_or_default();
    check_text(workspace, yaml, &mount, &allow)?;
    for value in values.values() {
        check_text(workspace, value, &mount, &allow)?;
    }
    Ok(())
}

thread_local! {
    /// The customer whose run this thread is doing, while it does it.
    static RUNNING_FOR: RefCell<Option<String>> = const { RefCell::new(None) };
}

/// Marks this thread as running for `workspace` until the guard is dropped; `None` (a run from
/// the command line, or the operator's own) changes nothing.
#[must_use]
pub fn enter(workspace: Option<&str>) -> Scope {
    let previous = RUNNING_FOR.with(|w| w.replace(workspace.map(str::to_owned)));
    Scope { previous }
}

/// Puts back the thread's previous customer when dropped.
pub struct Scope {
    previous: Option<String>,
}

impl Drop for Scope {
    fn drop(&mut self) {
        let previous = self.previous.take();
        RUNNING_FOR.with(|w| *w.borrow_mut() = previous);
    }
}

/// Refuses a `secret://` value about to be resolved when this thread runs for a customer and
/// the reference is not that customer's.
///
/// # Errors
/// `PLAT-SECRET-020`.
pub fn check_resolving(value: &str) -> Result<(), Diagnostic> {
    let Some(workspace) = RUNNING_FOR.with(|w| w.borrow().clone()) else {
        return Ok(());
    };
    check(&workspace, value, &std::collections::BTreeMap::new())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ok(ws: &str, text: &str) -> bool {
        check_text(ws, text, "cdp", "SHARED_*,TZ").is_ok()
    }

    #[test]
    fn a_short_secret_name_is_an_environment_name() {
        assert!(!ok("acme", "url: secret://crm"));
        assert!(check_text("acme", "url: secret://crm", "cdp", "CDP_SECRET_CRM").is_ok());
        assert!(check_text("acme", "url: secret://my-crm", "cdp", "CDP_SECRET_*").is_ok());
    }

    #[test]
    fn a_file_secret_carries_the_customer_as_a_name_prefix() {
        assert!(ok("acme", "url: secret://file/acme.hook-url"));
        assert!(!ok("acme", "url: secret://file/globex.hook-url"));
        assert!(!ok("acme", "url: secret://file/hook-url"));
        assert!(!ok("acme", "url: secret://file/acmeX.hook-url"));
        assert!(ok("default", "url: secret://file/hook-url"));
    }

    #[test]
    fn a_customer_uses_only_its_own_secrets() {
        assert!(ok("acme", "url: 'secret://vault/cdp/acme/db#url'"));
        assert!(!ok("acme", "url: 'secret://vault/cdp/globex/db#url'"));
        assert!(!ok("acme", "url: 'secret://vault/other/acme/db#url'"));
        assert!(!ok("acme", "url: secret://vault/cdp/acmecorp/db#url"));
        assert!(ok("acme", "p: secret://aws/acme/db"));
        assert!(!ok("acme", "p: secret://aws/globex/db"));
        assert!(!ok("acme", "p: secret://unknown/acme/db"));
    }

    #[test]
    fn env_names_need_the_operators_allowance() {
        assert!(!ok("acme", "p: secret://env/DATABASE_URL"));
        assert!(ok("acme", "p: secret://env/SHARED_KEY"));
        assert!(ok("acme", "p: secret://env/TZ"));
        assert!(!ok("acme", "p: secret://env/TZZ"));
    }

    #[test]
    fn the_default_workspace_is_the_operators_own() {
        assert!(ok("default", "p: secret://env/DATABASE_URL"));
        assert!(ok("default", "p: secret://vault/cdp/globex/db#x"));
    }

    #[test]
    fn a_path_that_climbs_out_is_never_a_customers() {
        assert!(!ok(
            "acme",
            "url: 'secret://vault/cdp/acme/../globex/db#url'"
        ));
        assert!(!ok(
            "acme",
            "url: 'secret://vault/cdp/acme/%2e%2e/globex/db#url'"
        ));
        assert!(!ok("acme", "url: 'secret://aws/acme/../globex/db'"));
        assert!(!ok("acme", "url: 'secret://vault/cdp/acme//db#url'"));
        assert!(ok("acme", "url: 'secret://vault/cdp/acme/db#url'"));
    }

    #[test]
    fn a_reference_is_checked_again_as_it_is_resolved() {
        let customer = "url: secret://vault/cdp/globex/db#url";
        assert!(check_resolving(customer).is_ok(), "no customer: no rule");
        {
            let _acme = enter(Some("acme"));
            assert!(check_resolving(customer).is_err());
            assert!(check_resolving("secret://vault/cdp/acme/db#url").is_ok());
            assert!(check_resolving("plain text").is_ok());
            {
                let _operator = enter(None);
                assert!(
                    check_resolving(customer).is_ok(),
                    "nested: the inner scope holds"
                );
            }
            assert!(
                check_resolving(customer).is_err(),
                "and the outer one is back"
            );
        }
        assert!(
            check_resolving(customer).is_ok(),
            "the guard ends the scope"
        );
        let other = std::thread::spawn(move || {
            let _acme = enter(Some("acme"));
            check_resolving(customer).is_err()
        });
        assert!(other.join().unwrap());
        assert!(
            check_resolving(customer).is_ok(),
            "one thread's scope is its own"
        );
    }

    #[test]
    fn a_reference_in_a_parameter_is_checked_too() {
        let values = [("url".to_owned(), "secret://env/DATABASE_URL".to_owned())].into();
        assert!(check("acme", "metadata: {}", &values).is_err());
        assert!(check("default", "metadata: {}", &values).is_ok());
    }
}
