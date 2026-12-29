//! Outgoing HTTP from a client's machine through its proxy (E39-9).
//!
//! The agent, `remote`, `remote login` and `run --report` run inside a client's network, where
//! the way out is often a proxy. The proxy is `CDP_PROXY` if set, else the usual variables:
//! `HTTPS_PROXY` (or `https_proxy`) for https addresses, `HTTP_PROXY` (or `http_proxy`) for http,
//! then `ALL_PROXY` (or `all_proxy`). `NO_PROXY` (or `no_proxy`) lists hosts reached directly:
//! names (a leading dot or none both cover subdomains), addresses, or `*` for all. The usual
//! variables never apply to this machine's own addresses (`localhost`, `127.0.0.0/8`, `::1`), as in
//! Go and most tools; `CDP_PROXY` does, unless `NO_PROXY` lists them. `CDP_PROXY=none` turns the
//! proxy off. Only `http://` proxies are supported: an https address goes through the
//! proxy as a CONNECT tunnel, so TLS stays between this machine and the platform. Credentials in
//! the proxy's address (`http://user:password@proxy:3128`) are sent as basic proxy
//! authorization and never printed.

use platform_core::Diagnostic;
use std::time::Duration;

fn bad(variable: &str, why: &str) -> Diagnostic {
    // The value may hold the proxy's password, so only the variable is named.
    Diagnostic::invalid("proxy", format!("{variable}: {why}")).with_code("PLAT-NET-001")
}

fn host_of(target: &str) -> Option<(String, String)> {
    let url = url::Url::parse(target).ok()?;
    let host = url
        .host_str()?
        .trim_matches(['[', ']'])
        .to_ascii_lowercase();
    Some((url.scheme().to_owned(), host))
}

/// Whether `host` is listed in a `NO_PROXY` value.
#[must_use]
pub fn bypassed(host: &str, no_proxy: &str) -> bool {
    no_proxy
        .split(',')
        .map(|entry| entry.trim().to_ascii_lowercase())
        .filter(|entry| !entry.is_empty())
        .any(|entry| {
            if entry == "*" {
                return true;
            }
            let entry = entry.trim_start_matches("*.").trim_start_matches('.');
            // "host:port" entries name the host; an IPv6 address has colons of its own.
            let entry = match entry.rsplit_once(':') {
                Some((h, port)) if !h.contains(':') && port.chars().all(|c| c.is_ascii_digit()) => {
                    h
                }
                _ => entry,
            };
            let entry = entry.trim_matches(['[', ']']);
            host == entry || host.ends_with(&format!(".{entry}"))
        })
}

/// The proxy for `target`, as `(variable, address)`, read through `lookup`.
///
/// # Errors
/// `PLAT-NET-001` for a proxy address that is not `http://host:port`.
pub fn choose(
    target: &str,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<Option<(&'static str, String)>, Diagnostic> {
    let Some((scheme, host)) = host_of(target) else {
        return Ok(None);
    };
    let get = |names: &[&'static str]| {
        names.iter().find_map(|n| {
            lookup(n)
                .filter(|v| !v.trim().is_empty())
                .map(|v| (*n, v.trim().to_owned()))
        })
    };
    let chosen = match get(&["CDP_PROXY"]) {
        Some((_, v)) if v.eq_ignore_ascii_case("none") => return Ok(None),
        Some(found) => Some(found),
        None if scheme == "https" => get(&["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"]),
        None => get(&["HTTP_PROXY", "http_proxy", "ALL_PROXY", "all_proxy"]),
    };
    let Some((variable, address)) = chosen else {
        return Ok(None);
    };
    let loopback = host == "localhost"
        || host.ends_with(".localhost")
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback());
    if loopback && variable != "CDP_PROXY" {
        return Ok(None);
    }
    if get(&["NO_PROXY", "no_proxy"]).is_some_and(|(_, list)| bypassed(&host, &list)) {
        return Ok(None);
    }
    let address = if address.contains("://") {
        address
    } else {
        format!("http://{address}")
    };
    let url = url::Url::parse(&address)
        .map_err(|_| bad(variable, "not an address of the form http://host:port"))?;
    if url.scheme() != "http" {
        return Err(bad(
            variable,
            "only http:// proxies are supported (https addresses still travel encrypted, through a CONNECT tunnel)",
        ));
    }
    if url.host_str().is_none() {
        return Err(bad(variable, "the address names no host"));
    }
    Ok(Some((variable, address)))
}

/// An HTTP agent for `target`, through the proxy the environment names.
///
/// # Errors
/// `PLAT-NET-001` for a proxy setting that cannot be used.
pub fn agent(target: &str, timeout: Duration) -> Result<ureq::AgentBuilder, Diagnostic> {
    let builder = connectors::http::builder().timeout(timeout);
    match choose(target, &|n| std::env::var(n).ok())? {
        None => Ok(builder),
        Some((variable, address)) => {
            let proxy = ureq::Proxy::new(&address)
                .map_err(|_| bad(variable, "not an address of the form http://host:port"))?;
            Ok(builder.proxy(proxy))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    fn with(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> + use<> {
        let map: BTreeMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |n| map.get(n).cloned()
    }

    #[test]
    fn the_proxy_is_chosen_by_scheme_and_cdp_proxy_wins() {
        let env = with(&[
            ("HTTPS_PROXY", "proxy.corp:3128"),
            ("http_proxy", "http://plain.corp:8080"),
        ]);
        assert_eq!(
            choose("https://cdp.example.com", &env).unwrap(),
            Some(("HTTPS_PROXY", "http://proxy.corp:3128".into()))
        );
        assert_eq!(
            choose("http://cdp.internal:8080", &env).unwrap(),
            Some(("http_proxy", "http://plain.corp:8080".into()))
        );
        let env = with(&[("CDP_PROXY", "http://mine:1"), ("HTTPS_PROXY", "other:2")]);
        assert_eq!(
            choose("https://cdp.example.com", &env)
                .unwrap()
                .map(|p| p.0),
            Some("CDP_PROXY")
        );
        let env = with(&[("CDP_PROXY", "none"), ("HTTPS_PROXY", "other:2")]);
        assert_eq!(choose("https://cdp.example.com", &env).unwrap(), None);
        assert_eq!(choose("https://cdp.example.com", &with(&[])).unwrap(), None);
        let env = with(&[("ALL_PROXY", "all:3")]);
        assert_eq!(
            choose("https://cdp.example.com", &env)
                .unwrap()
                .map(|p| p.0),
            Some("ALL_PROXY")
        );
    }

    #[test]
    fn no_proxy_lists_hosts_reached_directly() {
        for (host, list) in [
            ("cdp.example.com", "example.com"),
            ("cdp.example.com", ".example.com"),
            ("cdp.example.com", "*.example.com"),
            ("cdp.example.com", "other, CDP.example.com:443"),
            ("10.0.0.5", "10.0.0.5"),
            ("::1", "[::1]"),
            ("anything", "*"),
        ] {
            assert!(bypassed(host, list), "{host} in {list}");
        }
        for (host, list) in [
            ("cdp.example.com", "ample.com"),
            ("example.com.evil", "example.com"),
            ("cdp.example.com", ""),
        ] {
            assert!(!bypassed(host, list), "{host} not in {list}");
        }
        // This machine is never reached through the usual variables, but CDP_PROXY applies.
        let env = with(&[("HTTP_PROXY", "p:1"), ("HTTPS_PROXY", "p:1")]);
        for local in [
            "http://127.0.0.1:8080",
            "https://localhost:1",
            "http://[::1]:2",
        ] {
            assert_eq!(choose(local, &env).unwrap(), None, "{local}");
        }
        let env = with(&[("CDP_PROXY", "p:1")]);
        assert!(choose("https://localhost:1", &env).unwrap().is_some());
        let env = with(&[("CDP_PROXY", "p:1"), ("NO_PROXY", "localhost")]);
        assert_eq!(choose("https://localhost:1", &env).unwrap(), None);
        let env = with(&[("HTTPS_PROXY", "p:1"), ("no_proxy", "example.com")]);
        assert_eq!(choose("https://cdp.example.com", &env).unwrap(), None);
        assert!(choose("https://cdp.other.com", &env).unwrap().is_some());
    }

    #[test]
    fn an_unusable_proxy_is_refused_without_showing_it() {
        let secret = format!("pw{}", std::process::id());
        let env = with(&[("HTTPS_PROXY", &format!("https://u:{secret}@p:1"))]);
        let e = choose("https://cdp.example.com", &env).unwrap_err();
        assert_eq!(e.code, "PLAT-NET-001");
        assert!(e.message.contains("HTTPS_PROXY") && !e.message.contains(&secret));
        let env = with(&[("CDP_PROXY", "socks5://p:1")]);
        assert!(choose("https://cdp.example.com", &env).is_err());
    }
}
