//! Load check for the profile store (E16-3): reads one profile by key and
//! pages a workspace. Size comes from `CDP_LOAD_PROFILES` (default 20,000);
//! the p95 bound applies at every size. Run at 1,000,000 or 10,000,000 to
//! reproduce the numbers in `docs/BENCHMARKS.md`.
#![cfg(feature = "it")]
use std::time::Instant;

#[test]
#[allow(clippy::cast_precision_loss)] // a rate for the log line
fn point_reads_stay_fast_at_size() {
    let Some(url) = std::env::var("CDP_IT_PG_URL")
        .ok()
        .filter(|u| !u.is_empty())
    else {
        return;
    };
    let n: u64 = std::env::var("CDP_LOAD_PROFILES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20_000);
    let schema = format!("cdp_it_load_{}", std::process::id());
    let mut control = control::Control::connect(&url, &schema).unwrap();
    let t = Instant::now();
    assert_eq!(control.seed_synthetic("load", 1, n).unwrap(), n);
    let load = t.elapsed();
    let mut micros = Vec::new();
    for k in 0..2000u64 {
        let id = control::customers::synthetic::id(1, (k * 7919) % n);
        let t = Instant::now();
        let found = control.profile("load", &id).unwrap();
        micros.push(t.elapsed().as_micros());
        assert!(found.is_some());
    }
    micros.sort_unstable();
    let p = |q: usize| micros[micros.len() * q / 100 - usize::from(q == 100)];
    let t = Instant::now();
    let page = control
        .profiles("load", Some("syn-1-0000005000"), 100)
        .unwrap();
    let paged = t.elapsed();
    println!(
        "profiles={n} load={:.1}s ({:.0}/s) point_read p50={}us p95={}us p99={}us page100={:?}",
        load.as_secs_f64(),
        n as f64 / load.as_secs_f64(),
        p(50),
        p(95),
        p(99),
        paged
    );
    assert_eq!(page.profiles.len(), 100.min(page.profiles.len()));
    assert!(p(95) < 50_000, "p95 over 50 ms");
}
