# Contribution and compatibility standards

## Definition of done

A change is complete only when it has implementation, tests for success and error paths, documentation, a requirement-traceability entry where applicable, and release-evidence updates. Public-contract changes also require compatibility evidence.

## Public compatibility

Pipeline configuration, canonical IR, physical plans when persisted, checkpoints, metadata, lineage, dataset manifests, control-plane records, and telemetry schemas are versioned public artifacts. Additive, backward-compatible fields may be introduced with defaults. Removing or changing semantics requires a new version, an explicit migration, regression fixtures, and release notes. An executor or connector must not change canonical semantics.

## Diagnostics and secrets

Use stable `PLAT-*` diagnostic codes, paths, error severity, and remediation. Never place raw secrets, tokens, passwords, credential URLs, or secret values in diagnostics, logs, traces, metadata, or fixtures. Use `SecretReference` for deployment credentials outside local development fixtures.

## Architecture decisions

Record material choices under the architecture documentation as an ADR before merging when they alter persistence, public contracts, delivery guarantees, security boundaries, or supported deployment profiles. Each ADR states context, decision, alternatives, consequences, compatibility impact, and rollback path.

## Release versioning and changelog

Use semantic versioning for stable crate and extension contracts. Each release notes added, changed, deprecated, fixed, security, and compatibility-impacting behavior; it links migrations and operational rollback guidance. A release candidate must satisfy `docs/release/RELEASE_GATE.md` and retain its evidence bundle.
