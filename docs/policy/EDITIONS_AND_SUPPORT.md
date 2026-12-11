# Editions, licence, versioning and support

**Status: proposal for the owner's decision (E15-2).** The licence and the commercial terms are the owner's to set; nothing here has been published or promised to anyone. What is stated as fact is what the repository already does.

## What the repository does today

- Licence declared in `Cargo.toml`: Apache-2.0.
- One codebase and one set of binaries. Profiles (`lean`, `standard`, `analytical`, `enterprise`) are capability sets chosen in a pipeline document, not separately built or separately licensed editions.
- The release gate, known limitations and upgrade and rollback runbooks are in `docs/release/` and `docs/runbooks/`.

## Versioning (proposed)

- Releases follow semantic versioning (`MAJOR.MINOR.PATCH`). The pipeline document contract (`platform/v2`) is versioned separately from the binary.
- A document that is valid in a release stays valid in every later release of the same major version. A removed field is deprecated for at least one minor release first, with a warning that names the replacement.
- `pipeline-cli migrate` upgrades older documents. The upgrade test (N-1 to N and back) runs in CI on every change.
- Error codes (`PLAT-...`) and exit codes are part of the contract: a code is not reused for something different.

## Support (proposed, for the owner to fix)

| Item | Proposal |
| --- | --- |
| Supported releases | The latest minor release of the current major, and the previous minor for security fixes |
| Severity definitions | As agreed per client in the acceptance criteria (plan item P3); `docs/runbooks/ON_CALL.md` holds the on-call process |
| Security reports | A private report to the owner; fixes are released as patch versions and recorded in the security review |
| Compatibility promise | Documents, error codes and the REST API under `/v1` |

## Editions (decision needed)

The choices, with their consequences:

1. **Single open edition, support sold separately.** Simplest. Matches the repository as it is. No feature is withheld.
2. **Open core.** The engine, connectors in the reference and the CLI stay Apache-2.0; features such as single sign-on, the audit export and multi-tenant controls ship under a commercial licence. This needs a licence boundary in the code and in the dependency policy (`deny.toml`), which does not exist yet.
3. **Source-available.** Changes the licence for new releases; existing Apache-2.0 releases stay Apache-2.0.

The recommendation is option 1 until a second client exists, because it needs no code change and keeps the licence checks in CI simple. This is the owner's decision; it is not made here, and `v0.1.0` has not been tagged or published.
