# Test-data governance

Only synthetic, generated, or demonstrably public data may be committed to this repository. Production exports, customer records, credentials, and personal data are prohibited.

Fixtures must be minimal, deterministic, and describe their purpose. Generators must accept an explicit seed; tests must record that seed in failure output when generated data is retained as an artifact. Use neutral fictional names and reserved local endpoints only.

Classify every fixture as `synthetic`, `public`, or `derived-sanitized` in its adjacent README or test module. Derived-sanitized data needs written approval, documented transformation, risk review, and a retention date before it is introduced. It may not contain direct identifiers, credential material, or small-group reidentification risk.

CI retains failing test reports, diagnostics, and approved golden artifacts only for the configured build-artifact lifetime. Release evidence follows the retention policy of the delivery environment. Delete or rotate temporary local test databases after integration tests.
