# Repository Blueprint — TRUE FULL

```text
configurable-data-platform/
├── Cargo.toml
├── rust-toolchain.toml
├── configs/
├── crates/
│   ├── platform-core
│   ├── pipeline-model
│   ├── transformation-dsl
│   ├── transformation-ast
│   ├── transformation-ir
│   ├── connector-api
│   ├── connector-registry
│   ├── connector-csv
│   ├── connector-json
│   ├── connector-postgres
│   ├── connector-mysql
│   ├── planner
│   ├── executor-api
│   ├── executor-rust
│   ├── validation
│   ├── lineage
│   ├── checkpoint
│   └── observability
├── extensions/
│   ├── connectors/{hana,oracle,sqlserver,db2,s3,gcs,azure,rest,sftp,nats,kafka}
│   └── executors/{datafusion,polars,streaming}
├── apps/{pipeline-cli,pipeline-runner,control-plane}
├── tests/{unit,contract,integration,golden_ir,planner,recovery,e2e}
└── docs/
```
Dependency direction is inward: extensions depend on core contracts; core does not depend on extensions.
