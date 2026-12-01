# Current limitations

- DataFusion, Polars, streaming transports, MySQL execution, Parquet execution, and enterprise connector transports are optional adapter contracts; their vendor runtime dependencies are intentionally not bundled into Lean builds.
- The control-plane crate is a versioned service contract with in-memory persistence. HTTP, durable job storage, and deployment-specific RBAC adapters are separate deployment integrations.
- Quality, CDC, streaming, and lakehouse modules provide tested semantic primitives; distributed infrastructure adapters are activated per profile.
