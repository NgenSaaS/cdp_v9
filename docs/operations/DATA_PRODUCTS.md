# Data products (E12-3)

A data product is a dataset you can prove you can make again. `publish-product` runs a pipeline and writes a manifest; `verify-product` checks that the manifest still holds, by running it again.

```sh
pipeline-cli publish-product orders-gold.yaml --out orders-gold.product.json
pipeline-cli verify-product orders-gold.product.json
```

## What the manifest records

| Field | Meaning |
| --- | --- |
| `document`, `document_hash` | The pipeline exactly as it ran, and its SHA-256 |
| `plan_hash` | The hash of the physical plan, as in the run's evidence |
| `parameters`, `as_of` | The parameter values, and the time `${run.date}` and `${run.timestamp}` stood for (fixed at publication) |
| `inputs` | Each source file with its SHA-256 and size: the **pinned snapshot** |
| `output` | The sink file's path, row count, SHA-256 and size |
| `quality` | Every rule the run checked, with checked and failed counts |

## The quality gate

`publish-product` writes nothing unless the run succeeded, no quality rule failed on any row (even a rule set to `warn`) and no row was quarantined. A product is a clean run, so `PLAT-PRODUCT-001` stops it.

## What `verify-product` does

1. Checks the manifest: the version, and that the document matches its hash (`PLAT-PRODUCT-006`).
2. Hashes each pinned input. A changed or missing file stops here with `PLAT-PRODUCT-010`: the snapshot is gone, so the dataset cannot be regenerated from it.
3. Runs the recorded document into a scratch directory with no state, writing the output there. The published files are not touched.
4. Compares the plan hash, the row count and the output's SHA-256 with the manifest (`PLAT-PRODUCT-011` on any difference).

Exit codes follow the usual rule: 3 for a manifest or input problem, 0 when the dataset regenerates identically.

## What can be published

Publishing refuses what it cannot keep a promise about:

| Code | Refused |
| --- | --- |
| `PLAT-PRODUCT-002` | A source that is not one local file (a database, a directory, a URL): there is no snapshot to pin |
| `PLAT-PRODUCT-003` | A sink that is not one file |
| `PLAT-PRODUCT-004` | A run that resumed from a checkpoint (it read only part of the source) |
| `PLAT-PRODUCT-005` | An environment overlay: the manifest records the document as written |

Today this means a local-file source and the Parquet sink. Pinning a database or an Iceberg table by snapshot id is not built.

## Limits

- Identical means byte-identical output on the same build. A different release of the engine or of the Parquet writer can change the bytes, and verification then reports `PLAT-PRODUCT-011` with the plan hash or digest that differs. Re-publish after an upgrade, and keep the old manifest as the record.
- Pinned paths are absolute. Verify on the machine, or a mount, where the inputs live.
