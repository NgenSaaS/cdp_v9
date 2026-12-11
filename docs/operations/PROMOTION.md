# Promoting a pipeline between environments

One pipeline version moves dev → test → prod as the same document. Each environment keeps its own control database and its own **overlay**: the settings that differ (a path, a table, a non-secret endpoint, a parameter default). The document is never edited.

## The overlay

```yaml
apiVersion: platform/v2
kind: Overlay
metadata: { name: prod }          # the environment's name
spec:
  parameters: { minimum: 1000 }   # defaults for parameters a pipeline declares
  defaults:                       # patched into every pipeline
    sink: { config: { schema: prod } }
  pipelines:                      # patched into one pipeline, after the defaults
    orders:
      source: { config: { path: /data/prod/orders.csv } }
      sink: { config: { table: orders } }
```

- Only `source.config`, `sink.config` and the defaults of **declared** parameters can change. An overlay cannot change transformations, the lifecycle, the schedule or a connector (`PLAT-ENV-001`).
- A patch is a JSON merge patch: objects merge, `null` removes a key.
- Keep credentials as `secret://` references in the document. Each environment resolves them with its own secret provider ([SECRETS.md](SECRETS.md)), so an overlay never holds one. Inline passwords are still refused.
- Keep overlays in version control, one file per environment.

## Promote

1. In the source environment, export the version:

   ```sh
   pipeline-cli export orders --environment dev --out orders.bundle.json
   ```

   Add `--version N` for a version other than the current one. The bundle holds the document and its SHA-256.

2. In the target environment, import it with that environment's overlay:

   ```sh
   CDP_CONTROL_URL=... pipeline-cli import orders.bundle.json --overlay overlays/test.yaml
   ```

   Import refuses a bundle whose document no longer matches its hash (`PLAT-ENV-002`), validates the document as this environment will run it, and registers it. A version already current here is left alone (`changed=false`). The version records where it came from.

3. Run workers with the overlay, so every job uses it:

   ```sh
   pipeline-cli worker --overlay overlays/test.yaml      # or CDP_OVERLAY=...
   ```

   Do the same for `run`, `dry-run`, `explain` and `validate` when you check things by hand. A missing or invalid overlay file stops the command rather than running against the document's own settings.

## Check what ran

Every run's evidence (`evidence.json`) records:

| Field | Meaning |
| --- | --- |
| `document_hash` | The registered document that ran. The same in every environment the version was promoted to. |
| `environment` | The overlay's name. |
| `overlay_hash` | Which overlay file content was applied. |
| `parameters` | The parameter values used. |

To confirm that two environments run the same version, compare `document_hash` in their evidence, or the hash that `export` prints.

## Rolling back

Promote the previous version the same way: export it from the source environment with `--version`, import it into the target. The registry keeps every version, and a document already registered is not duplicated.
