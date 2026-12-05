# Catalog and lineage

## Lineage (E7-4)

Every run works out the datasets it reads and writes and, where the steps allow, which input columns each output column comes from. The lineage goes into the run's evidence bundle (`lineage` in `evidence.json`), into the catalog when a worker runs the job, and to an OpenLineage backend if one is configured.

### Dataset names

Datasets are named the way OpenLineage names them: a namespace and a name. Credentials never appear in either.

| Connector | Namespace | Name |
| --- | --- | --- |
| postgresql, mysql, sqlserver | `postgres://host:port`, `mysql://…`, `sqlserver://…` | `database.table` |
| odbc | `odbc://server:port`, from the connection string | `database.table` |
| file on object storage | `s3://bucket`, `gs://bucket`, `az://container` | the object key |
| local file | `file` | the absolute path |
| sftp | `sftp://host:port` | the remote path |

- A source given as a `query` is named `query-<hash>`.
- A URL given as a `secret://` reference is not resolved just to name the dataset. Its namespace becomes `<connector>+secret://<reference>`. Set `catalog.namespace` on the endpoint to name it properly:

```yaml
sink:
  connector: postgresql
  config: { url: secret://vault/warehouse, table: public.orders }
  catalog:
    namespace: postgres://warehouse.internal:5432
    name: dw.public.orders
    owner: sales-data
    description: Orders with totals
    tags: [gold]
    classification: { email: [pii], phone: [pii] }
```

`catalog` is accepted on the source, the sink and the `with` of a `join` or `lookup`.

### Column lineage

| Step | Column lineage |
| --- | --- |
| `filter`, `sort`, `deduplicate`, `quality` | Columns pass through unchanged. |
| `cast` | Same input column; derivation `transformation`. |
| `project`, `derive` | A mapped column is `identity`. An expression is a `transformation` of the columns it reads. |
| `aggregate` | Group keys are `identity`. Measures are an `aggregation` of their field. |
| `window` | Each column is an `aggregation` of its field and the partition and order columns. |
| `lookup` | Added fields are `identity` from the reference dataset. |
| `join`, `normalize`, `denormalize` | Column lineage stops. Dataset lineage is still recorded. |

### OpenLineage and Marquez

```sh
export CDP_OPENLINEAGE_URL=http://marquez:5000/api/v1/lineage
export CDP_OPENLINEAGE_NAMESPACE=pilot        # the job namespace; default cdp
export CDP_OPENLINEAGE_API_KEY=…              # optional; sent as a bearer token
```

- **Events:** each run sends `START` once planned, then `COMPLETE` or `FAIL`. Events carry the inputs and outputs, the output's `schema` and `columnLineage` facets, `outputStatistics.rowCount`, and `errorMessage` on failure.
- **Run ids:** the OpenLineage run id is a UUID derived from the platform run id, so both events of a run share it.
- **Failures:** if the backend cannot be reached, the run continues and records a `PLAT-LINEAGE-001` warning in its evidence.

## Catalog (E7-5)

The control database keeps the catalog. Runs executed by `pipeline-cli worker` record:

- **Datasets:** connector, owner, description, tags, column classification and the latest output schema. What a document declares under `catalog` replaces the stored value; anything it leaves out is kept.
- **Run history:** every job that read or wrote a dataset, with its rows and state.
- **Lineage:** dataset-to-dataset edges, by pipeline, and column-to-column edges.

```sh
pipeline-cli catalog                                  # newest first; --search, --owner, --tag, --classification
pipeline-cli catalog --classification pii --json
pipeline-cli catalog --dataset 7                      # runs, upstream, downstream, column lineage
pipeline-cli catalog --dataset 7 --depth 3            # the lineage graph, three hops each way
```

The API serves the same documents (viewer role):

| Method | Path |
| --- | --- |
| GET | `/v1/datasets?search=&owner=&tag=&classification=&limit=` |
| GET | `/v1/datasets/{id}` |
| GET | `/v1/datasets/{id}/lineage?depth=` |
