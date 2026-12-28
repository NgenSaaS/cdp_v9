//! The metadata catalog (E7-5) and lineage store (E7-4).
//!
//! Each run a worker completes records the datasets it read and wrote:
//! their identity (namespace and name, as in `OpenLineage`), owner,
//! description, tags, column classification and output schema, the rows
//! moved, and which input columns each output column came from. The
//! catalog answers what exists, who owns it, what it holds, which runs
//! touched it, and what is upstream and downstream of it.
use crate::{Control, db_error};
use chrono::{DateTime, Utc};
use platform_core::Diagnostic;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

/// A dataset's identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct DatasetId {
    pub namespace: String,
    pub name: String,
}

/// A column of a schema.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Field {
    pub name: String,
    #[serde(rename = "type")]
    pub data_type: String,
}

/// An input column an output column came from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InputField {
    #[serde(flatten)]
    pub dataset: DatasetId,
    pub column: String,
}

/// One output column's lineage.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnFacts {
    pub column: String,
    pub inputs: Vec<InputField>,
    /// `identity`, `transformation` or `aggregation`.
    pub derivation: String,
}

/// What a run knows about one dataset it read or wrote.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatasetFacts {
    pub namespace: String,
    pub name: String,
    pub connector: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub classification: BTreeMap<String, Vec<String>>,
    /// Outputs: the columns written.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<Vec<Field>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    /// Outputs: column lineage, when the steps allow it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns: Option<Vec<ColumnFacts>>,
    /// Outputs: nulls written per column, for anomaly detection (E38-5).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub nulls: Option<BTreeMap<String, u64>>,
}

impl DatasetFacts {
    #[must_use]
    pub fn id(&self) -> DatasetId {
        DatasetId {
            namespace: self.namespace.clone(),
            name: self.name.clone(),
        }
    }
}

/// The datasets of one run.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RunLineage {
    pub inputs: Vec<DatasetFacts>,
    pub outputs: Vec<DatasetFacts>,
}

/// A catalogued dataset.
#[derive(Clone, Debug, Serialize)]
pub struct Dataset {
    pub id: i64,
    pub namespace: String,
    pub name: String,
    pub connector: Option<String>,
    pub owner: Option<String>,
    pub description: Option<String>,
    pub tags: Vec<String>,
    pub classification: Value,
    pub schema: Option<Value>,
    pub first_seen: DateTime<Utc>,
    pub last_seen: DateTime<Utc>,
}

/// A run that read or wrote a dataset.
#[derive(Clone, Debug, Serialize)]
pub struct DatasetRun {
    pub job_id: i64,
    pub pipeline: String,
    pub role: String,
    pub rows: Option<i64>,
    pub at: DateTime<Utc>,
    pub state: String,
    pub run_id: Option<String>,
}

/// A dataset-to-dataset edge, through a pipeline.
#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Edge {
    pub input: i64,
    pub output: i64,
    pub pipeline: String,
}

/// An output column's inputs.
#[derive(Clone, Debug, Serialize)]
pub struct ColumnEdge {
    pub column: String,
    pub input_dataset: i64,
    pub input_column: String,
    pub derivation: String,
    pub pipeline: String,
}

/// Catalog filters.
#[derive(Clone, Debug, Default)]
pub struct DatasetQuery {
    /// Part of the namespace, name or description, any case.
    pub search: Option<String>,
    pub owner: Option<String>,
    pub tag: Option<String>,
    /// Datasets with at least one column so classified.
    pub classification: Option<String>,
    /// Only datasets that a run of a pipeline in this workspace read or wrote.
    pub workspace: Option<String>,
    pub limit: i64,
}

/// A part of the lineage graph around a dataset.
#[derive(Clone, Debug, Serialize)]
pub struct Graph {
    pub datasets: Vec<Dataset>,
    pub edges: Vec<Edge>,
}

const DATASET_COLUMNS: &str = "id, namespace, name, connector, owner, description, tags, \
     classification, schema, first_seen, last_seen";

fn dataset(row: &postgres::Row) -> Dataset {
    Dataset {
        id: row.get(0),
        namespace: row.get(1),
        name: row.get(2),
        connector: row.get(3),
        owner: row.get(4),
        description: row.get(5),
        tags: row.get(6),
        classification: row.get(7),
        schema: row.get(8),
        first_seen: row.get(9),
        last_seen: row.get(10),
    }
}

fn upsert(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    facts: &DatasetFacts,
) -> Result<i64, Diagnostic> {
    let tags = (!facts.tags.is_empty()).then_some(&facts.tags);
    let classification = (!facts.classification.is_empty())
        .then(|| serde_json::to_value(&facts.classification).unwrap_or_default());
    let schema = facts
        .schema
        .as_ref()
        .map(|s| serde_json::to_value(s).unwrap_or_default());
    // A schema that differs from the last one seen is a change to review (E31-2).
    let before: Option<Value> = tx
        .query_opt(
            &format!("SELECT schema FROM {s}.datasets WHERE namespace = $1 AND name = $2"),
            &[&facts.namespace, &facts.name],
        )
        .map_err(|e| db_error("catalog", &e))?
        .and_then(|r| r.get(0));
    // What the document declares wins; what it leaves out is kept.
    let row = tx
        .query_one(
            &format!(
                "INSERT INTO {s}.datasets AS d
                     (namespace, name, connector, owner, description, tags, classification, schema)
                 VALUES ($1, $2, $3, $4, $5, coalesce($6::text[], '{{}}'), coalesce($7::jsonb, '{{}}'), $8::jsonb)
                 ON CONFLICT (namespace, name) DO UPDATE SET
                     connector = $3,
                     owner = coalesce($4, d.owner),
                     description = coalesce($5, d.description),
                     tags = coalesce($6::text[], d.tags),
                     classification = coalesce($7::jsonb, d.classification),
                     schema = coalesce($8::jsonb, d.schema),
                     last_seen = now()
                 RETURNING id"
            ),
            &[
                &facts.namespace,
                &facts.name,
                &facts.connector,
                &facts.owner,
                &facts.description,
                &tags,
                &classification,
                &schema,
            ],
        )
        .map_err(|e| db_error("catalog", &e))?;
    let id: i64 = row.get(0);
    if let (Some(old), Some(new)) = (before.and_then(fields), facts.schema.as_ref()) {
        for (kind, column, from, to) in schema_drift(&old, new) {
            tx.execute(
                &format!(
                    "INSERT INTO {s}.schema_changes (dataset_id, kind, column_name, from_type, to_type)
                     VALUES ($1, $2, $3, $4, $5)"
                ),
                &[&id, &kind, &column, &from, &to],
            )
            .map_err(|e| db_error("catalog", &e))?;
        }
    }
    Ok(id)
}

fn fields(v: Value) -> Option<Vec<Field>> {
    serde_json::from_value(v).ok()
}

/// One change to a schema: kind, column, old type, new type.
type Drift = (&'static str, String, Option<String>, Option<String>);

/// What changed between two schemas: columns added, dropped or retyped.
#[must_use]
pub fn schema_drift(old: &[Field], new: &[Field]) -> Vec<Drift> {
    let mut out = Vec::new();
    for f in new {
        match old.iter().find(|o| o.name == f.name) {
            None => out.push(("added", f.name.clone(), None, Some(f.data_type.clone()))),
            Some(o) if o.data_type != f.data_type => out.push((
                "retyped",
                f.name.clone(),
                Some(o.data_type.clone()),
                Some(f.data_type.clone()),
            )),
            Some(_) => {}
        }
    }
    for o in old {
        if !new.iter().any(|f| f.name == o.name) {
            out.push(("dropped", o.name.clone(), Some(o.data_type.clone()), None));
        }
    }
    out
}

fn record_columns(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    output: i64,
    pipeline: &str,
    columns: &[ColumnFacts],
    ids: &BTreeMap<DatasetId, i64>,
) -> Result<(), Diagnostic> {
    tx.execute(
        &format!("DELETE FROM {s}.column_lineage WHERE output_id = $1 AND pipeline = $2"),
        &[&output, &pipeline],
    )
    .map_err(|e| db_error("catalog", &e))?;
    for column in columns {
        for input in &column.inputs {
            let Some(input_id) = ids.get(&input.dataset) else {
                continue;
            };
            tx.execute(
                &format!(
                    "INSERT INTO {s}.column_lineage
                         (output_id, output_column, input_id, input_column, derivation, pipeline)
                     VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING"
                ),
                &[
                    &output,
                    &column.column,
                    input_id,
                    &input.column,
                    &column.derivation,
                    &pipeline,
                ],
            )
            .map_err(|e| db_error("catalog", &e))?;
        }
    }
    Ok(())
}

/// Records a job's datasets and lineage, in the caller's transaction.
pub(crate) fn record(
    tx: &mut postgres::Transaction<'_>,
    s: &str,
    job: i64,
    pipeline: &str,
    lineage: &RunLineage,
) -> Result<(), Diagnostic> {
    let mut ids = BTreeMap::new();
    for (role, list) in [("input", &lineage.inputs), ("output", &lineage.outputs)] {
        for facts in list {
            let id = upsert(tx, s, facts)?;
            ids.insert(facts.id(), id);
            let rows = facts.rows.map(|r| i64::try_from(r).unwrap_or(i64::MAX));
            let nulls = facts
                .nulls
                .as_ref()
                .and_then(|n| serde_json::to_value(n).ok());
            tx.execute(
                &format!(
                    "INSERT INTO {s}.dataset_runs (dataset_id, job_id, pipeline, role, rows, nulls)
                     VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT DO NOTHING"
                ),
                &[&id, &job, &pipeline, &role, &rows, &nulls],
            )
            .map_err(|e| db_error("catalog", &e))?;
        }
    }
    for output in &lineage.outputs {
        let output_id = ids[&output.id()];
        for input in &lineage.inputs {
            tx.execute(
                &format!(
                    "INSERT INTO {s}.dataset_lineage (input_id, output_id, pipeline, last_job)
                     VALUES ($1, $2, $3, $4)
                     ON CONFLICT (input_id, output_id, pipeline)
                     DO UPDATE SET last_job = $4, updated_at = now()"
                ),
                &[&ids[&input.id()], &output_id, &pipeline, &job],
            )
            .map_err(|e| db_error("catalog", &e))?;
        }
        if let Some(columns) = &output.columns {
            record_columns(tx, s, output_id, pipeline, columns, &ids)?;
        }
    }
    Ok(())
}

impl Control {
    /// Catalogued datasets, most recently seen first.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn datasets(&mut self, query: &DatasetQuery) -> Result<Vec<Dataset>, Diagnostic> {
        let s = self.s().to_owned();
        let search = query.search.as_ref().map(|t| {
            format!(
                "%{}%",
                t.replace('\\', "\\\\")
                    .replace('%', "\\%")
                    .replace('_', "\\_")
            )
        });
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {DATASET_COLUMNS} FROM {s}.datasets
                     WHERE ($1::text IS NULL OR namespace ILIKE $1 OR name ILIKE $1
                            OR coalesce(description, '') ILIKE $1)
                       AND ($2::text IS NULL OR owner = $2)
                       AND ($3::text IS NULL OR $3 = ANY (tags))
                       AND ($4::text IS NULL OR EXISTS (
                           SELECT 1 FROM jsonb_each(classification) c
                           WHERE c.value ? $4))
                       AND ($6::text IS NULL OR EXISTS (
                           SELECT 1 FROM {s}.dataset_runs dr
                           JOIN {s}.pipelines p ON p.name = dr.pipeline
                           WHERE dr.dataset_id = {s}.datasets.id AND p.workspace = $6))
                     ORDER BY last_seen DESC, id DESC LIMIT $5"
                ),
                &[
                    &search,
                    &query.owner,
                    &query.tag,
                    &query.classification,
                    &query.limit.max(1),
                    &query.workspace,
                ],
            )
            .map_err(|e| db_error("catalog", &e))?;
        Ok(rows.iter().map(dataset).collect())
    }

    /// Whether a run of a pipeline in `workspace` read or wrote the dataset.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn dataset_in_workspace(&mut self, id: i64, workspace: &str) -> Result<bool, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .query_one(
                &format!(
                    "SELECT EXISTS (SELECT 1 FROM {s}.dataset_runs dr
                                    JOIN {s}.pipelines p ON p.name = dr.pipeline
                                    WHERE dr.dataset_id = $1 AND p.workspace = $2)"
                ),
                &[&id, &workspace],
            )
            .map(|row| row.get(0))
            .map_err(|e| db_error("catalog", &e))
    }

    /// One dataset.
    ///
    /// # Errors
    /// Returns `PLAT-CTL-005` when there is no such dataset.
    pub fn dataset(&mut self, id: i64) -> Result<Dataset, Diagnostic> {
        let s = self.s().to_owned();
        self.client
            .query_opt(
                &format!("SELECT {DATASET_COLUMNS} FROM {s}.datasets WHERE id = $1"),
                &[&id],
            )
            .map_err(|e| db_error("catalog", &e))?
            .map(|row| dataset(&row))
            .ok_or_else(|| {
                Diagnostic::invalid("dataset", format!("there is no dataset {id}"))
                    .with_code("PLAT-CTL-005")
            })
    }

    /// The runs that read or wrote a dataset, newest first.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn dataset_runs(&mut self, id: i64, limit: i64) -> Result<Vec<DatasetRun>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT r.job_id, r.pipeline, r.role, r.rows, r.at, j.state, j.run_id
                     FROM {s}.dataset_runs r JOIN {s}.jobs j ON j.id = r.job_id
                     WHERE r.dataset_id = $1 ORDER BY r.at DESC, r.job_id DESC LIMIT $2"
                ),
                &[&id, &limit.max(1)],
            )
            .map_err(|e| db_error("catalog", &e))?;
        Ok(rows
            .iter()
            .map(|row| DatasetRun {
                job_id: row.get(0),
                pipeline: row.get(1),
                role: row.get(2),
                rows: row.get(3),
                at: row.get(4),
                state: row.get(5),
                run_id: row.get(6),
            })
            .collect())
    }

    /// Where an output dataset's columns came from.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn column_lineage(&mut self, id: i64) -> Result<Vec<ColumnEdge>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT output_column, input_id, input_column, derivation, pipeline
                     FROM {s}.column_lineage WHERE output_id = $1
                     ORDER BY output_column, input_id, input_column"
                ),
                &[&id],
            )
            .map_err(|e| db_error("catalog", &e))?;
        Ok(rows
            .iter()
            .map(|row| ColumnEdge {
                column: row.get(0),
                input_dataset: row.get(1),
                input_column: row.get(2),
                derivation: row.get(3),
                pipeline: row.get(4),
            })
            .collect())
    }

    /// The datasets one pipeline reads and writes: its own edges and the
    /// datasets they join (E13-2).
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn pipeline_lineage(&mut self, pipeline: &str) -> Result<Graph, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT DISTINCT input_id, output_id, pipeline FROM {s}.dataset_lineage
                     WHERE pipeline = $1 ORDER BY 1, 2, 3"
                ),
                &[&pipeline],
            )
            .map_err(|e| db_error("lineage", &e))?;
        let edges: Vec<Edge> = rows
            .iter()
            .map(|row| Edge {
                input: row.get(0),
                output: row.get(1),
                pipeline: row.get(2),
            })
            .collect();
        let mut ids: Vec<i64> = edges.iter().flat_map(|e| [e.input, e.output]).collect();
        ids.sort_unstable();
        ids.dedup();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {DATASET_COLUMNS} FROM {s}.datasets WHERE id = ANY ($1) ORDER BY id"
                ),
                &[&ids],
            )
            .map_err(|e| db_error("lineage", &e))?;
        Ok(Graph {
            datasets: rows.iter().map(dataset).collect(),
            edges,
        })
    }

    /// The lineage graph up to `depth` hops upstream and downstream.
    ///
    /// # Errors
    /// Returns `PLAT-CTL-005` when there is no such dataset.
    pub fn lineage(&mut self, id: i64, depth: i32) -> Result<Graph, Diagnostic> {
        self.dataset(id)?;
        let s = self.s().to_owned();
        let depth = depth.clamp(1, 20);
        let rows = self
            .client
            .query(
                &format!(
                    "WITH RECURSIVE
                       up(id, hops) AS (
                         SELECT $1::int8, 0
                         UNION SELECT l.input_id, up.hops + 1
                         FROM {s}.dataset_lineage l JOIN up ON l.output_id = up.id
                         WHERE up.hops < $2),
                       down(id, hops) AS (
                         SELECT $1::int8, 0
                         UNION SELECT l.output_id, down.hops + 1
                         FROM {s}.dataset_lineage l JOIN down ON l.input_id = down.id
                         WHERE down.hops < $2),
                       reached AS (SELECT id FROM up UNION SELECT id FROM down)
                     SELECT l.input_id, l.output_id, l.pipeline FROM {s}.dataset_lineage l
                     WHERE l.input_id IN (SELECT id FROM reached)
                       AND l.output_id IN (SELECT id FROM reached)
                     ORDER BY 1, 2, 3"
                ),
                &[&id, &depth],
            )
            .map_err(|e| db_error("lineage", &e))?;
        let edges: Vec<Edge> = rows
            .iter()
            .map(|row| Edge {
                input: row.get(0),
                output: row.get(1),
                pipeline: row.get(2),
            })
            .collect();
        let mut ids: Vec<i64> = edges.iter().flat_map(|e| [e.input, e.output]).collect();
        ids.push(id);
        ids.sort_unstable();
        ids.dedup();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT {DATASET_COLUMNS} FROM {s}.datasets WHERE id = ANY ($1) ORDER BY id"
                ),
                &[&ids],
            )
            .map_err(|e| db_error("lineage", &e))?;
        Ok(Graph {
            datasets: rows.iter().map(dataset).collect(),
            edges,
        })
    }
}

impl Control {
    /// Schema changes on catalogued datasets, newest first; the dismissed ones only on request.
    ///
    /// # Errors
    /// Returns a database diagnostic.
    pub fn schema_changes(&mut self, include_dismissed: bool) -> Result<Vec<Value>, Diagnostic> {
        let s = self.s().to_owned();
        let rows = self
            .client
            .query(
                &format!(
                    "SELECT c.id, c.dataset_id, d.namespace, d.name, c.kind, c.column_name,
                            c.from_type, c.to_type, c.seen_at, c.dismissed_by, c.dismissed_at
                     FROM {s}.schema_changes c JOIN {s}.datasets d ON d.id = c.dataset_id
                     WHERE $1 OR c.dismissed_at IS NULL
                     ORDER BY c.seen_at DESC, c.id DESC LIMIT 200"
                ),
                &[&include_dismissed],
            )
            .map_err(|e| db_error("catalog", &e))?;
        Ok(rows
            .iter()
            .map(|r| {
                let seen: DateTime<Utc> = r.get(8);
                let at: Option<DateTime<Utc>> = r.get(10);
                serde_json::json!({
                    "id": r.get::<_, i64>(0), "dataset_id": r.get::<_, i64>(1),
                    "dataset": format!("{}/{}", r.get::<_, String>(2), r.get::<_, String>(3)),
                    "kind": r.get::<_, String>(4), "column": r.get::<_, String>(5),
                    "from": r.get::<_, Option<String>>(6), "to": r.get::<_, Option<String>>(7),
                    "seen_at": seen.to_rfc3339(),
                    "dismissed_by": r.get::<_, Option<String>>(9),
                    "dismissed_at": at.map(|t| t.to_rfc3339()),
                })
            })
            .collect())
    }

    /// Marks a schema change as reviewed.
    ///
    /// # Errors
    /// `PLAT-CAT-002` when there is no open change with that id.
    pub fn dismiss_schema_change(&mut self, id: i64, by: &str) -> Result<(), Diagnostic> {
        let s = self.s().to_owned();
        let n = self
            .client
            .execute(
                &format!(
                    "UPDATE {s}.schema_changes SET dismissed_by = $2, dismissed_at = now()
                     WHERE id = $1 AND dismissed_at IS NULL"
                ),
                &[&id, &by],
            )
            .map_err(|e| db_error("catalog", &e))?;
        if n == 0 {
            return Err(
                Diagnostic::invalid("id", "an open schema change").with_code("PLAT-CAT-002")
            );
        }
        Ok(())
    }
}
