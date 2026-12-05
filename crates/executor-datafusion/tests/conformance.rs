//! Executor conformance (E4-3): the native and `DataFusion` executors give the
//! same rows, in the same order, with the same types, on golden datasets
//! with nulls, ties, unicode, decimals and timestamps spread over several
//! batches; and the relational operators that only `DataFusion` runs match
//! golden outputs.
// Golden tables read best as one function each.
#![allow(clippy::too_many_lines)]
use data_batch::arrow::array::{
    ArrayRef, BooleanArray, Decimal128Array, Float64Array, Int64Array, RecordBatch, StringArray,
    TimestampMicrosecondArray,
};
use data_batch::arrow::compute::concat_batches;
use data_batch::arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use datafusion::arrow::util::pretty::pretty_format_batches;
use executor_datafusion::{ReferenceLoader, run, spec};
use executor_native::arrow_ops::{LeanOperator, apply_batches};
use pipeline_model::{Pipeline, Transformation};
use planner::PlannedOperator;
use serde_json::Value;
use std::sync::{Arc, Mutex};

fn schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new("name", DataType::Utf8, true),
        Field::new("dept", DataType::Utf8, true),
        Field::new("amount", DataType::Float64, true),
        Field::new("price", DataType::Decimal128(12, 2), true),
        Field::new("active", DataType::Boolean, true),
        Field::new(
            "seen",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            true,
        ),
    ]))
}

type Row = (
    i64,
    Option<&'static str>,
    Option<&'static str>,
    Option<f64>,
    Option<i128>,
    Option<bool>,
    Option<i64>,
);

const ROWS: [Row; 10] = [
    (
        1,
        Some("Zoë"),
        Some("ops"),
        Some(10.5),
        Some(1050),
        Some(true),
        Some(1_000_000),
    ),
    (
        2,
        Some("Ada"),
        Some("eng"),
        None,
        Some(-1),
        Some(false),
        Some(2_000_000),
    ),
    (3, None, Some("eng"), Some(10.5), None, None, None),
    (
        4,
        Some("Bob"),
        None,
        Some(-3.0),
        Some(0),
        Some(true),
        Some(500_000),
    ),
    (
        5,
        Some("Cy"),
        Some("ops"),
        Some(7.25),
        Some(725),
        Some(false),
        Some(3_000_000),
    ),
    (
        6,
        Some(""),
        None,
        None,
        Some(99_999),
        Some(true),
        Some(1_000_000),
    ),
    (
        7,
        Some("Éa"),
        Some("eng"),
        Some(10.5),
        Some(1050),
        Some(true),
        Some(4_000_000),
    ),
    (
        8,
        Some("Dee"),
        Some("fin"),
        Some(0.0),
        Some(1),
        None,
        Some(5_000_000),
    ),
    (
        9,
        Some("ada"),
        Some("ops"),
        Some(7.25),
        Some(725),
        Some(false),
        None,
    ),
    (
        10,
        Some("Bob"),
        Some("fin"),
        Some(100.0),
        Some(10_000),
        Some(true),
        Some(500_000),
    ),
];

/// The golden rows in three batches of uneven size.
fn input() -> Vec<RecordBatch> {
    [0..4, 4..5, 5..10]
        .into_iter()
        .map(|range| {
            let rows = &ROWS[range];
            let columns: Vec<ArrayRef> = vec![
                Arc::new(Int64Array::from_iter_values(rows.iter().map(|r| r.0))),
                Arc::new(rows.iter().map(|r| r.1).collect::<StringArray>()),
                Arc::new(rows.iter().map(|r| r.2).collect::<StringArray>()),
                Arc::new(rows.iter().map(|r| r.3).collect::<Float64Array>()),
                Arc::new(
                    rows.iter()
                        .map(|r| r.4)
                        .collect::<Decimal128Array>()
                        .with_precision_and_scale(12, 2)
                        .unwrap(),
                ),
                Arc::new(rows.iter().map(|r| r.5).collect::<BooleanArray>()),
                Arc::new(
                    rows.iter()
                        .map(|r| r.6)
                        .collect::<TimestampMicrosecondArray>(),
                ),
            ];
            RecordBatch::try_new(schema(), columns).unwrap()
        })
        .collect()
}

/// The planned operators of a list of transformations, as the planner makes them.
fn planned(transformations: &str) -> Vec<PlannedOperator> {
    let yaml = format!(
        "apiVersion: platform/v2\nkind: Pipeline\nmetadata: {{ name: c }}\nspec:\n  lifecycle: one_time\n  source: {{ connector: csv }}\n  sink: {{ connector: parquet }}\n  transformations: {transformations}\n"
    );
    let pipeline = Pipeline::parse_yaml(&yaml).unwrap();
    let ir = transformation::ir::compile_pipeline(&pipeline).unwrap();
    ir.nodes
        .into_iter()
        .filter(|n| {
            !matches!(
                n.operator,
                transformation::ir::Operator::Scan | transformation::ir::Operator::Sink
            )
        })
        .map(|n| PlannedOperator {
            node_id: n.node_id.to_string(),
            operator: n.operator,
            properties: n.properties,
            provenance: n.provenance,
        })
        .collect()
}

fn native(operators: &[PlannedOperator], batches: Vec<RecordBatch>) -> RecordBatch {
    let ops: Vec<LeanOperator> = operators
        .iter()
        .map(|p| {
            LeanOperator::from_transformation(&Transformation {
                kind: format!("{:?}", p.operator).to_lowercase(),
                arguments: p
                    .properties
                    .as_object()
                    .unwrap()
                    .clone()
                    .into_iter()
                    .collect(),
            })
            .unwrap()
        })
        .collect();
    let (schema, out) = apply_batches(&schema(), batches, &ops).unwrap();
    concat_batches(&schema, &out).unwrap()
}

fn no_references() -> Box<ReferenceLoader> {
    Box::new(|_: &Value, _: Option<&[String]>| panic!("no reference expected"))
}

fn datafusion(
    operators: &[PlannedOperator],
    batches: Vec<RecordBatch>,
    loader: &ReferenceLoader,
) -> Result<RecordBatch, platform_core::Diagnostic> {
    let steps = spec::steps(operators)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap();
    let (schema, out) = runtime.block_on(run(&steps, schema(), batches, loader))?;
    Ok(concat_batches(&schema, &out).unwrap())
}

/// Same column names, types and values, in the same order.
fn assert_same(case: &str, native: &RecordBatch, datafusion: &RecordBatch) {
    let shape = |b: &RecordBatch| -> Vec<(String, DataType)> {
        b.schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.data_type().clone()))
            .collect()
    };
    assert_eq!(shape(native), shape(datafusion), "{case}: columns");
    assert_eq!(native.num_rows(), datafusion.num_rows(), "{case}: rows");
    for (i, (a, b)) in native
        .columns()
        .iter()
        .zip(datafusion.columns())
        .enumerate()
    {
        assert_eq!(
            a.to_data(),
            b.to_data(),
            "{case}: column {}\nnative:\n{}\ndatafusion:\n{}",
            native.schema().field(i).name(),
            pretty_format_batches(std::slice::from_ref(native)).unwrap(),
            pretty_format_batches(std::slice::from_ref(datafusion)).unwrap()
        );
    }
}

#[test]
fn native_and_datafusion_agree_on_shared_operators() {
    let cases = [
        (
            "sort numbers asc: nulls last, ties stable",
            "[{ type: sort, field: amount }]",
        ),
        (
            "sort numbers desc: nulls first, ties stable",
            "[{ type: sort, field: amount, order: desc }]",
        ),
        ("sort text", "[{ type: sort, field: name }]"),
        (
            "sort timestamps desc",
            "[{ type: sort, field: seen, order: desc }]",
        ),
        ("sort decimals", "[{ type: sort, field: price }]"),
        (
            "deduplicate with a null key",
            "[{ type: deduplicate, keys: [dept] }]",
        ),
        (
            "deduplicate on two keys",
            "[{ type: deduplicate, keys: [dept, active] }]",
        ),
        (
            "filter, derive, then sort",
            "[{ type: filter, expression: \"amount > 0 or amount is null\" }, { type: derive, fields: { doubled: \"amount * 2\", label: \"upper(coalesce(name, '?'))\" } }, { type: sort, field: label }]",
        ),
        (
            "project and cast, then deduplicate",
            "[{ type: project, mapping: { key: id, team: dept } }, { type: cast, field: key, to: string }, { type: deduplicate, keys: [team] }]",
        ),
        (
            "sort, deduplicate, then sort again",
            "[{ type: sort, field: seen }, { type: deduplicate, keys: [name] }, { type: sort, field: id, order: desc }]",
        ),
        (
            "quality warning passes rows through",
            "[{ type: quality, rules: [{ name: positive, check: \"amount > 0\", on_fail: warn }] }, { type: sort, field: id }]",
        ),
    ];
    let loader = no_references();
    for (case, transformations) in cases {
        let operators = planned(transformations);
        let expected = native(&operators, input());
        let actual = datafusion(&operators, input(), loader.as_ref())
            .unwrap_or_else(|e| panic!("{case}: {e}"));
        assert_same(case, &expected, &actual);
    }
}

fn golden(transformations: &str, loader: &ReferenceLoader) -> String {
    let batch = datafusion(&planned(transformations), input(), loader).unwrap();
    pretty_format_batches(&[batch]).unwrap().to_string()
}

fn table(lines: &[&str]) -> String {
    lines.join("\n")
}

/// A reference dataset: departments with a head count, and a duplicate-free key.
fn departments() -> RecordBatch {
    RecordBatch::try_new(
        Arc::new(Schema::new(vec![
            Field::new("dept", DataType::Utf8, true),
            Field::new("title", DataType::Utf8, true),
            Field::new("name", DataType::Utf8, true),
        ])),
        vec![
            Arc::new(StringArray::from(vec![
                Some("eng"),
                Some("ops"),
                Some("hr"),
            ])),
            Arc::new(StringArray::from(vec![
                Some("Engineering"),
                Some("Operations"),
                Some("People"),
            ])),
            Arc::new(StringArray::from(vec![Some("E"), Some("O"), Some("P")])),
        ],
    )
    .unwrap()
}

fn loader(requests: Arc<Mutex<Vec<Option<Vec<String>>>>>) -> Box<ReferenceLoader> {
    Box::new(move |with: &Value, columns: Option<&[String]>| {
        assert_eq!(with["connector"], "parquet");
        requests
            .lock()
            .unwrap()
            .push(columns.map(<[String]>::to_vec));
        let batch = departments();
        Ok(vec![match columns {
            Some(columns) => {
                let indices: Vec<usize> = columns
                    .iter()
                    .map(|c| batch.schema().index_of(c).unwrap())
                    .collect();
                batch.project(&indices).unwrap()
            }
            None => batch,
        }])
    })
}

#[test]
fn joins_and_lookups_match_golden_output() {
    let requests = Arc::new(Mutex::new(Vec::new()));
    let loader = loader(requests.clone());
    let with = "with: { connector: parquet, config: { path: depts.parquet } }";
    let left = golden(
        &format!(
            "[{{ type: project, mapping: {{ id: id, name: name, dept: dept }} }}, {{ type: join, {with}, on: [dept], how: left }}]"
        ),
        loader.as_ref(),
    );
    assert_eq!(
        left,
        table(&[
            "+------+----+------+-------------+------------+",
            "| dept | id | name | title       | right_name |",
            "+------+----+------+-------------+------------+",
            "| ops  | 1  | Zoë  | Operations  | O          |",
            "| eng  | 2  | Ada  | Engineering | E          |",
            "| eng  | 3  |      | Engineering | E          |",
            "|      | 4  | Bob  |             |            |",
            "| ops  | 5  | Cy   | Operations  | O          |",
            "|      | 6  |      |             |            |",
            "| eng  | 7  | Éa   | Engineering | E          |",
            "| fin  | 8  | Dee  |             |            |",
            "| ops  | 9  | ada  | Operations  | O          |",
            "| fin  | 10 | Bob  |             |            |",
            "+------+----+------+-------------+------------+",
        ]),
        "left join keeps left order; clashing right columns take the prefix; null keys never match"
    );
    let full = golden(
        &format!(
            "[{{ type: project, mapping: {{ id: id, dept: dept }} }}, {{ type: deduplicate, keys: [dept] }}, {{ type: join, {with}, on: [dept], how: full }}]"
        ),
        loader.as_ref(),
    );
    assert_eq!(
        full,
        table(&[
            "+------+----+-------------+------+",
            "| dept | id | title       | name |",
            "+------+----+-------------+------+",
            "| ops  | 1  | Operations  | O    |",
            "| eng  | 2  | Engineering | E    |",
            "|      | 4  |             |      |",
            "| fin  | 8  |             |      |",
            "| hr   |    | People      | P    |",
            "+------+----+-------------+------+",
        ]),
        "a full join fills the key from the right and puts right-only rows last"
    );
    let anti = golden(
        &format!(
            "[{{ type: join, {with}, on: {{ dept: dept }}, how: anti }}, {{ type: project, mapping: {{ id: id }} }}]"
        ),
        loader.as_ref(),
    );
    assert_eq!(
        anti,
        table(&[
            "+----+", "| id |", "+----+", "| 4  |", "| 6  |", "| 8  |", "| 10 |", "+----+"
        ])
    );
    let looked_up = golden(
        &format!(
            "[{{ type: lookup, {with}, key: dept, fields: {{ department: title }}, on_missing: drop }}, {{ type: project, mapping: {{ id: id, department: department }} }}]"
        ),
        loader.as_ref(),
    );
    assert_eq!(
        looked_up,
        table(&[
            "+-------------+----+",
            "| department  | id |",
            "+-------------+----+",
            "| Operations  | 1  |",
            "| Engineering | 2  |",
            "| Engineering | 3  |",
            "| Operations  | 5  |",
            "| Engineering | 7  |",
            "| Operations  | 9  |",
            "+-------------+----+",
        ])
    );
    assert_eq!(
        requests.lock().unwrap().last().cloned().flatten(),
        Some(vec!["dept".to_owned(), "title".to_owned()]),
        "a lookup reads only the key and the fields it adds"
    );
    let missing = datafusion(
        &planned(&format!(
            "[{{ type: lookup, {with}, key: dept, fields: [title], on_missing: fail }}]"
        )),
        input(),
        loader.as_ref(),
    )
    .unwrap_err();
    assert_eq!(missing.code, "PLAT-EXEC-004");
    assert!(
        missing.message.starts_with("4 row(s) have no match"),
        "{}",
        missing.message
    );
}

#[test]
fn aggregates_and_windows_match_golden_output() {
    let loader = no_references();
    let grouped = golden(
        "[{ type: aggregate, group_by: [dept], measures: [{ name: rows, function: count }, { name: amounts, function: count, field: amount }, { name: total, function: sum, field: price }, { name: average, function: avg, field: amount }, { name: first_name, function: first, field: name }, { name: distinct_amounts, function: count_distinct, field: amount }] }]",
        loader.as_ref(),
    );
    assert_eq!(
        grouped,
        table(&[
            "+------+------+---------+--------+-------------------+------------+------------------+",
            "| dept | rows | amounts | total  | average           | first_name | distinct_amounts |",
            "+------+------+---------+--------+-------------------+------------+------------------+",
            "| eng  | 3    | 2       | 10.49  | 10.5              | Ada        | 1                |",
            "| fin  | 2    | 2       | 100.01 | 50.0              | Dee        | 2                |",
            "| ops  | 3    | 3       | 25.00  | 8.333333333333334 | Zoë        | 2                |",
            "|      | 2    | 1       | 999.99 | -3.0              | Bob        | 1                |",
            "+------+------+---------+--------+-------------------+------------+------------------+",
        ]),
        "groups in key order, null group last"
    );
    let windowed = golden(
        "[{ type: window, partition_by: [dept], order_by: [{ field: amount, order: desc }], columns: { n: { function: row_number }, r: { function: rank }, previous: { function: lag, field: id }, running: { function: sum, field: amount }, top: { function: first_value, field: name } } }, { type: project, mapping: { id: id, dept: dept, amount: amount, n: n, r: r, previous: previous, running: running, top: top } }]",
        loader.as_ref(),
    );
    assert_eq!(
        windowed,
        table(&[
            "+--------+------+----+---+----------+---+---------+-----+",
            "| amount | dept | id | n | previous | r | running | top |",
            "+--------+------+----+---+----------+---+---------+-----+",
            "| 10.5   | ops  | 1  | 1 |          | 1 | 10.5    | Zoë |",
            "|        | eng  | 2  | 1 |          | 1 |         | Ada |",
            "| 10.5   | eng  | 3  | 2 | 2        | 2 | 10.5    | Ada |",
            "| -3.0   |      | 4  | 2 | 6        | 2 | -3.0    |     |",
            "| 7.25   | ops  | 5  | 2 | 1        | 2 | 17.75   | Zoë |",
            "|        |      | 6  | 1 |          | 1 |         |     |",
            "| 10.5   | eng  | 7  | 3 | 3        | 2 | 21.0    | Ada |",
            "| 0.0    | fin  | 8  | 2 | 10       | 2 | 100.0   | Bob |",
            "| 7.25   | ops  | 9  | 3 | 5        | 2 | 25.0    | Zoë |",
            "| 100.0  | fin  | 10 | 1 |          | 1 | 100.0   | Bob |",
            "+--------+------+----+---+----------+---+---------+-----+",
        ]),
        "descending puts nulls first; rank shares ties; running sums go row by row; rows keep input order"
    );
}

#[test]
fn normalize_and_denormalize_match_golden_output() {
    let loader = no_references();
    let long = golden(
        "[{ type: filter, expression: \"id <= 3\" }, { type: project, mapping: { id: id, a: amount, b: amount } }, { type: normalize, columns: [a, b], name: metric, value: v }]",
        loader.as_ref(),
    );
    assert_eq!(
        long,
        table(&[
            "+----+--------+------+",
            "| id | metric | v    |",
            "+----+--------+------+",
            "| 1  | a      | 10.5 |",
            "| 1  | b      | 10.5 |",
            "| 3  | a      | 10.5 |",
            "| 3  | b      | 10.5 |",
            "+----+--------+------+",
        ]),
        "rows in input order, then column order; null values dropped"
    );
    let wide = golden(
        "[{ type: denormalize, group_by: [dept], name: active, value: amount, columns: [\"true\", \"false\"], function: sum }]",
        loader.as_ref(),
    );
    assert_eq!(
        wide,
        table(&[
            "+------+-------+-------+",
            "| dept | true  | false |",
            "+------+-------+-------+",
            "| eng  | 10.5  |       |",
            "| fin  | 100.0 |       |",
            "| ops  | 10.5  | 14.5  |",
            "|      | -3.0  |       |",
            "+------+-------+-------+",
        ])
    );
}

#[test]
fn malformed_relational_operators_name_their_argument() {
    let error = spec::steps(&planned("[{ type: aggregate, group_by: [dept] }]"))
        .err()
        .unwrap();
    assert_eq!(error.code, "PLAT-EXEC-002");
    assert!(
        error.message.starts_with("aggregate.measures:"),
        "{}",
        error.message
    );
    assert_eq!(error.path.as_deref(), Some("spec.transformations[0]"));
    let error = spec::steps(&planned("[{ type: join, on: [id] }]"))
        .err()
        .unwrap();
    assert!(error.message.contains("connector"), "{}", error.message);
}

#[test]
fn sorts_and_aggregates_spill_beyond_the_memory_limit() {
    // Two million rows (about 60 MB) through a 32 MiB pool.
    let rows: i64 = 2_000_000;
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let batches: Vec<RecordBatch> = (0..rows)
        .step_by(8192)
        .map(|start| {
            let end = (start + 8192).min(rows);
            let keys: Int64Array = (start..end).map(|i| (i * 7_919) % rows).collect();
            let payload: StringArray = (start..end)
                .map(|i| Some(format!("payload-{i:012}")))
                .collect();
            RecordBatch::try_new(schema.clone(), vec![Arc::new(keys), Arc::new(payload)]).unwrap()
        })
        .collect();
    let operators = planned(
        "[{ type: sort, field: key, order: desc }, { type: aggregate, group_by: [key], measures: [{ name: n, function: count }] }]",
    );
    let steps = spec::steps(&operators).unwrap();
    let loader = no_references();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .build()
        .unwrap();
    let (_, out) = runtime
        .block_on(executor_datafusion::run_with_memory(
            &steps,
            schema,
            batches,
            loader.as_ref(),
            32 << 20,
        ))
        .unwrap();
    let total: usize = out.iter().map(RecordBatch::num_rows).sum();
    assert_eq!(total, 2_000_000, "every key is distinct, so one group each");
    let first = out[0]
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap();
    assert_eq!(first.value(0), 0, "groups come in key order");
}

#[test]
fn a_plan_without_operators_passes_rows_through() {
    let rows = input();
    let expected = concat_batches(&schema(), &rows).unwrap();
    let out = datafusion(&planned("[]"), rows, no_references().as_ref()).unwrap();
    assert_same("no operators", &expected, &out);
}
