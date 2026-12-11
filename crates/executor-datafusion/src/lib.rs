//! The `DataFusion` executor (E4-1, ADR-0006): relational operators (join,
//! lookup, aggregate, window, normalize, denormalize, sort, deduplicate)
//! run on Apache `DataFusion`; row-level operators (filter, project, derive,
//! cast, quality) run on the shared native operators, so an expression means
//! the same thing on every executor.
//!
//! Output order is defined, not left to the engine: every input carries an
//! ordinal, and each operator restores a documented order (see [`spec`]).
//! The conformance suite compares this executor with the native one on the
//! operators both run (`tests/conformance.rs`).
//!
//! Join and lookup reference datasets are read through the platform's
//! connectors by a [`ReferenceLoader`] that the runner supplies, with the
//! columns an operator needs pushed down to the source (E4-2).
pub mod spec;
mod spool;

pub use spool::SpoolReader;

use data_batch::arrow::array::{ArrayRef, RecordBatch, UInt64Array};
use data_batch::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::MemTable;
use datafusion::common::ScalarValue;
use datafusion::execution::disk_manager::{DiskManagerBuilder, DiskManagerMode};
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::options::ArrowReadOptions;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::functions_aggregate::expr_fn as agg;
use datafusion::functions_window::expr_fn as win;
use datafusion::logical_expr::expr::WindowFunction;
use datafusion::logical_expr::{
    ExprFunctionExt, JoinType, SortExpr, WindowFrame, WindowFrameBound, WindowFrameUnits,
};
use datafusion::prelude::{
    DataFrame, Expr, SessionConfig, SessionContext, cast, coalesce, ident, lit,
};
use executor_native::arrow_ops::{LeanOperator, StreamingTransform, output_schema};
use executor_native::quality::QualityStep;
use futures::StreamExt;
use planner::{ExecutorKind, PhysicalPlan};
use platform_core::Diagnostic;
use serde_json::Value;
use spec::{
    AggregateSpec, DenormalizeSpec, Function, JoinHow, JoinSpec, LookupSpec, Missing,
    NormalizeSpec, Step, WindowSpec,
};
use std::collections::HashSet;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use spool::{ORDINAL, SpoolDir, SpoolWriter};
const RIGHT_ORDINAL: &str = "__cdp_right_ordinal";
const HIT: &str = "__cdp_hit";

/// Reads a join or lookup reference (`with: {connector, config}`), with the
/// columns the operator needs (`None`: all of them).
pub type ReferenceLoader =
    dyn Fn(&Value, Option<&[String]>) -> Result<Vec<RecordBatch>, Diagnostic> + Send + Sync;

pub(crate) fn exec_error(message: impl Into<String>) -> Diagnostic {
    Diagnostic::invalid("execution", message).with_code("PLAT-EXEC-003")
}

fn df_error(what: &str, error: &datafusion::error::DataFusionError) -> Diagnostic {
    exec_error(format!(
        "{what}: {}",
        platform_core::redact(&error.to_string())
    ))
}

/// Spools the input to disk, then runs the plan on `DataFusion` at
/// [`Self::finish`]. Memory is bounded by the pool (`CDP_DATAFUSION_MEMORY_MB`,
/// default 2048); sorts, aggregates and windows spill beyond it.
pub struct DataFusionTransform {
    steps: Vec<Step>,
    quality: Vec<QualityStep>,
    loader: Arc<ReferenceLoader>,
    spool: Option<(Arc<SpoolDir>, SpoolWriter)>,
    memory: usize,
}

/// Output batches, read back from disk as the sink takes them.
pub type Output = Box<dyn Iterator<Item = Result<RecordBatch, Diagnostic>> + Send>;

impl DataFusionTransform {
    /// Builds the executor for a plan made for `DataFusion`.
    ///
    /// # Errors
    /// `PLAT-EXEC-001` for a plan made for another executor; an argument
    /// diagnostic naming the transformation for a malformed operator.
    pub fn new(plan: &PhysicalPlan, loader: Arc<ReferenceLoader>) -> Result<Self, Diagnostic> {
        if plan.executor != ExecutorKind::DataFusion {
            return Err(Diagnostic::invalid(
                "plan",
                format!(
                    "the DataFusion executor received a plan for {:?}",
                    plan.executor
                ),
            )
            .with_code("PLAT-EXEC-001"));
        }
        let steps = spec::steps(&plan.operators)?;
        let quality = steps
            .iter()
            .flat_map(|step| match step {
                Step::Native(ops) => ops
                    .iter()
                    .filter_map(|op| match op {
                        LeanOperator::Quality(q) => Some(q.clone()),
                        _ => None,
                    })
                    .collect(),
                _ => Vec::new(),
            })
            .collect();
        Ok(Self {
            steps,
            quality,
            loader,
            spool: None,
            memory: memory_limit(),
        })
    }

    /// Sets the memory pool from the profile's policy (E1-6); the
    /// `CDP_DATAFUSION_MEMORY_MB` setting the policy already applied wins.
    #[must_use]
    pub fn with_memory_limit(mut self, bytes: usize) -> Self {
        self.memory = bytes.max(16 << 20);
        self
    }

    /// Handles to the plan's quality steps (results and quarantined rows).
    #[must_use]
    pub fn quality_steps(&self) -> Vec<QualityStep> {
        self.quality.clone()
    }

    /// Spools one input batch; output comes from [`Self::finish`].
    ///
    /// # Errors
    /// Returns a diagnostic when the spool cannot be written.
    pub fn push(&mut self, batch: &RecordBatch) -> Result<(), Diagnostic> {
        if self.spool.is_none() {
            let dir = SpoolDir::create()?;
            let writer = SpoolWriter::create(&dir, &batch.schema())?;
            self.spool = Some((dir, writer));
        }
        match &mut self.spool {
            Some((_, writer)) => writer.write(batch),
            None => Ok(()),
        }
    }

    /// Runs the plan over everything pushed; the output streams from disk.
    ///
    /// # Errors
    /// Returns the first operator error.
    pub fn finish(&mut self) -> Result<Output, Diagnostic> {
        let Some((dir, writer)) = self.spool.take() else {
            return Ok(Box::new(std::iter::empty()));
        };
        let input = writer.finish()?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .build()
            .map_err(|e| exec_error(format!("cannot start the DataFusion runtime: {e}")))?;
        let output = runtime.block_on(execute(
            &self.steps,
            &dir,
            input,
            self.loader.as_ref(),
            self.memory,
        ))?;
        Ok(Box::new(SpoolReader::open(&output, dir)?))
    }
}

/// The memory a plan may use before it spills: `CDP_DATAFUSION_MEMORY_MB`.
fn memory_limit() -> usize {
    std::env::var("CDP_DATAFUSION_MEMORY_MB")
        .ok()
        .and_then(|mb| mb.parse::<usize>().ok())
        .filter(|mb| *mb > 0)
        .unwrap_or(2048)
        << 20
}

fn context(dir: &SpoolDir, memory: usize) -> Result<SessionContext, Diagnostic> {
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(memory)))
        .with_disk_manager_builder(
            DiskManagerBuilder::default()
                .with_mode(DiskManagerMode::Directories(vec![dir.path().to_path_buf()])),
        )
        .build_arc()
        .map_err(|e| df_error("runtime", &e))?;
    let config = SessionConfig::new().with_batch_size(8192);
    // Every partition holds buffers that cannot spill (the sort's merge, the
    // aggregate's hash table headers), so a small pool is shared by fewer
    // partitions: one per 16 MiB, never more than the machine offers. A
    // 4-core runner with a 32 MiB pool otherwise runs out of memory in the
    // merge instead of spilling.
    let partitions = config.target_partitions().min((memory >> 24).max(1)).max(1);
    let config = config.with_target_partitions(partitions);
    let reservation = (memory / (4 * partitions)).clamp(256 << 10, 10 << 20);
    Ok(SessionContext::new_with_config_rt(
        config.with_sort_spill_reservation_bytes(reservation),
        runtime,
    ))
}

/// Runs the steps file to file; returns the final spool file.
async fn execute(
    steps: &[Step],
    dir: &Arc<SpoolDir>,
    input: PathBuf,
    loader: &ReferenceLoader,
    memory: usize,
) -> Result<PathBuf, Diagnostic> {
    let context = context(dir, memory)?;
    let mut current = input;
    for step in steps {
        current = match step {
            Step::Native(ops) => native_step(dir, &current, ops)?,
            relational => {
                let path = current
                    .to_str()
                    .ok_or_else(|| exec_error("the spool path is not UTF-8"))?;
                let frame = context
                    .read_arrow(path, ArrowReadOptions::default())
                    .await
                    .map_err(|e| df_error("input", &e))?;
                let out = relational_step(&context, frame, relational, loader).await?;
                let schema = out.schema().as_arrow().clone();
                let mut stream = out
                    .execute_stream()
                    .await
                    .map_err(|e| df_error("execution", &e))?;
                let mut writer = SpoolWriter::create(dir, &schema)?;
                while let Some(batch) = stream.next().await {
                    writer.write(&batch.map_err(|e| df_error("execution", &e))?)?;
                }
                writer.finish()?
            }
        };
    }
    Ok(current)
}

/// Streams a spool file through row-level native operators into a new one.
fn native_step(
    dir: &Arc<SpoolDir>,
    input: &Path,
    ops: &[LeanOperator],
) -> Result<PathBuf, Diagnostic> {
    let reader = SpoolReader::open(input, dir.clone())?;
    let schema = output_schema(&reader.schema(), ops)?;
    let mut transform = StreamingTransform::new(ops.to_vec());
    let mut writer = SpoolWriter::create(dir, &schema)?;
    for batch in reader {
        if let Some(out) = transform.push(batch?)? {
            writer.write(&out)?;
        }
    }
    for out in transform.finish()? {
        writer.write(&out)?;
    }
    writer.finish()
}

/// Runs `steps` over materialised batches (tests and small inputs).
///
/// # Errors
/// Returns the first operator error.
pub async fn run(
    steps: &[Step],
    schema: SchemaRef,
    input: Vec<RecordBatch>,
    loader: &ReferenceLoader,
) -> Result<(SchemaRef, Vec<RecordBatch>), Diagnostic> {
    run_with_memory(steps, schema, input, loader, memory_limit()).await
}

/// Like [`run`], within `memory` bytes; operators spill beyond it.
///
/// # Errors
/// Returns the first operator error, including running out of memory for
/// an operator that cannot spill.
pub async fn run_with_memory(
    steps: &[Step],
    schema: SchemaRef,
    input: Vec<RecordBatch>,
    loader: &ReferenceLoader,
    memory: usize,
) -> Result<(SchemaRef, Vec<RecordBatch>), Diagnostic> {
    let dir = SpoolDir::create()?;
    let mut writer = SpoolWriter::create(&dir, &schema)?;
    for batch in &input {
        writer.write(batch)?;
    }
    let output = execute(steps, &dir, writer.finish()?, loader, memory).await?;
    let reader = SpoolReader::open(&output, dir)?;
    let schema = reader.schema();
    let batches = reader.collect::<Result<Vec<_>, _>>()?;
    Ok((schema, batches))
}

/// Appends a `UInt64` position to every row (reference datasets).
fn with_ordinal(
    schema: &SchemaRef,
    batches: Vec<RecordBatch>,
    name: &str,
) -> Result<(SchemaRef, Vec<RecordBatch>), Diagnostic> {
    if schema
        .fields()
        .iter()
        .any(|f| f.name().starts_with("__cdp_"))
    {
        return Err(exec_error("column names starting with __cdp_ are reserved"));
    }
    let mut fields: Vec<Field> = schema.fields().iter().map(|f| f.as_ref().clone()).collect();
    fields.push(Field::new(name, DataType::UInt64, false));
    let out_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    let mut next = 0_u64;
    let out = batches
        .into_iter()
        .map(|batch| {
            let rows = batch.num_rows() as u64;
            let mut columns = batch.columns().to_vec();
            columns.push(Arc::new(UInt64Array::from_iter_values(next..next + rows)) as ArrayRef);
            next += rows;
            RecordBatch::try_new(out_schema.clone(), columns)
                .map_err(|e| data_batch::arrow_error("ordinal", &e))
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((out_schema, out))
}

fn frame(
    context: &SessionContext,
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
) -> Result<DataFrame, Diagnostic> {
    let table = MemTable::try_new(schema, vec![batches]).map_err(|e| df_error("input", &e))?;
    context
        .read_table(Arc::new(table))
        .map_err(|e| df_error("input", &e))
}

fn columns_of(frame: &DataFrame) -> Vec<String> {
    frame
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect()
}

fn require(frame: &DataFrame, names: &[String], what: &str) -> Result<(), Diagnostic> {
    let present = columns_of(frame);
    match names.iter().find(|n| !present.contains(n)) {
        Some(missing) => Err(Diagnostic::invalid(
            what,
            format!("column '{missing}' does not exist"),
        )
        .with_code("PLAT-EXEC-003")),
        None => Ok(()),
    }
}

/// Every column but the ordinal, in order.
fn visible(frame: &DataFrame) -> Vec<Expr> {
    columns_of(frame)
        .into_iter()
        .filter(|n| !n.starts_with("__cdp_"))
        .map(ident)
        .collect()
}

fn asc(name: &str) -> SortExpr {
    ident(name).sort(true, false)
}

fn by_ordinal(frame: DataFrame) -> Result<DataFrame, Diagnostic> {
    frame
        .sort(vec![asc(ORDINAL)])
        .map_err(|e| df_error("order", &e))
}

async fn relational_step(
    context: &SessionContext,
    frame: DataFrame,
    step: &Step,
    loader: &ReferenceLoader,
) -> Result<DataFrame, Diagnostic> {
    let out = match step {
        Step::Sort(keys) => sort(frame, keys),
        Step::Deduplicate(keys) => deduplicate(frame, keys),
        Step::Join(spec) => join(context, frame, spec, loader),
        Step::Lookup(spec) => lookup(context, frame, spec, loader).await,
        Step::Aggregate(spec) => aggregate(frame, spec),
        Step::Window(spec) => window(frame, spec),
        Step::Normalize(spec) => normalize(frame, spec),
        Step::Denormalize(spec) => denormalize(frame, spec),
        Step::Native(_) => unreachable!("native steps run on the native operators"),
    }?;
    let keep = visible(&out);
    out.select(keep).map_err(|e| df_error("output", &e))
}

/// Stable sort: nulls last ascending and first descending, ties in input order.
fn sort(frame: DataFrame, keys: &[(String, bool)]) -> Result<DataFrame, Diagnostic> {
    let names: Vec<String> = keys.iter().map(|(k, _)| k.clone()).collect();
    require(&frame, &names, "sort")?;
    let mut order: Vec<SortExpr> = keys
        .iter()
        .map(|(k, descending)| ident(k).sort(!descending, *descending))
        .collect();
    order.push(asc(ORDINAL));
    frame.sort(order).map_err(|e| df_error("sort", &e))
}

/// Keeps the first row of each key, in input order.
fn deduplicate(frame: DataFrame, keys: &[String]) -> Result<DataFrame, Diagnostic> {
    require(&frame, keys, "deduplicate")?;
    let rank = win::row_number()
        .partition_by(keys.iter().map(ident).collect())
        .order_by(vec![asc(ORDINAL)])
        .build()
        .map_err(|e| df_error("deduplicate", &e))?
        .alias("__cdp_rank");
    let frame = frame
        .window(vec![rank])
        .map_err(|e| df_error("deduplicate", &e))?;
    let frame = frame
        .filter(ident("__cdp_rank").eq(lit(1_u64)))
        .map_err(|e| df_error("deduplicate", &e))?;
    by_ordinal(frame)
}

fn reference(
    context: &SessionContext,
    with: &Value,
    columns: Option<&[String]>,
    loader: &ReferenceLoader,
) -> Result<DataFrame, Diagnostic> {
    let batches = loader(with, columns)?;
    let Some(first) = batches.first() else {
        return Err(
            exec_error("the reference dataset is empty or has no schema")
                .with_remediation("check the join or lookup source"),
        );
    };
    let schema = first.schema();
    let (schema, batches) = with_ordinal(&schema, batches, RIGHT_ORDINAL)?;
    frame(context, schema, batches)
}

fn rename(frame: DataFrame, pairs: &[(String, String)]) -> Result<DataFrame, Diagnostic> {
    let exprs = columns_of(&frame)
        .into_iter()
        .map(|name| match pairs.iter().find(|(from, _)| *from == name) {
            Some((_, to)) => ident(name).alias(to),
            None => ident(name),
        })
        .collect::<Vec<_>>();
    frame.select(exprs).map_err(|e| df_error("rename", &e))
}

/// Left columns, then the right side's other columns. Rows come in left
/// input order, then right input order; right-only rows come last.
fn join(
    context: &SessionContext,
    left: DataFrame,
    spec: &JoinSpec,
    loader: &ReferenceLoader,
) -> Result<DataFrame, Diagnostic> {
    let left_keys: Vec<String> = spec.on.iter().map(|(l, _)| l.clone()).collect();
    let right_keys: Vec<String> = spec.on.iter().map(|(_, r)| r.clone()).collect();
    require(&left, &left_keys, "join.on")?;
    let right = reference(context, &spec.with, None, loader)?;
    require(&right, &right_keys, "join.on (right side)")?;
    let left_names = columns_of(&left);
    // Right keys get private names; other right columns keep theirs unless
    // they clash with a left column, in which case they take the prefix.
    let mut pairs = Vec::new();
    for (i, key) in right_keys.iter().enumerate() {
        pairs.push((key.clone(), format!("__cdp_key_{i}")));
    }
    let mut right_out = Vec::new();
    for name in columns_of(&right) {
        if right_keys.contains(&name) || name == RIGHT_ORDINAL {
            continue;
        }
        let target = if left_names.contains(&name) {
            format!("{}{name}", spec.prefix)
        } else {
            name.clone()
        };
        if left_names.contains(&target) {
            return Err(Diagnostic::invalid(
                "join.prefix",
                format!("right column '{name}' still clashes with a left column"),
            ));
        }
        pairs.push((name, target.clone()));
        right_out.push(target);
    }
    let right = rename(right, &pairs)?;
    let how = match spec.how {
        JoinHow::Inner => JoinType::Inner,
        JoinHow::Left => JoinType::Left,
        JoinHow::Right => JoinType::Right,
        JoinHow::Full => JoinType::Full,
        JoinHow::Semi => JoinType::LeftSemi,
        JoinHow::Anti => JoinType::LeftAnti,
    };
    let on: Vec<Expr> = left_keys
        .iter()
        .enumerate()
        .map(|(i, key)| ident(key).eq(ident(format!("__cdp_key_{i}"))))
        .collect();
    let joined = left
        .join_on(right, how, on)
        .map_err(|e| df_error("join", &e))?;
    if matches!(spec.how, JoinHow::Semi | JoinHow::Anti) {
        return by_ordinal(joined);
    }
    let fills_keys = matches!(spec.how, JoinHow::Right | JoinHow::Full);
    let mut select: Vec<Expr> = left_names
        .iter()
        .filter(|n| *n != ORDINAL)
        .map(|name| match left_keys.iter().position(|k| k == name) {
            Some(i) if fills_keys => {
                coalesce(vec![ident(name), ident(format!("__cdp_key_{i}"))]).alias(name)
            }
            _ => ident(name),
        })
        .collect();
    select.extend(right_out.iter().map(ident));
    select.push(ident(ORDINAL));
    select.push(ident(RIGHT_ORDINAL));
    let joined = joined.select(select).map_err(|e| df_error("join", &e))?;
    joined
        .sort(vec![asc(ORDINAL), asc(RIGHT_ORDINAL)])
        .map_err(|e| df_error("join", &e))
}

async fn count(frame: DataFrame, what: &str) -> Result<usize, Diagnostic> {
    frame.count().await.map_err(|e| df_error(what, &e))
}

/// Adds reference fields by key; a key may appear only once in the reference.
async fn lookup(
    context: &SessionContext,
    left: DataFrame,
    spec: &LookupSpec,
    loader: &ReferenceLoader,
) -> Result<DataFrame, Diagnostic> {
    let left_keys: Vec<String> = spec.key.iter().map(|(l, _)| l.clone()).collect();
    let right_keys: Vec<String> = spec.key.iter().map(|(_, r)| r.clone()).collect();
    require(&left, &left_keys, "lookup.key")?;
    let mut needed = right_keys.clone();
    needed.extend(spec.fields.iter().map(|(_, source)| source.clone()));
    let right = reference(context, &spec.with, Some(&needed), loader)?;
    require(&right, &needed, "lookup (reference)")?;
    let left_names = columns_of(&left);
    if let Some((target, _)) = spec.fields.iter().find(|(t, _)| left_names.contains(t)) {
        return Err(Diagnostic::invalid(
            "lookup.fields",
            format!("'{target}' is already a column; name the looked-up field differently"),
        ));
    }
    let mut select: Vec<Expr> = right_keys
        .iter()
        .enumerate()
        .map(|(i, key)| ident(key).alias(format!("__cdp_key_{i}")))
        .collect();
    select.extend(
        spec.fields
            .iter()
            .map(|(target, source)| ident(source).alias(target)),
    );
    select.push(lit(true).alias(HIT));
    let right = right.select(select).map_err(|e| df_error("lookup", &e))?;
    let key_columns: Vec<Expr> = (0..right_keys.len())
        .map(|i| ident(format!("__cdp_key_{i}")))
        .collect();
    let repeated = right
        .clone()
        .aggregate(key_columns, vec![agg::count(lit(1_i64)).alias("__cdp_n")])
        .and_then(|f| f.filter(ident("__cdp_n").gt(lit(1_i64))))
        .map_err(|e| df_error("lookup", &e))?;
    let repeated = count(repeated, "lookup").await?;
    if repeated > 0 {
        return Err(exec_error(format!(
            "the lookup reference repeats {repeated} key value(s), so a match would not be unique"
        ))
        .with_code("PLAT-EXEC-004")
        .with_remediation("deduplicate the reference, or use a join"));
    }
    let on: Vec<Expr> = left_keys
        .iter()
        .enumerate()
        .map(|(i, key)| ident(key).eq(ident(format!("__cdp_key_{i}"))))
        .collect();
    let joined = left
        .join_on(right, JoinType::Left, on)
        .map_err(|e| df_error("lookup", &e))?;
    let checked = match spec.on_missing {
        Missing::Keep => joined,
        Missing::Drop => joined
            .filter(ident(HIT).is_not_null())
            .map_err(|e| df_error("lookup", &e))?,
        Missing::Fail => {
            let unmatched = joined
                .clone()
                .filter(ident(HIT).is_null())
                .map_err(|e| df_error("lookup", &e))?;
            let unmatched = count(unmatched, "lookup").await?;
            if unmatched > 0 {
                return Err(exec_error(format!(
                    "{unmatched} row(s) have no match in the lookup reference"
                ))
                .with_code("PLAT-EXEC-004")
                .with_remediation("set on_missing: keep or drop, or complete the reference"));
            }
            joined
        }
    };
    by_ordinal(checked)
}

fn measure(function: Function, field: Option<&str>, name: &str) -> Result<Expr, Diagnostic> {
    let arg = || {
        field.map(ident).ok_or_else(|| {
            Diagnostic::invalid(
                format!("measures.{name}.field"),
                "this function needs a field",
            )
        })
    };
    Ok(match function {
        Function::Count => field.map_or_else(|| agg::count(lit(1_i64)), |f| agg::count(ident(f))),
        Function::CountDistinct => agg::count_distinct(arg()?),
        Function::Sum => agg::sum(arg()?),
        Function::Avg => agg::avg(arg()?),
        Function::Min => agg::min(arg()?),
        Function::Max => agg::max(arg()?),
        Function::First => agg::first_value(arg()?, vec![asc(ORDINAL)]),
        Function::Last => agg::last_value(arg()?, vec![asc(ORDINAL)]),
        other => {
            return Err(Diagnostic::invalid(
                format!("measures.{name}.function"),
                format!("{other:?} is a window function").to_lowercase(),
            ));
        }
    }
    .alias(name))
}

/// One row per group, ordered by the group keys (nulls last).
fn aggregate(frame: DataFrame, spec: &AggregateSpec) -> Result<DataFrame, Diagnostic> {
    require(&frame, &spec.group_by, "aggregate.group_by")?;
    let fields: Vec<String> = spec
        .measures
        .iter()
        .filter_map(|m| m.field.clone())
        .collect();
    require(&frame, &fields, "aggregate.measures")?;
    let measures = spec
        .measures
        .iter()
        .map(|m| measure(m.function, m.field.as_deref(), &m.name))
        .collect::<Result<Vec<_>, _>>()?;
    let frame = frame
        .aggregate(spec.group_by.iter().map(ident).collect(), measures)
        .map_err(|e| df_error("aggregate", &e))?;
    if spec.group_by.is_empty() {
        return Ok(frame);
    }
    frame
        .sort(spec.group_by.iter().map(|k| asc(k)).collect())
        .map_err(|e| df_error("aggregate", &e))
}

fn whole_partition() -> WindowFrame {
    WindowFrame::new_bounds(
        WindowFrameUnits::Rows,
        WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
        WindowFrameBound::Following(ScalarValue::UInt64(None)),
    )
}

/// New columns over partitions; rows keep their input order.
fn window(frame: DataFrame, spec: &WindowSpec) -> Result<DataFrame, Diagnostic> {
    require(&frame, &spec.partition_by, "window.partition_by")?;
    let order_names: Vec<String> = spec.order_by.iter().map(|(k, _)| k.clone()).collect();
    require(&frame, &order_names, "window.order_by")?;
    let partition: Vec<Expr> = spec.partition_by.iter().map(ident).collect();
    let declared: Vec<SortExpr> = spec
        .order_by
        .iter()
        .map(|(k, descending)| ident(k).sort(!descending, *descending))
        .collect();
    // Row-by-row functions break ties in input order, so they are repeatable.
    let mut tie_broken = declared.clone();
    tie_broken.push(asc(ORDINAL));
    let mut exprs = Vec::new();
    for column in &spec.columns {
        let arg = || {
            column.field.as_deref().map(ident).ok_or_else(|| {
                Diagnostic::invalid(
                    format!("window.columns.{}.field", column.name),
                    "this function needs a field",
                )
            })
        };
        let default = column.default.clone().unwrap_or(ScalarValue::Null);
        let builder =
            match column.function {
                Function::RowNumber => win::row_number().order_by(tie_broken.clone()),
                Function::Rank => win::rank().order_by(declared.clone()),
                Function::DenseRank => win::dense_rank().order_by(declared.clone()),
                Function::Lag => win::lag(arg()?, Some(column.offset), Some(default))
                    .order_by(tie_broken.clone()),
                Function::Lead => win::lead(arg()?, Some(column.offset), Some(default))
                    .order_by(tie_broken.clone()),
                Function::First => win::first_value(arg()?)
                    .order_by(tie_broken.clone())
                    .window_frame(whole_partition()),
                Function::Last => win::last_value(arg()?)
                    .order_by(tie_broken.clone())
                    .window_frame(whole_partition()),
                aggregate => {
                    let udaf = match aggregate {
                        Function::Sum => datafusion::functions_aggregate::sum::sum_udaf(),
                        Function::Avg => datafusion::functions_aggregate::average::avg_udaf(),
                        Function::Min => datafusion::functions_aggregate::min_max::min_udaf(),
                        Function::Max => datafusion::functions_aggregate::min_max::max_udaf(),
                        Function::Count => datafusion::functions_aggregate::count::count_udaf(),
                        other => {
                            return Err(Diagnostic::invalid(
                                format!("window.columns.{}.function", column.name),
                                format!("{other:?} is not a window function").to_lowercase(),
                            ));
                        }
                    };
                    // Running, row by row in the declared order (ties in input
                    // order), or over the whole partition when there is no order.
                    let running = if declared.is_empty() {
                        whole_partition()
                    } else {
                        WindowFrame::new_bounds(
                            WindowFrameUnits::Rows,
                            WindowFrameBound::Preceding(ScalarValue::UInt64(None)),
                            WindowFrameBound::CurrentRow,
                        )
                    };
                    Expr::from(WindowFunction::new(udaf, vec![arg()?]))
                        .order_by(tie_broken.clone())
                        .window_frame(running)
                }
            };
        let expr = builder
            .partition_by(partition.clone())
            .build()
            .map_err(|e| df_error("window", &e))?
            .alias(&column.name);
        exprs.push(expr);
    }
    let names = columns_of(&frame);
    if let Some(clash) = spec.columns.iter().find(|c| names.contains(&c.name)) {
        return Err(Diagnostic::invalid(
            "window.columns",
            format!("'{}' is already a column", clash.name),
        ));
    }
    // One window per column: DataFusion plans a window call per sort order.
    let mut frame = frame;
    for expr in exprs {
        frame = frame
            .window(vec![expr])
            .map_err(|e| df_error("window", &e))?;
    }
    by_ordinal(frame)
}

/// One row per input row and column, in input order then column order.
fn normalize(frame: DataFrame, spec: &NormalizeSpec) -> Result<DataFrame, Diagnostic> {
    require(&frame, &spec.columns, "normalize.columns")?;
    let names = columns_of(&frame);
    let keep: Vec<String> = match &spec.keep {
        Some(keep) => {
            require(&frame, keep, "normalize.keep")?;
            keep.clone()
        }
        None => names
            .iter()
            .filter(|n| !spec.columns.contains(n) && *n != ORDINAL)
            .cloned()
            .collect(),
    };
    let types: HashSet<DataType> = spec
        .columns
        .iter()
        .filter_map(|c| frame.schema().field_with_unqualified_name(c).ok())
        .map(|f| f.data_type().clone())
        .collect();
    if types.len() > 1 {
        return Err(Diagnostic::invalid(
            "normalize.columns",
            "the columns have different types; cast them to one type first",
        )
        .with_code("PLAT-EXEC-003"));
    }
    let mut union: Option<DataFrame> = None;
    for (position, column) in spec.columns.iter().enumerate() {
        let mut select: Vec<Expr> = keep.iter().map(ident).collect();
        select.push(lit(column.as_str()).alias(&spec.name));
        select.push(ident(column).alias(&spec.value));
        select.push(ident(ORDINAL));
        select.push(lit(position as u64).alias("__cdp_position"));
        let part = frame
            .clone()
            .select(select)
            .map_err(|e| df_error("normalize", &e))?;
        let part = if spec.keep_nulls {
            part
        } else {
            part.filter(ident(&spec.value).is_not_null())
                .map_err(|e| df_error("normalize", &e))?
        };
        union = Some(match union {
            None => part,
            Some(previous) => previous
                .union(part)
                .map_err(|e| df_error("normalize", &e))?,
        });
    }
    let union = union
        .ok_or_else(|| Diagnostic::invalid("normalize.columns", "list at least one column"))?;
    union
        .sort(vec![asc(ORDINAL), asc("__cdp_position")])
        .map_err(|e| df_error("normalize", &e))
}

/// One row per group with a column per listed name, ordered by the group keys.
fn denormalize(frame: DataFrame, spec: &DenormalizeSpec) -> Result<DataFrame, Diagnostic> {
    let mut needed = spec.group_by.clone();
    needed.push(spec.name.clone());
    needed.push(spec.value.clone());
    require(&frame, &needed, "denormalize")?;
    let measures = spec
        .columns
        .iter()
        .map(|column| {
            let matches = cast(ident(&spec.name), DataType::Utf8).eq(lit(column.as_str()));
            let value = ident(&spec.value);
            let base = match spec.function {
                Function::First => agg::first_value(value, vec![asc(ORDINAL)]),
                Function::Last => agg::last_value(value, vec![asc(ORDINAL)]),
                Function::Sum => agg::sum(value),
                Function::Avg => agg::avg(value),
                Function::Min => agg::min(value),
                Function::Max => agg::max(value),
                Function::Count => agg::count(value),
                other => {
                    return Err(Diagnostic::invalid(
                        "denormalize.function",
                        format!("{other:?} cannot combine values").to_lowercase(),
                    ));
                }
            };
            base.filter(matches)
                .build()
                .map(|e| e.alias(column))
                .map_err(|e| df_error("denormalize", &e))
        })
        .collect::<Result<Vec<_>, _>>()?;
    let frame = frame
        .aggregate(spec.group_by.iter().map(ident).collect(), measures)
        .map_err(|e| df_error("denormalize", &e))?;
    frame
        .sort(spec.group_by.iter().map(|k| asc(k)).collect())
        .map_err(|e| df_error("denormalize", &e))
}
