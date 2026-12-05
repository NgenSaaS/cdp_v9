use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "pipeline", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Validate {
        file: std::path::PathBuf,
    },
    /// Shows the physical plan, the executor choice and the policy evidence.
    Explain {
        file: std::path::PathBuf,
        /// Print JSON (pipeline, plan hash, IR and plan) instead of text.
        #[arg(long)]
        json: bool,
    },
    #[command(name = "dry-run")]
    DryRun {
        file: std::path::PathBuf,
    },
    Run {
        file: std::path::PathBuf,
        /// Print the outcome as one JSON object on stdout, for orchestrators.
        #[arg(long)]
        json: bool,
    },
    /// Reloads a range of an incremental source; the live cursor does not move.
    Backfill {
        file: std::path::PathBuf,
        /// First cursor value to load (inclusive).
        #[arg(long)]
        from: String,
        /// Cursor value to stop before (exclusive); default: the latest row.
        #[arg(long)]
        to: Option<String>,
        /// Print the outcome as one JSON object on stdout, for orchestrators.
        #[arg(long)]
        json: bool,
    },
    /// Writes a starting pipeline for a solution template.
    Init {
        /// one-time-ingestion, scheduled-elt, bi-data-product, cdc-realtime,
        /// aiml-data-product or data-marketplace.
        #[arg(long)]
        solution: String,
        /// The pipeline's name.
        #[arg(long)]
        name: String,
        /// File to write (default: standard output). An existing file is kept.
        #[arg(long)]
        out: Option<std::path::PathBuf>,
    },
    /// Prints the JSON Schema of platform/v2 documents, for editors.
    Schema,
    /// Rewrites a platform/v0 or platform/v1 document as platform/v2 YAML on stdout.
    Migrate {
        file: std::path::PathBuf,
    },
    /// Converts Kettle transformations (.ktr) and jobs (.kjb) into pipelines
    /// and a conversion report.
    ConvertKettle {
        /// Files or directories (searched recursively).
        #[arg(required = true)]
        paths: Vec<std::path::PathBuf>,
        /// Directory for the pipelines and the report.
        #[arg(long)]
        out: std::path::PathBuf,
        /// Time zone the Kettle server ran schedules in.
        #[arg(long, default_value = "UTC")]
        timezone: String,
    },
    /// Registers a pipeline version (and its schedule) in the control database.
    Register {
        file: std::path::PathBuf,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Queues a run of a registered pipeline now.
    Trigger {
        pipeline: String,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Lists recent jobs.
    Jobs {
        #[arg(long)]
        pipeline: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: i64,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Cancels a queued job.
    Cancel {
        job: i64,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Pauses a pipeline's schedule.
    Pause {
        pipeline: String,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Resumes a paused schedule from the next fire time after now.
    Resume {
        pipeline: String,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Queues due fire times; one scheduler acts at a time.
    Scheduler {
        /// Seconds between ticks.
        #[arg(long, default_value_t = 15)]
        interval: u64,
        /// Tick once and exit.
        #[arg(long)]
        once: bool,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Claims and runs queued jobs.
    Worker {
        #[arg(long, default_value_t = 1)]
        concurrency: usize,
        /// Lease in seconds; heartbeats renew it every third of that.
        #[arg(long, default_value_t = 60)]
        lease: i32,
        /// Exit when no job is runnable.
        #[arg(long)]
        once: bool,
        #[command(flatten)]
        db: DbArgs,
    },
}

#[derive(clap::Args)]
struct DbArgs {
    /// Control database URL (default: `CDP_CONTROL_URL`).
    #[arg(long, env = "CDP_CONTROL_URL")]
    database: String,
    /// Schema for the control tables.
    #[arg(long, env = "CDP_CONTROL_SCHEMA", default_value = "cdp_control")]
    schema: String,
}

impl DbArgs {
    fn db(&self) -> pipeline_cli::control_plane::ControlDb {
        pipeline_cli::control_plane::ControlDb {
            url: self.database.clone(),
            schema: self.schema.clone(),
        }
    }

    fn connect(&self) -> control::Control {
        self.db()
            .connect()
            .unwrap_or_else(|error| print_diagnostics(vec![error]))
    }
}

fn read_input(file: &std::path::Path) -> String {
    std::fs::read_to_string(file).unwrap_or_else(|error| {
        eprintln!("cannot read {}: {error}", file.display());
        std::process::exit(2);
    })
}

fn print_diagnostics(diagnostics: Vec<platform_core::Diagnostic>) -> ! {
    for diagnostic in diagnostics.iter().map(platform_core::Diagnostic::redacted) {
        let level = if diagnostic.is_error() {
            "error"
        } else {
            "warning"
        };
        eprintln!("{level} {diagnostic}");
    }
    std::process::exit(pipeline_cli::exit::code(&diagnostics));
}

/// The control-plane subcommands (E9-1, E9-3, E9-4).
fn control_command(command: Command) {
    match command {
        Command::Register { file, db } => {
            let input = read_input(&file);
            let pipeline = pipeline_cli::validate_yaml(&input)
                .unwrap_or_else(|diagnostics| print_diagnostics(diagnostics));
            match db.connect().register(&pipeline, &input, chrono::Utc::now()) {
                Ok(r) => println!(
                    "registered pipeline={} version={} changed={} next_fire_at={}",
                    r.name,
                    r.version,
                    r.changed,
                    r.next_fire_at
                        .map_or_else(|| "-".into(), |t| t.to_rfc3339())
                ),
                Err(error) => print_diagnostics(vec![error]),
            }
        }
        Command::Trigger { pipeline, db } => {
            match db.connect().trigger(&pipeline, chrono::Utc::now()) {
                Ok(id) => println!("queued job={id} pipeline={pipeline}"),
                Err(error) => print_diagnostics(vec![error]),
            }
        }
        Command::Jobs {
            pipeline,
            limit,
            db,
        } => match db.connect().jobs(pipeline.as_deref(), limit) {
            Ok(jobs) => {
                for j in jobs {
                    println!(
                        "{} {} v{} {} {} {}/{} {} {}",
                        j.id,
                        j.pipeline,
                        j.version,
                        j.scheduled_for.to_rfc3339(),
                        j.state,
                        j.attempts,
                        j.max_attempts,
                        j.run_id.as_deref().unwrap_or("-"),
                        j.error.as_deref().unwrap_or("")
                    );
                }
            }
            Err(error) => print_diagnostics(vec![error]),
        },
        Command::Cancel { job, db } => match db.connect().cancel(job) {
            Ok(()) => println!("cancelled job={job}"),
            Err(error) => print_diagnostics(vec![error]),
        },
        Command::Pause { pipeline, db } => set_enabled(&db, &pipeline, false),
        Command::Resume { pipeline, db } => set_enabled(&db, &pipeline, true),
        Command::Scheduler { interval, once, db } => {
            match pipeline_cli::control_plane::run_scheduler(
                &db.db(),
                std::time::Duration::from_secs(interval),
                once,
            ) {
                Ok(queued) => println!("scheduler queued={queued}"),
                Err(error) => print_diagnostics(vec![error]),
            }
        }
        Command::Worker {
            concurrency,
            lease,
            once,
            db,
        } => {
            let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "worker".into());
            let mut options = pipeline_cli::control_plane::WorkerOptions::new(format!(
                "{host}-{}",
                std::process::id()
            ));
            options.concurrency = concurrency;
            options.lease_seconds = lease;
            options.once = once;
            match pipeline_cli::control_plane::run_worker(&db.db(), &options) {
                Ok(report) => println!(
                    "worker succeeded={} failed={}",
                    report.succeeded, report.failed
                ),
                Err(error) => print_diagnostics(vec![error]),
            }
        }
        _ => unreachable!("not a control-plane command"),
    }
}

fn convert_kettle(paths: &[std::path::PathBuf], out: &std::path::Path, timezone: String) {
    let options = pipeline_cli::kettle::Options { timezone };
    let converted = pipeline_cli::kettle::convert(paths, &options)
        .and_then(|c| pipeline_cli::kettle::write(&c, out).map(|()| c));
    match converted {
        Ok(c) => {
            for (kind, label) in [("transformation", "transformations"), ("job", "jobs")] {
                let t = kettle::report::tally(&c, kind);
                if t.total > 0 {
                    println!(
                        "{label}: {}/{} converted without edits ({}%), {} need edits, {} not converted",
                        t.converted,
                        t.total,
                        t.percent(),
                        t.needs_edits,
                        t.not_converted
                    );
                }
            }
            println!(
                "wrote {} pipelines and conversion-report.md to {}",
                c.pipelines.len(),
                out.display()
            );
        }
        Err(error) => print_diagnostics(vec![error]),
    }
}

fn print_run(result: Result<pipeline_cli::RunReport, Vec<platform_core::Diagnostic>>, json: bool) {
    if json {
        let (code, value) = match &result {
            Ok(report) => (
                pipeline_cli::exit::SUCCESS,
                serde_json::json!({
                    "status": "succeeded",
                    "exit_code": 0,
                    "run_id": report.run_id,
                    "rows_read": report.rows_read,
                    "rows_written": report.rows_written,
                    "rows_affected": report.rows_affected,
                    "quarantined": report.quarantined,
                    "checkpoint": report.checkpoint,
                    "evidence": report.evidence,
                }),
            ),
            Err(diagnostics) => {
                let code = pipeline_cli::exit::code(diagnostics);
                let list: Vec<serde_json::Value> = diagnostics
                    .iter()
                    .map(platform_core::Diagnostic::redacted)
                    .map(|d| {
                        serde_json::json!({
                            "code": d.code,
                            "severity": if d.is_error() { "error" } else { "warning" },
                            "message": d.message,
                            "path": d.path,
                            "remediation": d.remediation,
                        })
                    })
                    .collect();
                (
                    code,
                    serde_json::json!({ "status": "failed", "exit_code": code, "diagnostics": list }),
                )
            }
        };
        println!("{value}");
        std::process::exit(code);
    }
    match result {
        Ok(report) => println!(
            "completed run={} rows_read={} rows_written={} rows_affected={} quarantined={} checkpoint={} ir_nodes={} evidence={}",
            report.run_id,
            report.rows_read,
            report.rows_written,
            report.rows_affected,
            report.quarantined,
            report.checkpoint.as_deref().unwrap_or("-"),
            report.ir_nodes,
            report
                .evidence
                .as_ref()
                .map_or_else(|| "-".into(), |p| p.display().to_string())
        ),
        Err(diagnostics) => print_diagnostics(diagnostics),
    }
}

fn init(solution: &str, name: &str, out: Option<std::path::PathBuf>) {
    let text = pipeline_cli::templates::render(solution, name)
        .unwrap_or_else(|error| print_diagnostics(vec![error]));
    match out {
        Some(path) if path.exists() => print_diagnostics(vec![platform_core::Diagnostic::invalid(
            "--out",
            format!("{} exists; choose another file", path.display()),
        )]),
        Some(path) => match std::fs::write(&path, text) {
            Ok(()) => println!("wrote {} ({solution})", path.display()),
            Err(e) => print_diagnostics(vec![platform_core::Diagnostic::invalid(
                "--out",
                e.to_string(),
            )]),
        },
        None => print!("{text}"),
    }
}

fn set_enabled(db: &DbArgs, pipeline: &str, enable: bool) {
    match db
        .connect()
        .set_enabled(pipeline, enable, chrono::Utc::now())
    {
        Ok(()) => println!("pipeline={pipeline} enabled={enable}"),
        Err(error) => print_diagnostics(vec![error]),
    }
}

fn main() {
    let cli = Cli::parse();
    match cli.command {
        Command::Validate { file } => {
            let input = read_input(&file);
            match pipeline_cli::validate_yaml_with_warnings(&input) {
                Ok((pipeline, warnings)) => {
                    for warning in warnings {
                        eprintln!("warning {warning}");
                    }
                    let spec = &pipeline.spec;
                    println!(
                        "valid pipeline={} profile={:?} lifecycle={:?} execution={}",
                        pipeline.metadata.name,
                        spec.profile,
                        spec.lifecycle,
                        spec.execution
                            .map_or_else(|| "inferred".to_owned(), |e| format!("{e:?}"))
                    );
                }
                Err(diagnostics) => print_diagnostics(diagnostics),
            }
        }
        Command::ConvertKettle {
            paths,
            out,
            timezone,
        } => convert_kettle(&paths, &out, timezone),
        Command::Init {
            solution,
            name,
            out,
        } => init(&solution, &name, out),
        Command::Schema => println!(
            "{}",
            serde_json::to_string_pretty(&pipeline_model::schema::json_schema())
                .unwrap_or_default()
        ),
        Command::Migrate { file } => match pipeline_cli::migrate_yaml(&read_input(&file)) {
            Ok((yaml, notes)) => {
                for note in notes {
                    eprintln!("note {note}");
                }
                print!("{yaml}");
            }
            Err(diagnostics) => print_diagnostics(diagnostics),
        },
        Command::Explain { file, json } => match if json {
            pipeline_cli::explain_yaml(&read_input(&file))
        } else {
            pipeline_cli::explain_text_yaml(&read_input(&file))
        } {
            Ok(explain) => println!("{explain}"),
            Err(diagnostics) => print_diagnostics(diagnostics),
        },
        Command::DryRun { file } => match pipeline_cli::dry_run_yaml(&read_input(&file)) {
            Ok(report) => println!(
                "dry-run rows_read={} rows_after_transform={} ir_nodes={}",
                report.rows_read, report.rows_after_transform, report.ir_nodes
            ),
            Err(diagnostics) => print_diagnostics(diagnostics),
        },
        command @ (Command::Register { .. }
        | Command::Trigger { .. }
        | Command::Jobs { .. }
        | Command::Cancel { .. }
        | Command::Pause { .. }
        | Command::Resume { .. }
        | Command::Scheduler { .. }
        | Command::Worker { .. }) => control_command(command),
        Command::Run { file, json } => {
            print_run(pipeline_cli::run_yaml(&read_input(&file)), json);
        }
        Command::Backfill {
            file,
            from,
            to,
            json,
        } => {
            let options = pipeline_cli::RunOptions {
                backfill: Some(pipeline_cli::Backfill { from, to }),
                ..pipeline_cli::RunOptions::default()
            };
            print_run(
                pipeline_cli::run_yaml_with(&read_input(&file), &options),
                json,
            );
        }
    }
}
