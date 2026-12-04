use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "pipeline")]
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
    },
    /// Rewrites a platform/v0 or platform/v1 document as platform/v2 YAML on stdout.
    Migrate {
        file: std::path::PathBuf,
    },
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
    std::process::exit(1);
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
        Command::Run { file } => {
            let input = read_input(&file);
            match pipeline_cli::run_yaml(&input) {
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
    }
}
