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
    Explain {
        file: std::path::PathBuf,
    },
    #[command(name = "dry-run")]
    DryRun {
        file: std::path::PathBuf,
    },
    Run {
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
    for diagnostic in diagnostics {
        eprintln!("{diagnostic}");
    }
    std::process::exit(1);
}

fn main() {
    let cli = Cli::parse();
    match cli.command {
        Command::Validate { file } => {
            let input = read_input(&file);
            match pipeline_runner::validate_yaml(&input) {
                Ok(pipeline) => println!(
                    "valid pipeline={} profile={:?}",
                    pipeline.metadata.name, pipeline.spec.profile
                ),
                Err(diagnostics) => print_diagnostics(diagnostics),
            }
        }
        Command::Explain { file } => match pipeline_runner::explain_yaml(&read_input(&file)) {
            Ok(explain) => println!("{explain}"),
            Err(diagnostics) => print_diagnostics(diagnostics),
        },
        Command::DryRun { file } => match pipeline_runner::dry_run_yaml(&read_input(&file)) {
            Ok(report) => println!(
                "dry-run rows_read={} rows_after_transform={} ir_nodes={}",
                report.rows_read, report.rows_after_transform, report.ir_nodes
            ),
            Err(diagnostics) => print_diagnostics(diagnostics),
        },
        Command::Run { file } => {
            let input = read_input(&file);
            match pipeline_runner::run_yaml(&input) {
                Ok(report) => println!(
                    "completed rows_read={} rows_written={} ir_nodes={}",
                    report.rows_read, report.rows_written, report.ir_nodes
                ),
                Err(diagnostics) => print_diagnostics(diagnostics),
            }
        }
    }
}
