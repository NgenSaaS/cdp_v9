use clap::{Parser, Subcommand};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use vector_writer::{Config, backfill, resolve_secret, start};

#[derive(Parser)]
#[command(
    name = "vector-writer",
    version,
    about = "Streams platform data into vector databases"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Runs the service until it is told to stop (SIGTERM or SIGINT).
    Run {
        #[arg(long, env = "VECTOR_WRITER_CONFIG")]
        config: PathBuf,
    },
    /// Reads the source again from its beginning and rewrites whatever differs in the database,
    /// then prints the counts. Stop the running service first so two writers do not overlap.
    Backfill {
        #[arg(long, env = "VECTOR_WRITER_CONFIG")]
        config: PathBuf,
    },
    /// Checks a configuration file and that its secret reference resolves; prints nothing secret.
    Check {
        #[arg(long, env = "VECTOR_WRITER_CONFIG")]
        config: PathBuf,
    },
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
    match Cli::parse().command {
        Command::Check { config } => {
            match Config::load(&config).and_then(|c| resolve_secret(&c.platform.token).map(|_| c)) {
                Ok(c) => {
                    println!(
                        "ok: workspace {}, listening on {}",
                        c.platform.workspace, c.listen
                    );
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("{e}");
                    ExitCode::from(2)
                }
            }
        }
        Command::Backfill { config } => {
            match Config::load(&config)
                .map_err(|e| e.to_string())
                .and_then(|c| backfill(&c).map_err(|e| e.to_string()))
            {
                Ok(s) => {
                    println!(
                        "backfill done: {} written, {} unchanged, {} blocked, {} removed",
                        s.upserted, s.unchanged, s.blocked, s.removed
                    );
                    ExitCode::SUCCESS
                }
                Err(e) => {
                    eprintln!("{e}");
                    ExitCode::from(2)
                }
            }
        }
        Command::Run { config } => {
            let config = match Config::load(&config) {
                Ok(c) => c,
                Err(e) => {
                    eprintln!("{e}");
                    return ExitCode::from(2);
                }
            };
            let stop = Arc::new(AtomicBool::new(false));
            for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
                if signal_hook::flag::register(signal, stop.clone()).is_err() {
                    eprintln!("cannot watch for a stop signal");
                    return ExitCode::from(1);
                }
            }
            let handle = match start(&config, stop.clone()) {
                Ok(h) => h,
                Err(e) => {
                    eprintln!("{e}");
                    return ExitCode::from(2);
                }
            };
            tracing::info!(addr = %handle.addr, "vector writer started");
            while !stop.load(Ordering::SeqCst) {
                std::thread::sleep(std::time::Duration::from_millis(200));
            }
            tracing::info!("stopping");
            handle.stop();
            ExitCode::SUCCESS
        }
    }
}
