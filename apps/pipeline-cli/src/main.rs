use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "pipeline", version)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

/// What `pipeline-cli remote` does.
#[derive(Subcommand)]
enum RemoteCommand {
    /// Signs in as yourself through the identity provider (the platform's, or your client's
    /// with --client): shows a code to approve in a browser, then keeps the token (E39-7).
    Login {
        /// Sign in through this client's own provider.
        #[arg(long)]
        client: Option<String>,
    },
    /// Forgets the saved sign-in.
    Logout,
    /// Who the key signs in as, its role and client.
    Whoami,
    /// The client's connections.
    Connections,
    /// The client's pipelines, with what each reads and writes and its last run.
    Pipelines,
    /// Checks a pipeline document on the platform, against the client's connections.
    Validate { file: std::path::PathBuf },
    /// Registers a pipeline document as a new version.
    Register { file: std::path::PathBuf },
    /// Starts a pipeline; with --wait, follows it and exits non-zero if it fails.
    Run {
        pipeline: String,
        /// A run parameter, name=value (repeatable).
        #[arg(long = "param", value_name = "NAME=VALUE")]
        params: Vec<String>,
        #[arg(long)]
        wait: bool,
    },
    /// The latest runs, optionally of one pipeline.
    Runs {
        #[arg(long)]
        pipeline: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: u32,
    },
    /// A run's log lines.
    Logs { run: i64 },
    /// The client's jobs.
    Jobs,
    /// Starts a job; with --wait, follows it stage by stage and exits non-zero if it fails.
    RunJob {
        job: String,
        /// Start at this stage (counted from 1).
        #[arg(long)]
        from_stage: Option<usize>,
        #[arg(long)]
        wait: bool,
    },
    /// Resumes a failed job run from the stage that failed; with --wait, follows it.
    ResumeJob {
        run: i64,
        #[arg(long)]
        wait: bool,
    },
    /// Saves a pipeline to run on a machine of your own with `pipeline-cli run <file>`: its
    /// connections filled in, its secrets as references read on that machine.
    Download {
        pipeline: String,
        /// Where to save it (default `<pipeline>.yaml`); an existing file is not replaced.
        #[arg(long)]
        out: Option<std::path::PathBuf>,
    },
    /// Saves a whole job as one file, run with `pipeline-cli run <file>` stage by stage.
    DownloadJob {
        job: String,
        /// Where to save it (default `<job>.job.yaml`); an existing file is not replaced.
        #[arg(long)]
        out: Option<std::path::PathBuf>,
    },
    /// The client's machines that may open sealed downloads.
    Machines,
    /// Adds a machine by the public key `pipeline-cli machine init` printed on it (admin).
    AddMachine {
        name: String,
        #[arg(long)]
        public_key: String,
        #[arg(long)]
        description: Option<String>,
    },
    /// Revokes a machine: no new sealed download is made for it (admin).
    RevokeMachine { name: String },
    /// Saves a pipeline with its secret values, sealed so only one machine can open it.
    Seal {
        pipeline: String,
        /// The registered machine to seal it for.
        #[arg(long)]
        machine: String,
        /// How many days it can be opened (1 to 90; default 7).
        #[arg(long)]
        days: Option<i64>,
        /// Where to save it (default `<pipeline>.<machine>.sealed`); an existing file is not replaced.
        #[arg(long)]
        out: Option<std::path::PathBuf>,
    },
    /// Saves a whole job with its secret values, sealed so only one machine can open it.
    SealJob {
        job: String,
        #[arg(long)]
        machine: String,
        #[arg(long)]
        days: Option<i64>,
        #[arg(long)]
        out: Option<std::path::PathBuf>,
    },
}

#[derive(Subcommand)]
enum MachineCommand {
    /// Makes this machine's key pair for sealed downloads: the private key in a new file that
    /// stays here, the public key printed for an admin to add on the platform.
    Init {
        /// The private key file to write (it must not exist yet).
        #[arg(long, default_value = "machine.key")]
        out: std::path::PathBuf,
    },
    /// Prints the public key of a key file again.
    PublicKey {
        #[arg(long, default_value = "machine.key")]
        key: std::path::PathBuf,
    },
}

#[derive(Subcommand)]
enum Command {
    /// Checks a pipeline document and prints what is wrong, without reading any data.
    Validate {
        file: std::path::PathBuf,
        /// Print the result as JSON, as the API's POST /v1/validate does.
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        params: ParamArgs,
    },
    /// Shows the physical plan, the executor choice and the policy evidence.
    Explain {
        file: std::path::PathBuf,
        /// Print JSON (pipeline, plan hash, IR and plan) instead of text.
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        params: ParamArgs,
    },
    /// Reads the source and applies the transformations, but writes nothing and moves no cursor.
    #[command(name = "dry-run")]
    DryRun {
        file: std::path::PathBuf,
        #[command(flatten)]
        params: ParamArgs,
    },
    /// Runs a pipeline once: reads the source, transforms, writes the sink and commits. A job
    /// file (downloaded from the platform) runs its stages in order and stops at the first
    /// failure.
    Run {
        file: std::path::PathBuf,
        /// For a job file: start at this stage (counted from 1), after a failure.
        #[arg(long, default_value_t = 1)]
        from_stage: usize,
        /// For a sealed file: this machine's key file (from `pipeline-cli machine init`).
        #[arg(long, env = "CDP_MACHINE_KEY", value_name = "FILE")]
        machine_key: Option<std::path::PathBuf>,
        /// Print the outcome as one JSON object on stdout, for orchestrators.
        #[arg(long)]
        json: bool,
        /// Tell the platform how the run went, so it shows in run history (E39-8). Uses the
        /// same address and key or sign-in as `remote`.
        #[arg(long)]
        report: bool,
        /// The platform's address, for --report.
        #[arg(long, env = "CDP_URL")]
        server: Option<String>,
        /// A file whose first line is the key, for --report (default: `CDP_API_KEY`, or a saved
        /// sign-in).
        #[arg(long, env = "CDP_API_KEY_FILE", value_name = "FILE")]
        key_file: Option<std::path::PathBuf>,
        #[command(flatten)]
        params: ParamArgs,
    },
    /// A machine's key for sealed downloads.
    Machine {
        #[command(subcommand)]
        what: MachineCommand,
    },
    /// Serves the seal service: the only process that reads secret values for sealed downloads.
    /// Its token is `CDP_SEALER_TOKEN`; give the API the same token and `CDP_SEALER_URL`.
    Sealer {
        #[arg(long, default_value = "127.0.0.1:8090")]
        listen: std::net::SocketAddr,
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
        #[command(flatten)]
        params: ParamArgs,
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
    Migrate { file: std::path::PathBuf },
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
    /// Converts Talend jobs (.item) that are one straight flow (input, optional tMap,
    /// output) into pipelines and a report; anything else is named, not guessed.
    ConvertTalend {
        /// Files or directories (searched recursively).
        #[arg(required = true)]
        paths: Vec<std::path::PathBuf>,
        /// Directory for the pipelines and report.md.
        #[arg(long)]
        out: std::path::PathBuf,
    },
    /// Sizes a Kettle estate: inventory, complexity scores and effort. Nothing
    /// is converted on disk; passwords are never read.
    AssessKettle {
        /// Files or directories (searched recursively).
        #[arg(required = true)]
        paths: Vec<std::path::PathBuf>,
        /// Directory for assessment.md, .json and .csv.
        #[arg(long)]
        out: std::path::PathBuf,
        /// Time zone the Kettle server ran schedules in.
        #[arg(long, default_value = "UTC")]
        timezone: String,
        /// Hours of work per complexity point; calibrate on the first files migrated.
        #[arg(long, default_value_t = 0.5)]
        hours_per_point: f64,
    },
    /// Generates pipelines from a mapping workbook (.xlsx): sheets Pipelines
    /// and Columns. Valid pipelines are written; the report lists the rest.
    GenerateFromMapping {
        workbook: std::path::PathBuf,
        /// Directory for the pipelines and mapping-report.md.
        #[arg(long)]
        out: std::path::PathBuf,
    },
    /// Runs a `lifecycle: continuous` pipeline: one incremental run every
    /// `poll_interval`, until SIGTERM or Ctrl-C. The run in flight finishes.
    RunContinuous {
        file: std::path::PathBuf,
        /// Stop after this many runs.
        #[arg(long)]
        max_cycles: Option<u64>,
        /// Failed runs in a row before giving up (default 10).
        #[arg(long, default_value_t = 10)]
        max_failures: u32,
        /// Print each run as a JSON line.
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        params: ParamArgs,
    },
    /// Runs a pipeline and writes a data-product manifest: the document, the
    /// pinned input files, the output's digest and the quality result.
    PublishProduct {
        file: std::path::PathBuf,
        /// Manifest file to write.
        #[arg(long)]
        out: std::path::PathBuf,
        #[command(flatten)]
        params: ParamArgs,
    },
    /// Checks a manifest: the inputs are the pinned ones, and running the
    /// recorded document again gives the same output.
    VerifyProduct {
        manifest: std::path::PathBuf,
        /// Print the result as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Deploys a streaming pipeline to `RisingWave` (a source, a materialized
    /// view and optionally a sink) and manages it there.
    Streaming {
        /// explain (print the SQL), deploy, status, pause, resume, drop or update.
        action: StreamingAction,
        file: std::path::PathBuf,
        /// `RisingWave`'s address (`postgres://root@host:4566/dev`) or a `secret://` reference.
        #[arg(long, env = "CDP_RISINGWAVE_URL")]
        risingwave: Option<String>,
        /// For update: the definition that is deployed now.
        #[arg(long)]
        from: Option<std::path::PathBuf>,
        #[arg(long)]
        json: bool,
    },
    /// Registers a pipeline version (and its schedule) in the control database.
    Register {
        file: std::path::PathBuf,
        /// Print JSON, as the REST API answers.
        #[arg(long)]
        json: bool,
        /// This environment's overlay, used when checking the document.
        #[arg(long, env = "CDP_OVERLAY", value_name = "FILE")]
        overlay: Option<std::path::PathBuf>,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Packs a registered version into a bundle to promote to another
    /// environment (dev to test to prod): the same document, unedited.
    Export {
        pipeline: String,
        /// The version to pack (default: the current one).
        #[arg(long)]
        version: Option<i32>,
        /// Bundle file to write (default: standard output).
        #[arg(long)]
        out: Option<std::path::PathBuf>,
        /// This environment's name, recorded in the bundle.
        #[arg(long, env = "CDP_ENVIRONMENT", default_value = "")]
        environment: String,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Registers the version in a promotion bundle here, after checking that
    /// the document is the one that was exported.
    Import {
        bundle: std::path::PathBuf,
        /// Print JSON, as the REST API answers.
        #[arg(long)]
        json: bool,
        /// This environment's overlay, used when checking the document.
        #[arg(long, env = "CDP_OVERLAY", value_name = "FILE")]
        overlay: Option<std::path::PathBuf>,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Queues a run of a registered pipeline now.
    Trigger {
        pipeline: String,
        /// A value for one of the pipeline's parameters, as name=value; repeatable.
        #[arg(long = "param", value_name = "NAME=VALUE")]
        param: Vec<String>,
        /// Print JSON, as the REST API answers.
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Lists recent jobs.
    Jobs {
        #[arg(long)]
        pipeline: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: i64,
        /// Print JSON, as the REST API answers.
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Cancels a queued job.
    Cancel {
        job: i64,
        /// Print JSON, as the REST API answers.
        #[arg(long)]
        json: bool,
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
        /// This environment's overlay file, applied to every job it runs.
        #[arg(long, env = "CDP_OVERLAY", value_name = "FILE")]
        overlay: Option<std::path::PathBuf>,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Runs in a customer's own network: asks the platform for that customer's jobs, runs them
    /// here with secrets from this machine, and reports how they ended. Only this program calls
    /// out; the data and the secrets stay here.
    Agent {
        /// The platform's address (https; http only for this machine).
        #[arg(long, env = "CDP_AGENT_SERVER")]
        server: String,
        /// A file whose first line is the agent's token (given once when the agent is made).
        /// With `--enrol-token-file` it is where the agent's own token is written; it must not
        /// exist yet. A rotated token is written to it too.
        #[arg(long, env = "CDP_AGENT_TOKEN_FILE", value_name = "FILE")]
        token_file: std::path::PathBuf,
        /// A file whose first line is a one-time enrolment token from the console. The agent
        /// trades it for its own token, saves that to `--token-file`, and starts. Not used when
        /// `--token-file` already exists.
        #[arg(long, env = "CDP_AGENT_ENROL_TOKEN_FILE", value_name = "FILE")]
        enrol_token_file: Option<std::path::PathBuf>,
        /// Where a finished run's report waits until the platform has taken it, so a platform
        /// that is away, or a restart, loses no result. Default: `agent-spool` under
        /// `CDP_STATE_DIR` (or the current directory). The platform keeps a job's lease for
        /// `--lease` seconds after the last heartbeat, so choose a lease at least as long as the
        /// outage you want a finished run to survive.
        #[arg(long, env = "CDP_AGENT_SPOOL_DIR", value_name = "DIR")]
        spool_dir: Option<std::path::PathBuf>,
        /// Rotate the agent's token this often, in days (0: never). The old token works for
        /// ten minutes more.
        #[arg(long, default_value_t = 0)]
        rotate_every_days: u32,
        #[arg(long, default_value_t = 1)]
        concurrency: usize,
        /// Lease in seconds; heartbeats renew it every third of that.
        #[arg(long, default_value_t = 60)]
        lease: i32,
        /// Exit when no job is runnable.
        #[arg(long)]
        once: bool,
        /// This environment's overlay file, applied to every job it runs.
        #[arg(long, env = "CDP_OVERLAY", value_name = "FILE")]
        overlay: Option<std::path::PathBuf>,
    },
    /// Works with the platform through its API with a client's own key: list, check, register
    /// and run pipelines and jobs, follow runs, read logs. Needs no database access.
    Remote {
        /// The platform's address (https; http only for this machine).
        #[arg(long, env = "CDP_URL", global = true)]
        server: Option<String>,
        /// A file whose first line is the key; default: the `CDP_API_KEY` variable.
        #[arg(long, env = "CDP_API_KEY_FILE", value_name = "FILE", global = true)]
        key_file: Option<std::path::PathBuf>,
        /// The client to work in, for a key that may work in several (a client's own key needs none).
        #[arg(long, env = "CDP_WORKSPACE", global = true)]
        workspace: Option<String>,
        /// Print the platform's JSON answer instead of text.
        #[arg(long, global = true)]
        json: bool,
        #[command(subcommand)]
        what: RemoteCommand,
    },
    /// Serves the REST API (its description is at /v1/openapi.json).
    Serve {
        /// Address to listen on. A non-loopback address needs OIDC or a token.
        #[arg(long, default_value = "127.0.0.1:8080")]
        listen: std::net::SocketAddr,
        /// A shared bearer token that acts as admin (default: `CDP_API_TOKEN`).
        #[arg(long, env = "CDP_API_TOKEN", hide_env_values = true)]
        token: Option<String>,
        /// A bearer token Prometheus presents to read /metrics, and nothing else.
        #[arg(long, env = "CDP_METRICS_TOKEN", hide_env_values = true)]
        metrics_token: Option<String>,
        /// OIDC issuer URL; access tokens it signs are accepted.
        #[arg(long, env = "CDP_OIDC_ISSUER")]
        oidc_issuer: Option<String>,
        /// The audience access tokens must carry.
        #[arg(long, env = "CDP_OIDC_AUDIENCE", default_value = "cdp")]
        oidc_audience: String,
        /// The claim holding roles or groups (dots descend, e.g. `realm_access.roles`).
        #[arg(long, env = "CDP_OIDC_ROLES_CLAIM", default_value = "roles")]
        oidc_roles_claim: String,
        /// Claim values to roles, e.g. `admin=cdp-admins,viewer=staff`
        /// (default: values are role names).
        #[arg(long, env = "CDP_OIDC_ROLE_MAP", default_value = "")]
        oidc_role_map: String,
        /// The client id registered at the issuer for the console's browser
        /// sign-in (authorization code with PKCE). Its redirect URI is
        /// `<console address>/console`. Unset: the console takes a pasted token.
        #[arg(long, env = "CDP_OIDC_CLIENT_ID")]
        oidc_client_id: Option<String>,
        /// The client secret, for a confidential client (kept on the server).
        #[arg(long, env = "CDP_OIDC_CLIENT_SECRET", hide_env_values = true)]
        oidc_client_secret: Option<String>,
        /// Scopes the console asks for.
        #[arg(long, env = "CDP_OIDC_SCOPE", default_value = "openid profile")]
        oidc_scope: String,
        #[command(flatten)]
        db: DbArgs,
    },
    /// Lists catalogued datasets, or shows one with its runs and lineage.
    Catalog(CatalogArgs),
    /// Exits 0 when an HTTP endpoint answers 2xx, for container health checks.
    Probe {
        /// The URL, such as `http://127.0.0.1:8080/readyz`.
        url: String,
    },
    /// Prints the secret-store policy for one client's own reader token (E37-10).
    SecretPolicy {
        /// The client (its workspace).
        #[arg(long)]
        workspace: String,
        /// The KV v2 mount the client's secrets live in (default: `CDP_SECRETS_MOUNT`, else cdp).
        #[arg(long, env = "CDP_SECRETS_MOUNT", default_value = "cdp")]
        mount: String,
    },
    /// The secret store at `VAULT_ADDR`: whether it is sealed and its key term, or rotate its
    /// encryption key (E39-3). The token comes from `VAULT_TOKEN`.
    SecretStore {
        #[arg(value_enum)]
        action: StoreAction,
        #[arg(long)]
        json: bool,
    },
    /// Lists the audit log, newest first, or checks its hash chain.
    Audit {
        #[arg(long)]
        actor: Option<String>,
        #[arg(long)]
        action: Option<String>,
        #[arg(long, default_value_t = 50)]
        limit: i64,
        /// Check every entry against the hash chain instead of listing.
        #[arg(long)]
        verify: bool,
        /// Ship entries not yet archived to this folder or bucket (E39-2), then stop.
        #[arg(long, value_name = "URL", conflicts_with_all = ["verify", "check_copy"])]
        ship_to: Option<String>,
        /// Compare the table with the archived copy in this folder or bucket (E39-2).
        #[arg(long, value_name = "URL", conflicts_with = "verify")]
        check_copy: Option<String>,
        #[arg(long)]
        json: bool,
        #[command(flatten)]
        db: DbArgs,
    },
}

#[derive(clap::Args)]
struct CatalogArgs {
    /// Part of the namespace, name or description.
    #[arg(long)]
    search: Option<String>,
    #[arg(long)]
    owner: Option<String>,
    #[arg(long)]
    tag: Option<String>,
    /// Datasets with a column so classified, e.g. pii.
    #[arg(long)]
    classification: Option<String>,
    #[arg(long, default_value_t = 100)]
    limit: i64,
    /// Show this dataset: its runs, neighbours and column lineage.
    #[arg(long)]
    dataset: Option<i64>,
    /// With --dataset: the lineage graph this many hops up and downstream.
    #[arg(long)]
    depth: Option<i32>,
    #[arg(long)]
    json: bool,
    #[command(flatten)]
    db: DbArgs,
}

/// Values for a document's `${...}` placeholders (E2-6).
#[derive(clap::Args)]
struct ParamArgs {
    /// A value for one of the pipeline's parameters, as name=value; repeatable.
    #[arg(long = "param", value_name = "NAME=VALUE")]
    param: Vec<String>,
    /// The date or time (UTC) that ${run.date} and ${run.timestamp} stand
    /// for; default now.
    #[arg(long, value_name = "DATE|TIMESTAMP")]
    as_of: Option<String>,
    /// This environment's overlay file (connection settings and parameter
    /// defaults applied to the document without editing it).
    #[arg(long, env = "CDP_OVERLAY", value_name = "FILE")]
    overlay: Option<std::path::PathBuf>,
}

impl ParamArgs {
    fn parse(&self, json: bool) -> pipeline_cli::RunParameters {
        let values = pipeline_cli::RunParameters::from_pairs(self.param.iter().map(String::as_str))
            .unwrap_or_else(|error| fail(vec![error], json));
        let as_of = self.as_of.as_deref().map(|text| {
            pipeline_cli::RunParameters::parse_as_of(text)
                .unwrap_or_else(|error| fail(vec![error], json))
        });
        let overlay = self.overlay.as_deref().map(|path| {
            pipeline_cli::load_overlay(path).unwrap_or_else(|error| fail(vec![error], json))
        });
        pipeline_cli::RunParameters {
            values,
            as_of,
            overlay,
        }
    }
}

#[derive(clap::Args)]
struct DbArgs {
    /// Control database URL (default: `CDP_CONTROL_URL`).
    #[arg(long, env = "CDP_CONTROL_URL")]
    database: String,
    /// Schema for the control tables.
    #[arg(long, env = "CDP_CONTROL_SCHEMA", default_value = "cdp_control")]
    schema: String,
    /// The customer's workspace the command is for (default `default`).
    #[arg(long, env = "CDP_WORKSPACE")]
    workspace: Option<String>,
}

impl DbArgs {
    fn workspace(&self) -> String {
        self.workspace
            .clone()
            .unwrap_or_else(|| "default".to_owned())
    }

    fn db(&self) -> pipeline_cli::control_plane::ControlDb {
        pipeline_cli::control_plane::ControlDb {
            url: self.database.clone(),
            schema: self.schema.clone(),
        }
    }

    fn connect(&self) -> control::Control {
        self.connect_or_fail(false)
    }

    fn connect_or_fail(&self, json: bool) -> control::Control {
        let mut control = self
            .db()
            .connect()
            .unwrap_or_else(|error| fail(vec![error], json));
        let workspace = self.workspace();
        control.for_workspace(&workspace);
        // With customer accounts required (E36-1), a command works only for an active customer.
        if pipeline_cli::api::accounts_required_by_env() {
            match control.account(&workspace) {
                Ok(Some(account)) if account.status == control::accounts::Status::Active => {}
                Ok(_) => fail(
                    vec![
                        platform_core::Diagnostic::invalid(
                            "workspace",
                            format!("no active customer account owns the workspace {workspace}"),
                        )
                        .with_code("PLAT-ACCT-002"),
                    ],
                    json,
                ),
                Err(error) => fail(vec![error], json),
            }
        }
        control
    }
}

fn read_input(file: &std::path::Path) -> String {
    std::fs::read_to_string(file).unwrap_or_else(|error| {
        eprintln!("cannot read {}: {error}", file.display());
        std::process::exit(2);
    })
}

fn remote_dispatch(command: Command) {
    if let Command::Remote {
        server,
        key_file,
        workspace,
        json,
        what,
    } = command
    {
        remote_command(
            server.as_deref(),
            key_file.as_deref(),
            workspace.as_deref(),
            json,
            what,
        );
    }
}

/// `remote login` and `remote logout` (E39-7): no key needed.
fn remote_login(server: Option<&str>, what: &RemoteCommand, json: bool) {
    use pipeline_cli::login;
    match what {
        RemoteCommand::Login { client } => {
            let server = server
                .map(str::to_owned)
                .or_else(|| std::env::var("CDP_URL").ok())
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| {
                    fail(
                        vec![
                            platform_core::Diagnostic::invalid(
                                "remote",
                                "give the platform's address with --server or CDP_URL",
                            )
                            .with_code("PLAT-REMOTE-001"),
                        ],
                        json,
                    )
                });
            // The code goes to stderr, so --json output stays one document.
            let mut tell = |message: &str| eprintln!("{message}");
            match login::login(&server, client.as_deref(), &mut tell) {
                Ok((saved, file)) if json => print_json(&login::summary(&saved, &file)),
                Ok((saved, file)) => println!(
                    "signed in to {}{}; kept in {}",
                    saved.server,
                    saved
                        .client
                        .as_deref()
                        .map(|c| format!(" as a person of {c}"))
                        .unwrap_or_default(),
                    file.display()
                ),
                Err(error) => fail(vec![error], json),
            }
        }
        _ => match login::logout() {
            Ok(had) if json => print_json(
                &serde_json::json!({ "status": if had { "signed_out" } else { "not_signed_in" } }),
            ),
            Ok(true) => println!("signed out"),
            Ok(false) => println!("not signed in"),
            Err(error) => fail(vec![error], json),
        },
    }
}

/// `pipeline-cli remote …`: every command is one API request (or a few, to follow a run).
#[allow(clippy::too_many_lines)] // one match over the subcommands
fn remote_command(
    server: Option<&str>,
    key_file: Option<&std::path::Path>,
    workspace: Option<&str>,
    json: bool,
    what: RemoteCommand,
) {
    use pipeline_cli::remote::{Remote, enc, lines, run_body, text, wait_run};
    use serde_json::Value;
    if matches!(what, RemoteCommand::Login { .. } | RemoteCommand::Logout) {
        remote_login(server, &what, json);
        return;
    }
    let remote = Remote::new(server, key_file, workspace).unwrap_or_else(|e| fail(vec![e], json));
    let done =
        |r: Result<Value, Vec<platform_core::Diagnostic>>| r.unwrap_or_else(|d| fail(d, json));
    let show = |value: &Value, plain: String| {
        if json {
            println!(
                "{}",
                serde_json::to_string_pretty(value).unwrap_or_default()
            );
        } else {
            println!("{plain}");
        }
    };
    let read = |file: &std::path::Path| read_input(file);
    match what {
        // Handled above, before a key is needed.
        RemoteCommand::Login { .. } | RemoteCommand::Logout => {}
        RemoteCommand::Whoami => {
            let me = done(remote.json("GET", "/v1/me", None));
            let plain = format!(
                "{} ({}){}",
                text(&me["subject"]),
                text(&me["role"]),
                me["customers"]
                    .as_array()
                    .map_or(String::new(), |c| format!(
                        " in {}",
                        c.iter().map(text).collect::<Vec<_>>().join(", ")
                    ))
            );
            show(&me, plain);
        }
        RemoteCommand::Connections => {
            let list = done(remote.json("GET", "/v1/sources", None));
            let plain = lines(
                &list,
                &[
                    ("NAME", &|i: &Value| text(&i["name"])),
                    ("TYPE", &|i: &Value| text(&i["connector"])),
                    ("LAST TEST", &|i: &Value| {
                        i["last_test"]["ok"].as_bool().map_or("never".into(), |ok| {
                            if ok { "passed".into() } else { "failed".into() }
                        })
                    }),
                ],
            );
            show(&list, plain);
        }
        RemoteCommand::Pipelines => {
            let list = done(remote.json("GET", "/v1/pipelines", None));
            let end = |e: &Value| {
                format!(
                    "{}{}",
                    text(&e["name"]),
                    e["table"]
                        .as_str()
                        .map_or(String::new(), |t| format!(" · {t}"))
                )
            };
            let plain = lines(
                &list,
                &[
                    ("PIPELINE", &|i: &Value| text(&i["name"])),
                    ("FROM", &|i: &Value| end(&i["from"])),
                    ("TO", &|i: &Value| end(&i["to"])),
                    ("MODE", &|i: &Value| text(&i["mode"])),
                    ("VERSION", &|i: &Value| format!("v{}", text(&i["version"]))),
                    ("LAST RUN", &|i: &Value| text(&i["last_run"]["state"])),
                ],
            );
            show(&list, plain);
        }
        RemoteCommand::Validate { file } => {
            let answer = remote
                .call("POST", "/v1/validate", Some(&read(&file)))
                .unwrap_or_else(|e| fail(vec![e], json));
            let ok = (200..300).contains(&answer.status);
            let body = answer.body.clone();
            if !ok {
                done(answer.ok());
            }
            let warnings = body["warnings"].as_array().map_or(0, Vec::len);
            show(
                &body,
                format!(
                    "valid{}",
                    if warnings == 0 {
                        String::new()
                    } else {
                        format!(", {warnings} warning(s)")
                    }
                ),
            );
        }
        RemoteCommand::Register { file } => {
            let r = done(remote.json("POST", "/v1/pipelines", Some(&read(&file))));
            show(
                &r,
                format!("registered {} v{}", text(&r["name"]), text(&r["version"])),
            );
        }
        RemoteCommand::Run {
            pipeline,
            params,
            wait,
        } => {
            let job = done(remote.json(
                "POST",
                &format!("/v1/pipelines/{}/runs", enc(&pipeline)),
                Some(&run_body(&params)),
            ));
            let id = job["id"].as_i64().unwrap_or_default();
            if !wait {
                show(&job, format!("queued run {id}"));
                return;
            }
            let run = done(wait_run(&remote, id, json));
            show(
                &run,
                format!(
                    "run {id} {} · {} rows written",
                    text(&run["state"]),
                    text(&run["rows_written"])
                ),
            );
            if run["state"] != "succeeded" {
                if let Some(error) = run["error"].as_str() {
                    eprintln!("error: {error}");
                }
                std::process::exit(1);
            }
        }
        RemoteCommand::Runs { pipeline, limit } => {
            let path = format!(
                "/v1/runs?limit={limit}{}",
                pipeline.map_or(String::new(), |p| format!("&pipeline={}", enc(&p)))
            );
            let list = done(remote.json("GET", &path, None));
            let plain = lines(
                &list,
                &[
                    ("RUN", &|i: &Value| text(&i["id"])),
                    ("PIPELINE", &|i: &Value| text(&i["pipeline"])),
                    ("STARTED", &|i: &Value| text(&i["started_at"])),
                    ("ROWS", &|i: &Value| text(&i["rows_written"])),
                    ("RAN ON", &|i: &Value| text(&i["ran_on"])),
                    ("RESULT", &|i: &Value| text(&i["state"])),
                ],
            );
            show(&list, plain);
        }
        RemoteCommand::Logs { run } => {
            let mut after = 0_i64;
            let mut all = Vec::new();
            loop {
                let page = done(remote.json(
                    "GET",
                    &format!("/v1/runs/{run}/logs?after={after}&limit=1000"),
                    None,
                ));
                let got = page["lines"].as_array().cloned().unwrap_or_default();
                let n = got.len();
                all.extend(got);
                after = page["next"].as_i64().unwrap_or(after);
                if n < 1000 {
                    break;
                }
            }
            let plain = all
                .iter()
                .map(|l| {
                    format!(
                        "{}  {:<5}  {}",
                        text(&l["at"]),
                        text(&l["level"]),
                        text(&l["message"])
                    )
                })
                .collect::<Vec<_>>()
                .join("\n");
            show(&Value::Array(all), plain);
        }
        RemoteCommand::Jobs => {
            let list = done(remote.json("GET", "/v1/jobs", None));
            let stages = |i: &Value| {
                i["stages"].as_array().map_or(String::new(), |s| {
                    s.iter()
                        .map(|st| {
                            st.as_array().map_or(String::new(), |p| {
                                p.iter().map(text).collect::<Vec<_>>().join(" + ")
                            })
                        })
                        .collect::<Vec<_>>()
                        .join(" -> ")
                })
            };
            let plain = lines(
                &list,
                &[
                    ("JOB", &|i: &Value| text(&i["name"])),
                    ("STAGES", &stages),
                    ("SCHEDULE", &|i: &Value| text(&i["schedule"]["cron"])),
                    ("LAST RUN", &|i: &Value| text(&i["last_run"]["state"])),
                ],
            );
            show(&list, plain);
        }
        RemoteCommand::RunJob {
            job,
            from_stage,
            wait,
        } => {
            let body =
                serde_json::json!({ "from_stage": from_stage.map_or(0, |s| s.saturating_sub(1)) })
                    .to_string();
            let run =
                done(remote.json("POST", &format!("/v1/jobs/{}/runs", enc(&job)), Some(&body)));
            follow_job(&remote, &run, wait, json);
        }
        RemoteCommand::Download { pipeline, out } => {
            let got = done(remote.json(
                "GET",
                &format!("/v1/pipelines/{}/portable", enc(&pipeline)),
                None,
            ));
            save_download(&got, out, json);
        }
        RemoteCommand::DownloadJob { job, out } => {
            let got = done(remote.json("GET", &format!("/v1/jobs/{}/portable", enc(&job)), None));
            save_download(&got, out, json);
        }
        RemoteCommand::Machines => {
            let got = done(remote.json("GET", "/v1/machines", None));
            if json {
                print_json(&got);
            } else {
                for m in got["machines"].as_array().into_iter().flatten() {
                    println!(
                        "{}\t{}\t{}\tseals={}",
                        m["name"].as_str().unwrap_or(""),
                        m["state"].as_str().unwrap_or(""),
                        m["fingerprint"].as_str().unwrap_or(""),
                        m["seals"]
                    );
                }
            }
        }
        RemoteCommand::AddMachine {
            name,
            public_key,
            description,
        } => {
            let body = serde_json::json!({ "public_key": public_key, "description": description })
                .to_string();
            let got =
                done(remote.json("PUT", &format!("/v1/machines/{}", enc(&name)), Some(&body)));
            if json {
                print_json(&got);
            } else {
                println!(
                    "added machine {name} (key {})",
                    got["fingerprint"].as_str().unwrap_or("")
                );
            }
        }
        RemoteCommand::RevokeMachine { name } => {
            let got = done(remote.json("DELETE", &format!("/v1/machines/{}", enc(&name)), None));
            if json {
                print_json(&got);
            } else {
                println!("revoked machine {name}");
                println!("{}", got["note"].as_str().unwrap_or(""));
            }
        }
        RemoteCommand::Seal {
            pipeline,
            machine,
            days,
            out,
        } => {
            let body = serde_json::json!({ "machine": machine, "days": days }).to_string();
            let got = done(remote.json(
                "POST",
                &format!("/v1/pipelines/{}/sealed", enc(&pipeline)),
                Some(&body),
            ));
            save_download(&got, out, json);
        }
        RemoteCommand::SealJob {
            job,
            machine,
            days,
            out,
        } => {
            let body = serde_json::json!({ "machine": machine, "days": days }).to_string();
            let got = done(remote.json(
                "POST",
                &format!("/v1/jobs/{}/sealed", enc(&job)),
                Some(&body),
            ));
            save_download(&got, out, json);
        }
        RemoteCommand::ResumeJob { run, wait } => {
            let again = done(remote.json("POST", &format!("/v1/job-runs/{run}/resume"), None));
            follow_job(&remote, &again, wait, json);
        }
    }
}

/// Writes a downloaded pipeline or job to a new file and says which secrets it needs.
fn save_download(got: &serde_json::Value, out: Option<std::path::PathBuf>, json: bool) {
    if got.get("sealed").is_some() {
        return save_sealed(got, out, json);
    }
    let path = out.unwrap_or_else(|| got["file"].as_str().unwrap_or("download.yaml").into());
    let written = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .and_then(|mut f| {
            std::io::Write::write_all(&mut f, got["yaml"].as_str().unwrap_or_default().as_bytes())
        });
    if let Err(e) = written {
        fail(
            vec![
                platform_core::Diagnostic::invalid("--out", format!("{}: {e}", path.display()))
                    .with_code("PLAT-REMOTE-004"),
            ],
            json,
        );
    }
    let secrets: Vec<&str> = got["secrets"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(serde_json::Value::as_str)
        .collect();
    if json {
        println!(
            "{}",
            serde_json::json!({ "file": path.display().to_string(), "secrets": secrets })
        );
    } else {
        println!("saved {}", path.display());
        if !secrets.is_empty() {
            println!(
                "on the machine that runs it, these secrets must be readable: {}",
                secrets.join(", ")
            );
        }
        println!("run it with: pipeline-cli run {}", path.display());
    }
}

/// Writes a sealed download to a new file and says where it can be opened.
fn save_sealed(got: &serde_json::Value, out: Option<std::path::PathBuf>, json: bool) {
    let path = out.unwrap_or_else(|| got["file"].as_str().unwrap_or("download.sealed").into());
    let written = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .and_then(|mut f| {
            std::io::Write::write_all(
                &mut f,
                got["sealed"].as_str().unwrap_or_default().as_bytes(),
            )
        });
    if let Err(e) = written {
        fail(
            vec![
                platform_core::Diagnostic::invalid("--out", format!("{}: {e}", path.display()))
                    .with_code("PLAT-REMOTE-004"),
            ],
            json,
        );
    }
    if json {
        println!(
            "{}",
            serde_json::json!({ "file": path.display().to_string(), "machine": got["machine"], "expires_at": got["expires_at"], "secrets": got["secrets"] })
        );
    } else {
        println!(
            "saved {}: only machine {} can open it, until {}",
            path.display(),
            got["machine"].as_str().unwrap_or(""),
            got["expires_at"].as_str().unwrap_or("")
        );
        println!(
            "run it there with: pipeline-cli run {} --machine-key <its key file>",
            path.display()
        );
    }
}

fn follow_job(
    remote: &pipeline_cli::remote::Remote,
    run: &serde_json::Value,
    wait: bool,
    json: bool,
) {
    let id = run["id"].as_i64().unwrap_or_default();
    if !wait {
        if json {
            println!("{}", serde_json::to_string_pretty(run).unwrap_or_default());
        } else {
            println!("started job run {id}");
        }
        return;
    }
    let end = pipeline_cli::remote::wait_job(remote, id, json).unwrap_or_else(|d| fail(d, json));
    if json {
        println!("{}", serde_json::to_string_pretty(&end).unwrap_or_default());
    } else {
        println!("job run {id} {}", end["state"].as_str().unwrap_or_default());
    }
    if end["state"] != "succeeded" {
        if let Some(error) = end["error"].as_str() {
            eprintln!("error: {error}");
        }
        if end["state"] == "failed" {
            eprintln!("resume it from the failed stage with: pipeline-cli remote resume-job {id}");
        }
        std::process::exit(1);
    }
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

/// Prints a failure as JSON on stdout (with `json`) or as text on stderr,
/// and exits with the failure's code.
fn fail(diagnostics: Vec<platform_core::Diagnostic>, json: bool) -> ! {
    if json {
        println!("{}", pipeline_cli::views::failed(&diagnostics));
        std::process::exit(pipeline_cli::exit::code(&diagnostics));
    }
    print_diagnostics(diagnostics)
}

/// Prints a JSON document on stdout.
fn print_json(value: &serde_json::Value) {
    println!("{value}");
}

fn print_jobs(jobs: Result<Vec<control::queue::JobRow>, platform_core::Diagnostic>, json: bool) {
    match jobs {
        Ok(jobs) if json => print_json(
            &jobs
                .iter()
                .map(|j| pipeline_cli::views::job(j, None))
                .collect(),
        ),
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
        Err(error) => fail(vec![error], json),
    }
}

fn checked_with_overlay(
    input: &str,
    overlay: Option<&std::path::Path>,
    json: bool,
) -> pipeline_model::Pipeline {
    let parameters = pipeline_cli::RunParameters {
        overlay: overlay.map(|path| {
            pipeline_cli::load_overlay(path).unwrap_or_else(|error| fail(vec![error], json))
        }),
        ..pipeline_cli::RunParameters::default()
    };
    pipeline_cli::validate_yaml_with_params(input, &parameters).map_or_else(
        |diagnostics| fail(diagnostics, json),
        |(pipeline, _)| pipeline,
    )
}

fn export(
    pipeline: &str,
    version: Option<i32>,
    out: Option<&std::path::Path>,
    environment: &str,
    db: &DbArgs,
) {
    let mut control = db.connect_or_fail(false);
    match audited(
        &mut control,
        "pipeline.export",
        pipeline,
        |c| c.export(pipeline, version, environment, chrono::Utc::now()),
        |b| format!("v{} {}", b.version, &b.hash[..12]),
    ) {
        Ok(bundle) => {
            let text = serde_json::to_string_pretty(&bundle).unwrap_or_default();
            match out {
                Some(path) => {
                    if let Err(error) = std::fs::write(path, format!("{text}\n")) {
                        eprintln!("cannot write {}: {error}", path.display());
                        std::process::exit(pipeline_cli::exit::INTERNAL);
                    }
                    println!(
                        "exported pipeline={} version={} hash={} to {}",
                        bundle.pipeline,
                        bundle.version,
                        bundle.hash,
                        path.display()
                    );
                }
                None => println!("{text}"),
            }
        }
        Err(error) => fail(vec![error], false),
    }
}

fn import(bundle: &std::path::Path, overlay: Option<&std::path::Path>, db: &DbArgs, json: bool) {
    let text = read_input(bundle);
    let bundle: control::registry::Bundle = serde_json::from_str(&text).unwrap_or_else(|e| {
        fail(
            vec![
                platform_core::Diagnostic::invalid(
                    "bundle",
                    format!("not a promotion bundle: {e}"),
                )
                .with_code("PLAT-ENV-002"),
            ],
            json,
        )
    });
    bundle
        .verify()
        .unwrap_or_else(|error| fail(vec![error], json));
    let pipeline = checked_with_overlay(&bundle.yaml, overlay, json);
    if pipeline.metadata.name.as_str() != bundle.pipeline {
        fail(
            vec![
                platform_core::Diagnostic::invalid(
                    "bundle",
                    "the bundle names a different pipeline than its document",
                )
                .with_code("PLAT-ENV-002"),
            ],
            json,
        );
    }
    match audited(
        &mut db.connect_or_fail(json),
        "pipeline.import",
        &bundle.pipeline,
        |c| {
            c.register_from(
                &pipeline,
                &bundle.yaml,
                chrono::Utc::now(),
                Some(&bundle.origin()),
            )
        },
        |r| format!("{} v{} from {}", r.name, r.version, bundle.origin()),
    ) {
        Ok(r) if json => print_json(&pipeline_cli::views::registered(&r)),
        Ok(r) => println!(
            "imported pipeline={} version={} hash={} changed={} from={}",
            r.name,
            r.version,
            r.hash,
            r.changed,
            bundle.origin()
        ),
        Err(error) => fail(vec![error], json),
    }
}

fn register(file: &std::path::Path, overlay: Option<&std::path::Path>, db: &DbArgs, json: bool) {
    let input = read_input(file);
    let workspace = db.workspace();
    let mut control = db.connect_or_fail(json);
    let expanded = pipeline_cli::refs::expand(&mut control, &workspace, &input)
        .unwrap_or_else(|diagnostics| fail(diagnostics, json));
    let pipeline = checked_with_overlay(&expanded, overlay, json);
    let name = pipeline.metadata.name.as_str().to_owned();
    if let Err(error) =
        pipeline_cli::secret_scope::check(&workspace, &expanded, &Default::default())
    {
        fail(vec![error], json);
    }
    match audited(
        &mut control,
        "pipeline.register",
        &name,
        |c| c.register_in(&workspace, &pipeline, &input, chrono::Utc::now(), None),
        |r| format!("{} v{}", r.name, r.version),
    ) {
        Ok(r) if json => print_json(&pipeline_cli::views::registered(&r)),
        Ok(r) => println!(
            "registered pipeline={} version={} changed={} next_fire_at={}",
            r.name,
            r.version,
            r.changed,
            r.next_fire_at
                .map_or_else(|| "-".into(), |t| t.to_rfc3339())
        ),
        Err(error) => fail(vec![error], json),
    }
}

/// Runs a privileged action between audit entries, as the CLI's user.
fn audited<T>(
    control: &mut control::Control,
    action: &str,
    resource: &str,
    run: impl FnOnce(&mut control::Control) -> Result<T, platform_core::Diagnostic>,
    detail: impl FnOnce(&T) -> String,
) -> Result<T, platform_core::Diagnostic> {
    pipeline_cli::control_plane::audited(
        control,
        &pipeline_cli::control_plane::cli_actor(),
        action,
        resource,
        run,
        detail,
    )
}

/// The control-plane subcommands (E9-1, E9-3, E9-4).
fn trigger(pipeline: &str, param: &[String], db: &DbArgs, json: bool) {
    let values = pipeline_cli::RunParameters::from_pairs(param.iter().map(String::as_str))
        .unwrap_or_else(|error| fail(vec![error], json));
    let mut control = db.connect_or_fail(json);
    let key = control::pipeline_key(&db.workspace(), pipeline);
    let pipeline = key.as_str();
    pipeline_cli::control_plane::check_trigger(&mut control, pipeline, &values)
        .unwrap_or_else(|diagnostics| fail(diagnostics, json));
    match audited(
        &mut control,
        "run.trigger",
        pipeline,
        |c| c.trigger_with(pipeline, chrono::Utc::now(), &values),
        |id| format!("job {id}"),
    ) {
        Ok(id) if json => match control.job(id) {
            Ok(job) => print_json(&pipeline_cli::views::job(&job, None)),
            Err(error) => fail(vec![error], true),
        },
        Ok(id) => println!("queued job={id} pipeline={pipeline}"),
        Err(error) => fail(vec![error], json),
    }
}

#[allow(clippy::too_many_lines)] // one arm per control-plane command
fn control_command(command: Command) {
    match command {
        Command::Register {
            file,
            db,
            json,
            overlay,
        } => register(&file, overlay.as_deref(), &db, json),
        Command::Trigger {
            pipeline,
            param,
            db,
            json,
        } => trigger(&pipeline, &param, &db, json),
        Command::Jobs {
            pipeline,
            limit,
            db,
            json,
        } => print_jobs(
            db.connect_or_fail(json)
                .jobs_in(&db.workspace(), pipeline.as_deref(), limit),
            json,
        ),
        Command::Cancel { job, db, json } => {
            let workspace = db.workspace();
            let mut control = db.connect_or_fail(json);
            match audited(
                &mut control,
                "run.cancel",
                &format!("job {job}"),
                |c| {
                    c.job_in(&workspace, job)?;
                    c.cancel_by(job, &pipeline_cli::control_plane::cli_actor())
                },
                |running| {
                    if *running {
                        "stop requested".into()
                    } else {
                        String::new()
                    }
                },
            )
            .and_then(|running| control.job(job).map(|row| (running, row)))
            {
                Ok((_, row)) if json => print_json(&pipeline_cli::views::job(&row, None)),
                Ok((true, _)) => println!("stopping job={job} (it stops at its next batch)"),
                Ok((false, _)) => println!("cancelled job={job}"),
                Err(error) => fail(vec![error], json),
            }
        }
        Command::Audit {
            ship_to,
            check_copy,
            json,
            db,
            ..
        } if ship_to.is_some() || check_copy.is_some() => audit_copy(
            &mut db.connect_or_fail(json),
            ship_to.as_deref(),
            check_copy.as_deref(),
            json,
        ),
        Command::Audit {
            actor,
            action,
            limit,
            verify,
            json,
            db,
            ..
        } => audit(
            &mut db.connect_or_fail(json),
            actor,
            action,
            db.workspace.clone(),
            limit,
            verify,
            json,
        ),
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
            overlay,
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
            options.run.parameters.overlay = overlay.as_deref().map(|path| {
                pipeline_cli::load_overlay(path).unwrap_or_else(|error| fail(vec![error], false))
            });
            // The first SIGTERM or Ctrl-C stops claiming; runs in flight finish.
            for signal in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
                if let Err(error) = signal_hook::flag::register(signal, options.stop.clone()) {
                    eprintln!("warning: cannot handle signal {signal}: {error}");
                }
            }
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

fn agent_command(command: Command) {
    let Command::Agent {
        server,
        token_file,
        enrol_token_file,
        spool_dir,
        rotate_every_days,
        concurrency,
        lease,
        once,
        overlay,
    } = command
    else {
        unreachable!("only the agent command comes here")
    };
    let overlay = overlay.as_deref();
    let (server, token_file) = (server.as_str(), token_file.as_path());
    if let Some(enrol_file) = enrol_token_file.as_deref()
        && !token_file.exists()
    {
        let enrol_token =
            pipeline_cli::agent::read_token(enrol_file).unwrap_or_else(|e| fail(vec![e], false));
        match pipeline_cli::agent::enrol(server, &enrol_token, token_file) {
            Ok(name) => println!(
                "agent {name} enrolled; its token is in {}",
                token_file.display()
            ),
            Err(error) => fail(vec![error], false),
        }
    }
    let token =
        pipeline_cli::agent::read_token(token_file).unwrap_or_else(|e| fail(vec![e], false));
    let mut options = pipeline_cli::agent::AgentOptions::new(server, token);
    options.token_file = Some(token_file.to_path_buf());
    options.spool_dir = Some(spool_dir.unwrap_or_else(|| {
        std::env::var_os("CDP_STATE_DIR")
            .map_or_else(|| std::path::PathBuf::from("."), std::path::PathBuf::from)
            .join("agent-spool")
    }));
    options.rotate_every = (rotate_every_days > 0)
        .then(|| std::time::Duration::from_secs(u64::from(rotate_every_days) * 86_400));
    options.concurrency = concurrency;
    options.lease_seconds = lease;
    options.once = once;
    options.run.parameters.overlay = overlay.map(|path| {
        pipeline_cli::load_overlay(path).unwrap_or_else(|error| fail(vec![error], false))
    });
    // The first SIGTERM or Ctrl-C stops claiming; runs in flight finish.
    for signal in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        if let Err(error) = signal_hook::flag::register(signal, options.stop.clone()) {
            eprintln!("warning: cannot handle signal {signal}: {error}");
        }
    }
    match pipeline_cli::agent::run_agent(&options) {
        Ok(report) => println!(
            "agent succeeded={} failed={}",
            report.succeeded, report.failed
        ),
        Err(error) => print_diagnostics(vec![error]),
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

fn assess_kettle(
    paths: &[std::path::PathBuf],
    out: &std::path::Path,
    timezone: &str,
    hours_per_point: f64,
) {
    let options = kettle::assess::Options { hours_per_point };
    let assessed = pipeline_cli::kettle::assess(paths, &options, timezone)
        .and_then(|a| pipeline_cli::kettle::write_assessment(&a, out).map(|()| a));
    match assessed {
        Ok(a) => {
            let band = |name: &str| a.by_band.get(name).copied().unwrap_or(0);
            println!(
                "{} files: {} low, {} medium, {} high, {} very high; {} points, about {:.0} hours",
                a.files.len(),
                band("low"),
                band("medium"),
                band("high"),
                band("very high"),
                a.total_score,
                a.total_hours
            );
            println!("wrote assessment.md, .json and .csv to {}", out.display());
        }
        Err(error) => print_diagnostics(vec![error]),
    }
}

fn generate_from_mapping(workbook: &std::path::Path, out: &std::path::Path) {
    let result = pipeline_cli::mapping::generate(workbook)
        .and_then(|g| pipeline_cli::mapping::write(&g, out).map(|()| g));
    match result {
        Ok(generated) => {
            let good = generated.iter().filter(|g| g.problems.is_empty()).count();
            println!(
                "{good} of {} pipelines written to {}; see mapping-report.md",
                generated.len(),
                out.display()
            );
            let problems: Vec<_> = generated.into_iter().flat_map(|g| g.problems).collect();
            if !problems.is_empty() {
                print_diagnostics(problems);
            }
        }
        Err(error) => print_diagnostics(vec![error]),
    }
}

fn run_continuous(
    file: &std::path::Path,
    max_cycles: Option<u64>,
    max_failures: u32,
    json: bool,
    params: &ParamArgs,
) {
    let mut options = pipeline_cli::continuous::ContinuousOptions {
        max_cycles,
        max_failures,
        ..pipeline_cli::continuous::ContinuousOptions::default()
    };
    options.run.parameters = params.parse(json);
    // The first SIGTERM or Ctrl-C lets the run in flight finish, then exits.
    for signal in [signal_hook::consts::SIGINT, signal_hook::consts::SIGTERM] {
        if let Err(error) = signal_hook::flag::register(signal, options.stop.clone()) {
            eprintln!("warning: cannot handle signal {signal}: {error}");
        }
    }
    let result = pipeline_cli::continuous::run_continuous(&read_input(file), &options, |cycle| {
        if json {
            println!("{}", serde_json::to_string(cycle).unwrap_or_default());
        } else if let Some(error) = &cycle.error {
            eprintln!("run {} failed: {error}", cycle.number);
        } else {
            println!(
                "run {}: {} rows read, {} written in {} ms",
                cycle.number, cycle.rows_read, cycle.rows_written, cycle.millis
            );
        }
    });
    match result {
        Ok(report) if json => print_json(&serde_json::to_value(&report).unwrap_or_default()),
        Ok(report) => println!(
            "stopped after {} runs ({} failed), {} rows written",
            report.cycles, report.failed_cycles, report.rows_written
        ),
        Err(diagnostics) => print_diagnostics(diagnostics),
    }
}

fn publish_product(file: &std::path::Path, out: &std::path::Path, params: &ParamArgs) {
    let document = read_input(file);
    let parameters = params.parse(false);
    let options = pipeline_cli::RunOptions::default();
    match pipeline_cli::product::publish(&document, &options, &parameters) {
        Ok(manifest) => {
            let text = serde_json::to_string_pretty(&manifest).unwrap_or_default();
            if let Err(error) = std::fs::write(out, text + "\n") {
                fail(
                    vec![platform_core::Diagnostic::invalid("out", error.to_string())],
                    false,
                );
            }
            println!(
                "published {} ({} rows, sha256 {}) to {}",
                manifest.product,
                manifest.output.rows,
                manifest.output.sha256,
                out.display()
            );
        }
        Err(diagnostics) => print_diagnostics(diagnostics),
    }
}

fn verify_product(path: &std::path::Path, json: bool) {
    let manifest: pipeline_cli::product::Manifest = std::fs::read_to_string(path)
        .map_err(|e| e.to_string())
        .and_then(|t| serde_json::from_str(&t).map_err(|e| e.to_string()))
        .unwrap_or_else(|error| {
            fail(
                vec![
                    platform_core::Diagnostic::invalid("manifest", error)
                        .with_code("PLAT-PRODUCT-006"),
                ],
                json,
            )
        });
    let scratch = std::env::temp_dir().join(format!("cdp-verify-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&scratch);
    let result = pipeline_cli::product::verify(&manifest, &scratch);
    let _ = std::fs::remove_dir_all(&scratch);
    match result {
        Ok(verified) if json => print_json(&serde_json::to_value(&verified).unwrap_or_default()),
        Ok(verified) => println!(
            "verified {}: {} rows regenerate to sha256 {} ({} input files unchanged)",
            verified.product, verified.rows, verified.sha256, verified.inputs_checked
        ),
        Err(diagnostics) => fail(diagnostics, json),
    }
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
enum StreamingAction {
    Explain,
    Deploy,
    Status,
    Pause,
    Resume,
    Drop,
    Update,
}

fn streaming(
    action: StreamingAction,
    file: &std::path::Path,
    risingwave: Option<&str>,
    from: Option<&std::path::Path>,
    json: bool,
) {
    use pipeline_cli::streaming::Action;
    let action = match action {
        StreamingAction::Explain => Action::Explain,
        StreamingAction::Deploy => Action::Deploy,
        StreamingAction::Status => Action::Status,
        StreamingAction::Pause => Action::Pause,
        StreamingAction::Resume => Action::Resume,
        StreamingAction::Drop => Action::Drop,
        StreamingAction::Update => Action::Update,
    };
    let document = read_input(file);
    let previous = from.map(read_input);
    match pipeline_cli::streaming::run(action, &document, previous.as_deref(), risingwave) {
        Ok(outcome) if json => print_json(&pipeline_cli::streaming::as_json(&outcome)),
        Ok(outcome) => {
            println!("{} {}", outcome.action, outcome.pipeline);
            for statement in &outcome.statements {
                println!("  {statement};");
            }
            if let Some(status) = outcome.status {
                println!(
                    "state={} source={} view={} sink={} rows={}",
                    status.state,
                    status.source,
                    status.view,
                    status.sink.map_or_else(|| "-".into(), |s| s.to_string()),
                    status.rows.map_or_else(|| "-".into(), |r| r.to_string()),
                );
            }
        }
        Err(diagnostics) if json => fail(diagnostics, true),
        Err(diagnostics) => print_diagnostics(diagnostics),
    }
}

fn file_tools(command: Command) {
    match command {
        Command::Streaming {
            action,
            file,
            risingwave,
            from,
            json,
        } => streaming(action, &file, risingwave.as_deref(), from.as_deref(), json),
        Command::PublishProduct { file, out, params } => publish_product(&file, &out, &params),
        Command::VerifyProduct { manifest, json } => verify_product(&manifest, json),
        Command::RunContinuous {
            file,
            max_cycles,
            max_failures,
            json,
            params,
        } => run_continuous(&file, max_cycles, max_failures, json, &params),
        Command::GenerateFromMapping { workbook, out } => generate_from_mapping(&workbook, &out),
        Command::AssessKettle {
            paths,
            out,
            timezone,
            hours_per_point,
        } => assess_kettle(&paths, &out, &timezone, hours_per_point),
        _ => {}
    }
}

fn print_run(result: Result<pipeline_cli::RunReport, Vec<platform_core::Diagnostic>>, json: bool) {
    if json {
        match &result {
            Ok(report) => print_json(&pipeline_cli::views::run_report(report)),
            Err(diagnostics) => fail(diagnostics.clone(), true),
        }
        std::process::exit(pipeline_cli::exit::SUCCESS);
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

fn probe(url: &str) {
    let agent = connectors::cloud_secrets::agent(std::time::Duration::from_secs(3));
    match agent.get(url).call() {
        Ok(response) if (200..300).contains(&response.status()) => {}
        Ok(response) => {
            eprintln!("{url} answered HTTP {}", response.status());
            std::process::exit(1);
        }
        Err(error) => {
            eprintln!("{url}: {error}");
            std::process::exit(1);
        }
    }
}

fn catalog_command(args: CatalogArgs) {
    let query = control::catalog::DatasetQuery {
        search: args.search,
        owner: args.owner,
        tag: args.tag,
        classification: args.classification,
        workspace: None,
        limit: args.limit,
    };
    catalog(
        &mut args.db.connect_or_fail(args.json),
        &query,
        args.dataset,
        args.depth,
        args.json,
    );
}

fn catalog(
    control: &mut control::Control,
    query: &control::catalog::DatasetQuery,
    dataset: Option<i64>,
    depth: Option<i32>,
    json: bool,
) {
    let value = match (dataset, depth) {
        (Some(id), Some(depth)) => control
            .lineage(id, depth)
            .map(|g| pipeline_cli::views::graph(&g)),
        (Some(id), None) => pipeline_cli::views::dataset_detail(control, id),
        (None, _) => control
            .datasets(query)
            .map(|list| list.iter().map(pipeline_cli::views::dataset).collect()),
    };
    match value {
        Ok(value) if json || dataset.is_some() => {
            println!(
                "{}",
                serde_json::to_string_pretty(&value).unwrap_or_default()
            );
        }
        Ok(value) => {
            for d in value.as_array().into_iter().flatten() {
                println!(
                    "{} {} {} owner={} {}",
                    d["id"],
                    d["namespace"].as_str().unwrap_or_default(),
                    d["name"].as_str().unwrap_or_default(),
                    d["owner"].as_str().unwrap_or("-"),
                    d["last_seen"].as_str().unwrap_or_default()
                );
            }
        }
        Err(error) => fail(vec![error], json),
    }
}

/// Ships the audit log to its archive, or checks the table against it (E39-2).
fn audit_copy(control: &mut control::Control, ship: Option<&str>, check: Option<&str>, json: bool) {
    use pipeline_cli::audit_archive::{Archive, check as compare, ship as send};
    let result = match (ship, check) {
        (Some(url), _) => Archive::open(url).and_then(|a| send(control, &a, 10_000)).map(|done| {
            serde_json::json!({ "status": "shipped", "files": done.files, "entries": done.entries, "last": done.last })
        }),
        (None, Some(url)) => Archive::open(url).and_then(|a| compare(control, &a)).map(|found| {
            serde_json::json!({ "status": "matches", "archived": found.archived, "unshipped": found.unshipped })
        }),
        (None, None) => return,
    };
    match result {
        Ok(report) if json => print_json(&report),
        Ok(report) if report["status"] == "shipped" => println!(
            "audit shipped entries={} files={} last={}",
            report["entries"], report["files"], report["last"]
        ),
        Ok(report) => println!(
            "audit copy matches archived={} unshipped={}",
            report["archived"], report["unshipped"]
        ),
        Err(error) => fail(vec![error], json),
    }
}

fn audit(
    control: &mut control::Control,
    actor: Option<String>,
    action: Option<String>,
    workspace: Option<String>,
    limit: i64,
    verify: bool,
    json: bool,
) {
    if verify {
        match control.verify_audit() {
            Ok(checked) if json => {
                print_json(&serde_json::json!({ "status": "verified", "entries": checked }))
            }
            Ok(checked) => println!("audit log verified entries={checked}"),
            Err(error) => fail(vec![error], json),
        }
        return;
    }
    let query = control::audit::AuditQuery {
        actor,
        action,
        workspace,
        limit,
    };
    match audited(
        control,
        "audit.read",
        "audit_log",
        |c| c.audit_log(&query),
        |e| format!("{} entries", e.len()),
    ) {
        Ok(entries) if json => {
            print_json(&entries.iter().map(pipeline_cli::views::audit).collect())
        }
        Ok(entries) => {
            for e in entries {
                println!(
                    "{} {} {} {} {} {} {}",
                    e.id,
                    e.at.to_rfc3339(),
                    e.actor,
                    e.action,
                    e.resource,
                    e.outcome,
                    e.detail.as_deref().unwrap_or("")
                );
            }
        }
        Err(error) => fail(vec![error], json),
    }
}

fn set_enabled(db: &DbArgs, pipeline: &str, enable: bool) {
    let key = control::pipeline_key(&db.workspace(), pipeline);
    match audited(
        &mut db.connect(),
        if enable {
            "schedule.resume"
        } else {
            "schedule.pause"
        },
        pipeline,
        |c| c.set_enabled(&key, enable, chrono::Utc::now()),
        |()| String::new(),
    ) {
        Ok(()) => println!("pipeline={pipeline} enabled={enable}"),
        Err(error) => print_diagnostics(vec![error]),
    }
}

/// `pipeline serve`: OIDC is `(issuer, audience, roles claim, role map)`; `login`
/// enables the console's browser sign-in.
fn serve(
    listen: std::net::SocketAddr,
    (token, metrics_token): (Option<String>, Option<String>),
    oidc: Option<(String, String, String, String)>,
    login: Option<pipeline_cli::auth::LoginClient>,
    db: &DbArgs,
) {
    let oidc = oidc.filter(|(issuer, ..)| !issuer.is_empty()).map(
        |(issuer, audience, roles_claim, role_map)| {
            let role_map = pipeline_cli::auth::parse_role_map(&role_map)
                .unwrap_or_else(|e| print_diagnostics(vec![e]));
            let config = pipeline_cli::auth::OidcConfig {
                issuer,
                audience,
                roles_claim,
                role_map,
            };
            let mut oidc = pipeline_cli::auth::Oidc::discover(config)
                .unwrap_or_else(|e| print_diagnostics(vec![e]));
            if let Some(login) = login {
                oidc = oidc
                    .with_login(login)
                    .unwrap_or_else(|e| print_diagnostics(vec![e]));
            }
            std::sync::Arc::new(oidc)
        },
    );
    let options = pipeline_cli::api::ApiOptions {
        db: db.db(),
        token: token.filter(|t| !t.is_empty()),
        metrics_token: metrics_token.filter(|t| !t.is_empty()),
        oidc,
    };
    if let Err(error) = pipeline_cli::api::serve(listen, &options) {
        print_diagnostics(vec![error]);
    }
}

fn validate(file: &std::path::Path, json: bool, params: &pipeline_cli::RunParameters) {
    let input = read_input(file);
    if let Some(bundle) = pipeline_cli::bundle::parse(&input) {
        let bundle = bundle.unwrap_or_else(|e| fail(vec![e], json));
        let mut problems = Vec::new();
        for (name, yaml) in &bundle.pipelines {
            if let Err(diagnostics) = pipeline_cli::validate_yaml_with_params(yaml, params) {
                problems.extend(diagnostics.into_iter().map(|d| {
                    let message = format!("{name}: {}", d.message);
                    platform_core::Diagnostic { message, ..d }
                }));
            }
        }
        if !problems.is_empty() {
            fail(problems, json);
        }
        println!(
            "valid job={} stages={} pipelines={}",
            bundle.name,
            bundle.stages.len(),
            bundle.pipelines.len()
        );
        return;
    }
    match pipeline_cli::validate_yaml_with_params(&input, params) {
        Ok((pipeline, warnings)) if json => {
            print_json(&pipeline_cli::views::validated(&pipeline, &warnings));
        }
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
        Err(diagnostics) => fail(diagnostics, json),
    }
}

/// `export` and `import` (E9-6).
fn promotion_command(command: Command) {
    match command {
        Command::Export {
            pipeline,
            version,
            out,
            environment,
            db,
        } => export(&pipeline, version, out.as_deref(), &environment, &db),
        Command::Import {
            bundle,
            json,
            overlay,
            db,
        } => import(&bundle, overlay.as_deref(), &db, json),
        _ => unreachable!("only the promotion commands are routed here"),
    }
}

/// `run`, or `backfill` when given a range.
fn run(
    file: &std::path::Path,
    backfill: Option<pipeline_cli::Backfill>,
    json: bool,
    params: &ParamArgs,
) {
    let options = pipeline_cli::RunOptions {
        backfill,
        parameters: params.parse(json),
        ..pipeline_cli::RunOptions::default()
    };
    print_run(
        pipeline_cli::run_yaml_with(&read_input(file), &options),
        json,
    );
}

fn run_command(command: Command) {
    match command {
        Command::Run {
            file,
            from_stage,
            machine_key,
            json,
            report,
            server,
            key_file,
            params,
        } => {
            let report = report.then_some(Reporting {
                server,
                key_file,
                json,
            });
            run_file(
                &file,
                from_stage,
                machine_key.as_deref(),
                json,
                &params,
                report.as_ref(),
            );
        }
        Command::Backfill {
            file,
            from,
            to,
            json,
            params,
        } => run(
            &file,
            Some(pipeline_cli::Backfill { from, to }),
            json,
            &params,
        ),
        Command::Machine { what } => machine_command(what),
        Command::Sealer { listen } => {
            if let Err(e) = pipeline_cli::sealer::serve(listen) {
                print_diagnostics(vec![e]);
            }
        }
        _ => {}
    }
}

fn machine_command(what: MachineCommand) {
    let failed = |e: platform_core::Diagnostic| -> ! { fail(vec![e], false) };
    match what {
        MachineCommand::Init { out } => {
            let key = pipeline_cli::sealed::MachineKey::generate().unwrap_or_else(|e| failed(e));
            let mut options = std::fs::OpenOptions::new();
            options.write(true).create_new(true);
            #[cfg(unix)]
            std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
            let written = options
                .open(&out)
                .and_then(|mut f| std::io::Write::write_all(&mut f, key.file_text().as_bytes()));
            if let Err(e) = written {
                failed(
                    platform_core::Diagnostic::invalid("--out", format!("{}: {e}", out.display()))
                        .with_code("PLAT-SEAL-007"),
                );
            }
            println!(
                "wrote this machine's private key to {} (keep it here; never copy it)",
                out.display()
            );
            println!("public key, for an admin to add on the platform:");
            println!("{}", key.public_text());
        }
        MachineCommand::PublicKey { key } => {
            let key = pipeline_cli::sealed::MachineKey::parse(&read_input(&key))
                .unwrap_or_else(|e| failed(e));
            println!("{}", key.public_text());
        }
    }
}

/// Opens a sealed file with this machine's key: the document inside, with its secret values
/// made available to this process only.
fn open_sealed(text: &str, machine_key: Option<&std::path::Path>, json: bool) -> String {
    let Some(path) = machine_key else {
        fail(
            vec![platform_core::Diagnostic::invalid(
                "--machine-key",
                "this is a sealed file: give this machine's key with --machine-key <file> (or CDP_MACHINE_KEY)",
            )
            .with_code("PLAT-SEAL-007")],
            json,
        );
    };
    let key = pipeline_cli::sealed::MachineKey::parse(&read_input(path))
        .unwrap_or_else(|e| fail(vec![e], json));
    let payload = pipeline_cli::sealed::open(text, &key, chrono::Utc::now())
        .unwrap_or_else(|e| fail(vec![e], json));
    if !json {
        eprintln!(
            "opened sealed {} {}{} for this machine; {} secret(s); it can be opened until {}",
            payload.kind,
            payload.name,
            payload
                .version
                .map(|v| format!(" version {v}"))
                .unwrap_or_default(),
            payload.secrets.len(),
            payload.expires_at
        );
    }
    let document = payload.document.clone();
    connectors::secrets::use_sealed_values(payload.secrets);
    document
}

/// `run`: one pipeline, or a job file stage by stage; either may be sealed.
/// Where `run --report` sends its reports (E39-8).
struct Reporting {
    server: Option<String>,
    key_file: Option<std::path::PathBuf>,
    json: bool,
}

impl Reporting {
    /// Reports one run; a report that cannot be sent is a warning, not the run's failure.
    fn send(
        &self,
        yaml: &str,
        started: chrono::DateTime<chrono::Utc>,
        result: &Result<pipeline_cli::RunReport, Vec<platform_core::Diagnostic>>,
    ) {
        match pipeline_cli::report::send(
            self.server.as_deref(),
            self.key_file.as_deref(),
            yaml,
            started,
            result,
        ) {
            Ok(id) if !self.json => eprintln!("reported to the platform as run {id}"),
            Ok(_) => {}
            Err(errors) => {
                for e in errors {
                    eprintln!("warning: the run could not be reported: {}", e.redacted());
                }
            }
        }
    }
}

fn run_file(
    file: &std::path::Path,
    from_stage: usize,
    machine_key: Option<&std::path::Path>,
    json: bool,
    params: &ParamArgs,
    report: Option<&Reporting>,
) {
    let mut text = read_input(file);
    if pipeline_cli::sealed::is_sealed(&text) {
        text = open_sealed(&text, machine_key, json);
    }
    let Some(bundle) = pipeline_cli::bundle::parse(&text) else {
        let options = pipeline_cli::RunOptions {
            parameters: params.parse(json),
            ..pipeline_cli::RunOptions::default()
        };
        let started = chrono::Utc::now();
        let result = pipeline_cli::run_yaml_with(&text, &options);
        if let Some(report) = report {
            report.send(&text, started, &result);
        }
        return print_run(result, json);
    };
    let bundle = bundle.unwrap_or_else(|e| fail(vec![e], json));
    let options = pipeline_cli::RunOptions {
        parameters: params.parse(json),
        ..pipeline_cli::RunOptions::default()
    };
    // Each stage starts when the one before it ended.
    let mut started = chrono::Utc::now();
    let steps = pipeline_cli::bundle::run(&bundle, from_stage, &options, |step| {
        if let (Some(report), Some(yaml)) = (report, bundle.pipelines.get(&step.pipeline)) {
            report.send(yaml, started, &step.outcome);
        }
        started = chrono::Utc::now();
        if json {
            return;
        }
        match &step.outcome {
            Ok(report) => eprintln!(
                "stage {} {}: completed rows_read={} rows_written={} quarantined={}",
                step.stage,
                step.pipeline,
                report.rows_read,
                report.rows_written,
                report.quarantined
            ),
            Err(diagnostics) => {
                eprintln!("stage {} {}: failed", step.stage, step.pipeline);
                for d in diagnostics.iter().map(platform_core::Diagnostic::redacted) {
                    eprintln!("  error {d}");
                }
            }
        }
    })
    .unwrap_or_else(|e| fail(vec![e], json));
    let failed = steps.iter().find(|s| s.outcome.is_err());
    if json {
        let view: Vec<serde_json::Value> = steps
            .iter()
            .map(|s| match &s.outcome {
                Ok(r) => serde_json::json!({"stage": s.stage, "pipeline": s.pipeline, "state": "succeeded", "report": pipeline_cli::views::run_report(r)}),
                Err(d) => serde_json::json!({"stage": s.stage, "pipeline": s.pipeline, "state": "failed", "diagnostics": pipeline_cli::views::failed(d)}),
            })
            .collect();
        print_json(
            &serde_json::json!({"job": bundle.name, "state": if failed.is_some() { "failed" } else { "succeeded" }, "steps": view}),
        );
    } else if let Some(step) = failed {
        eprintln!(
            "job {} failed at stage {}; after fixing it, start there with: pipeline-cli run {} --from-stage {}",
            bundle.name,
            step.stage,
            file.display(),
            step.stage
        );
    } else {
        println!(
            "job {} succeeded: {} pipeline run(s)",
            bundle.name,
            steps.len()
        );
    }
    if failed.is_some() {
        std::process::exit(1);
    }
}

/// `serve` with its flags.
fn serve_command(command: Command) {
    let Command::Serve {
        listen,
        token,
        metrics_token,
        oidc_issuer,
        oidc_audience,
        oidc_roles_claim,
        oidc_role_map,
        oidc_client_id,
        oidc_client_secret,
        oidc_scope,
        db,
    } = command
    else {
        return;
    };
    serve(
        listen,
        (token, metrics_token),
        oidc_issuer.map(|issuer| (issuer, oidc_audience, oidc_roles_claim, oidc_role_map)),
        oidc_client_id.map(|client_id| pipeline_cli::auth::LoginClient {
            client_id,
            client_secret: oidc_client_secret.filter(|s| !s.is_empty()),
            scope: oidc_scope,
        }),
        &db,
    );
}

/// Prints the store policy for one client's own reader token (E37-10).
#[derive(Clone, Copy, clap::ValueEnum)]
enum StoreAction {
    Status,
    Rotate,
}

/// `pipeline-cli secret-store status|rotate` (E39-3).
fn secret_store(action: StoreAction, json: bool) {
    let Some(address) = std::env::var("VAULT_ADDR").ok().filter(|a| !a.is_empty()) else {
        fail(
            vec![
                platform_core::Diagnostic::invalid("secret_store", "VAULT_ADDR is not set")
                    .with_code("PLAT-SECRET-004"),
            ],
            json,
        );
    };
    let token = std::env::var("VAULT_TOKEN").ok().filter(|t| !t.is_empty());
    let ca = std::env::var("VAULT_CACERT").ok();
    let result = match action {
        StoreAction::Status => connectors::vault_ops::status(&address, token.as_deref(), ca),
        StoreAction::Rotate => match token.as_deref() {
            Some(token) => connectors::vault_ops::rotate(&address, token, ca),
            None => Err(platform_core::Diagnostic::invalid(
                "secret_store",
                "rotation needs VAULT_TOKEN (sudo on sys/rotate)",
            )
            .with_code("PLAT-SECRET-008")),
        },
    };
    match result {
        Ok(found) if json => print_json(&serde_json::json!({
            "status": if matches!(action, StoreAction::Rotate) { "rotated" } else if found.sealed { "sealed" } else { "unsealed" },
            "initialized": found.initialized,
            "sealed": found.sealed,
            "version": found.version,
            "term": found.term,
            "installed": found.installed,
        })),
        Ok(found) => println!(
            "secret store {} version={} term={} installed={}",
            if found.sealed { "sealed" } else { "unsealed" },
            found.version,
            found.term.map_or_else(|| "-".to_owned(), |t| t.to_string()),
            found.installed.as_deref().unwrap_or("-"),
        ),
        Err(error) => fail(vec![error], json),
    }
}

fn secret_policy(workspace: &str, mount: &str) {
    let plain = |t: &str| {
        !t.is_empty()
            && t.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_'))
    };
    if !plain(workspace) || !plain(mount) || workspace == "default" {
        eprintln!("--workspace and --mount: a client's name and a mount name");
        std::process::exit(2);
    }
    print!("{}", connectors::secrets::client_policy(mount, workspace));
}

/// The command line runs on a thread of its own with a large stack: parsing its arguments and
/// dispatching a command need more than the 1 MiB that Windows gives a process's main thread,
/// which overflowed at start (found by the Windows CI job, E39-9). Linux gives 8 MiB.
fn main() {
    const STACK: usize = 32 << 20;
    match std::thread::Builder::new()
        .name("main".into())
        .stack_size(STACK)
        .spawn(run_cli)
    {
        Ok(cli) => {
            if cli.join().is_err() {
                // The panic has been reported; exit as a panicking main would.
                std::process::exit(101);
            }
        }
        Err(_) => run_cli(),
    }
}

fn run_cli() {
    let cli = Cli::parse();
    pipeline_cli::telemetry::init_logging(matches!(
        cli.command,
        Command::Serve { .. } | Command::Worker { .. } | Command::Scheduler { .. }
    ));
    match cli.command {
        Command::Validate { file, json, params } => validate(&file, json, &params.parse(json)),
        command @ Command::Serve { .. } => serve_command(command),
        command @ (Command::RunContinuous { .. }
        | Command::Streaming { .. }
        | Command::GenerateFromMapping { .. }
        | Command::PublishProduct { .. }
        | Command::VerifyProduct { .. }
        | Command::AssessKettle { .. }) => file_tools(command),
        Command::ConvertKettle {
            paths,
            out,
            timezone,
        } => convert_kettle(&paths, &out, timezone),
        command @ Command::Agent { .. } => agent_command(command),
        command @ Command::Remote { .. } => remote_dispatch(command),
        Command::ConvertTalend { paths, out } => {
            match pipeline_cli::talend::convert(&paths)
                .and_then(|c| pipeline_cli::talend::write(&c, &out).map(|()| c))
            {
                Ok(c) => println!(
                    "talend: {}/{} jobs converted, report in {}",
                    c.jobs.iter().filter(|j| j.pipeline.is_some()).count(),
                    c.jobs.len(),
                    out.join("report.md").display()
                ),
                Err(error) => print_diagnostics(vec![error]),
            }
        }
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
        Command::Explain { file, json, params } => match if json {
            pipeline_cli::explain_yaml_with(&read_input(&file), &params.parse(json))
        } else {
            pipeline_cli::explain_text_yaml_with(&read_input(&file), &params.parse(json))
        } {
            Ok(explain) => println!("{explain}"),
            Err(diagnostics) => fail(diagnostics, json),
        },
        Command::DryRun { file, params } => match pipeline_cli::dry_run_yaml_with(
            &read_input(&file),
            &pipeline_cli::RunOptions {
                parameters: params.parse(false),
                ..pipeline_cli::RunOptions::default()
            },
        ) {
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
        | Command::Worker { .. }
        | Command::Audit { .. }) => control_command(command),
        Command::Catalog(args) => catalog_command(args),
        Command::Probe { url } => probe(&url),
        Command::SecretPolicy { workspace, mount } => secret_policy(&workspace, &mount),
        Command::SecretStore { action, json } => secret_store(action, json),
        command @ (Command::Export { .. } | Command::Import { .. }) => promotion_command(command),
        command @ (Command::Run { .. }
        | Command::Backfill { .. }
        | Command::Machine { .. }
        | Command::Sealer { .. }) => run_command(command),
    }
}
