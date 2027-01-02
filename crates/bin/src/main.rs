//! CLI entry point. This is the only crate that turns typed errors into exit
//! codes and human-readable diagnostics.

mod backfill;
mod config;
mod keys;
mod lease;
mod reconcile;
mod recovery;
mod reindex;
mod reload;
mod resnapshot;
mod run;
#[cfg(test)]
mod sim;
mod supervisor;
mod verify;
mod workspace;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use pg2osync_core::Position;
use pg2osync_core::sink::Health;
use pg2osync_source::Lsn;
use std::path::{Path, PathBuf};

#[derive(Parser)]
#[command(
    name = "pg2osync",
    version,
    about = "Real-time PostgreSQL/MySQL to OpenSearch, Quorix and Elasticsearch sync"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

/// Where the configuration comes from: one file, or a directory of them.
///
/// Alternatives everywhere they appear — a command reads one file or one
/// directory, and clap refuses both.
#[derive(clap::Args)]
struct ConfigArgs {
    #[arg(
        short,
        long,
        value_name = "FILE",
        default_value = "pg2osync.toml",
        group = "configs"
    )]
    config: PathBuf,
    /// Every *.toml directly in this directory, loaded and validated as one
    /// set.
    #[arg(long, value_name = "DIR", group = "configs")]
    config_dir: Option<PathBuf>,
}

#[derive(Subcommand)]
enum Command {
    /// Initial load plus continuous streaming (main mode).
    ///
    /// A directory runs as one process: one metrics port, one /synced
    /// endpoint, and a pipeline of its own per file.
    Run {
        #[command(flatten)]
        config: ConfigArgs,
        /// Act on this source only. Without it, every source the config
        /// names.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
        /// Allow one automatic recovery even if the 24-hour cap was reached.
        /// History divergence checks remain enforced.
        #[arg(long)]
        allow_recovery: bool,
    },
    /// Validate the config and check both connections.
    ///
    /// A directory is checked as one set — two sources sharing a slot, an
    /// index or a name — and every failure in it is reported, not the first.
    Validate {
        #[command(flatten)]
        config: ConfigArgs,
        /// Act on this source only. Without it, every source the config
        /// names.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
    },
    /// Create source-side objects and target indices, then exit.
    Bootstrap {
        #[command(flatten)]
        config: ConfigArgs,
        /// Act on this source only. Without it, every source the config
        /// names.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
    },
    /// Show the checkpoint and the source's current position.
    Status {
        #[command(flatten)]
        config: ConfigArgs,
        /// Act on this source only. Without it, every source the config
        /// names.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
        /// Exit 0 only once the checkpoint has reached the source's current
        /// position, so a script can wait instead of comparing by eye.
        #[arg(long)]
        caught_up: bool,
        /// Seconds to keep checking with --caught-up.
        #[arg(long, default_value_t = 0)]
        timeout: u64,
        /// Exit non-zero when any slot is holding more than this many MB of
        /// WAL, so a scheduled check catches a pipeline that has been down
        /// long enough to threaten the source's disk.
        #[arg(long, value_name = "MB")]
        max_retained_mb: Option<u64>,
    },
    /// Point an alias at this config's index, atomically.
    SwitchAlias {
        #[command(flatten)]
        config: ConfigArgs,
        /// Which source to act on. Required when --config-dir names more
        /// than one.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
        /// The alias to move. Applies to the single configured table; for a
        /// templated one, the section's `alias` template, verbatim.
        #[arg(long)]
        alias: String,
    },
    /// Compare each index against its source table and report documents whose
    /// row is gone. Reports only unless --delete is given. PostgreSQL sources
    /// only.
    Reconcile {
        #[command(flatten)]
        config: ConfigArgs,
        /// Which source to act on. Required when --config-dir names more
        /// than one.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
        /// Remove the documents instead of only naming them.
        #[arg(long)]
        delete: bool,
    },
    /// Write a starter config, checking the tables it names against the source.
    ///
    /// The first thing anyone needs and the one thing the other subcommands
    /// cannot do: every one of them takes a `-c FILE` that has to exist first.
    Init {
        /// Where to write it. Refuses to overwrite without --force.
        #[arg(short, long, value_name = "FILE", default_value = "pg2osync.toml")]
        config: PathBuf,
        /// Tables to sync. An unqualified name is qualified from the source, so
        /// `--table users` becomes `public.users` rather than an error later.
        #[arg(long = "table", value_name = "TABLE")]
        tables: Vec<String>,
        /// Source URL. Defaults to $PG2OSYNC_SOURCE_URL, which is also what the
        /// generated config reads at run time.
        #[arg(long, value_name = "URL")]
        source: Option<String>,
        /// Target URL.
        #[arg(long, value_name = "URL", default_value = "http://localhost:9200")]
        target: String,
        /// "postgres" (default) or "mysql".
        #[arg(long, default_value = "postgres")]
        flavor: String,
        #[arg(long)]
        force: bool,
    },
    /// Print the SQL a DBA needs to run, derived from the config.
    SetupSql {
        #[command(flatten)]
        config: ConfigArgs,
        /// Which source to act on. Required when --config-dir names more
        /// than one.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
    },
    /// Read one table again into its index, without reloading everything else.
    ///
    /// Adds and updates; never deletes — `reconcile` is the other half. Safe to
    /// run while the pipeline is streaming: its rows carry the position they were
    /// read at, so a concurrent change wins.
    Resnapshot {
        #[command(flatten)]
        config: ConfigArgs,
        /// Which source to act on. Required when --config-dir names more
        /// than one.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
        /// Qualified table name, as it appears in the config.
        #[arg(long, value_name = "SCHEMA.TABLE")]
        table: String,
        /// SQL predicate narrowing what is re-read, e.g. "tenant_id = 42".
        #[arg(long = "where", value_name = "PREDICATE")]
        filter: Option<String>,
    },
    /// Rebuild one table's index under a fresh name and point an alias at it.
    ///
    /// Stop the pipeline first: the fresh index is one the stream is not
    /// writing to, so a row that changes during the rebuild has nothing there
    /// to lose to. The checkpoint does not move, so the restart replays
    /// everything committed since.
    Reindex {
        #[command(flatten)]
        config: ConfigArgs,
        /// Which source to act on. Required when --config-dir names more
        /// than one.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
        /// Qualified table name, as it appears in the config.
        #[arg(long, value_name = "SCHEMA.TABLE")]
        table: String,
        /// The alias to point at the rebuilt index. For a templated table, the
        /// section's `alias` template, verbatim.
        #[arg(long)]
        alias: String,
        /// Delete whichever index is left holding the documents from before the
        /// rebuild. Kept by default: it is the rollback, one switch away.
        #[arg(long)]
        drop_old: bool,
    },
    /// List the documents the target refused and, with --replay, submit them
    /// again once the mapping that refused them is fixed.
    ///
    /// The quarantine store belongs to the target, not to a source: every
    /// source writing to that target shares it. So --source picks the
    /// configuration this reaches the target with, not which documents are
    /// listed.
    Rejects {
        #[command(flatten)]
        config: ConfigArgs,
        /// Which source to act on. Required when --config-dir names more
        /// than one.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
        /// Submit each one again, clearing the ones the target now accepts.
        #[arg(long)]
        replay: bool,
        /// Source table (`schema.table`) to replay from when an older reject
        /// without stored source identity lives in an index fed by multiple tables.
        /// Must be paired with one or more `--id` flags.
        #[arg(long, value_name = "SCHEMA.TABLE")]
        table: Option<String>,
        /// Reject store document id(s) to replay (repeatable). Required with
        /// `--table` for legacy rejects without a stored source table in a shared index.
        #[arg(long = "id", value_name = "REJECT_ID")]
        ids: Vec<String>,
        /// How many to show.
        #[arg(long, default_value_t = 20)]
        limit: usize,
    },
    /// Drop the replication slot (PostgreSQL only).
    DropSlot {
        #[command(flatten)]
        config: ConfigArgs,
        /// Which source to act on. Required when --config-dir names more
        /// than one.
        #[arg(long, value_name = "NAME")]
        source: Option<String>,
        /// Also drop the publication. Off by default: a second pipeline may be
        /// reading the same one.
        #[arg(long)]
        publication: bool,
    },
}

/// How log lines are written. An environment variable rather than a config key
/// because the format belongs to whoever collects the logs of a deployment, not
/// to the pipeline the config describes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LogFormat {
    Text,
    Json,
}

impl LogFormat {
    fn parse(value: &str) -> Result<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "text" => Ok(Self::Text),
            "json" => Ok(Self::Json),
            other => bail!("PG2OSYNC_LOG_FORMAT is \"{other}\": expected \"text\" or \"json\""),
        }
    }

    fn from_env() -> Result<Self> {
        match std::env::var("PG2OSYNC_LOG_FORMAT") {
            Ok(value) => Self::parse(&value),
            Err(_) => Ok(Self::Text),
        }
    }
}

/// Install the subscriber: the filter, then the traces, then the format, on one
/// registry.
///
/// The filter goes in behind a reload layer, which is what lets `[log] filter`
/// change on a running process. It is the outermost layer, so turning a level
/// up or down decides what is exported as well as what is printed.
fn init_logging(
    format: LogFormat,
    traces: Option<impl tracing_subscriber::Layer<LogRegistry> + Send + Sync + 'static>,
) {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    let (filter, handle) = tracing_subscriber::reload::Layer::new(reload::default_filter());
    reload::set_filter_reload(std::sync::Arc::new(move |filter| {
        handle.reload(filter).map_err(|e| e.to_string())
    }));
    let base = tracing_subscriber::registry().with(filter).with(traces);
    let fmt = tracing_subscriber::fmt::layer();
    match format {
        LogFormat::Text => base.with(fmt).init(),
        // Flattened, so a collector reads the event's own fields as top-level
        // keys beside level and target rather than under a nested object.
        LogFormat::Json => base.with(fmt.json().flatten_event(true)).init(),
    }
}

/// What the trace layer is layered onto: the registry plus the reloadable
/// filter, which is what is built before any format layer is added.
type LogRegistry = tracing_subscriber::layer::Layered<
    tracing_subscriber::reload::Layer<tracing_subscriber::EnvFilter, tracing_subscriber::Registry>,
    tracing_subscriber::Registry,
>;

/// Where traces go, and how many of them.
///
/// Environment variables rather than config keys, for the reason the log format
/// is one: the tracing backend belongs to whoever runs the deployment, not to
/// the pipeline the config file describes. No endpoint means nothing is built —
/// no exporter, no batch thread, no connection attempt.
#[derive(Debug, PartialEq)]
struct TraceExport {
    endpoint: String,
    /// Fraction of traces to keep, honoured only where nothing upstream has
    /// already decided: a caller's sampled `traceparent` outranks it.
    ratio: f64,
    service_name: String,
}

impl TraceExport {
    fn from_env() -> Result<Option<Self>> {
        Self::parse(
            std::env::var("PG2OSYNC_OTLP_ENDPOINT").ok().as_deref(),
            std::env::var("PG2OSYNC_OTLP_SAMPLE_RATIO").ok().as_deref(),
            std::env::var("PG2OSYNC_OTLP_SERVICE_NAME").ok().as_deref(),
        )
    }

    /// Kept separate from `from_env` so the rules can be tested without a
    /// process environment every other test in the binary shares.
    fn parse(
        endpoint: Option<&str>,
        ratio: Option<&str>,
        service_name: Option<&str>,
    ) -> Result<Option<Self>> {
        let Some(endpoint) = endpoint.map(str::trim).filter(|e| !e.is_empty()) else {
            return Ok(None);
        };
        let ratio = match ratio.map(str::trim).filter(|r| !r.is_empty()) {
            Some(raw) => raw
                .parse::<f64>()
                .ok()
                .filter(|r| (0.0..=1.0).contains(r))
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "PG2OSYNC_OTLP_SAMPLE_RATIO is {raw:?}: expected a number \
                         from 0.0 to 1.0"
                    )
                })?,
            None => 1.0,
        };
        Ok(Some(Self {
            endpoint: endpoint.to_string(),
            ratio,
            service_name: service_name
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("pg2osync")
                .to_string(),
        }))
    }
}

/// An exporter that says the collector is unreachable once, then stops saying
/// it.
///
/// A tracing backend that is down must cost the pipeline nothing: the batch
/// processor drops the spans it could not send and replication carries on, and
/// the operator gets one line rather than one per batch for as long as the
/// outage lasts.
#[derive(Debug)]
struct QuietExporter<E> {
    inner: E,
    complained: std::sync::atomic::AtomicBool,
}

impl<E: opentelemetry_sdk::trace::SpanExporter> opentelemetry_sdk::trace::SpanExporter
    for QuietExporter<E>
{
    async fn export(
        &self,
        batch: Vec<opentelemetry_sdk::trace::SpanData>,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        let result = self.inner.export(batch).await;
        if let Err(e) = &result
            && !self
                .complained
                .swap(true, std::sync::atomic::Ordering::Relaxed)
        {
            tracing::warn!(target: "pg2osync::traces",
                "spans are not reaching the OTLP endpoint and are being dropped; \
                 replication is unaffected: {e}");
        }
        result
    }

    fn shutdown_with_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> opentelemetry_sdk::error::OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn force_flush(&self) -> opentelemetry_sdk::error::OTelSdkResult {
        self.inner.force_flush()
    }

    fn set_resource(&mut self, resource: &opentelemetry_sdk::Resource) {
        self.inner.set_resource(resource);
    }
}

/// Build the OTLP exporter and the provider that owns it.
///
/// Called from inside the tokio runtime, which the tonic client needs.
fn build_tracer_provider(cfg: &TraceExport) -> Result<opentelemetry_sdk::trace::SdkTracerProvider> {
    use opentelemetry_otlp::WithExportConfig;

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(&cfg.endpoint)
        .build()
        .with_context(|| format!("cannot build an OTLP exporter for {}", cfg.endpoint))?;
    Ok(opentelemetry_sdk::trace::SdkTracerProvider::builder()
        .with_batch_exporter(QuietExporter {
            inner: exporter,
            complained: std::sync::atomic::AtomicBool::new(false),
        })
        // Parent-based, so a caller who decided to sample their own request has
        // decided for the writes that request waits on as well.
        .with_sampler(opentelemetry_sdk::trace::Sampler::ParentBased(Box::new(
            opentelemetry_sdk::trace::Sampler::TraceIdRatioBased(cfg.ratio),
        )))
        .with_resource(
            opentelemetry_sdk::Resource::builder()
                .with_service_name(cfg.service_name.clone())
                .build(),
        )
        .build())
}

/// Continues a caller's trace into the wait `/synced` performs.
///
/// It lives here because this is the only crate that may name an OpenTelemetry
/// type: the engine hands over a `tracing` span and the header it was given,
/// and knows nothing about what happens to either. Process-wide, like the
/// subscriber it belongs to, and set only when traces are on — so the endpoint
/// links nothing while nothing is exporting.
static TRACE_LINK: std::sync::OnceLock<pg2osync_engine::api::TraceLink> =
    std::sync::OnceLock::new();

pub(crate) fn trace_link() -> Option<pg2osync_engine::api::TraceLink> {
    TRACE_LINK.get().cloned()
}

fn install_trace_link() {
    let _ = TRACE_LINK.set(std::sync::Arc::new(|span, traceparent| {
        use opentelemetry::propagation::TextMapPropagator;
        use tracing_opentelemetry::OpenTelemetrySpanExt;

        let carrier =
            std::collections::HashMap::from([("traceparent".to_string(), traceparent.to_string())]);
        let parent =
            opentelemetry_sdk::propagation::TraceContextPropagator::new().extract(&carrier);
        // A header that is not a W3C context extracts to an empty context,
        // which `set_parent` treats as no parent at all: a malformed header
        // costs the caller the link, never the request.
        let _ = span.set_parent(parent);
    }));
}

#[tokio::main]
async fn main() -> Result<()> {
    // Arguments first: `--help` and a mistyped subcommand exit here, and
    // neither should have built an exporter on the way.
    let command = Cli::parse().command;
    let format = LogFormat::from_env()?;
    // Read before anything is built, so a typo in either variable is a refusal
    // at startup rather than a pipeline that runs half-configured.
    let (provider, layer) = match TraceExport::from_env()? {
        Some(cfg) => {
            let provider = build_tracer_provider(&cfg)?;
            let layer = tracing_opentelemetry::layer().with_tracer(
                opentelemetry::trace::TracerProvider::tracer(&provider, "pg2osync"),
            );
            (Some(provider), Some(layer))
        }
        None => (None, None),
    };
    init_logging(format, layer);
    if provider.is_some() {
        install_trace_link();
    }

    let result = run_command(command).await;

    // The spans of the last batch are still in the batch processor's queue when
    // the pipeline returns from its drain; without this they are lost exactly
    // when a trace is most wanted, on the shutdown that ended the run.
    if let Some(provider) = provider
        && let Err(e) = provider.shutdown()
    {
        tracing::warn!(target: "pg2osync::traces", "the last spans were not flushed: {e}");
    }
    result
}

async fn run_command(command: Command) -> Result<()> {
    match command {
        Command::Run {
            config,
            source,
            allow_recovery,
        } => {
            run::set_allow_recovery(allow_recovery);
            pipeline(chosen_sources(&config, source.as_deref())?, run::Mode::Run).await
        }
        Command::Bootstrap { config, source } => {
            pipeline(
                chosen_sources(&config, source.as_deref())?,
                run::Mode::Bootstrap,
            )
            .await
        }
        Command::Validate { config, source } => {
            validate(chosen_sources(&config, source.as_deref())?).await
        }
        Command::Status {
            config,
            source,
            caught_up,
            timeout,
            max_retained_mb,
        } => {
            status(
                chosen_sources(&config, source.as_deref())?,
                caught_up,
                timeout,
                max_retained_mb,
            )
            .await
        }
        Command::Reconcile {
            config,
            source,
            delete,
        } => reconcile_cmd(one_source(&config, source.as_deref(), "reconcile")?, delete).await,
        Command::SwitchAlias {
            config,
            source,
            alias,
        } => {
            switch_alias(
                one_source(&config, source.as_deref(), "switch-alias")?,
                &alias,
            )
            .await
        }
        Command::Init {
            config,
            tables,
            source,
            target,
            flavor,
            force,
        } => init(&config, &tables, source, &target, &flavor, force).await,
        Command::SetupSql { config, source } => {
            setup_sql(one_source(&config, source.as_deref(), "setup-sql")?)
        }
        Command::Resnapshot {
            config,
            source,
            table,
            filter,
        } => {
            resnapshot_cmd(
                one_source(&config, source.as_deref(), "resnapshot")?,
                &table,
                filter,
            )
            .await
        }
        Command::Reindex {
            config,
            source,
            table,
            alias,
            drop_old,
        } => {
            let (chosen, workspace) = one_source_in(&config, source.as_deref(), "reindex")?;
            reindex_cmd(&chosen, &workspace, &table, &alias, drop_old).await
        }
        Command::Rejects {
            config,
            source,
            replay,
            table,
            ids,
            limit,
        } => {
            rejects_cmd(
                one_source(&config, source.as_deref(), "rejects")?,
                replay,
                table.as_deref(),
                &ids,
                limit,
            )
            .await
        }
        Command::DropSlot {
            config,
            source,
            publication,
        } => {
            drop_slot(
                one_source(&config, source.as_deref(), "drop-slot")?,
                publication,
            )
            .await
        }
    }
}

/// Every source the command was pointed at, narrowed to one when `--source`
/// names one.
fn chosen_sources(config: &ConfigArgs, source: Option<&str>) -> Result<workspace::Workspace> {
    let ws = workspace::Workspace::load(&config.config, config.config_dir.as_deref())?;
    match source {
        Some(name) => ws.only(name),
        None => Ok(ws),
    }
}

/// The single source a maintenance command acts on.
///
/// These commands rebuild an index, drop a slot, re-read a table: each one
/// changes what one source owns, and a directory does not say which. Rather
/// than picking the first file or running over all of them, the name is asked
/// for — the destructive ones are the last place to guess.
fn one_source(
    config: &ConfigArgs,
    source: Option<&str>,
    command: &str,
) -> Result<config::AppConfig> {
    one_source_in(config, source, command).map(|(chosen, _)| chosen.cfg)
}

/// The single source a maintenance command acts on, and every source it was
/// loaded beside, for a command whose result is an edit to its file.
fn one_source_in(
    config: &ConfigArgs,
    source: Option<&str>,
    command: &str,
) -> Result<(workspace::Source, workspace::Workspace)> {
    let all = workspace::Workspace::load(&config.config, config.config_dir.as_deref())?;
    let ws = match source {
        Some(name) => all.clone().only(name)?,
        None => all.clone(),
    };
    if ws.sources.len() > 1 {
        let names: Vec<&str> = ws.sources.iter().map(|s| s.name.as_str()).collect();
        bail!(
            "{command} acts on one source, and this directory has {}: {}. Name one \
             with --source",
            names.len(),
            names.join(", ")
        );
    }
    // A workspace that loaded holds at least one source: an empty directory is
    // refused by the loader, and `only` refuses a name that matches nothing.
    let chosen = ws
        .sources
        .into_iter()
        .next()
        .expect("a loaded workspace has a source");
    Ok((chosen, all))
}

/// Hand the workspace to the supervisor. One source or thirty is the same
/// call: the shutdown signal is the process's, and so is the exit code.
async fn pipeline(ws: workspace::Workspace, mode: run::Mode) -> Result<()> {
    supervisor::run_all(ws, shutdown_signal(), mode).await
}

/// Write a starter config, and check what it names against the real source.
///
/// The friction this removes was measured rather than guessed: every other
/// subcommand needs a `-c FILE`, nothing created one, so the first step was
/// reading a 500-line reference — and the first hand-written attempt failed on
/// an unqualified table name. So this qualifies names from the catalogue, says
/// which tables are eligible when none are given, and prints the two commands
/// that come next.
async fn init(
    path: &Path,
    tables: &[String],
    source: Option<String>,
    target: &str,
    flavor: &str,
    force: bool,
) -> Result<()> {
    if path.exists() && !force {
        bail!(
            "{} already exists; pass --force to overwrite it",
            path.display()
        );
    }
    let mysql = flavor == "mysql";
    if !mysql && flavor != "postgres" && flavor != "postgresql" {
        bail!("--flavor must be \"postgres\" or \"mysql\", not {flavor:?}");
    }
    let source_url = source.or_else(|| std::env::var("PG2OSYNC_SOURCE_URL").ok());

    // Everything below is advice, not a requirement: a config can be written
    // without ever reaching the database, which is what makes this work before
    // the credentials exist.
    let mut resolved: Vec<SourceTable> = Vec::new();
    let mut notes: Vec<String> = Vec::new();
    match &source_url {
        Some(url) => match eligible_tables(url, mysql).await {
            Ok(found) => {
                let names: Vec<String> = found.iter().map(|t| t.qualified.clone()).collect();
                if found.is_empty() {
                    notes.push("no tables were found in the source".into());
                }
                for wanted in tables {
                    match qualify(wanted, &names) {
                        Some(full) => resolved.push(SourceTable {
                            keyed: found.iter().any(|t| t.qualified == full && t.keyed),
                            qualified: full,
                        }),
                        None => bail!(
                            "table {wanted:?} does not exist in the source. Tables it can \
                             sync: {}",
                            preview(&names)
                        ),
                    }
                }
                if tables.is_empty() && !found.is_empty() {
                    notes.push(format!(
                        "tables available to sync: {}. Add one with --table, or edit the \
                         [sync.*] section below",
                        preview(&names)
                    ));
                }
            }
            Err(e) => notes.push(format!(
                "could not read the source catalogue ({e}); the table names below are \
                 unchecked"
            )),
        },
        None => notes.push(
            "no source URL given and PG2OSYNC_SOURCE_URL is unset, so nothing was checked \
             against the database"
                .into(),
        ),
    }
    if resolved.is_empty() {
        // A placeholder rather than an empty file: a config with no table is
        // rejected at load time, and an example is what makes the shape obvious.
        resolved.push(SourceTable {
            qualified: if mysql {
                "appdb.users".into()
            } else {
                "public.users".into()
            },
            keyed: true,
        });
    }

    std::fs::write(path, starter_config(&resolved, target, mysql))
        .with_context(|| format!("cannot write {}", path.display()))?;

    println!("✓ wrote {}", path.display());
    for note in &notes {
        println!("  note: {note}");
    }
    println!();
    println!("Next:");
    if source_url.is_none() {
        println!("  export PG2OSYNC_SOURCE_URL=\"postgres://user:pass@host:5432/db\"");
    }
    // `-c` only when it is not the default, so the printed commands are the
    // shortest ones that actually work.
    let flag = if path == Path::new("pg2osync.toml") {
        String::new()
    } else {
        format!(" -c {}", path.display())
    };
    println!("  pg2osync validate{flag}     # checks both ends and the server's settings");
    println!("  pg2osync run{flag}          # initial load, then streaming");
    Ok(())
}

/// A table `init` found in the source.
struct SourceTable {
    qualified: String,
    /// Whether it has a primary key. Without one the starter config declares
    /// it `append_only`, which is the only way such a table syncs.
    keyed: bool,
}

/// Every base table in the source, and whether it has a primary key.
async fn eligible_tables(source_url: &str, mysql: bool) -> Result<Vec<SourceTable>> {
    if mysql {
        let url = url::Url::parse(source_url).context("source url is not a valid URL")?;
        let tls = pg2osync_source::tls::TlsSettings::resolve(
            source_url,
            pg2osync_source::tls::ConfiguredTls::default(),
        )?;
        let mut conn = pg2osync_source_mysql::connection::MySqlConnection::connect(
            &pg2osync_source_mysql::connection::MySqlConfig {
                host: url.host_str().unwrap_or("localhost").into(),
                port: url.port().unwrap_or(3306),
                user: run::percent_decode(url.username()),
                password: run::percent_decode(url.password().unwrap_or_default()),
                database: None,
                // Only used by a replication stream, and this opens none.
                server_id: 0,
                tls,
            },
        )
        .await
        .context("cannot connect to the source")?;
        let rows = conn
            .query_text_rows(
                "SELECT t.table_schema, t.table_name, c.constraint_name IS NOT NULL \
                 FROM information_schema.tables t \
                 LEFT JOIN information_schema.table_constraints c \
                   ON c.table_schema = t.table_schema AND c.table_name = t.table_name \
                  AND c.constraint_type = 'PRIMARY KEY' \
                 WHERE t.table_type = 'BASE TABLE' \
                   AND t.table_schema NOT IN ('mysql','information_schema','performance_schema','sys') \
                 ORDER BY 1, 2",
            )
            .await?;
        return Ok(rows
            .iter()
            .filter_map(
                |r| match (r.first().cloned().flatten(), r.get(1).cloned().flatten()) {
                    (Some(schema), Some(table)) => Some(SourceTable {
                        qualified: format!("{schema}.{table}"),
                        keyed: r.get(2).cloned().flatten().as_deref() == Some("1"),
                    }),
                    _ => None,
                },
            )
            .collect());
    }
    // Resolved from the URL alone: there is no config yet, which is the point.
    let tls = pg2osync_source::tls::TlsSettings::resolve(
        source_url,
        pg2osync_source::tls::ConfiguredTls::default(),
    )?;
    let client = pg2osync_source::tls::connect(&tls, source_url)
        .await
        .context("cannot connect to the source")?;
    let rows = client
        .query(
            "SELECT n.nspname, c.relname, \
                    EXISTS (SELECT 1 FROM pg_index i WHERE i.indrelid = c.oid AND i.indisprimary) \
             FROM pg_class c \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE c.relkind = 'r' AND n.nspname NOT IN ('pg_catalog', 'information_schema') \
             ORDER BY 1, 2",
            &[],
        )
        .await
        .context("cannot list tables")?;
    Ok(rows
        .iter()
        .map(|r| SourceTable {
            qualified: format!("{}.{}", r.get::<_, String>(0), r.get::<_, String>(1)),
            keyed: r.get(2),
        })
        .collect())
}

/// Turn `users` into `public.users`, using what the source actually has.
///
/// An unqualified name is the mistake a first config makes, and it surfaces two
/// commands later as a validation error. Resolving it here is the whole point.
fn qualify(wanted: &str, found: &[String]) -> Option<String> {
    if found.iter().any(|f| f == wanted) {
        return Some(wanted.to_string());
    }
    if wanted.contains('.') {
        return None;
    }
    let suffix = format!(".{wanted}");
    let mut matches = found.iter().filter(|f| f.ends_with(&suffix));
    let first = matches.next()?;
    // An ambiguous bare name is not resolved silently: two schemas holding the
    // same table name is exactly when guessing writes the wrong config.
    matches.next().is_none().then(|| first.clone())
}

fn preview(found: &[String]) -> String {
    let shown: Vec<&str> = found.iter().take(12).map(String::as_str).collect();
    if found.len() > shown.len() {
        format!(
            "{} … and {} more",
            shown.join(", "),
            found.len() - shown.len()
        )
    } else {
        shown.join(", ")
    }
}

/// The smallest config that runs, with the two decisions an operator has to
/// make left visible rather than buried.
fn starter_config(tables: &[SourceTable], target: &str, mysql: bool) -> String {
    let mut out = String::new();
    out.push_str("# Written by `pg2osync init`. Every option is documented in\n");
    out.push_str("# docs/configuration.md; what is here is what a run needs.\n\n");
    out.push_str("[source]\n");
    if mysql {
        out.push_str("flavor = \"mysql\"\n");
    }
    out.push_str("# The URL is read from the environment so it never lands in version control.\n");
    out.push_str("url_env = \"PG2OSYNC_SOURCE_URL\"\n");
    if mysql {
        out.push_str("# Must be unique among the server's replicas.\n");
        out.push_str("server_id = 424242\n");
    }
    out.push_str("\n[target]\n");
    out.push_str(&format!("url = \"{target}\"\n"));
    out.push_str("\n[metrics]\n");
    out.push_str("bind = \"127.0.0.1:9100\"\n");
    for table in tables {
        let index = table
            .qualified
            .split_once('.')
            .map(|(_, t)| t.to_string())
            .unwrap_or_else(|| table.qualified.clone());
        out.push_str(&format!("\n[sync.{index}]\n"));
        out.push_str(&format!("table = \"{}\"\n", table.qualified));
        out.push_str(&format!("index = \"{index}\"\n"));
        if !table.keyed {
            out.push_str(
                "# No primary key: rows are indexed as they arrive, under a hash of their \
                 content; an UPDATE or DELETE halts the pipeline.\n",
            );
            out.push_str("append_only = true\n");
        }
    }
    out
}

/// Print the source-side setup script for this config.
///
/// Offline on purpose: the point is to hand something to whoever holds the
/// privileges, which is usually not whoever is running this.
/// The MySQL databases the source user has to read.
///
/// An embedded table at any depth is read by the load and every re-fetch, and
/// may live in a database no section names.
fn mysql_setup_databases(cfg: &config::AppConfig) -> Vec<String> {
    let mut databases: Vec<String> = cfg
        .sync
        .values()
        .flat_map(|t| std::iter::once(&t.table).chain(run::embedded_tables(t)))
        .filter_map(|table| table.split_once('.').map(|(db, _)| db.to_string()))
        .collect();
    databases.sort();
    databases.dedup();
    databases
}

fn setup_sql(cfg: config::AppConfig) -> Result<()> {
    let secrets = cfg.resolve_secrets()?;
    let url = url::Url::parse(&secrets.source_url).context("source url is not a valid URL")?;
    let user = match url.username() {
        "" => "pg2osync",
        name => name,
    };

    if cfg.source.flavor == "mysql" {
        print!(
            "{}",
            pg2osync_source_mysql::catalog::setup_script(user, &mysql_setup_databases(&cfg))
        );
        return Ok(());
    }

    let mut tables: Vec<String> = cfg.sync.values().map(|t| t.table.clone()).collect();
    // child tables are read by the initial load too, and a junction is read by
    // every aggregation over the collection it joins, so both need the grant
    for table in cfg.sync.values() {
        for name in run::embedded_tables(table)
            .into_iter()
            // an aggregated table is read by the load and by every re-count
            .chain(table.aggregates.iter().map(|agg| &agg.table))
        {
            if !tables.contains(name) {
                tables.push(name.clone());
            }
        }
    }
    print!(
        "{}",
        pg2osync_source::catalog::setup_script(
            user,
            &tables,
            &cfg.source.publication,
            &cfg.source.slot_name,
        )
    );
    Ok(())
}

async fn stream_lag_notice(
    client: &tokio_postgres::Client,
    sink: &std::sync::Arc<dyn pg2osync_core::sink::Sink>,
    cfg: &config::AppConfig,
) -> Option<String> {
    if cfg.source.mode == "poll" {
        return None;
    }
    let active: bool = match client
        .query_opt(
            "SELECT active FROM pg_replication_slots WHERE slot_name = $1",
            &[&cfg.source.slot_name],
        )
        .await
    {
        Ok(Some(row)) => row.get(0),
        Ok(None) => false,
        Err(e) => {
            return Some(format!(
                "could not check whether slot {} is active ({e}); if a pipeline is running, \
                 in-flight deletes may appear as orphans",
                cfg.source.slot_name
            ));
        }
    };
    if !active {
        return None;
    }
    let current_wal: String = match client
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await
    {
        Ok(row) => row.get(0),
        Err(e) => {
            return Some(format!(
                "stream {} is active, but pg_current_wal_lsn() failed ({e}); in-flight deletes \
                 may appear as orphans",
                cfg.source.slot_name
            ));
        }
    };
    let ckpt_pos = match sink.read_checkpoint(&cfg.stream_id()).await {
        Ok(ckpt) => ckpt.map(|c| c.position),
        Err(e) => {
            return Some(format!(
                "stream {} is active, but the checkpoint could not be read ({e}); in-flight \
                 deletes may appear as orphans",
                cfg.source.slot_name
            ));
        }
    };
    let caught_up = match (
        ckpt_pos.as_deref().and_then(|p| p.parse::<Lsn>().ok()),
        current_wal.parse::<Lsn>().ok(),
    ) {
        (Some(have), Some(want)) => have >= want,
        _ => false,
    };
    if caught_up {
        None
    } else {
        Some(format!(
            "stream {} is active and checkpoint ({}) is behind PostgreSQL WAL ({current_wal}); \
             deletes committed in PostgreSQL may still be in flight and appear as orphans",
            cfg.source.slot_name,
            ckpt_pos.as_deref().unwrap_or("none")
        ))
    }
}

/// Compare every configured index against its table.
///
/// Run it when the pipeline is caught up: a document whose row was inserted
/// seconds ago and has not been loaded yet looks exactly like an orphan.
async fn reconcile_cmd(cfg: config::AppConfig, delete: bool) -> Result<()> {
    if cfg.source.flavor == "mysql" {
        bail!("reconcile is PostgreSQL-only for now");
    }
    let secrets = cfg.resolve_secrets()?;
    let sink = run::build_sink(&cfg, secrets.target_password)?;
    let client = connect_pg_maintenance(&cfg, &secrets.source_url).await?;
    let mut cfg = cfg;
    let key_columns = run::key_columns_for(&cfg, &client).await?;
    run::resolve_catalog_pks(&mut cfg, &key_columns)?;

    let initial_lag_notice = if !delete {
        stream_lag_notice(&client, &sink, &cfg).await
    } else {
        None
    };
    if let Some(notice) = &initial_lag_notice {
        println!("warning: {notice}");
    }

    let shared = cfg.shared_indexes();
    let mut total_orphans = 0usize;
    let mut total_conflicts = 0usize;
    let mut total_mismatched = 0usize;
    for (key, table) in &cfg.sync {
        // reconcile pages an index by one key column, and a fanned table has
        // many documents per row: the pagination would visit the same key
        // over and over. Refuse until it can page by _id instead (#62).
        if table.fan_out.is_some() {
            bail!(
                "[sync.{key}] fan_out is not supported by reconcile: it pages {} by \
                 its key column, and one row now holds many documents under many ids",
                table.index_name(key)
            );
        }
        // reconcile pages one index by one table's key column: every document
        // that belongs to a *different* table in the same index has no row
        // here and looks exactly like an orphan, which `--delete` would then
        // remove. A join pair is scoped by its relation, so it can be paged.
        let index = table.index_name(key);
        if shared.contains(&index) && !cfg.is_join_index(&index) {
            bail!(
                "[sync.{key}] index {index} is fed by more than one table: reconcile pages it \
                 by {}'s key column and cannot tell one table's documents from another's, so \
                 the other tables' documents would all be reported as orphans",
                table.table
            );
        }
        // and there is no key column to page by on a table declared keyless
        if table.append_only {
            bail!(
                "[sync.{key}] {} is append-only: reconcile pages the index by a key column \
                 this table does not have",
                table.table
            );
        }
        let spec = reconcile::Table {
            policies_filter_rows: cfg.source.sql_session_options().policies_filter_rows,
            qualified: table.table.clone(),
            target: table
                .index_target(key, &run::pk_columns_for(table))
                .map_err(|e| anyhow::anyhow!("[sync.{key}] {e}"))?,
            key_column: table
                .primary_key
                .clone()
                .or_else(|| (table.catalog_pk.len() == 1).then(|| table.catalog_pk[0].clone()))
                .unwrap_or_else(|| "id".into()),
            id: table.id.clone(),
            declared_key: run::pk_columns_for(table),
            polled: cfg.source.mode == "poll",
            scope: table
                .join
                .as_ref()
                .map(|join| (join.field.clone(), join.name.clone())),
            soft_delete: table.soft_delete.clone(),
            filter: table
                .filter
                .as_deref()
                .map(pg2osync_core::filter::Filter::parse)
                .transpose()
                .map_err(|e| anyhow::anyhow!("where predicate of {}: {e}", table.table))?,
        };
        let templated = table.is_templated();
        let reports = reconcile::table(&client, &sink, &spec, delete).await?;
        if templated && reports.is_empty() {
            println!("{}: no index matches", spec.target.pattern());
        }
        for report in &reports {
            total_orphans += report.orphaned_count + report.stray_count;
            total_conflicts += report.conflicts;
            total_mismatched += report.mismatched_count;
            if templated && report.scanned == 0 {
                // the template claims it, so it is shown; nothing in it can be
                // wrong, and an index is never removed by reconcile
                println!("{}: empty, left as it is", report.index);
                if let Some(warning) = &report.refresh_warning {
                    println!("  warning: {warning}");
                }
                continue;
            }
            if delete {
                if !templated
                    && report.removed_count == report.orphaned_count
                    && report.stray_count == 0
                {
                    println!(
                        "{}: {} document(s) scanned, {} removed with no row in {}",
                        report.index, report.scanned, report.removed_count, spec.qualified
                    );
                } else if templated
                    && report.removed_count == report.orphaned_count + report.stray_count
                {
                    println!(
                        "{}: {} document(s) scanned, {} removed with no row in {}, {} removed \
                         whose row belongs in another index",
                        report.index,
                        report.scanned,
                        report.orphaned_count,
                        spec.qualified,
                        report.stray_count
                    );
                } else {
                    let stray_found = if templated {
                        format!(
                            ", {} whose row belongs in another index",
                            report.stray_count
                        )
                    } else {
                        String::new()
                    };
                    println!(
                        "{}: {} document(s) scanned, {} removed ({} found with no row in \
                         {}{stray_found})",
                        report.index,
                        report.scanned,
                        report.removed_count,
                        report.orphaned_count,
                        spec.qualified
                    );
                }
            } else {
                let stray = if templated {
                    format!(
                        ", {} found whose row belongs in another index",
                        report.stray_count
                    )
                } else {
                    String::new()
                };
                println!(
                    "{}: {} document(s) scanned, {} found with no row in {}{stray}",
                    report.index, report.scanned, report.orphaned_count, spec.qualified
                );
            }
            if let Some(warning) = &report.refresh_warning {
                println!("  warning: {warning}");
            }
            if report.skipped > 0 {
                println!(
                    "  {} skipped because the row changed in the source before delete",
                    report.skipped
                );
            }
            if report.conflicts > 0 {
                println!(
                    "  {} skipped because the document changed on the target after the scan \
                     (409 conflict); re-run reconcile --delete",
                    report.conflicts
                );
            }
            if report.unjudged_count > 0 {
                println!(
                    "  {} left alone: it cannot be told whether their row is there",
                    report.unjudged_count
                );
                for (id, why) in &report.unjudged {
                    println!("    {id}: {why}");
                }
            }
            if report.mismatched_count > 0 {
                println!(
                    "  {} left alone: live row renders a different _id (possible rendering mismatch)",
                    report.mismatched_count
                );
                for (id, why) in &report.mismatched {
                    println!("    {id}: {why}");
                }
            }
            // enough to investigate with, without pasting a whole index into a
            // terminal when something has gone badly wrong
            let named = report.orphaned.iter().map(|(id, _)| id.clone()).chain(
                report
                    .stray
                    .iter()
                    .map(|(id, _, belongs_in)| format!("{id} (its row belongs in {belongs_in})")),
            );
            for line in named.take(10) {
                println!("  {line}");
            }
            let total = report.orphaned_count + report.stray_count;
            let shown = (report.orphaned.len() + report.stray.len()).min(10);
            if total > shown {
                println!("  … and {} more", total - shown);
            }
        }
    }
    if total_orphans > 0 && !delete {
        if initial_lag_notice.is_none()
            && let Some(notice) = stream_lag_notice(&client, &sink, &cfg).await
        {
            println!("\nwarning: {notice}");
        }
        println!("\nRe-run with --delete to remove them.");
    }
    if total_conflicts > 0 {
        bail!(
            "{total_conflicts} document(s) changed on the target after the scan (409 conflict) \
             and were not deleted; re-run reconcile --delete"
        );
    }
    if total_mismatched > 0 {
        bail!(
            "{total_mismatched} document(s) left alone because a live row for the same key \
             renders a different _id"
        );
    }
    Ok(())
}

/// Move an alias onto the index this config writes.
///
/// The last step of a reindex, and the one that has to be atomic: a reader
/// resolving the alias between a remove and an add gets an error, which is
/// exactly what the exercise was avoiding. A templated section moves the
/// alias of every index its template claims, all in one request.
async fn switch_alias(cfg: config::AppConfig, alias: &str) -> Result<()> {
    let indices = run::index_names(&cfg)?;
    let [index] = indices.as_slice() else {
        bail!(
            "switch-alias needs a config that writes to exactly one index; this one writes to {}",
            indices.len()
        );
    };
    let templated = templated_switch(&cfg, alias)?.map(|(k, t)| (k.to_string(), t.clone()));
    let secrets = cfg.resolve_secrets()?;
    let sink = run::build_sink(&cfg, secrets.target_password.clone())?;
    let lease_sink = run::build_sink(&cfg, secrets.target_password)?;
    let source_url = secrets.source_url;
    let stream_id = cfg.stream_id();
    // Hold the stream lease across the alias switch so no pipeline can start
    // mid-switch, write to the old target, and advance its checkpoint past
    // changes that the new target never received.
    lease::with_lease(sink, lease_sink, stream_id, lease::interval(), |sink| async move {
            if let Some((key, tbl)) = templated {
                let target = tbl
                    .index_target(&key, &run::pk_columns_for(&tbl))
                    .map_err(|e| anyhow::anyhow!("[sync.{key}] {e}"))?;
                let listed = sink.list_indices(index).await?;
                let pairs =
                    reindex::alias_pairs(&cfg, &source_url, &tbl.table, &target, &listed).await?;
                if pairs.is_empty() {
                    bail!(
                        "no index {index} matches has an alias to render; nothing was switched"
                    );
                }
                let left = reindex::switch_generation(
                    sink.as_ref(),
                    &target,
                    &pairs,
                    &listed,
                    "Stop the pipeline, delete them and run switch-alias again: nothing in the source \
                     renders them, so they hold no row it still has, and the stream creates each again \
                     with its alias on the next row that chooses it. Deleted beside a running pipeline, \
                     the next write there would leave the target to create the index with neither its \
                     mapping nor its alias",
                )
                .await?;
                println!(
                    "{} {index} matches",
                    reindex::switch_summary(&pairs, listed.len())
                );
                for (alias, index) in pairs.iter().take(10) {
                    println!("  {alias} -> {index}");
                }
                if pairs.len() > 10 {
                    println!("  … and {} more", pairs.len() - 10);
                }
                reindex::report_left_behind(&left);
                return Ok(());
            }
            sink.switch_alias(alias, index).await?;
            println!("alias {alias} now points at {index}");
            Ok(())
        },
    )
    .await
}

/// The templated section a switch moves the aliases of, if there is one, once
/// `--alias` is known to be that section's own.
///
/// Asked before anything connects, so a wrong invocation costs nothing.
fn templated_switch<'a>(
    cfg: &'a config::AppConfig,
    alias: &str,
) -> Result<Option<(&'a String, &'a config::TableSync)>> {
    let Some((key, tbl)) = cfg.sync.iter().find(|(_, tbl)| tbl.is_templated()) else {
        return Ok(None);
    };
    let Some(configured) = &tbl.alias else {
        bail!(
            "[sync.{key}] chooses its index per row and names no alias; set alias = \
             \"{alias}\" in the section, so the indices created after the switch carry it too"
        );
    };
    // one source of truth: an alias moved under any other name is one the
    // stream never creates, so a tenant appearing later would sit outside it
    if alias != configured {
        bail!(
            "--alias {alias} is not [sync.{key}]'s alias {configured:?}; the switch moves the \
             aliases the stream creates, so the two have to agree"
        );
    }
    Ok(Some((key, tbl)))
}

/// A binlog checkpoint position as the pair it orders by.
///
/// The file name carries a zero-padded sequence number, so files compare as
/// text; the offset within one does not, and must be a number. The text is
/// read by the source's own parser because a GTID-enabled server appends
/// `;gtid=uuid:1-5`, whose colon a hand split takes for the offset.
fn binlog_coordinate(position: &str) -> Option<(String, u32)> {
    pg2osync_source_mysql::catalog::parse_position(position)
}

/// Where a quarantined document came from, in the source's own terms.
///
/// A MySQL coordinate is rendered from the record's position with the
/// checkpoint's file prefix. Whether that coordinate names a file on this
/// server is the version's to say, since the generation lives there and not in
/// the position: a version below the checkpoint's base was written against a
/// server the stream has since failed over from, whose binlog names mean
/// nothing here, so it is shown as the bare version. So is one a whole
/// generation margin above the checkpoint: a failover opens its new base there
/// and keeps it in memory until the next checkpoint, and nothing the stored
/// generation wrote runs that far ahead of its own checkpoint.
fn reject_position(
    flavor: &str,
    checkpoint: Option<&str>,
    position: Option<&Position>,
    version: Option<u64>,
) -> String {
    use pg2osync_source_mysql::catalog;
    // Worded as the engine's log line words a loaded row. The version is added
    // because a record 1.x quarantined from the stream lands here too: its
    // numeric position is not read back, and the version is all that places it.
    let Some(position) = position else {
        return version.map_or_else(
            || "no position".to_string(),
            |version| format!("no position, version {version}"),
        );
    };
    if flavor != "mysql" {
        return run::render_lsn(position);
    }
    let Some(coordinate) = catalog::coordinate(position) else {
        return position.to_hex();
    };
    let stored = checkpoint.and_then(catalog::parse_stored_position);
    let in_this_generation = |stored: &catalog::StoredPosition| {
        version.is_none_or(|version| {
            version >= stored.base
                && version < stored.version().saturating_add(run::GENERATION_MARGIN)
        })
    };
    match stored {
        Some(stored) if in_this_generation(&stored) => {
            let prefix = catalog::split_binlog_file(&stored.file)
                .map_or(stored.file.clone(), |(prefix, _)| prefix);
            catalog::position_text(&prefix, coordinate)
        }
        _ => version.map_or_else(|| position.to_hex(), |version| format!("version {version}")),
    }
}

/// The version a quarantined operation was written with, which places it in a
/// generation.
fn op_version(op: &pg2osync_core::sink::DocumentOp) -> Option<u64> {
    use pg2osync_core::sink::DocumentOp;
    match op {
        DocumentOp::Upsert { version, .. }
        | DocumentOp::Delete { version, .. }
        | DocumentOp::DeleteChildren { version, .. } => *version,
    }
}

/// Exit 0 once the checkpoint has reached the source's current position.
///
/// The reindex recipe says "wait for lag to reach zero", which until now meant
/// watching a metric by eye. This is the same question with an exit code.
async fn wait_until_caught_up(cfg: config::AppConfig, timeout_secs: u64) -> Result<()> {
    let secrets = cfg.resolve_secrets()?;
    let sink = run::build_sink(&cfg, secrets.target_password)?;
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(timeout_secs);

    loop {
        let checkpoint = sink.read_checkpoint(&cfg.stream_id()).await?;
        let position = checkpoint.map(|c| c.position);
        let (current, reached) = if cfg.source.flavor == "mysql" {
            let source = mysql_source(&cfg, &secrets.source_url)?;
            let mut admin = source.admin_connection().await?;
            let (file, pos) = pg2osync_source_mysql::catalog::master_position(&mut admin).await?;
            let current = format!("{file}:{pos}");
            let reached = position
                .as_deref()
                .and_then(binlog_coordinate)
                .is_some_and(|have| have >= (file, pos));
            (current, reached)
        } else {
            let client = connect_pg(&cfg, &secrets.source_url).await?;
            let current: String = client
                .query_one("SELECT pg_current_wal_lsn()::text", &[])
                .await?
                .get(0);
            // parsed, not compared as text: LSN halves are unpadded hex, so
            // "0/9ABC" sorts above "0/10000" as a string and below it in fact
            let reached = match (
                position.as_deref().and_then(|p| p.parse::<Lsn>().ok()),
                current.parse::<Lsn>(),
            ) {
                (Some(have), Ok(want)) => have >= want,
                _ => false,
            };
            (current, reached)
        };
        let loading_note = if cfg.source.flavor == "mysql" {
            let key = pg2osync_core::load::load_manifest_key(&cfg.stream_id());
            let unfinished = sink
                .read_state(&key)
                .await?
                .and_then(|v| pg2osync_core::load::LoadManifest::from_doc(&v))
                .is_some_and(|m| !m.finished);
            unfinished.then(|| "initial load unfinished".to_string())
        } else if cfg.source.mode != "poll" {
            let configured = run::configured_table_indices(&cfg);
            let (st, _) = pg2osync_core::stream_state::load_state(
                sink.as_ref(),
                &cfg.stream_id(),
                &configured,
                position.is_some(),
            )
            .await?;
            let pending = st.tables_to_load(&configured);
            if !pending.is_empty() {
                Some(format!("tables pending load: {}", pending.join(", ")))
            } else if st.has_pending_sweep() {
                Some("version-border sweep pending".to_string())
            } else {
                None
            }
        } else {
            None
        };
        let shown = position.clone().unwrap_or_else(|| "none".into());
        if reached && loading_note.is_none() {
            println!("caught up: checkpoint {shown} has reached {current}");
            return Ok(());
        }
        if std::time::Instant::now() >= deadline {
            if let Some(note) = loading_note {
                bail!("not caught up: checkpoint {shown}, source at {current} ({note})");
            }
            bail!("not caught up: checkpoint {shown}, source at {current}");
        }
        tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    }
}

async fn resnapshot_cmd(cfg: config::AppConfig, table: &str, filter: Option<String>) -> Result<()> {
    let secrets = cfg.resolve_secrets()?;
    for warning in &secrets.warnings {
        tracing::warn!(target: "pg2osync::config", "{warning}");
    }
    resnapshot::run_for(
        &cfg,
        &secrets.source_url,
        &secrets.admin_url,
        secrets.target_password,
        table,
        filter,
    )
    .await
}

/// Rebuild one table's index and hand the alias to the copy.
async fn reindex_cmd(
    chosen: &workspace::Source,
    workspace: &workspace::Workspace,
    table: &str,
    alias: &str,
    drop_old: bool,
) -> Result<()> {
    let secrets = chosen.cfg.resolve_secrets()?;
    for warning in &secrets.warnings {
        tracing::warn!(target: "pg2osync::config", "{warning}");
    }
    reindex::run_for(
        chosen,
        workspace,
        &secrets.source_url,
        &secrets.admin_url,
        secrets.target_password,
        table,
        alias,
        drop_old,
    )
    .await
}

/// SQL literal for one primary-key column value in a replay `WHERE` filter.
fn pk_sql_literal(flavor: &str, value: &serde_json::Value) -> Result<String> {
    match value {
        serde_json::Value::Number(n) => Ok(n.to_string()),
        serde_json::Value::Bool(b) => Ok(if *b { "TRUE" } else { "FALSE" }.into()),
        serde_json::Value::String(s) => {
            let quoted = s.replace('\'', "''");
            Ok(match flavor {
                // what a backslash means there is the server's `sql_mode`, so
                // the bytes are written out instead; as a literal, because the
                // result of `CONVERT` has a collation of its own and cannot be
                // compared with a column of another one
                "mysql" if s.contains('\\') => {
                    let hex: String = s.bytes().map(|b| format!("{b:02x}")).collect();
                    format!("_utf8mb4 X'{hex}'")
                }
                // `E''` reads a backslash one way whatever
                // `standard_conforming_strings` says
                "postgres" if s.contains('\\') => format!("E'{}'", quoted.replace('\\', "\\\\")),
                _ => format!("'{quoted}'"),
            })
        }
        other => bail!("unsupported primary key value for replay: {other}"),
    }
}

/// Build the key-scoped `WHERE` predicate passed to `LoadScope::resnapshot`
/// so PostgreSQL and MySQL loaders read only the quarantined row.
fn pk_filter_sql(
    flavor: &str,
    pk_pairs: &[(String, serde_json::Value)],
    binary: &std::collections::BTreeSet<String>,
) -> Result<String> {
    let mut parts = Vec::with_capacity(pk_pairs.len());
    for (col, val) in pk_pairs {
        let ident = if flavor == "mysql" {
            pg2osync_source_mysql::catalog::quote_ident(col)
        } else {
            format!("p.{}", backfill::quote_ident(col))
        };
        let mut lit = pk_sql_literal(flavor, val)?;
        // the document holds base64 of what the column holds
        if binary.contains(col) {
            lit = format!("FROM_BASE64({lit})");
        }
        parts.push(format!("{ident} = {lit}"));
    }
    Ok(parts.join(" AND "))
}

/// The filter that finds the row of a quarantined document. A replay deletes
/// the document when the load it narrows finds nothing, so the key has to be
/// one that is certain to find the row: [`keys::Identity`] says which is.
async fn replay_filter(
    cfg: &config::AppConfig,
    source_url: &str,
    table_cfg: &config::TableSync,
    reject: &pg2osync_core::sink::Rejection,
) -> Result<String> {
    use pg2osync_core::sink::DocumentOp;
    let refuse = |why: &str| {
        anyhow::anyhow!(
            "cannot replay {}/{}: {why}, so its row may be there and not be found; \
             run `pg2osync resnapshot --table {}`",
            reject.index,
            reject.doc_id,
            table_cfg.table
        )
    };
    let source = match &reject.op {
        DocumentOp::Upsert { doc, .. } => Some(doc),
        DocumentOp::Delete { .. } => None,
        DocumentOp::DeleteChildren { .. } => bail!(
            "cannot replay cascade delete for {}/{}: re-read the parent and run reconcile",
            reject.index,
            reject.doc_id
        ),
    };
    let declared = run::pk_columns_for(table_cfg);
    let (schema, table) = backfill::split_qualified(&table_cfg.table);
    // each key column with the way its value is read back, and whether the
    // document holds it as base64
    let mut binary = std::collections::BTreeSet::new();
    let mut numbers = std::collections::BTreeSet::new();
    let lookups: Vec<(String, keys::KeyLookup)> = if cfg.source.flavor == "mysql" {
        use pg2osync_source_mysql::typemap::ValueShape;
        let src_cfg = run::mysql_config_for(cfg, source_url, None)?;
        let mysql = pg2osync_source_mysql::runner::MySqlSource::new(src_cfg);
        let mut conn = mysql.admin_connection().await?;
        let read =
            pg2osync_source_mysql::catalog::table_schema(&mut conn, schema, table, false).await?;
        let columns = if read.pk_columns.is_empty() {
            declared
        } else {
            read.pk_columns.clone()
        };
        columns
            .into_iter()
            .map(|column| {
                let shape = read
                    .columns
                    .iter()
                    .find(|c| c.name == column)
                    .map(|c| &c.shape);
                let lookup = match shape {
                    Some(ValueShape::Float) | None => keys::KeyLookup::Unsafe("float".into()),
                    Some(shape) => {
                        if matches!(shape, ValueShape::Bytes) {
                            binary.insert(column.clone());
                        }
                        if matches!(shape, ValueShape::Int | ValueShape::Bits) {
                            numbers.insert(column.clone());
                        }
                        keys::KeyLookup::AsIs
                    }
                };
                (column, lookup)
            })
            .collect()
    } else {
        let client = connect_pg(cfg, source_url).await?;
        let catalog = backfill::columns_of(&client, &table_cfg.table).await?;
        let polled = cfg.source.mode == "poll";
        let mut columns: Vec<String> = catalog
            .iter()
            .filter(|c| c.is_pk)
            .map(|c| c.name.clone())
            .collect();
        if columns.is_empty() || (polled && table_cfg.primary_key.is_some()) {
            columns = declared;
        }
        let mut found = Vec::new();
        for column in columns {
            let Some(meta) = catalog.iter().find(|c| c.name == column) else {
                return Err(refuse("the table has no such key column"));
            };
            let lookup = keys::lookup_of(&client, meta.type_oid, polled).await?;
            found.push((column, lookup));
        }
        found
    };
    let columns: Vec<String> = lookups.iter().map(|(c, _)| c.clone()).collect();
    let template = table_cfg
        .id
        .as_deref()
        .map(|spec| pg2osync_engine::mapping::IdTemplate::parse(spec, &columns))
        .transpose()
        .map_err(|e| anyhow::anyhow!("{}: {e}", table_cfg.table))?;
    let mut pairs = Vec::with_capacity(lookups.len());
    for (column, lookup) in &lookups {
        let identity = keys::Identity {
            columns: &columns,
            template: template.as_ref(),
            column,
            lookup,
        };
        let text = identity
            .key(&reject.doc_id, source)
            .map_err(|why| refuse(&why))?;
        let value = match text.parse::<serde_json::Number>() {
            Ok(number) if numbers.contains(column) => serde_json::Value::Number(number),
            _ => serde_json::Value::String(text),
        };
        pairs.push((column.clone(), value));
    }
    pk_filter_sql(&cfg.source.flavor, &pairs, &binary)
}

struct ReplayOutcome {
    old_delete: Option<pg2osync_core::sink::DocumentOp>,
    refused_reason: Option<String>,
}

/// Decide whether the quarantined location must be deleted after the key-scoped
/// load ran: kept when still refused; deleted with `version - 1` when the row
/// moved routing inside the same index (safe on one shard under `external_gte`);
/// deleted with `current_version` when the row moved index or is gone.
fn reconcile_replayed_reject(
    reject: &pg2osync_core::sink::Rejection,
    written: &[(String, String, Option<String>, Option<u64>)],
    rejected: &[(String, String, String)],
    fallback_version: Option<u64>,
) -> ReplayOutcome {
    use pg2osync_core::sink::DocumentOp;
    if let Some((_, _, reason)) = rejected.first() {
        return ReplayOutcome {
            old_delete: None,
            refused_reason: Some(reason.clone()),
        };
    }
    let (old_routing, old_alias) = match &reject.op {
        DocumentOp::Upsert { routing, alias, .. } => (routing.clone(), alias.clone()),
        DocumentOp::Delete { routing, alias, .. } => (routing.clone(), alias.clone()),
        DocumentOp::DeleteChildren { .. } => (None, None),
    };
    let same_place = written
        .iter()
        .any(|(idx, id, r, _)| idx == &reject.index && id == &reject.doc_id && r == &old_routing);
    if same_place {
        return ReplayOutcome {
            old_delete: None,
            refused_reason: None,
        };
    }
    let same_index_moved_routing = written
        .iter()
        .any(|(idx, id, r, _)| idx == &reject.index && id == &reject.doc_id && r != &old_routing);
    let version = written
        .iter()
        .filter_map(|(_, _, _, v)| *v)
        .max()
        .or(fallback_version)
        .map(|v| {
            if same_index_moved_routing {
                v.saturating_sub(1)
            } else {
                v
            }
        });
    ReplayOutcome {
        old_delete: Some(DocumentOp::Delete {
            index: reject.index.clone(),
            id: reject.doc_id.clone(),
            routing: old_routing,
            version,
            alias: old_alias,
        }),
        refused_reason: None,
    }
}

type WrittenOp = (String, String, Option<String>, Option<u64>);

/// Captures what `resnapshot::load_one` wrote and refused for one key without
/// storing duplicate quarantine entries before the original reject is cleared.
struct ReplayRecorderSink {
    inner: std::sync::Arc<dyn pg2osync_core::sink::Sink>,
    written: std::sync::Mutex<Vec<WrittenOp>>,
    rejected: std::sync::Mutex<Vec<(String, String, String)>>,
}

impl ReplayRecorderSink {
    fn new(inner: std::sync::Arc<dyn pg2osync_core::sink::Sink>) -> Self {
        Self {
            inner,
            written: std::sync::Mutex::new(Vec::new()),
            rejected: std::sync::Mutex::new(Vec::new()),
        }
    }
}

#[async_trait::async_trait]
impl pg2osync_core::sink::Sink for ReplayRecorderSink {
    async fn ensure_ready(
        &self,
        tables: &[pg2osync_core::sink::IndexSpec],
    ) -> Result<(), pg2osync_core::CoreError> {
        self.inner.ensure_ready(tables).await
    }
    async fn get_documents(
        &self,
        index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<serde_json::Value>>, pg2osync_core::CoreError> {
        self.inner.get_documents(index, ids).await
    }
    async fn write(
        &self,
        batch: Vec<pg2osync_core::sink::LsnOp>,
    ) -> Result<pg2osync_core::sink::SinkAck, pg2osync_core::CoreError> {
        use pg2osync_core::sink::DocumentOp;
        let snapshot: Vec<_> = batch
            .iter()
            .filter_map(|o| match &o.op {
                DocumentOp::Upsert {
                    index,
                    id,
                    routing,
                    version,
                    ..
                } => Some((index.clone(), id.clone(), routing.clone(), *version)),
                _ => None,
            })
            .collect();
        let ack = self.inner.write(batch).await?;
        let refused: std::collections::HashSet<_> = ack
            .rejected
            .iter()
            .map(|r| (r.index.as_str(), r.doc_id.as_str()))
            .collect();
        {
            let mut w = self.written.lock().expect("not poisoned");
            for entry in snapshot {
                if !refused.contains(&(entry.0.as_str(), entry.1.as_str())) {
                    w.push(entry);
                }
            }
        }
        {
            let mut rej = self.rejected.lock().expect("not poisoned");
            for r in &ack.rejected {
                rej.push((r.index.clone(), r.doc_id.clone(), r.reason.clone()));
            }
        }
        Ok(ack)
    }
    async fn truncate_index(
        &self,
        index: &str,
        version: Option<u64>,
        only: Option<(&str, &str)>,
    ) -> Result<(), pg2osync_core::CoreError> {
        self.inner.truncate_index(index, version, only).await
    }
    async fn refresh(&self, indices: &[String]) -> Result<(), pg2osync_core::CoreError> {
        self.inner.refresh(indices).await
    }
    async fn routing_shard(
        &self,
        index: &str,
        id: &str,
        routing: Option<&str>,
    ) -> Result<Option<String>, pg2osync_core::CoreError> {
        self.inner.routing_shard(index, id, routing).await
    }
    async fn write_checkpoint(
        &self,
        checkpoint: &pg2osync_core::checkpoint::Checkpoint,
    ) -> Result<(), pg2osync_core::CoreError> {
        self.inner.write_checkpoint(checkpoint).await
    }
    async fn read_checkpoint(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<Option<pg2osync_core::checkpoint::Checkpoint>, pg2osync_core::CoreError> {
        self.inner.read_checkpoint(stream).await
    }
    async fn write_lease(
        &self,
        lease: &pg2osync_core::checkpoint::Lease,
    ) -> Result<(), pg2osync_core::CoreError> {
        self.inner.write_lease(lease).await
    }
    async fn read_lease(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<Option<pg2osync_core::checkpoint::Lease>, pg2osync_core::CoreError> {
        self.inner.read_lease(stream).await
    }
    async fn clear_lease(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<(), pg2osync_core::CoreError> {
        self.inner.clear_lease(stream).await
    }
    async fn health(&self) -> Result<pg2osync_core::sink::Health, pg2osync_core::CoreError> {
        self.inner.health().await
    }
    fn set_write_guard(&self, guard: pg2osync_core::sink::WriteGuard) {
        self.inner.set_write_guard(guard);
    }
    fn set_retry_policy(
        &self,
        max_attempts: u32,
        base_backoff_ms: u64,
        max_elapsed_ms: Option<u64>,
    ) {
        self.inner
            .set_retry_policy(max_attempts, base_backoff_ms, max_elapsed_ms);
    }
    fn set_auth_error_observer(&self, observer: pg2osync_core::sink::AuthErrorObserver) {
        self.inner.set_auth_error_observer(observer);
    }
    fn set_halt_on_rejection(&self, halt: bool) {
        self.inner.set_halt_on_rejection(halt);
    }
    async fn quarantine(
        &self,
        rejections: &[pg2osync_core::sink::Rejection],
    ) -> Result<(), pg2osync_core::CoreError> {
        let mut rej = self.rejected.lock().expect("not poisoned");
        for rejection in rejections {
            rej.push((
                rejection.index.clone(),
                rejection.doc_id.clone(),
                rejection.reason.clone(),
            ));
        }
        Ok(())
    }
    async fn list_rejects(
        &self,
        limit: usize,
    ) -> Result<(Vec<pg2osync_core::sink::StoredReject>, u64), pg2osync_core::CoreError> {
        self.inner.list_rejects(limit).await
    }
    async fn clear_reject(&self, id: &str) -> Result<(), pg2osync_core::CoreError> {
        self.inner.clear_reject(id).await
    }
    async fn check_index_settings(
        &self,
        indices: &[String],
    ) -> Result<Vec<String>, pg2osync_core::CoreError> {
        self.inner.check_index_settings(indices).await
    }
    async fn scan_keys(
        &self,
        index: &str,
        key_field: &str,
        only: Option<(&str, &str)>,
        after: Option<&serde_json::Value>,
        size: usize,
    ) -> Result<Vec<(String, serde_json::Value, Option<String>)>, pg2osync_core::CoreError> {
        self.inner
            .scan_keys(index, key_field, only, after, size)
            .await
    }
    async fn scan_keys_guarded(
        &self,
        index: &str,
        key_field: &str,
        only: Option<(&str, &str)>,
        after: Option<&serde_json::Value>,
        size: usize,
    ) -> Result<Vec<pg2osync_core::sink::ScannedKey>, pg2osync_core::CoreError> {
        self.inner
            .scan_keys_guarded(index, key_field, only, after, size)
            .await
    }
    async fn delete_if_unchanged(
        &self,
        deletes: Vec<pg2osync_core::sink::ConditionalDelete>,
    ) -> Result<pg2osync_core::sink::ConditionalDeleteOutcome, pg2osync_core::CoreError> {
        self.inner.delete_if_unchanged(deletes).await
    }
    async fn list_indices(&self, pattern: &str) -> Result<Vec<String>, pg2osync_core::CoreError> {
        self.inner.list_indices(pattern).await
    }
    async fn list_aliases(
        &self,
        pattern: &str,
    ) -> Result<Vec<(String, String)>, pg2osync_core::CoreError> {
        self.inner.list_aliases(pattern).await
    }
    async fn write_repairs(
        &self,
        batch: Vec<pg2osync_core::sink::LsnOp>,
    ) -> Result<pg2osync_core::sink::SinkAck, pg2osync_core::CoreError> {
        self.inner.write_repairs(batch).await
    }

    async fn get_stored(
        &self,
        index: &str,
        ids: &[(String, Option<String>)],
    ) -> Result<Vec<Option<pg2osync_core::sink::StoredDocument>>, pg2osync_core::CoreError> {
        self.inner.get_stored(index, ids).await
    }
    async fn index_gc_deletes(
        &self,
        index: &str,
    ) -> Result<Option<std::time::Duration>, pg2osync_core::CoreError> {
        self.inner.index_gc_deletes(index).await
    }
    async fn count_documents(&self, index: &str) -> Result<Option<u64>, pg2osync_core::CoreError> {
        self.inner.count_documents(index).await
    }
    async fn index_exists(&self, name: &str) -> Result<bool, pg2osync_core::CoreError> {
        self.inner.index_exists(name).await
    }
    async fn delete_index(&self, name: &str) -> Result<(), pg2osync_core::CoreError> {
        self.inner.delete_index(name).await
    }
    async fn switch_alias(&self, alias: &str, index: &str) -> Result<(), pg2osync_core::CoreError> {
        self.inner.switch_alias(alias, index).await
    }
    async fn switch_aliases(
        &self,
        pairs: &[(String, String)],
    ) -> Result<(), pg2osync_core::CoreError> {
        self.inner.switch_aliases(pairs).await
    }
    async fn write_state(
        &self,
        key: &str,
        doc: &serde_json::Value,
    ) -> Result<(), pg2osync_core::CoreError> {
        self.inner.write_state(key, doc).await
    }
    async fn clear_state(&self, key: &str) -> Result<(), pg2osync_core::CoreError> {
        self.inner.clear_state(key).await
    }
    async fn read_lease_guarded(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<
        (
            Option<pg2osync_core::checkpoint::Lease>,
            Option<pg2osync_core::sink::LeaseToken>,
        ),
        pg2osync_core::CoreError,
    > {
        self.inner.read_lease_guarded(stream).await
    }
    async fn write_lease_if_unchanged(
        &self,
        lease: &pg2osync_core::checkpoint::Lease,
        expected: Option<&pg2osync_core::sink::LeaseToken>,
    ) -> Result<Option<pg2osync_core::sink::LeaseToken>, pg2osync_core::CoreError> {
        self.inner.write_lease_if_unchanged(lease, expected).await
    }
    async fn clear_lease_if_owner(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
        run: &str,
    ) -> Result<bool, pg2osync_core::CoreError> {
        self.inner.clear_lease_if_owner(stream, run).await
    }
    async fn has_pipeline(&self, name: &str) -> Result<bool, pg2osync_core::CoreError> {
        self.inner.has_pipeline(name).await
    }
    async fn is_alias(&self, name: &str) -> Result<bool, pg2osync_core::CoreError> {
        self.inner.is_alias(name).await
    }
    async fn read_state(
        &self,
        key: &str,
    ) -> Result<Option<serde_json::Value>, pg2osync_core::CoreError> {
        self.inner.read_state(key).await
    }
    async fn read_legacy_position_text(
        &self,
        stream: &pg2osync_core::checkpoint::StreamId,
    ) -> Result<Option<String>, pg2osync_core::CoreError> {
        self.inner.read_legacy_position_text(stream).await
    }
    fn set_index_claimer(&self, _claimer: pg2osync_core::sink::IndexClaimer) {}
    async fn list_state(
        &self,
    ) -> Result<Vec<(String, serde_json::Value)>, pg2osync_core::error::CoreError> {
        Ok(Vec::new())
    }
    async fn resolve_indices_with_base(
        &self,
        _index: &str,
    ) -> Result<Vec<(String, Option<u64>)>, pg2osync_core::error::CoreError> {
        Ok(Vec::new())
    }
    async fn write_index_version_base(
        &self,
        _index: &str,
        _version_base: u64,
    ) -> Result<(), pg2osync_core::error::CoreError> {
        Ok(())
    }
}

fn encode_pg_replay_version(
    state: &pg2osync_core::stream_state::StreamState,
    lsn: u64,
) -> Result<u64> {
    Ok(state.version_base()?.encode(lsn)?)
}

pub(crate) async fn current_source_version(
    cfg: &config::AppConfig,
    source_url: &str,
    sink: &dyn pg2osync_core::sink::Sink,
) -> Result<(Option<pg2osync_core::Position>, Option<u64>)> {
    if cfg.source.flavor == "mysql" {
        let src_cfg = run::mysql_config_for(cfg, source_url, None)?;
        let source = pg2osync_source_mysql::runner::MySqlSource::new(src_cfg);
        let mut conn = source.admin_connection().await?;
        let base = resnapshot::mysql_version_base(sink, &cfg.stream_id()).await?;
        let (file, pos) = pg2osync_source_mysql::catalog::master_position(&mut conn).await?;
        let v = pg2osync_source_mysql::catalog::version(base, &file, pos);
        return Ok((None, Some(v)));
    }
    if cfg.source.mode == "wal" {
        let pg = connect_pg(cfg, source_url)
            .await
            .context("cannot read source PostgreSQL for replay version")?;
        let row = pg
            .query_one("SELECT pg_current_wal_lsn()::text", &[])
            .await
            .context("cannot read current WAL LSN for replay")?;
        let text: String = row.get(0);
        let lsn: Lsn = text
            .parse()
            .map_err(|e| anyhow::anyhow!("cannot parse pg_current_wal_lsn {text:?}: {e}"))?;
        let stream_id = cfg.stream_id();
        let configured = run::configured_table_indices(cfg);
        let ckpt = sink.read_checkpoint(&stream_id).await?.is_some();
        let (state, _) =
            pg2osync_core::stream_state::load_state(sink, &stream_id, &configured, ckpt).await?;
        let version = encode_pg_replay_version(&state, lsn.0)?;
        return Ok((Some(lsn.to_position()), Some(version)));
    }
    Ok((None, None))
}

/// Show what the target refused, and optionally replay each entry by running
/// the regular key-scoped load path (`resnapshot::load_one`) under the stream
/// lease so routing, templated indices, children, aggregates and transforms
/// match live replication on both PostgreSQL and MySQL.
fn resolve_reject_table<'a>(
    cfg: &'a config::AppConfig,
    r: &pg2osync_core::sink::Rejection,
    table_override: Option<&str>,
) -> Result<(&'a str, &'a config::TableSync)> {
    let matches_index = |key: &str, tbl: &config::TableSync| {
        tbl.index_target(key, &run::pk_columns_for(tbl))
            .is_ok_and(|target| {
                pg2osync_core::sink::index_matches_pattern(&target.pattern(), &r.index)
            })
    };
    if let Some(wanted) = table_override {
        if let Some(stored) = r.source_table.as_deref()
            && stored != wanted
        {
            bail!(
                "quarantined document {}/{} belongs to {stored}, not {wanted}; refusing to replay from the wrong table",
                r.index,
                r.doc_id
            );
        }
        let Some((key, tbl)) = cfg.sync.iter().find(|(_, t)| t.table == wanted) else {
            bail!(
                "--table {wanted} is not configured; configured tables: {}",
                cfg.sync
                    .values()
                    .map(|t| t.table.as_str())
                    .collect::<Vec<_>>()
                    .join(", ")
            );
        };
        if !matches_index(key, tbl) {
            bail!(
                "--table {wanted} does not write into quarantined index {:?}",
                r.index
            );
        }
        return Ok((key.as_str(), tbl));
    }
    if let Some(stored) = r.source_table.as_deref() {
        let Some((key, tbl)) = cfg.sync.iter().find(|(_, t)| t.table == stored) else {
            bail!(
                "quarantined document {}/{} names source table {stored}, which is no longer configured",
                r.index,
                r.doc_id
            );
        };
        return Ok((key.as_str(), tbl));
    }
    let candidates: Vec<(&str, &config::TableSync)> = cfg
        .sync
        .iter()
        .filter(|(key, tbl)| matches_index(key, tbl))
        .map(|(k, t)| (k.as_str(), t))
        .collect();
    match candidates.as_slice() {
        [] => bail!(
            "no configured table matches quarantined index {:?}; refusing to replay stale payload",
            r.index
        ),
        [one] => Ok(*one),
        many => {
            let names = many
                .iter()
                .map(|(_, t)| t.table.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            bail!(
                "quarantined document {}/{} has no stored source table and {} configured tables \
                 match index {:?} ({names}); refusing to guess — pass --table <schema.table>",
                r.index,
                r.doc_id,
                many.len(),
                r.index
            );
        }
    }
}

fn select_rejects_for_replay<'a>(
    cfg: &'a config::AppConfig,
    stored: &'a [pg2osync_core::sink::StoredReject],
    table_override: Option<&str>,
    selected_ids: &[String],
) -> Result<Vec<(&'a pg2osync_core::sink::StoredReject, &'a config::TableSync)>> {
    let selected: Vec<&pg2osync_core::sink::StoredReject> = if selected_ids.is_empty() {
        stored.iter().collect()
    } else {
        let mut missing = Vec::new();
        let mut picked = Vec::new();
        for id in selected_ids {
            match stored.iter().find(|r| &r.id == id) {
                Some(r) => picked.push(r),
                None => missing.push(id.as_str()),
            }
        }
        if !missing.is_empty() {
            bail!(
                "reject id(s) not found in the listed quarantine entries: {}",
                missing.join(", ")
            );
        }
        picked
    };

    let matches_index = |key: &str, tbl: &config::TableSync, index: &str| {
        tbl.index_target(key, &run::pk_columns_for(tbl))
            .is_ok_and(|target| {
                pg2osync_core::sink::index_matches_pattern(&target.pattern(), index)
            })
    };

    let mut ambiguous_legacy = Vec::new();
    for reject in &selected {
        let r = &reject.rejection;
        if r.source_table.is_none() {
            let count = cfg
                .sync
                .iter()
                .filter(|(key, tbl)| matches_index(key, tbl, &r.index))
                .count();
            if count > 1 && selected_ids.is_empty() {
                ambiguous_legacy.push(format!("{} ({}/{})", reject.id, r.index, r.doc_id));
            }
        }
    }
    if !ambiguous_legacy.is_empty() {
        bail!(
            "legacy reject(s) in shared index(es) have no stored source table: {}; \
             refusing to apply --table to all of them — pass --table <schema.table> \
             together with one or more --id <reject_id> flags",
            ambiguous_legacy.join(", ")
        );
    }

    let mut plan = Vec::with_capacity(selected.len());
    for reject in selected {
        let (_key, tbl) = resolve_reject_table(cfg, &reject.rejection, table_override)?;
        plan.push((reject, tbl));
    }
    Ok(plan)
}

async fn rejects_cmd(
    cfg: config::AppConfig,
    replay: bool,
    table_override: Option<&str>,
    selected_ids: &[String],
    limit: usize,
) -> Result<()> {
    let secrets = cfg.resolve_secrets()?;
    let sink = run::build_sink(&cfg, secrets.target_password.clone())?;
    let (stored, total) = sink.list_rejects(limit).await?;
    if total == 0 {
        println!("no quarantined documents");
        return Ok(());
    }
    let checkpoint = sink
        .read_checkpoint(&cfg.stream_id())
        .await?
        .map(|c| c.position);
    println!(
        "{total} quarantined document(s){}",
        if stored.len() as u64 == total {
            String::new()
        } else {
            format!(", showing {}", stored.len())
        }
    );
    if !replay {
        for reject in &stored {
            let r = &reject.rejection;
            println!(
                "  [id={}] {}/{} at {}: {}",
                reject.id,
                r.index,
                r.doc_id,
                reject_position(
                    &cfg.source.flavor,
                    checkpoint.as_deref(),
                    r.position.as_ref(),
                    op_version(&r.op)
                ),
                r.reason
            );
        }
        return Ok(());
    }
    let plan = select_rejects_for_replay(&cfg, &stored, table_override, selected_ids)?;
    let lease_sink = run::build_sink(&cfg, secrets.target_password)?;
    let source_url = secrets.source_url;
    let admin_url = secrets.admin_url;
    let table_filters = run::table_filters(&cfg)?;
    let stream_id = cfg.stream_id();
    let owned_plan: Vec<(pg2osync_core::sink::StoredReject, config::TableSync)> = plan
        .into_iter()
        .map(|(r, t)| (r.clone(), t.clone()))
        .collect();
    lease::with_lease(
        sink,
        lease_sink,
        stream_id,
        lease::interval(),
        |sink| async move {
            sink.ensure_ready(&run::index_specs(&cfg)?).await?;
            let mut replayed = 0usize;
            let mut still_refused = 0usize;
            for (reject, table_cfg) in &owned_plan {
                let r = &reject.rejection;
                println!(
                    "  [id={}] {}/{} at {}: {}",
                    reject.id,
                    r.index,
                    r.doc_id,
                    reject_position(
                        &cfg.source.flavor,
                        checkpoint.as_deref(),
                        r.position.as_ref(),
                        op_version(&r.op)
                    ),
                    r.reason
                );
                let filter = replay_filter(&cfg, &source_url, table_cfg, r).await?;
                let (fallback_pos, fallback_version) =
                    current_source_version(&cfg, &source_url, sink.as_ref()).await?;
                let scope =
                    pg2osync_core::load::LoadScope::resnapshot(&table_cfg.table, Some(filter))
                        .with_table_filters(table_filters.clone());
                let mut replay_cfg = cfg.clone();
                replay_cfg.engine.on_permanent_rejection =
                    pg2osync_engine::RejectionPolicy::Quarantine;
                replay_cfg.engine.max_rejects = u64::MAX;
                let recorder = std::sync::Arc::new(ReplayRecorderSink::new(sink.clone()));
                resnapshot::load_one(
                    &replay_cfg,
                    &source_url,
                    &admin_url,
                    recorder.clone(),
                    &scope,
                )
                .await
                .with_context(|| {
                    format!("failed replaying {}/{} from source", r.index, r.doc_id)
                })?;
                let written = recorder.written.lock().expect("not poisoned").clone();
                let rejected = recorder.rejected.lock().expect("not poisoned").clone();
                let outcome = reconcile_replayed_reject(r, &written, &rejected, fallback_version);
                if let Some(reason) = outcome.refused_reason {
                    still_refused += 1;
                    println!("    ✗ still refused: {reason}");
                    continue;
                }
                if let Some(old_delete) = outcome.old_delete {
                    let ack = sink
                        .write(vec![pg2osync_core::sink::LsnOp {
                            position: fallback_pos,
                            op: old_delete,
                        }])
                        .await?;
                    if !ack.rejected.is_empty() {
                        still_refused += 1;
                        println!(
                            "    ✗ still refused removing old location: {}",
                            ack.rejected[0].reason
                        );
                        continue;
                    }
                }
                // Cleared only after the target accepted the current state (and
                // deleted any stale old routing/index location).
                sink.clear_reject(&reject.id).await?;
                replayed += 1;
                println!("    ✓ replayed current source state, cleared from the store");
            }
            println!("\nreplayed {replayed}, still refused {still_refused}");
            if still_refused > 0 {
                bail!("{still_refused} document(s) are still refused");
            }
            Ok(())
        },
    )
    .await
}

/// Validate every source, and report all of them: an operator fixing a
/// directory of configs wants the whole list, not the first line of it.
async fn validate(ws: workspace::Workspace) -> Result<()> {
    let total = ws.sources.len();
    let mut failed: Vec<String> = Vec::new();
    for source in &ws.sources {
        if total > 1 {
            println!("\n── {} ({})", source.name, source.path.display());
        }
        if let Err(e) = validate_source(source.cfg.clone()).await {
            // one config is what `--config` has always given, and its refusal
            // is that refusal: nothing to gather across, nothing to head
            if total == 1 {
                return Err(e);
            }
            println!("✗ {e:#}");
            failed.push(source.name.clone());
        }
    }
    every_source(&failed, total, "failed")?;
    println!("\nall checks passed");
    Ok(())
}

/// The verdict on a set of sources. A refusal anywhere is the command's
/// refusal: the report is read whole, and the exit status has to say that
/// there is a refusal in it.
fn every_source(failed: &[String], total: usize, verb: &str) -> Result<()> {
    if failed.is_empty() {
        return Ok(());
    }
    bail!(
        "{} of {total} source(s) {verb}: {}",
        failed.len(),
        failed.join(", ")
    )
}

async fn validate_source(cfg: config::AppConfig) -> Result<()> {
    let secrets = cfg.resolve_secrets()?;
    for warning in &secrets.warnings {
        tracing::warn!(target: "pg2osync::config", "{warning}");
    }
    println!(
        "✓ config structure valid ({} table mappings)",
        cfg.sync.len()
    );
    // The name only, never the key: this output is what people paste into an
    // issue when a pipeline will not start.
    for name in &secrets.pseudonym_key_vars {
        println!("✓ pseudonym key present (64 bytes) from {name}");
    }

    if cfg.source.flavor == "mysql" {
        validate_mysql(&cfg, &secrets.source_url).await?;
    } else {
        validate_postgres(&cfg, &secrets.source_url).await?;
    }

    let sink = run::build_sink(&cfg, secrets.target_password)?;
    match sink.health().await? {
        Health::Up => println!(
            "✓ {} reachable at {}",
            cfg.target.flavor,
            cfg.target.endpoint()
        ),
        Health::Down(reason) => bail!("{} is reachable but unhealthy: {reason}", cfg.target.flavor),
    }
    // Checked here and not at startup: a pipeline that vanishes while the
    // pipeline runs is the target refusing the batch, which quarantine or halt
    // already report; what this catches is the typo before the first batch.
    for (key, name) in cfg
        .sync
        .iter()
        .filter_map(|(key, tbl)| tbl.pipeline.as_deref().map(|name| (key, name)))
    {
        if !sink.has_pipeline(name).await? {
            bail!(
                "ingest pipeline {name:?} of [sync.{key}] does not exist on the target; \
                 create it first (PUT _ingest/pipeline/{name})"
            );
        }
        println!("✓ ingest pipeline {name} exists for [sync.{key}]");
    }
    // Before the first write rather than at it: the target reports a name that
    // is an index and not an alias as a refused document, one batch at a time,
    // and the pipeline halts having already been configured wrong for as long
    // as it took to notice.
    if cfg.target.require_alias {
        for spec in run::index_specs(&cfg)?.iter().filter(|s| !s.pattern) {
            if !sink.is_alias(&spec.name).await? {
                bail!(
                    "[target] require_alias is set, but {} is an index, not an alias; \
                     point the section at the alias that resolves to it, or unset \
                     require_alias",
                    spec.name
                );
            }
        }
        println!("✓ require_alias: every configured index is an alias");
    }
    for note in sink
        .check_index_settings(&run::fixed_index_names(&cfg)?)
        .await?
    {
        println!("! {note}");
    }
    for note in run::embedded_children_with_own_section(&cfg)
        .into_iter()
        .chain(run::nested_amplification(&cfg))
    {
        println!("! {note}");
    }
    if cfg.engine.on_permanent_rejection == pg2osync_engine::RejectionPolicy::Quarantine {
        let (_, held) = sink
            .list_rejects(0)
            .await
            .context("cannot read the quarantine store")?;
        println!(
            "✓ quarantine on permanent rejection, {held} of {} used",
            cfg.engine.max_rejects
        );
    }

    Ok(())
}

/// Check a table's configuration against the columns it actually has.
///
/// A `columns` list naming something that no longer exists is silently ignored
/// today, so the field simply stops appearing in new documents and the index
/// disagrees with the database with nothing to show for it. Naming it at
/// startup is far cheaper than finding it later.
fn check_configured_columns(
    table: &config::TableSync,
    live: &[String],
    pk_columns: &[String],
    nullable: &[String],
) -> Result<()> {
    let missing = |names: &[String]| -> Vec<String> {
        names
            .iter()
            .filter(|n| !live.iter().any(|c| c.eq_ignore_ascii_case(n)))
            .cloned()
            .collect()
    };

    if let Some(columns) = &table.columns {
        let gone = missing(columns);
        if !gone.is_empty() {
            bail!(
                "table {} has no column(s) {}; the `columns` list would silently drop them",
                table.table,
                gone.join(", ")
            );
        }
    }
    if let Some(pk) = &table.primary_key
        && !missing(std::slice::from_ref(pk)).is_empty()
    {
        bail!(
            "table {} has no column {pk} to use as primary_key",
            table.table
        );
    }
    // an id placeholder naming a column that is gone could never render, and
    // one naming a nullable column is a halt waiting to happen
    if let Some(spec) = &table.id {
        let template = pg2osync_engine::mapping::IdTemplate::parse(spec, pk_columns)
            .map_err(|e| anyhow::anyhow!("id {spec:?} of {}: {e}", table.table))?;
        for col in template.columns() {
            if !live.iter().any(|c| c.eq_ignore_ascii_case(col)) {
                bail!(
                    "table {} has no column {col} to derive its id from",
                    table.table
                );
            }
            if nullable.iter().any(|c| c.eq_ignore_ascii_case(col)) {
                println!(
                    "! id placeholder {{{col}}} on {} is nullable; a NULL in it \
                     halts the pipeline",
                    table.table
                );
            }
        }
    }
    // the same rule for an index placeholder: a NULL index column halts
    // exactly like a NULL id
    if let Some(spec) = &table.index
        && table.is_templated()
    {
        let template = pg2osync_engine::mapping::IdTemplate::parse(spec, pk_columns)
            .map_err(|e| anyhow::anyhow!("index {spec:?} of {}: {e}", table.table))?;
        for col in template.columns() {
            if !live.iter().any(|c| c.eq_ignore_ascii_case(col)) {
                bail!(
                    "table {} has no column {col} to choose its index by",
                    table.table
                );
            }
            if nullable.iter().any(|c| c.eq_ignore_ascii_case(col)) {
                println!(
                    "! index placeholder {{{col}}} on {} is nullable; a NULL in it \
                     halts the pipeline",
                    table.table
                );
            }
        }
    }
    // A predicate naming a column that is gone evaluates to unknown for every
    // row, which empties the index — a data-loss failure, not the silent
    // drift a stale `transform` entry causes. No nullable warning goes with
    // it: NULL is an ordinary value in a predicate, `deleted_at IS NULL`
    // depends on it.
    if let Some(spec) = &table.filter {
        let filter = pg2osync_core::filter::Filter::parse(spec)
            .map_err(|e| anyhow::anyhow!("where {spec:?} of {}: {e}", table.table))?;
        for col in filter.columns() {
            if !live.iter().any(|c| c.eq_ignore_ascii_case(col)) {
                bail!(
                    "table {} has no column {col} for its `where` predicate",
                    table.table
                );
            }
        }
    }
    if let Some(fan) = &table.fan_out
        && !live.iter().any(|c| c.eq_ignore_ascii_case(&fan.field))
    {
        bail!(
            "table {} has no column {} to fan out",
            table.table,
            fan.field
        );
    }
    // the parent column is where a child's routing comes from, so like an id
    // placeholder a missing one could never render and a nullable one is a
    // halt waiting to happen
    if let Some(column) = table
        .join
        .as_ref()
        .and_then(|join| join.parent_column(table.fan_out.as_ref()))
    {
        if !live.iter().any(|c| c.eq_ignore_ascii_case(column)) {
            bail!(
                "table {} has no column {column} to find its join parent by",
                table.table
            );
        }
        if nullable.iter().any(|c| c.eq_ignore_ascii_case(column)) {
            println!(
                "! join parent column {column} on {} is nullable; a NULL in it halts the pipeline",
                table.table
            );
        }
    }
    // routing decides which shard a document lives on, so a missing column
    // could never render one and a nullable one is a halt waiting to happen
    if let Some(column) = &table.routing {
        if !live.iter().any(|c| c.eq_ignore_ascii_case(column)) {
            bail!(
                "table {} has no column {column} to route its documents by",
                table.table
            );
        }
        if nullable.iter().any(|c| c.eq_ignore_ascii_case(column)) {
            println!(
                "! routing column {column} on {} is nullable; a NULL in it halts the pipeline",
                table.table
            );
        }
    }
    // a rename onto a column that still reaches the target would bury that
    // column under the renamed value; the config check could only see this
    // with an explicit `columns` list, the catalogue always can
    let survives = |c: &String| {
        !table.fields.contains_key(c)
            && !table.exclude_columns.contains(c)
            && table.columns.as_ref().is_none_or(|cols| cols.contains(c))
    };
    for (col, target) in &table.fields {
        if let Some(c) = live
            .iter()
            .find(|c| c.eq_ignore_ascii_case(target) && survives(c))
        {
            bail!(
                "table {} has a column {c}; renaming {col} to it would overwrite that column",
                table.table
            );
        }
    }
    // the same for a constant, which is written last; nothing here goes stale,
    // a constant names nothing in the source
    for name in table.constants.keys() {
        if let Some(c) = live
            .iter()
            .find(|c| c.eq_ignore_ascii_case(name) && survives(c))
        {
            bail!(
                "table {} has a column {c}; the constant {name} would overwrite it",
                table.table
            );
        }
    }
    // a flattened child lands where the parent's own columns land, and the
    // config check can only see this where the section lists its `columns`
    for child in &table.children {
        for name in child.lifted_fields() {
            if let Some(c) = live
                .iter()
                .find(|c| c.eq_ignore_ascii_case(&name) && survives(c))
            {
                bail!(
                    "table {} has a column {c}; child {} lifts {name} onto the document and \
                     would overwrite it",
                    table.table,
                    child.table
                );
            }
        }
    }
    // and for the join field, written after the constants
    if let Some(join) = &table.join
        && let Some(c) = live
            .iter()
            .find(|c| c.eq_ignore_ascii_case(&join.field) && survives(c))
    {
        bail!(
            "table {} has a column {c}; the join field {} would overwrite it",
            table.table,
            join.field
        );
    }
    // an exclusion, a transform or a rename for a column that is gone changes
    // nothing, so it is stale configuration rather than a fault
    for (label, names) in [
        ("exclude_columns", table.exclude_columns.clone()),
        (
            "transform",
            table.transform.keys().cloned().collect::<Vec<_>>(),
        ),
        ("fields", table.fields.keys().cloned().collect::<Vec<_>>()),
    ] {
        let gone = missing(&names);
        if !gone.is_empty() {
            println!(
                "! {label} on {} names column(s) that do not exist: {}",
                table.table,
                gone.join(", ")
            );
        }
    }
    Ok(())
}

/// Say what the client sent and what the server made of it.
///
/// `pg_stat_ssl` is the only place the answer is authoritative: the server
/// decides whether to ask for a certificate at all, so a successful connection
/// proves nothing on its own. A failure to read it is not a validation failure.
async fn report_client_certificate(
    client: &tokio_postgres::Client,
    tls: &pg2osync_source::tls::TlsSettings,
) {
    let Some(path) = &tls.client_cert else {
        return;
    };
    println!("✓ client certificate presented ({})", path.display());
    let Ok(row) = client
        .query_opt(
            "SELECT client_dn FROM pg_stat_ssl WHERE pid = pg_backend_pid()",
            &[],
        )
        .await
    else {
        return;
    };
    match row.as_ref().and_then(|r| r.get::<_, Option<String>>(0)) {
        Some(dn) => println!("✓ server accepted the client certificate (DN={dn})"),
        None => println!("! the server did not ask for a client certificate"),
    }
}

/// One column as a join has to compare it: its name, its type, and the family
/// that type belongs to.
#[derive(Clone)]
struct JoinColumn {
    name: String,
    type_name: String,
    category: char,
}

/// What a junction adds to the child check.
///
/// Gathered by whichever source `validate` is talking to, so the check itself
/// stays one function that both of them run.
#[derive(Default)]
struct Junction {
    qualified: String,
    columns: Vec<JoinColumn>,
    /// The parent column the junction's `foreign_key` has to compare against.
    parent_key: Option<JoinColumn>,
    /// The child's primary key, which is what `through_key` points at.
    child_key: Vec<JoinColumn>,
    /// Whether an index leads with `through_key`, which is what a changed child
    /// row is looked back up by.
    leading_index_on_through_key: bool,
}

/// Whether two columns can be joined on at all.
///
/// Compared by family rather than by type, because `int4` against `int8` is
/// fine and `text` against `int` is not: the mismatch does not fail the query
/// on every server, it silently matches nothing, and the only symptom is an
/// array that is always empty.
fn joinable(left: &JoinColumn, right: &JoinColumn) -> bool {
    left.category == right.category
}

/// The junction half of the child check: that the join can be made, and that
/// the lookups it costs are indexed.
fn check_through(child: &config::ChildJoin, junction: &Junction) -> Result<()> {
    let Some(through_key) = &child.through_key else {
        return Ok(());
    };
    let named = |name: &str| junction.columns.iter().find(|c| c.name == name);
    let (Some(foreign_key), Some(through)) = (named(&child.foreign_key), named(through_key)) else {
        bail!(
            "junction {} has no column(s) {}; with `through` set, foreign_key and \
             through_key are columns of the junction, not of {}",
            junction.qualified,
            [child.foreign_key.as_str(), through_key.as_str()]
                .into_iter()
                .filter(|n| named(n).is_none())
                .collect::<Vec<_>>()
                .join(", "),
            child.table
        );
    };
    let [child_key] = junction.child_key.as_slice() else {
        bail!(
            "child {} is reached through {}, so it needs a single-column primary key \
             for {through_key} to point at; it has {}",
            child.table,
            junction.qualified,
            junction.child_key.len()
        );
    };
    if let Some(parent_key) = &junction.parent_key
        && !joinable(foreign_key, parent_key)
    {
        bail!(
            "junction column {}.{} is {} and the parent key it references is {}; \
             the two do not compare, so every embedded array would be empty",
            junction.qualified,
            foreign_key.name,
            foreign_key.type_name,
            parent_key.type_name
        );
    }
    if !joinable(through, child_key) {
        bail!(
            "junction column {}.{} is {} and {}.{} is {}; the two do not compare, \
             so every embedded array would be empty",
            junction.qualified,
            through.name,
            through.type_name,
            child.table,
            child_key.name,
            child_key.type_name
        );
    }
    if !junction.leading_index_on_through_key {
        println!(
            "! no index on {}({}): a changed row of {} is looked back up by it, \
             which without one scans the junction",
            junction.qualified, through.name, child.table
        );
    }
    println!(
        "✓ child {} through {} ({} → parent, {} → {}.{})",
        child.table,
        junction.qualified,
        foreign_key.name,
        through.name,
        child.table,
        child_key.name
    );
    Ok(())
}

/// The same check for one child collection, against the child table's columns.
///
/// A child's projection and renames name columns of the *child* table, which the
/// parent's check never sees; without this a `columns` list that outlived a
/// dropped column would quietly shrink every embedded element.
fn check_child_columns(
    child: &config::ChildJoin,
    live: &[String],
    junction: Option<&Junction>,
) -> Result<()> {
    if let Some(junction) = junction {
        check_through(child, junction)?;
    }
    let missing = |names: &[String]| -> Vec<String> {
        names
            .iter()
            .filter(|n| !live.iter().any(|c| c.eq_ignore_ascii_case(n)))
            .cloned()
            .collect()
    };
    if let Some(columns) = &child.columns {
        let gone = missing(columns);
        if !gone.is_empty() {
            bail!(
                "child {} has no column(s) {}; the `columns` list would silently drop them",
                child.table,
                gone.join(", ")
            );
        }
    }
    // a rename onto a column the element still carries would bury that column
    let survives = |c: &String| {
        !child.fields.contains_key(c)
            && !child.exclude_columns.contains(c)
            && child.columns.as_ref().is_none_or(|cols| cols.contains(c))
    };
    for (col, target) in &child.fields {
        if let Some(c) = live
            .iter()
            .find(|c| c.eq_ignore_ascii_case(target) && survives(c))
        {
            bail!(
                "child {} has a column {c}; renaming {col} to it would overwrite that column",
                child.table
            );
        }
    }
    // as on a parent, naming a column that is gone changes nothing: stale
    // configuration rather than a fault
    for (label, names) in [
        ("exclude_columns", child.exclude_columns.clone()),
        ("fields", child.fields.keys().cloned().collect::<Vec<_>>()),
    ] {
        let gone = missing(&names);
        if !gone.is_empty() {
            println!(
                "! {label} on child {} names column(s) that do not exist: {}",
                child.table,
                gone.join(", ")
            );
        }
    }
    Ok(())
}

/// The second level under one PostgreSQL child: that its tables exist and
/// carry what the configuration names, and that the intermediate has the one
/// key each of its elements is matched by.
async fn pg_check_second_level(
    client: &tokio_postgres::Client,
    child: &config::ChildJoin,
    child_live: &[String],
) -> Result<()> {
    if child.children.is_empty() {
        return Ok(());
    }
    let (schema, name) = backfill::split_qualified(&child.table);
    let info = pg2osync_source::catalog::table_info(client, schema, name).await?;
    let mut grand_live = Vec::with_capacity(child.children.len());
    for grand in &child.children {
        grand_live.push(
            pg_columns(client, &grand.table)
                .await?
                .into_iter()
                .map(|c| c.name)
                .collect(),
        );
    }
    check_second_level(child, info.pk_columns.len(), child_live, &grand_live)
}

/// The same checks on MySQL, against its own catalogue.
async fn mysql_check_second_level(
    admin: &mut pg2osync_source_mysql::connection::MySqlConnection,
    child: &config::ChildJoin,
    child_live: &pg2osync_source_mysql::catalog::TableSchema,
) -> Result<()> {
    if child.children.is_empty() {
        return Ok(());
    }
    let mut grand_live = Vec::with_capacity(child.children.len());
    for grand in &child.children {
        let (schema, name) = grand
            .table
            .split_once('.')
            .context("child table must be written as database.table for MySQL")?;
        grand_live.push(
            pg2osync_source_mysql::catalog::table_schema(admin, schema, name, false)
                .await?
                .column_names(),
        );
    }
    check_second_level(
        child,
        child_live.pk_columns.len(),
        &child_live.column_names(),
        &grand_live,
    )
}

/// What both sources check of a second level, once each has read the
/// catalogue: `grand_live` holds each second-level table's columns in
/// `child.children` order, empty for a table that does not exist.
fn check_second_level(
    child: &config::ChildJoin,
    child_pk_columns: usize,
    child_live: &[String],
    grand_live: &[Vec<String>],
) -> Result<()> {
    if child.through.is_none() && child_pk_columns != 1 {
        bail!(
            "child {} holds a second level, so it needs a single-column primary key for \
             that level's foreign_key to point at; it has {child_pk_columns}",
            child.table,
        );
    }
    for (grand, live) in child.children.iter().zip(grand_live) {
        if live.is_empty() {
            bail!("child table {} does not exist", grand.table);
        }
        if !live.iter().any(|c| c == &grand.foreign_key) {
            bail!(
                "child {} has no column {}, the foreign_key naming its {} row",
                grand.table,
                grand.foreign_key,
                child.table
            );
        }
        check_child_columns(grand, live, None)?;
        // the second level lands in the element beside the intermediate's own
        // columns, so one of those surviving under that name would be buried
        let survives = |c: &String| {
            !child.fields.contains_key(c)
                && !child.exclude_columns.contains(c)
                && child.columns.as_ref().is_none_or(|cols| cols.contains(c))
        };
        for name in [
            grand.field.clone(),
            format!("{}_truncated", grand.field),
            format!("{}_total", grand.field),
        ] {
            if let Some(c) = child_live
                .iter()
                .find(|c| c.eq_ignore_ascii_case(&name) && survives(c))
            {
                bail!(
                    "child {} has a column {c}; its second level {} would overwrite it",
                    child.table,
                    grand.table
                );
            }
        }
        println!("✓ second level {} inside {}", grand.table, child.table);
    }
    Ok(())
}

/// One table's columns as `check_through` compares them.
async fn pg_columns(client: &tokio_postgres::Client, qualified: &str) -> Result<Vec<JoinColumn>> {
    Ok(client
        .query(
            "SELECT a.attname::text, format_type(a.atttypid, a.atttypmod), \
                    t.typcategory::text \
             FROM pg_attribute a JOIN pg_type t ON t.oid = a.atttypid \
             WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped \
             ORDER BY a.attnum",
            &[&qualified],
        )
        .await?
        .iter()
        .map(|r| {
            let category: String = r.get(2);
            JoinColumn {
                name: r.get(0),
                type_name: r.get(1),
                category: category.chars().next().unwrap_or('?'),
            }
        })
        .collect())
}

/// What PostgreSQL knows about a many-to-many child's junction.
async fn pg_junction(
    client: &tokio_postgres::Client,
    table: &config::TableSync,
    child: &config::ChildJoin,
) -> Result<Option<Junction>> {
    let (Some(qualified), Some(through_key)) = (&child.through, &child.through_key) else {
        return Ok(None);
    };
    let columns = pg_columns(client, qualified).await?;
    if columns.is_empty() {
        bail!("through table {qualified} does not exist");
    }
    let parent_key_name = table.primary_key.clone().unwrap_or_else(|| "id".into());
    let parent_key = pg_columns(client, &table.table)
        .await?
        .into_iter()
        .find(|c| c.name == parent_key_name);
    let (schema, name) = child
        .table
        .split_once('.')
        .context("child table must be schema-qualified")?;
    let pk_columns = pg2osync_source::catalog::table_info(client, schema, name)
        .await?
        .pk_columns;
    let child_columns = pg_columns(client, &child.table).await?;
    let child_key = child_columns
        .into_iter()
        .filter(|c| pk_columns.contains(&c.name))
        .collect();
    // indkey[0] is the leading column: an index the lookup can descend, rather
    // than any index the column happens to appear in
    let leading_index_on_through_key = client
        .query_opt(
            "SELECT 1 FROM pg_index i \
             WHERE i.indrelid = to_regclass($1) \
               AND i.indkey[0] = (SELECT a.attnum FROM pg_attribute a \
                                  WHERE a.attrelid = to_regclass($1) AND a.attname = $2)",
            &[qualified, through_key],
        )
        .await?
        .is_some();
    Ok(Some(Junction {
        qualified: qualified.clone(),
        columns,
        parent_key,
        child_key,
        leading_index_on_through_key,
    }))
}

async fn validate_postgres(cfg: &config::AppConfig, source_url: &str) -> Result<()> {
    let client = connect_pg(cfg, source_url).await?;
    run::check_generated_columns(cfg, &client).await?;
    let tls = cfg.tls_settings(source_url)?;
    println!("✓ connected to PostgreSQL (sslmode={})", tls.mode.as_str());
    report_client_certificate(&client, &tls).await;

    if cfg.source.mode == "wal" {
        pg2osync_source::catalog::check_wal_level(&client).await?;
        println!("✓ wal_level = logical");
    }
    let mut tables: Vec<String> = Vec::new();
    for (key, table) in &cfg.sync {
        let exists = client
            .query_opt(
                "SELECT 1 FROM to_regclass($1) WHERE to_regclass IS NOT NULL",
                &[&table.table],
            )
            .await?;
        if exists.is_none() {
            bail!("table {} does not exist", table.table);
        }
        let live: Vec<String> = client
            .query(
                "SELECT attname::text FROM pg_attribute \
                 WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped \
                 ORDER BY attnum",
                &[&table.table],
            )
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect();
        let (schema, name) = table
            .table
            .split_once('.')
            .context("table must be schema-qualified")?;
        let info = pg2osync_source::catalog::table_info(&client, schema, name).await?;
        pg2osync_source::catalog::check_no_array_pk(&client, schema, name, &info.pk_columns)
            .await?;
        if cfg.source.mode == "wal" {
            pg2osync_source::catalog::check_replica_identity_with_partitions(
                &client,
                schema,
                name,
                &info,
                table.append_only,
            )
            .await?;
        }
        // the load would say the same thing later; here it also says what
        // to do about it
        if info.pk_columns.is_empty() && !table.append_only {
            bail!(
                "table {} has no primary key; pg2osync needs one to derive a stable \
                 document id, or `append_only = true` on its [sync] section to index its \
                 rows as they arrive",
                table.table
            );
        }
        let nullable: Vec<String> = client
            .query(
                "SELECT attname::text FROM pg_attribute \
                 WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped \
                 AND NOT attnotnull",
                &[&table.table],
            )
            .await?
            .iter()
            .map(|r| r.get(0))
            .collect();
        check_configured_columns(table, &live, &info.pk_columns, &nullable)?;
        if table.append_only {
            println!(
                "✓ table {} exists, append-only ({} columns)",
                table.table,
                live.len()
            );
        } else {
            println!("✓ table {} exists ({} columns)", table.table, live.len());
        }
        // LIMIT 0 still parses, plans and type-checks the predicate — which
        // the grammar cannot do — and reads nothing
        if let Some(spec) = &table.filter {
            let sql = pg2osync_core::filter::Filter::parse(spec)
                .map_err(|e| anyhow::anyhow!("where {spec:?} of {}: {e}", table.table))?
                .to_sql(&backfill::pg_dialect_bare());
            let probe = format!(
                "SELECT 1 FROM {} WHERE ({sql}) LIMIT 0",
                backfill::qualify(&table.table)
            );
            client.query(&probe, &[]).await.with_context(|| {
                format!(
                    "the `where` predicate of {} is not valid SQL against that table",
                    table.table
                )
            })?;
            println!(
                "✓ where predicate of {} runs against the table",
                table.table
            );
        }
        if (!table.children.is_empty() || !table.aggregates.is_empty()) && info.pk_columns.len() > 1
        {
            let Some(declared_key) = table.primary_key.as_deref() else {
                bail!(
                    "{} has a composite primary key ({}) and embedded children or aggregates, \
                     so pg2osync cannot guess which column links them. Set `primary_key = \"<column>\"` \
                     in [sync.{key}] to name a unique parent key column",
                    table.table,
                    info.pk_columns.join(", ")
                );
            };
            let has_unique = pg2osync_source::catalog::column_has_unique_index(
                &client,
                schema,
                name,
                declared_key,
            )
            .await?;
            if let Some(msg) = pg2osync_source::catalog::composite_parent_warning(
                &table.table,
                &info.pk_columns,
                declared_key,
                has_unique,
            ) {
                println!("! warning: {msg}");
            }
        }
        tables.push(table.table.clone());
        for child in &table.children {
            let child_live: Vec<String> = client
                .query(
                    "SELECT attname::text FROM pg_attribute \
                     WHERE attrelid = to_regclass($1) AND attnum > 0 AND NOT attisdropped \
                     ORDER BY attnum",
                    &[&child.table],
                )
                .await?
                .iter()
                .map(|r| r.get(0))
                .collect();
            if child_live.is_empty() {
                bail!("child table {} does not exist", child.table);
            }
            let junction = pg_junction(&client, table, child).await?;
            check_child_columns(child, &child_live, junction.as_ref())?;
            pg_check_second_level(&client, child, &child_live).await?;
            for grand in &child.children {
                tables.push(grand.table.clone());
            }
            tables.push(child.table.clone());
            if let Some(through) = &child.through {
                tables.push(through.clone());
            }
        }
        for agg in &table.aggregates {
            // The grouped read itself, with LIMIT 0: it parses, plans and
            // type-checks the foreign key and the `where` against the real
            // table, which the grammar cannot do — and reads nothing.
            let spec = pg2osync_core::aggregate::AggregateSpec::new(
                &agg.table,
                &agg.field,
                &agg.foreign_key,
                &table.primary_key.clone().unwrap_or_else(|| "id".into()),
            )?;
            let mut spec = spec;
            if let Some(predicate) = &agg.filter {
                spec.filter = Some(
                    pg2osync_core::filter::Filter::parse(predicate).map_err(|e| {
                        anyhow::anyhow!("where {predicate:?} of {}: {e}", agg.table)
                    })?,
                );
            }
            let probe = format!(
                "SELECT 1 FROM ({}) c LIMIT 0",
                pg2osync_source::aggregate::count_subquery(&spec, None)
            );
            client.query(&probe, &[]).await.with_context(|| {
                format!(
                    "the aggregate {} of {} does not run against {}: check foreign_key and \
                     where",
                    agg.field, table.table, agg.table
                )
            })?;
            println!(
                "✓ aggregate {} counts {} by {}",
                agg.field, agg.table, agg.foreign_key
            );
            tables.push(agg.table.clone());
        }
    }

    if cfg.source.mode == "wal" {
        run::check_derived_identity_requirements(cfg, &client).await?;
        report_privileges(&client, cfg, &tables).await?;
        let url = url::Url::parse(source_url).context("source url is not a valid URL")?;
        let app_name = cfg.source.sql_session_options().application_name;
        pg2osync_source::catalog::fetch_live_identity_and_history(
            url.host_str().unwrap_or("localhost"),
            url.port().unwrap_or(5432),
            &run::percent_decode(url.username()),
            &run::percent_decode(url.password().unwrap_or_default()),
            &run::percent_decode(url.path().trim_start_matches('/')),
            &cfg.source.slot_name,
            &cfg.source.publication,
            &tls,
            Some(&app_name),
            None,
        )
        .await
        .context("replication connection check failed")?;
        println!("✓ replication connection accepted (IDENTIFY_SYSTEM)");
    }
    Ok(())
}

/// Report whether this role can actually run the pipeline.
///
/// Reading tables is not enough: PostgreSQL requires table *ownership* to
/// publish a table and the `REPLICATION` attribute to create a slot. Finding
/// that out during `run` wastes a maintenance window, so it is checked here.
async fn report_privileges(
    client: &tokio_postgres::Client,
    cfg: &config::AppConfig,
    tables: &[String],
) -> Result<()> {
    let pre = pg2osync_source::catalog::preflight(
        client,
        &cfg.source.publication,
        &cfg.source.slot_name,
        tables,
    )
    .await?;

    if !pre.tables_not_readable.is_empty() {
        bail!(
            "no SELECT privilege on {:?}; the initial load cannot read them",
            pre.tables_not_readable
        );
    }
    if pre.publication_exists {
        let all_append_only = !cfg.sync.is_empty()
            && cfg.sync.values().all(|t| t.append_only)
            && tables.len() == cfg.sync.len();
        pg2osync_source::catalog::check_publication_with_mode(
            client,
            &cfg.source.publication,
            tables,
            all_append_only,
        )
        .await?;
        println!(
            "✓ publication {} exists and matches config",
            cfg.source.publication
        );
    }
    if pre.slot_exists {
        println!("✓ replication slot {} exists", cfg.source.slot_name);
    }
    if pre.can_bootstrap() {
        if !pre.publication_exists || !pre.slot_exists {
            println!("✓ privileges sufficient to create the missing objects");
        }
        return Ok(());
    }

    println!("\n✗ this role cannot create what is missing:");
    if !pre.publication_exists {
        if !pre.can_create_in_database {
            println!("  - CREATE on the database is required to create a publication");
        }
        if !pre.tables_not_owned.is_empty() {
            println!(
                "  - publishing a table requires owning it; not owned: {:?}",
                pre.tables_not_owned
            );
        }
    }
    if !pre.slot_exists && !pre.can_replicate {
        println!("  - the REPLICATION attribute is required to create a slot");
        if let Some(service) = pre.service {
            println!("    {}", service.replication_role_remedy());
        }
    }
    println!("\nAsk a privileged role to run this once, then re-run validate:\n");
    for statement in pre.setup_sql(&cfg.source.publication, &cfg.source.slot_name, tables) {
        println!("  {statement}");
    }
    println!();
    bail!("insufficient privileges to bootstrap; see the statements above")
}

/// A MySQL column as `check_through` compares it.
///
/// The family comes from the shape the rest of the pipeline already decided,
/// rather than from a second reading of `information_schema`: a column joins
/// against another one exactly when the two mean the same kind of value.
fn mysql_join_column(column: &pg2osync_source_mysql::catalog::Column) -> JoinColumn {
    use pg2osync_source_mysql::typemap::ValueShape;
    let (type_name, category) = match &column.shape {
        ValueShape::Int => ("integer", 'N'),
        ValueShape::Float => ("floating point", 'N'),
        ValueShape::Decimal => ("decimal", 'N'),
        ValueShape::Bits => ("bit", 'N'),
        ValueShape::Bytes => ("binary", 'B'),
        ValueShape::Text => ("text", 'S'),
        ValueShape::Json => ("json", 'S'),
        ValueShape::Enum(_) => ("enum", 'S'),
        ValueShape::Set(_) => ("set", 'S'),
    };
    JoinColumn {
        name: column.name.clone(),
        type_name: type_name.into(),
        category,
    }
}

/// What MySQL knows about a many-to-many child's junction.
async fn mysql_junction(
    admin: &mut pg2osync_source_mysql::connection::MySqlConnection,
    table: &config::TableSync,
    child: &config::ChildJoin,
    child_live: &pg2osync_source_mysql::catalog::TableSchema,
) -> Result<Option<Junction>> {
    let (Some(qualified), Some(through_key)) = (&child.through, &child.through_key) else {
        return Ok(None);
    };
    let (schema, name) = qualified
        .split_once('.')
        .context("through table must be written as database.table for MySQL")?;
    // keyless_ok: a junction is keyed by the pair, and nothing here addresses
    // one of its rows
    let junction = pg2osync_source_mysql::catalog::table_schema(admin, schema, name, true).await?;
    let (pschema, pname) = table
        .table
        .split_once('.')
        .context("table must be written as database.table for MySQL")?;
    let parent = pg2osync_source_mysql::catalog::table_schema(admin, pschema, pname, true).await?;
    let parent_key_name = table.primary_key.clone().unwrap_or_else(|| "id".into());
    let leading = admin
        .query_text_rows(&format!(
            "SELECT 1 FROM information_schema.statistics WHERE table_schema = {} \
             AND table_name = {} AND seq_in_index = 1 AND column_name = {}",
            pg2osync_source_mysql::catalog::quote_str(schema),
            pg2osync_source_mysql::catalog::quote_str(name),
            pg2osync_source_mysql::catalog::quote_str(through_key),
        ))
        .await?;
    Ok(Some(Junction {
        qualified: qualified.clone(),
        columns: junction.columns.iter().map(mysql_join_column).collect(),
        parent_key: parent
            .columns
            .iter()
            .find(|c| c.name == parent_key_name)
            .map(mysql_join_column),
        child_key: child_live
            .columns
            .iter()
            .filter(|c| child_live.pk_columns.contains(&c.name))
            .map(mysql_join_column)
            .collect(),
        leading_index_on_through_key: !leading.is_empty(),
    }))
}

async fn validate_mysql(cfg: &config::AppConfig, source_url: &str) -> Result<()> {
    let source = mysql_source(cfg, source_url)?;
    let mut admin = source.admin_connection().await?;
    println!("✓ connected to MySQL");
    // a REQUIRE X509 account refuses the handshake outright, so reaching this
    // line with a certificate configured is itself the server's acceptance
    if let Some(path) = &cfg.tls_settings(source_url)?.client_cert {
        println!("✓ client certificate presented ({})", path.display());
    }
    pg2osync_source_mysql::catalog::check_prerequisites(&mut admin).await?;
    println!("✓ log_bin, binlog_format = ROW, binlog_row_image = FULL");
    source.bootstrap(&mut admin).await?;
    let run_cfg = crate::run::mysql_config_for(cfg, source_url, None)?;
    pg2osync_source_mysql::visibility::check_readback_tables_and_privileges(&run_cfg, &mut admin)
        .await?;
    let vis_support = pg2osync_source_mysql::catalog::gtid_support(&mut admin).await?;
    if !vis_support.mariadb && vis_support.usable {
        println!("✓ commit visibility uses WAIT_FOR_EXECUTED_GTID_SET");
    } else {
        println!("✓ commit visibility locking read (InnoDB + PRIMARY KEY + LOCK IN SHARE MODE)");
    }
    let mut mysql_children = run::child_specs_for(cfg)?;
    let mut mysql_aggregates = run::aggregate_specs_for(cfg)?;
    run::resolve_mysql_parent_keys(cfg, &mut admin, &mut mysql_children, &mut mysql_aggregates)
        .await?;
    for table in cfg.sync.values() {
        let (schema, name) = table
            .table
            .split_once('.')
            .context("table must be written as database.table for MySQL")?;
        let live = pg2osync_source_mysql::catalog::table_schema(
            &mut admin,
            schema,
            name,
            table.append_only,
        )
        .await?;
        let names: Vec<String> = live.columns.iter().map(|c| c.name.clone()).collect();
        check_configured_columns(table, &names, &live.pk_columns, &[])?;
        for child in &table.children {
            let (cschema, cname) = child
                .table
                .split_once('.')
                .context("child table must be written as database.table for MySQL")?;
            let child_live =
                pg2osync_source_mysql::catalog::table_schema(&mut admin, cschema, cname, false)
                    .await?;
            let junction = mysql_junction(&mut admin, table, child, &child_live).await?;
            check_child_columns(child, &child_live.column_names(), junction.as_ref())?;
            mysql_check_second_level(&mut admin, child, &child_live).await?;
        }
        let table_aggs = mysql_aggregates
            .get(&(schema.to_string(), name.to_string()))
            .cloned()
            .unwrap_or_default();
        for spec in &table_aggs {
            let probe = format!(
                "SELECT 1 FROM ({}) c LIMIT 0",
                pg2osync_source_mysql::aggregate::count_statement(spec, &[])
            );
            admin.query_text_rows(&probe).await.with_context(|| {
                format!(
                    "the aggregate {} of {} does not run against {}.{}: check foreign_key and \
                     where",
                    spec.field, table.table, spec.schema, spec.table
                )
            })?;
            println!(
                "✓ aggregate {} counts {}.{} by {}",
                spec.field, spec.schema, spec.table, spec.foreign_key
            );
        }
        if table.append_only {
            println!(
                "✓ table {} exists, append-only ({} columns)",
                table.table,
                names.len()
            );
        } else {
            println!(
                "✓ table {} exists with a primary key ({} columns)",
                table.table,
                names.len()
            );
        }
        // MySQL coerces where PostgreSQL errors, so this mostly catches a
        // column the catalogue spelled differently — still cheap, still worth
        // having before a load
        if let Some(spec) = &table.filter {
            let sql = pg2osync_core::filter::Filter::parse(spec)
                .map_err(|e| anyhow::anyhow!("where {spec:?} of {}: {e}", table.table))?
                .to_sql(&pg2osync_source_mysql::catalog::dialect());
            let probe = format!(
                "SELECT 1 FROM {}.{} WHERE ({sql}) LIMIT 0",
                pg2osync_source_mysql::catalog::quote_ident(schema),
                pg2osync_source_mysql::catalog::quote_ident(name)
            );
            admin.query_text_rows(&probe).await.with_context(|| {
                format!(
                    "the `where` predicate of {} is not valid SQL against that table",
                    table.table
                )
            })?;
            println!(
                "✓ where predicate of {} runs against the table",
                table.table
            );
        }
    }
    Ok(())
}

fn shutdown_signal() -> tokio::sync::watch::Receiver<bool> {
    let (tx, rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let signal = wait_for_shutdown_signal().await;
        tracing::info!(target: "pg2osync", "shutdown signal received ({signal}); draining");
        let _ = tx.send(true);
    });
    rx
}

/// Wait for a stop request and name the signal that carried it.
///
/// `docker stop`, Kubernetes and systemd all send SIGTERM; only a terminal
/// sends SIGINT. Leaving SIGTERM to the default handler made every routine
/// deploy an abrupt exit that replayed a checkpoint interval's worth of work.
#[cfg(unix)]
async fn wait_for_shutdown_signal() -> &'static str {
    use tokio::signal::unix::{SignalKind, signal};
    let mut terminate = match signal(SignalKind::terminate()) {
        Ok(stream) => stream,
        Err(e) => {
            tracing::warn!(target: "pg2osync", "cannot listen for SIGTERM ({e}); only SIGINT drains");
            let _ = tokio::signal::ctrl_c().await;
            return "SIGINT";
        }
    };
    tokio::select! {
        _ = tokio::signal::ctrl_c() => "SIGINT",
        _ = terminate.recv() => "SIGTERM",
    }
}

#[cfg(not(unix))]
async fn wait_for_shutdown_signal() -> &'static str {
    let _ = tokio::signal::ctrl_c().await;
    "Ctrl-C"
}

/// Report each source in turn. One failure is not the others': a directory
/// of configs is a directory of independent pipelines.
async fn status(
    ws: workspace::Workspace,
    caught_up: bool,
    timeout: u64,
    max_retained_mb: Option<u64>,
) -> Result<()> {
    let total = ws.sources.len();
    let mut failed: Vec<String> = Vec::new();
    for source in &ws.sources {
        if total > 1 {
            println!("\n── {} ({})", source.name, source.path.display());
        }
        let result = if caught_up {
            wait_until_caught_up(source.cfg.clone(), timeout).await
        } else {
            status_of(source.cfg.clone(), &source.path, max_retained_mb).await
        };
        if let Err(e) = result {
            if total == 1 {
                return Err(e);
            }
            println!("✗ {e:#}");
            failed.push(source.name.clone());
        }
    }
    every_source(&failed, total, "reported a problem")
}

async fn status_of(
    cfg: config::AppConfig,
    _config_path: &Path,
    max_retained_mb: Option<u64>,
) -> Result<()> {
    let secrets = cfg.resolve_secrets()?;
    let sink = run::build_sink(&cfg, secrets.target_password)?;
    match sink.read_checkpoint(&cfg.stream_id()).await? {
        Some(ckpt) => println!(
            "checkpoint: source={} stream={} position={}",
            ckpt.stream.source, ckpt.stream.stream, ckpt.position
        ),
        None => println!("checkpoint: none (a run will start with a full initial load)"),
    }
    println!(
        "{}",
        lease::status_line(sink.read_lease(&cfg.stream_id()).await?.as_ref())
    );
    if cfg.source.flavor != "mysql" && cfg.source.mode != "poll" {
        let configured = run::configured_table_indices(&cfg);
        let ckpt = sink.read_checkpoint(&cfg.stream_id()).await?.is_some();
        let (st, _) = pg2osync_core::stream_state::load_state(
            sink.as_ref(),
            &cfg.stream_id(),
            &configured,
            ckpt,
        )
        .await?;
        if let Some(id) = &st.identity {
            println!(
                "continuity: system_identifier={} timeline={}",
                id.system_identifier, id.timeline_id
            );
        }
        let pending = st.tables_to_load(&configured);
        println!(
            "continuity: generation={} version_base={} sweeps_due={}{}",
            st.generation,
            st.version_base,
            st.sweeps_due.len(),
            st.generation_reason
                .as_deref()
                .map(|r| format!(" ({r})"))
                .unwrap_or_default()
        );
        if !pending.is_empty() {
            println!("continuity: tables pending load: {}", pending.join(", "));
        }
        let blocked: Vec<_> = st
            .sweeps_due
            .iter()
            .filter_map(|(t, s)| s.blocked.as_deref().map(|b| (t, s.border, b)))
            .collect();
        if !blocked.is_empty() {
            println!("continuity: recovery INCOMPLETE — operator action needed for:");
            for (table, border, msg) in blocked {
                println!("  - {table} (border={border}): {msg}");
            }
        } else if st.has_pending_sweep() {
            println!("continuity: version-border sweep PENDING");
        }
        if let Some(blocked) = &st.recovery_blocked {
            println!("continuity: recovery BLOCKED: {blocked}");
        }
        if !st.recovery_history.is_empty() {
            println!(
                "continuity: {} continuity-loss recovery(ies) recorded",
                st.recovery_history.len()
            );
        }
    }

    if cfg.source.flavor == "mysql" {
        if let Some(raw) = sink
            .read_state(&pg2osync_core::load::load_manifest_key(&cfg.stream_id()))
            .await?
            && let Some(manifest) = pg2osync_core::load::LoadManifest::from_doc(&raw)
        {
            let blocked: Vec<_> = manifest
                .table_states
                .iter()
                .filter_map(|(t, st)| {
                    st.sweep_border.map(|border| {
                        (
                            t.as_str(),
                            border,
                            st.sweep_blocked.as_deref().unwrap_or("sweep pending"),
                        )
                    })
                })
                .collect();
            if !blocked.is_empty() {
                println!("continuity: recovery INCOMPLETE — operator action needed for:");
                for (table, border, msg) in blocked {
                    println!("  - {table} (border={border}): {msg}");
                }
            }
        }
        let source = mysql_source(&cfg, &secrets.source_url)?;
        let mut admin = source.admin_connection().await?;
        let (file, pos) = pg2osync_source_mysql::catalog::master_position(&mut admin).await?;
        println!("source: binlog at {file}:{pos}");
        return Ok(());
    }

    let client = connect_pg(&cfg, &secrets.source_url).await?;
    // every slot, not just ours: an orphan retains WAL until someone drops it,
    // and it is invisible to anyone who only asks about the configured name
    let slots = pg2osync_source::catalog::all_slots(&client).await?;
    if !slots.iter().any(|s| s.name == cfg.source.slot_name) {
        println!("slot {} does not exist", cfg.source.slot_name);
    }
    for slot in &slots {
        let mine = if slot.name == cfg.source.slot_name {
            " (configured)"
        } else {
            ""
        };
        println!(
            "slot {}{mine}: active={} retained_wal={} (restart_lsn={}) \
             confirmed_lag={} (confirmed_flush_lsn={}) safe_wal_size={} wal_status={}",
            slot.name,
            slot.active,
            slot.retained_pretty(),
            slot.restart_lsn.as_deref().unwrap_or("none"),
            slot.confirmed_lag_pretty(),
            slot.confirmed_flush_lsn.as_deref().unwrap_or("none"),
            slot.safe_wal_pretty(),
            if slot.wal_status.is_empty() {
                "unknown"
            } else {
                slot.wal_status.as_str()
            },
        );
        if slot.wal_status == "lost" {
            println!(
                "  this slot can no longer be resumed from: the WAL it needed is gone, \
                 so a pipeline using it starts with a full initial load and stale-document sweep"
            );
        } else if slot.wal_status == "extended" {
            println!("  warning: slot exceeds max_wal_size (still within max_slot_wal_keep_size)");
        }
        if slot.safe_wal_size.is_none() {
            println!("  warning: max_slot_wal_keep_size is unlimited; retention has no cap");
        }
    }
    let idle: Vec<&str> = slots
        .iter()
        .filter(|s| !s.active && s.name != cfg.source.slot_name)
        .map(|s| s.name.as_str())
        .collect();
    if !idle.is_empty() {
        println!(
            "\n{} inactive slot(s) not named in this config: {}",
            idle.len(),
            idle.join(", ")
        );
        println!(
            "each holds WAL until it is dropped. If one is a former slot_name of \
             this pipeline: SELECT pg_drop_replication_slot('{}');",
            idle[0]
        );
    }
    // Checked over every slot, not only the configured one: an orphan fills the
    // same disk, and the whole point of a scheduled check is that it runs when
    // no pipeline is running to notice. Alarms fire on restart_lsn, wal_status
    // and safe_wal_size.
    let limit = max_retained_mb.map(|mb| mb.saturating_mul(1024 * 1024) as i64);
    let alarms: Vec<String> = slots.iter().filter_map(|s| s.alarm_reason(limit)).collect();
    if !alarms.is_empty() {
        for reason in &alarms {
            println!("\nALARM: {reason}");
        }
        bail!(
            "{} slot(s) raised an alarm (restart_lsn retention, wal_status, or safe_wal_size)",
            alarms.len()
        );
    }
    Ok(())
}

async fn drop_slot(cfg: config::AppConfig, publication: bool) -> Result<()> {
    if cfg.source.flavor == "mysql" {
        bail!("drop-slot is PostgreSQL-only; MySQL keeps no server-side state for us");
    }
    let secrets = cfg.resolve_secrets()?;
    let client = connect_pg(&cfg, &secrets.source_url).await?;
    pg2osync_source::catalog::drop_slot(&client, &cfg.source.slot_name).await?;
    if publication {
        return Ok(
            pg2osync_source::catalog::drop_publication(&client, &cfg.source.publication).await?,
        );
    }
    // A reindex runs two pipelines on one publication, so dropping the old
    // one's slot used to take the publication out from under the new one —
    // which then could not stream at all.
    println!(
        "publication {} left in place; another pipeline may be reading it.\n\
         Drop it with --publication, or: DROP PUBLICATION {};",
        cfg.source.publication, cfg.source.publication
    );
    Ok(())
}

async fn connect_pg(cfg: &config::AppConfig, source_url: &str) -> Result<tokio_postgres::Client> {
    pg2osync_source::tls::connect_with_options(
        &cfg.tls_settings(source_url)?,
        source_url,
        &cfg.source.sql_session_options(),
    )
    .await
    .context("cannot connect to source PostgreSQL")
}

async fn connect_pg_maintenance(
    cfg: &config::AppConfig,
    source_url: &str,
) -> Result<tokio_postgres::Client> {
    pg2osync_source::tls::connect_with_options(
        &cfg.tls_settings(source_url)?,
        source_url,
        &cfg.source.maintenance_session_options(),
    )
    .await
    .context("cannot connect to source PostgreSQL")
}

fn mysql_source(
    cfg: &config::AppConfig,
    source_url: &str,
) -> Result<pg2osync_source_mysql::runner::MySqlSource> {
    let url = url::Url::parse(source_url).context("source url is not a valid URL")?;
    Ok(pg2osync_source_mysql::runner::MySqlSource::new(
        pg2osync_source_mysql::runner::MySqlSourceConfig {
            host: url.host_str().unwrap_or("localhost").into(),
            port: url.port().unwrap_or(3306),
            user: run::percent_decode(url.username()),
            password: run::percent_decode(url.password().unwrap_or_default()),
            server_id: cfg.source.server_id,
            tables: pg2osync_core::tables::SharedTables::new(pg2osync_core::tables::TableSet {
                tables: cfg
                    .sync
                    .values()
                    .map(|t| {
                        let (schema, table) = backfill::split_qualified(&t.table);
                        (schema.to_string(), table.to_string())
                    })
                    .collect(),
                append_only: run::append_only_tables(cfg),
                ..Default::default()
            }),
            start_file: None,
            start_pos: 0,
            children: Default::default(),
            aggregates: Default::default(),
            child_parents: Default::default(),
            // this source is built for one-off catalog work, not for streaming,
            // so it records nothing and resumes from nowhere
            gtid: None,
            gtid_resume: None,
            version_base: 0,
            on_connected: None,
            waiting_for_commit: None,
            tls: cfg.tls_settings(source_url)?,
        },
    ))
}

#[cfg(test)]
mod children_load_model;
#[cfg(test)]
mod halt_model;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::workspace::fixtures::{TempDir, config as config_toml};
    use clap::Parser;

    /// What the command line accepts, without running anything.
    fn parse(args: &[&str]) -> Result<Command, clap::Error> {
        Cli::try_parse_from(std::iter::once("pg2osync").chain(args.iter().copied()))
            .map(|cli| cli.command)
    }

    fn two_levels(extra: &str) -> config::AppConfig {
        toml::from_str(&format!(
            "[source]\nurl = \"mysql://u@h/shop\"\nflavor = \"mysql\"\n[target]\nurl = \"http://t\"\n\
             [sync.orders]\ntable = \"shop.orders\"\n\
             [[sync.orders.children]]\ntable = \"shop.lines\"\nfield = \"lines\"\n\
             foreign_key = \"order_id\"\n{extra}\
             [[sync.orders.children.children]]\ntable = \"catalog.options\"\n\
             field = \"options\"\nforeign_key = \"line_id\"\n"
        ))
        .expect("parses")
    }

    #[test]
    fn the_mysql_grant_covers_a_second_level_in_another_database() {
        assert_eq!(
            mysql_setup_databases(&two_levels("")),
            vec!["catalog".to_string(), "shop".to_string()]
        );
    }

    #[test]
    fn a_second_level_is_checked_against_both_catalogues_alike() {
        let cfg = two_levels("");
        let lines = &cfg.sync["orders"].children[0];
        let child_live = vec!["id".to_string(), "order_id".to_string()];
        let options = vec!["id".to_string(), "line_id".to_string()];
        check_second_level(lines, 1, &child_live, std::slice::from_ref(&options))
            .expect("a single key, a foreign_key that exists, nothing buried");
        let err = check_second_level(lines, 2, &child_live, std::slice::from_ref(&options))
            .expect_err("a composite intermediate key");
        assert!(
            err.to_string().contains("single-column primary key"),
            "{err}"
        );
        let err = check_second_level(lines, 1, &child_live, &[vec![]]).expect_err("missing");
        assert!(err.to_string().contains("does not exist"), "{err}");
        let err = check_second_level(lines, 1, &child_live, &[vec!["id".into()]])
            .expect_err("no foreign key");
        assert!(err.to_string().contains("no column line_id"), "{err}");
        let buried = vec!["id".to_string(), "options_total".to_string()];
        let err = check_second_level(lines, 1, &buried, std::slice::from_ref(&options))
            .expect_err("a column the second level writes over");
        assert!(err.to_string().contains("column options_total"), "{err}");
        let excluded = two_levels("exclude_columns = [\"options_total\"]\n");
        check_second_level(
            &excluded.sync["orders"].children[0],
            1,
            &buried,
            std::slice::from_ref(&options),
        )
        .expect("an excluded column is not buried");
    }

    #[test]
    fn a_templated_switch_moves_only_the_alias_the_section_names() {
        let section = |extra: &str| -> config::AppConfig {
            toml::from_str(&format!(
                "[source]\nurl = \"postgres://u@h/db\"\n[target]\nurl = \"http://t\"\n\
                 [sync.events]\ntable = \"public.events\"\nindex = \"events-{{tenant}}\"\n{extra}"
            ))
            .expect("parses")
        };
        let bare = section("");
        let err = templated_switch(&bare, "{tenant}-live").expect_err("no alias in the section");
        assert!(err.to_string().contains("names no alias"), "{err}");
        let aliased = section("alias = \"{tenant}-live\"\n");
        let err = templated_switch(&aliased, "other").expect_err("another alias");
        assert!(
            err.to_string()
                .contains("--alias other is not [sync.events]'s alias"),
            "{err}"
        );
        let (key, _) = templated_switch(&aliased, "{tenant}-live")
            .expect("the section's own alias")
            .expect("a templated section");
        assert_eq!(key, "events");
        let fixed = toml::from_str::<config::AppConfig>(
            "[source]\nurl = \"postgres://u@h/db\"\n[target]\nurl = \"http://t\"\n\
             [sync.users]\ntable = \"public.users\"\nindex = \"users\"\n",
        )
        .expect("parses");
        assert!(
            templated_switch(&fixed, "live")
                .expect("a fixed index")
                .is_none()
        );
    }

    #[test]
    fn a_binlog_coordinate_is_read_past_the_gtid_and_generation_suffixes() {
        let uuid = "3e11fa47-71ca-11e1-9e33-c80aa9429562";
        let want = Some(("binlog.000004".to_string(), 900));
        for text in [
            "binlog.000004:900".to_string(),
            format!("binlog.000004:900;gtid={uuid}:1-5"),
            "binlog.000004:900;base=8".to_string(),
            format!("binlog.000004:900;gtid={uuid}:1-5;base=8"),
        ] {
            assert_eq!(binlog_coordinate(&text), want, "{text}");
        }
    }

    /// A MySQL reject as the store holds it: the coordinate's position bytes,
    /// and the version that coordinate had in generation `base`.
    fn mysql_reject(checkpoint: Option<&str>, base: u64, coordinate: u64) -> String {
        reject_position(
            "mysql",
            checkpoint,
            Some(&Position::from_bytes(coordinate.to_be_bytes())),
            Some(base + coordinate),
        )
    }

    #[test]
    fn a_mysql_reject_is_listed_at_its_binlog_coordinate() {
        let coordinate = (4u64 << 32) | 900;
        assert_eq!(
            mysql_reject(Some("binlog.000007:12"), 0, coordinate),
            "binlog.000004:900"
        );
        assert_eq!(
            mysql_reject(Some("binlog.000007:12;base=4096"), 4096, coordinate),
            "binlog.000004:900",
            "the generation base is the version's, not the coordinate's"
        );
        assert_eq!(
            mysql_reject(Some("binlog.000007:12;base=4096"), 0, 7),
            "version 7",
            "a reject from an earlier generation names a server that is gone"
        );
        assert_eq!(mysql_reject(None, 0, 7), "version 7");
        for flavor in ["mysql", "postgres"] {
            // a loaded row, or a record 1.x quarantined whose numeric position
            // is not read back: either way the version is what places it
            assert_eq!(
                reject_position(flavor, Some("binlog.000007:12"), None, Some(7)),
                "no position, version 7",
                "a reject without a position is still told apart by its version"
            );
            assert_eq!(
                reject_position(flavor, Some("binlog.000007:12"), None, None),
                "no position",
                "a row with no stream position says so, as its log line does"
            );
        }
        assert_eq!(
            reject_position(
                "postgres",
                Some("0/1B4F2A8"),
                Some(&Lsn(0x1B4F2A8).to_position()),
                Some(0x1B4F2A8)
            ),
            "0/1B4F2A8"
        );
    }

    #[test]
    fn a_reject_from_a_generation_the_checkpoint_has_not_caught_up_with_is_a_bare_version() {
        let checkpoint = (7u64 << 32) | 12;
        let opened = checkpoint + run::GENERATION_MARGIN;
        let version = opened + ((2u64 << 32) | 500);
        assert_eq!(
            mysql_reject(Some("binlog.000007:12"), opened, (2u64 << 32) | 500),
            format!("version {version}"),
            "the new base is only in memory until the next checkpoint"
        );
        assert_eq!(
            mysql_reject(Some("binlog.000007:12"), 0, (8u64 << 32) | 40),
            "binlog.000008:40",
            "a reject written ahead of its own generation's checkpoint still has a coordinate"
        );
    }

    /// Two sources in a directory, and the arguments a command reads them
    /// with.
    fn two_sources(tag: &str) -> (TempDir, ConfigArgs) {
        let dir = TempDir::new(tag);
        dir.write("orders.toml", &config_toml("", "orders"));
        dir.write(
            "billing.toml",
            &config_toml("slot_name = \"billing\"", "invoices"),
        );
        let args = ConfigArgs {
            config: PathBuf::from("pg2osync.toml"),
            config_dir: Some(dir.path().to_path_buf()),
        };
        (dir, args)
    }

    #[test]
    fn a_file_and_a_directory_are_alternatives_on_every_subcommand_that_takes_both() {
        for command in [
            "run",
            "validate",
            "bootstrap",
            "status",
            "setup-sql",
            "drop-slot",
            "rejects",
        ] {
            parse(&[command, "--config-dir", "/etc/pg2osync"])
                .unwrap_or_else(|e| panic!("{command} takes a directory: {e}"));
            assert!(
                parse(&[command, "-c", "one.toml", "--config-dir", "/etc/pg2osync"]).is_err(),
                "{command} must refuse a file and a directory at once"
            );
        }
    }

    #[test]
    fn init_is_the_one_command_a_directory_means_nothing_to() {
        // It writes the first config; there is no set of them to write into.
        assert!(parse(&["init", "--config-dir", "/etc/pg2osync"]).is_err());
        parse(&["init", "-c", "pg2osync.toml"]).expect("a file is what init writes");
    }

    #[test]
    fn a_maintenance_command_over_a_directory_asks_which_source() {
        let (_dir, args) = two_sources("maintenance");
        let why = format!(
            "{:#}",
            one_source(&args, None, "drop-slot").expect_err("two sources, no name")
        );
        assert!(
            why.contains("drop-slot acts on one source") && why.contains("billing, orders"),
            "the refusal has to name the command and the choices: {why}"
        );

        let cfg = one_source(&args, Some("billing"), "drop-slot").expect("a named source");
        assert_eq!(cfg.source.slot_name, "billing");
        assert!(
            one_source(&args, Some("typo"), "drop-slot").is_err(),
            "a name no file carries is a refusal, not the first file"
        );
    }

    #[test]
    fn a_named_source_keeps_the_directory_it_was_loaded_beside() {
        // reindex checks the config it tells the operator to write against
        // the other files, so narrowing to one must not lose them
        let (_dir, args) = two_sources("beside");
        let (chosen, all) = one_source_in(&args, Some("billing"), "reindex").expect("named");
        assert_eq!(chosen.name, "billing");
        assert_eq!(
            all.sources
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<_>>(),
            ["billing", "orders"]
        );
    }

    #[test]
    fn one_file_needs_no_name_and_a_directory_of_one_does_not_either() {
        let dir = TempDir::new("single");
        let path = dir.write("orders.toml", &config_toml("", "orders"));
        let file = ConfigArgs {
            config: path,
            config_dir: None,
        };
        one_source(&file, None, "rejects").expect("one file is the source");

        let whole_dir = ConfigArgs {
            config: PathBuf::from("pg2osync.toml"),
            config_dir: Some(dir.path().to_path_buf()),
        };
        one_source(&whole_dir, None, "rejects")
            .expect("a directory holding one source names it unambiguously");
    }

    #[test]
    fn a_command_over_every_source_narrows_to_one_when_asked() {
        let (_dir, args) = two_sources("narrowing");
        let all = chosen_sources(&args, None).expect("both sources");
        assert_eq!(all.sources.len(), 2);
        let one = chosen_sources(&args, Some("orders")).expect("one source");
        assert_eq!(
            one.sources
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<_>>(),
            ["orders"]
        );
        assert!(chosen_sources(&args, Some("typo")).is_err());
    }

    #[test]
    fn a_log_format_is_named_in_any_case_and_nothing_else_is_accepted() {
        assert_eq!(LogFormat::parse("json").expect("json"), LogFormat::Json);
        assert_eq!(LogFormat::parse("JSON").expect("JSON"), LogFormat::Json);
        assert_eq!(LogFormat::parse(" Text ").expect("Text"), LogFormat::Text);
        assert_eq!(LogFormat::parse("text").expect("text"), LogFormat::Text);
        assert!(LogFormat::parse("jsonl").is_err());
        assert!(LogFormat::parse("").is_err());
    }

    #[test]
    fn a_refusal_anywhere_in_the_set_is_the_command_s_refusal() {
        every_source(&[], 3, "failed").expect("nothing failed");
        let why = format!(
            "{:#}",
            every_source(&["billing".to_string()], 3, "failed").expect_err("one failed")
        );
        assert_eq!(why, "1 of 3 source(s) failed: billing");
    }

    #[test]
    fn without_an_endpoint_no_trace_export_is_configured_at_all() {
        assert_eq!(
            TraceExport::parse(None, Some("0.1"), Some("shop"))
                .expect("no endpoint is not an error"),
            None,
            "a ratio and a name alone must not build an exporter"
        );
        assert_eq!(
            TraceExport::parse(Some("  "), None, None).expect("blank is unset"),
            None
        );
    }

    #[test]
    fn a_sample_ratio_is_a_fraction_and_nothing_else_is_accepted() {
        let with = |ratio| TraceExport::parse(Some("http://otel:4317"), Some(ratio), None);
        assert_eq!(
            with("0.05").expect("a fraction").expect("built").ratio,
            0.05
        );
        assert_eq!(with(" 1 ").expect("padded").expect("built").ratio, 1.0);
        for refused in ["1.5", "-0.1", "half", "100%", "0.1.2"] {
            assert!(
                with(refused).is_err(),
                "{refused:?} is not a sampling ratio and must be refused at startup"
            );
        }
    }

    #[test]
    fn the_service_name_defaults_to_the_binarys_own() {
        let built = TraceExport::parse(Some("http://otel:4317"), None, None)
            .expect("valid")
            .expect("built");
        assert_eq!(built.service_name, "pg2osync");
        assert_eq!(built.ratio, 1.0, "every trace, until an operator says less");
        let named = TraceExport::parse(Some("http://otel:4317"), None, Some("shop-sync"))
            .expect("valid")
            .expect("built");
        assert_eq!(named.service_name, "shop-sync");
    }

    fn found() -> Vec<String> {
        vec![
            "public.products".to_string(),
            "public.users".to_string(),
            "shop.users".to_string(),
        ]
    }

    #[test]
    fn a_rename_onto_a_live_column_is_refused_and_a_stale_key_is_not() {
        let table = |extra: &str| -> config::TableSync {
            toml::from_str(&format!("table = \"public.users\"\n{extra}")).expect("parses")
        };
        let live: Vec<String> = ["id", "name", "email"]
            .iter()
            .map(|c| c.to_string())
            .collect();
        let pk = vec!["id".to_string()];

        assert!(
            check_configured_columns(&table("[fields]\nname = \"email\"\n"), &live, &pk, &[])
                .is_err(),
            "email still reaches the target, so name would bury it"
        );
        check_configured_columns(&table("[fields]\ngone = \"x\"\n"), &live, &pk, &[])
            .expect("a rename of a column that is not there is stale config, not a fault");
        check_configured_columns(
            &table("exclude_columns = [\"email\"]\n[fields]\nname = \"email\"\n"),
            &live,
            &pk,
            &[],
        )
        .expect("an excluded column leaves its name free");
    }

    #[test]
    fn a_constant_over_a_live_column_is_refused() {
        let table = |extra: &str| -> config::TableSync {
            toml::from_str(&format!("table = \"public.users\"\n{extra}")).expect("parses")
        };
        let live: Vec<String> = ["id", "name", "email"]
            .iter()
            .map(|c| c.to_string())
            .collect();
        let pk = vec!["id".to_string()];

        assert!(
            check_configured_columns(&table("[constants]\nname = \"x\"\n"), &live, &pk, &[])
                .is_err(),
            "name still reaches the target, so the constant would bury it"
        );
        check_configured_columns(
            &table("exclude_columns = [\"name\"]\n[constants]\nname = \"x\"\n"),
            &live,
            &pk,
            &[],
        )
        .expect("an excluded column leaves its name free");
        check_configured_columns(
            &table("[fields]\nname = \"n\"\n[constants]\nname = \"x\"\n"),
            &live,
            &pk,
            &[],
        )
        .expect("a renamed column leaves its name free");
    }

    #[test]
    fn a_join_child_needs_its_parent_column_and_the_join_field_needs_a_free_name() {
        let table = |extra: &str| -> config::TableSync {
            toml::from_str(&format!("table = \"public.orders\"\n{extra}")).expect("parses")
        };
        let live: Vec<String> = ["id", "customer_id", "relation"]
            .iter()
            .map(|c| c.to_string())
            .collect();
        let pk = vec!["id".to_string()];
        const CHILD: &str = "[join]\nfield = \"rel\"\nname = \"order\"\nparent = \"customer_id\"\n";

        check_configured_columns(&table(CHILD), &live, &pk, &[]).expect("the parent column exists");
        let err = check_configured_columns(
            &table(&CHILD.replace("customer_id", "account_id")),
            &live,
            &pk,
            &[],
        )
        .expect_err("a parent column the table lacks could never route a document");
        assert!(err.to_string().contains("account_id"), "{err}");
        let err = check_configured_columns(
            &table(&CHILD.replace("field = \"rel\"", "field = \"relation\"")),
            &live,
            &pk,
            &[],
        )
        .expect_err("a live column under the join field's name would be buried");
        assert!(err.to_string().contains("join field relation"), "{err}");
        check_configured_columns(
            &table(&format!(
                "exclude_columns = [\"relation\"]\n{}",
                CHILD.replace("field = \"rel\"", "field = \"relation\"")
            )),
            &live,
            &pk,
            &[],
        )
        .expect("an excluded column leaves its name free");
    }

    #[test]
    fn a_flattened_child_may_not_lift_a_name_the_parent_already_carries() {
        let table = |extra: &str| -> config::TableSync {
            toml::from_str(&format!("table = \"public.contacts\"\n{extra}")).expect("parses")
        };
        let live: Vec<String> = ["id", "company_name"]
            .iter()
            .map(|c| c.to_string())
            .collect();
        let pk = vec!["id".to_string()];
        const CHILD: &str = "[[children]]\ntable = \"public.company\"\nfield = \"company\"\n\
                             foreign_key = \"company_id\"\nsingle = true\nflatten = true\n\
                             columns = [\"customer_name\"]\n";

        check_configured_columns(&table(CHILD), &live, &pk, &[])
            .expect("customer_name is not a column of the parent");
        let err = check_configured_columns(
            &table(&format!(
                "{CHILD}[children.fields]\ncustomer_name = \"company_name\"\n"
            )),
            &live,
            &pk,
            &[],
        )
        .expect_err("the lifted name is a column of the parent");
        assert!(err.to_string().contains("lifts company_name"), "{err}");
        // the parent's own column is renamed out of the way, so the name is free
        check_configured_columns(
            &table(&format!(
                "[fields]\ncompany_name = \"legacy_name\"\n{CHILD}\
                 [children.fields]\ncustomer_name = \"company_name\"\n"
            )),
            &live,
            &pk,
            &[],
        )
        .expect("a renamed column leaves its name free");
    }

    #[test]
    fn an_index_placeholder_must_name_a_live_column() {
        let table = |extra: &str| -> config::TableSync {
            toml::from_str(&format!("table = \"public.events\"\n{extra}")).expect("parses")
        };
        let live: Vec<String> = ["id", "tenant"].iter().map(|c| c.to_string()).collect();
        let pk = vec!["id".to_string()];

        check_configured_columns(&table("index = \"events-{tenant}\"\n"), &live, &pk, &[])
            .expect("the placeholder names a column the table has");
        let err =
            check_configured_columns(&table("index = \"events-{region}\"\n"), &live, &pk, &[])
                .expect_err("a column the table lacks could never choose an index");
        assert!(
            err.to_string()
                .contains("table public.events has no column region to choose its index by"),
            "{err}"
        );
        check_configured_columns(&table("index = \"events\"\n"), &live, &pk, &[])
            .expect("a fixed index names no column");
    }

    #[test]
    fn a_bare_name_is_qualified_from_the_catalogue() {
        // The mistake a first config makes, which used to surface two commands
        // later as a validation error.
        assert_eq!(
            qualify("products", &found()),
            Some("public.products".to_string())
        );
    }

    #[test]
    fn a_bare_name_two_schemas_share_is_not_guessed() {
        assert_eq!(
            qualify("users", &found()),
            None,
            "guessing here writes a config that syncs the wrong table"
        );
    }

    #[test]
    fn a_qualified_name_is_taken_only_if_the_source_has_it() {
        assert_eq!(
            qualify("shop.users", &found()),
            Some("shop.users".to_string())
        );
        assert_eq!(qualify("public.missing", &found()), None);
    }

    fn keyed(qualified: &str) -> SourceTable {
        SourceTable {
            qualified: qualified.to_string(),
            keyed: true,
        }
    }

    #[test]
    fn the_starter_config_loads_and_names_the_table_it_was_given() {
        let toml_text = starter_config(&[keyed("public.orders")], "http://os:9200", false);
        let parsed: config::AppConfig =
            toml::from_str(&toml_text).expect("what init writes has to load");
        assert_eq!(parsed.sync.len(), 1);
        let table = parsed.sync.get("orders").expect("named after the table");
        assert_eq!(table.table, "public.orders");
        assert_eq!(parsed.target.url, "http://os:9200");
    }

    #[test]
    fn a_keyless_table_is_written_as_append_only() {
        // the only way such a table syncs, so the smallest config still runs
        let toml_text = starter_config(
            &[
                keyed("public.orders"),
                SourceTable {
                    qualified: "public.events_log".to_string(),
                    keyed: false,
                },
            ],
            "http://os:9200",
            false,
        );
        let parsed: config::AppConfig =
            toml::from_str(&toml_text).expect("what init writes has to load");
        parsed.validate().expect("and pass validation");
        assert!(parsed.sync["events_log"].append_only);
        assert!(!parsed.sync["orders"].append_only);
        assert!(
            toml_text.contains("append_only = true"),
            "the flag is spelled out where the operator will read it"
        );
    }

    #[test]
    fn the_mysql_starter_says_so_and_carries_a_server_id() {
        let toml_text = starter_config(&[keyed("appdb.users")], "http://os:9200", true);
        let parsed: config::AppConfig = toml::from_str(&toml_text).expect("loads");
        assert_eq!(parsed.source.flavor, "mysql");
        assert_ne!(
            parsed.source.server_id, 0,
            "a replica id of zero is not usable against a real server"
        );
    }

    #[test]
    fn replay_reconciles_moved_routing_moved_index_missing_row_and_mysql_filter() {
        use pg2osync_core::sink::{DocumentOp, Rejection};
        let reject = Rejection {
            index: "orders-a".into(),
            doc_id: "42".into(),
            reason: "old failure".into(),
            position: None,
            source_table: None,
            op: DocumentOp::Upsert {
                index: "orders-a".into(),
                id: "42".into(),
                routing: Some("acme".into()),
                doc: serde_json::json!({"id": 42, "tenant": "acme"}),
                version: Some(5),
                pipeline: None,
                alias: None,
            },
        };

        // Same index, routing moved acme -> globex: delete old routing at V-1
        // so same-shard routing moves leave the new upsert at V untouched.
        let moved_routing = reconcile_replayed_reject(
            &reject,
            &[(
                "orders-a".into(),
                "42".into(),
                Some("globex".into()),
                Some(100),
            )],
            &[],
            Some(100),
        );
        assert!(moved_routing.refused_reason.is_none());
        assert_eq!(
            moved_routing.old_delete,
            Some(DocumentOp::Delete {
                index: "orders-a".into(),
                id: "42".into(),
                routing: Some("acme".into()),
                version: Some(99),
                alias: None,
            })
        );

        // Moved to another index: delete old index at V.
        let moved_index = reconcile_replayed_reject(
            &reject,
            &[(
                "orders-b".into(),
                "42".into(),
                Some("globex".into()),
                Some(100),
            )],
            &[],
            Some(100),
        );
        assert_eq!(
            moved_index.old_delete,
            Some(DocumentOp::Delete {
                index: "orders-a".into(),
                id: "42".into(),
                routing: Some("acme".into()),
                version: Some(100),
                alias: None,
            })
        );

        // Row gone from source: delete old location at fallback version.
        let gone = reconcile_replayed_reject(&reject, &[], &[], Some(120));
        assert_eq!(
            gone.old_delete,
            Some(DocumentOp::Delete {
                index: "orders-a".into(),
                id: "42".into(),
                routing: Some("acme".into()),
                version: Some(120),
                alias: None,
            })
        );

        // Still refused: never emit old delete, keep reject.
        let refused = reconcile_replayed_reject(
            &reject,
            &[],
            &[(
                "orders-a".into(),
                "42".into(),
                "mapper_parsing_exception".into(),
            )],
            Some(120),
        );
        assert!(refused.old_delete.is_none());
        assert_eq!(
            refused.refused_reason.as_deref(),
            Some("mapper_parsing_exception")
        );

        let bumped = pg2osync_core::stream_state::StreamState {
            version_base: pg2osync_core::stream_state::BASE_MARGIN,
            ..Default::default()
        };
        assert_eq!(
            encode_pg_replay_version(&bumped, 120).unwrap(),
            pg2osync_core::stream_state::BASE_MARGIN + 120
        );

        // MySQL & PostgreSQL key predicates escape identifiers and literals.
        assert_eq!(
            pk_filter_sql(
                "mysql",
                &[
                    ("tenant".into(), serde_json::json!("a'b\\c")),
                    ("id".into(), serde_json::json!(42)),
                ],
                &Default::default()
            )
            .unwrap(),
            "`tenant` = _utf8mb4 X'6127625c63' AND `id` = 42"
        );
        assert_eq!(
            pk_filter_sql(
                "postgres",
                &[("id".into(), serde_json::json!("o'neil"))],
                &Default::default()
            )
            .unwrap(),
            "p.\"id\" = 'o''neil'"
        );
        assert_eq!(
            pk_filter_sql(
                "postgres",
                &[("id".into(), serde_json::json!("a\\b"))],
                &Default::default()
            )
            .unwrap(),
            "p.\"id\" = E'a\\\\b'"
        );
    }

    #[test]
    fn resolve_reject_table_refuses_ambiguous_legacy_shared_index_reject() {
        use pg2osync_core::sink::{DocumentOp, Rejection};
        let cfg: config::AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u@h/db"
[target]
url = "http://localhost:9200"
[sync.orders]
table = "public.orders"
index = "shop"
[sync.lines]
table = "public.order_lines"
index = "shop"
"#,
        )
        .unwrap();
        let make = |source_table: Option<&str>| Rejection {
            index: "shop".into(),
            doc_id: "7".into(),
            reason: "boom".into(),
            position: None,
            source_table: source_table.map(str::to_string),
            op: DocumentOp::Upsert {
                index: "shop".into(),
                id: "7".into(),
                routing: None,
                doc: serde_json::json!({}),
                version: Some(10),
                pipeline: None,
                alias: None,
            },
        };
        // Stored source_table picks unambiguously.
        let (_, tbl) = resolve_reject_table(&cfg, &make(Some("public.order_lines")), None)
            .expect("stored source_table resolves");
        assert_eq!(tbl.table, "public.order_lines");
        // Legacy reject without source_table refuses on shared index instead of guessing.
        let err = resolve_reject_table(&cfg, &make(None), None)
            .expect_err("ambiguous shared-index reject must refuse")
            .to_string();
        assert!(
            err.contains("public.orders") && err.contains("public.order_lines"),
            "{err}"
        );
        assert!(err.contains("--table"), "{err}");
        // Explicit --table resolves a legacy reject.
        let (_, tbl) = resolve_reject_table(&cfg, &make(None), Some("public.orders"))
            .expect("--table resolves legacy reject");
        assert_eq!(tbl.table, "public.orders");
        // Mismatched --table against stored source_table is refused.
        assert!(
            resolve_reject_table(
                &cfg,
                &make(Some("public.order_lines")),
                Some("public.orders")
            )
            .is_err()
        );
    }

    #[test]
    fn legacy_shared_index_replay_requires_id_with_table() {
        use pg2osync_core::sink::{DocumentOp, Rejection, StoredReject};
        let cfg: config::AppConfig = toml::from_str(
            r#"
[source]
url = "postgres://u@h/db"
[target]
url = "http://localhost:9200"
[sync.orders]
table = "public.orders"
index = "shop"
[sync.lines]
table = "public.order_lines"
index = "shop"
"#,
        )
        .unwrap();
        let stored = vec![
            StoredReject {
                id: "r-orders".into(),
                at_epoch: 1,
                rejection: Rejection {
                    index: "shop".into(),
                    doc_id: "1".into(),
                    reason: "boom".into(),
                    position: None,
                    source_table: None,
                    op: DocumentOp::Upsert {
                        index: "shop".into(),
                        id: "1".into(),
                        routing: None,
                        doc: serde_json::json!({}),
                        version: Some(10),
                        pipeline: None,
                        alias: None,
                    },
                },
            },
            StoredReject {
                id: "r-lines".into(),
                at_epoch: 2,
                rejection: Rejection {
                    index: "shop".into(),
                    doc_id: "2".into(),
                    reason: "boom".into(),
                    position: None,
                    source_table: None,
                    op: DocumentOp::Upsert {
                        index: "shop".into(),
                        id: "2".into(),
                        routing: None,
                        doc: serde_json::json!({}),
                        version: Some(11),
                        pipeline: None,
                        alias: None,
                    },
                },
            },
        ];
        // --table alone must refuse and list both legacy reject ids.
        let err = select_rejects_for_replay(&cfg, &stored, Some("public.orders"), &[])
            .expect_err("--table alone must not apply to all legacy rejects in a shared index")
            .to_string();
        assert!(err.contains("r-orders") && err.contains("r-lines"), "{err}");
        assert!(err.contains("--id"), "{err}");

        // Naming --id with --table replays only that reject and leaves the other untouched.
        let selected =
            select_rejects_for_replay(&cfg, &stored, Some("public.orders"), &["r-orders".into()])
                .expect("--table with --id selects the named reject");
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].0.id, "r-orders");
        assert_eq!(selected[0].1.table, "public.orders");

        // Unknown --id is refused.
        assert!(
            select_rejects_for_replay(&cfg, &stored, Some("public.orders"), &["nope".into()])
                .is_err()
        );
    }
}
