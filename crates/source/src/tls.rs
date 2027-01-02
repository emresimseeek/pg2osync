//! PostgreSQL-specific TLS glue.
//!
//! The mode vocabulary and the rustls configuration are shared with the MySQL
//! source; what lives here is how a PostgreSQL connection and the replication
//! transport consume them.

use crate::error::{Result, SourceError};
use tokio_postgres::Client;

pub use pg2osync_tls::{ConfiguredTls, SslMode, TlsSettings};

/// Session timeouts and identity applied to ordinary SQL connections.
///
/// The replication stream never uses this: it stays open indefinitely and must
/// not carry `statement_timeout`, `lock_timeout` or
/// `idle_in_transaction_session_timeout`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlSessionOptions {
    pub application_name: String,
    pub lock_timeout_ms: u64,
    pub statement_timeout_ms: u64,
    pub idle_in_transaction_session_timeout_ms: u64,
    /// Whether row level security policies may filter what the session reads.
    /// Off, PostgreSQL answers a read that a policy would filter with error
    /// 42501, so a row that is hidden is never taken for one that is not there.
    /// Only a source that reads nothing but `SELECT` results can want it on.
    pub policies_filter_rows: bool,
}

impl Default for SqlSessionOptions {
    fn default() -> Self {
        Self {
            application_name: "pg2osync".into(),
            lock_timeout_ms: 5_000,
            statement_timeout_ms: 30_000,
            idle_in_transaction_session_timeout_ms: 60_000,
            policies_filter_rows: false,
        }
    }
}

impl SqlSessionOptions {
    /// Disable `statement_timeout` so a long `COPY` range is never cut short,
    /// while keeping `lock_timeout`, `idle_in_transaction_session_timeout` and
    /// `application_name`.
    pub fn for_copy(mut self) -> Self {
        self.statement_timeout_ms = 0;
        self
    }

    /// Use a longer `statement_timeout` for maintenance queries such as
    /// boundary sampling, counts, and reconciliation sweeps.
    pub fn for_maintenance(mut self, timeout_ms: u64) -> Self {
        self.statement_timeout_ms = timeout_ms;
        self
    }

    pub fn with_application_name(mut self, name: impl Into<String>) -> Self {
        let name = name.into();
        if !name.is_empty() {
            self.application_name = name;
        }
        self
    }

    /// Startup `options` string sent to PostgreSQL, overriding server defaults
    /// explicitly (including `0` to disable `statement_timeout` on `COPY`).
    pub fn pg_options(&self) -> String {
        let mut options = format!(
            "-c lock_timeout={} -c statement_timeout={} -c idle_in_transaction_session_timeout={}",
            self.lock_timeout_ms,
            self.statement_timeout_ms,
            self.idle_in_transaction_session_timeout_ms
        );
        if !self.policies_filter_rows {
            options.push_str(" -c row_security=off");
        }
        options
    }
}

fn apply_session_options(config: &mut tokio_postgres::Config, session: &SqlSessionOptions) {
    if config.get_application_name().is_none() {
        config.application_name(&session.application_name);
    }
    let ours = session.pg_options();
    match config.get_options() {
        Some(existing) if !existing.is_empty() => {
            let combined = format!("{existing} {ours}");
            config.options(&combined);
        }
        _ => {
            config.options(&ours);
        }
    }
}

/// The settings that decide how a value reads as text. One row has one
/// document only while every session that makes text of it agrees: the stream,
/// the copy and every re-read. They are PostgreSQL's defaults, set so that a
/// role's or a database's own do not reach one session and not another.
const TEXT_SETTINGS: [(&str, &str); 5] = [
    ("DateStyle", "ISO"),
    ("IntervalStyle", "postgres"),
    ("extra_float_digits", "1"),
    ("bytea_output", "hex"),
    ("standard_conforming_strings", "on"),
];

/// The time zone has no value everybody already writes in, so it is the one the
/// first session of a database was given, kept for the life of the process.
static TIME_ZONES: std::sync::Mutex<std::collections::BTreeMap<String, String>> =
    std::sync::Mutex::new(std::collections::BTreeMap::new());

fn database_key(host: &str, port: u16, database: &str) -> String {
    format!("{host}:{port}/{database}")
}

fn config_database_key(config: &tokio_postgres::Config) -> String {
    let host = match config.get_hosts().first() {
        Some(tokio_postgres::config::Host::Tcp(host)) => host.as_str(),
        _ => "",
    };
    database_key(
        host,
        config.get_ports().first().copied().unwrap_or(5432),
        config
            .get_dbname()
            .or(config.get_user())
            .unwrap_or_default(),
    )
}

/// Share the `TimeZone` pinned for `from_url` with `to_url` so an admin URL
/// reaching the same cluster through a different host or port (for example a
/// pooler) keeps the exact same session time zone as the replication connection.
pub fn share_pinned_zone(from_url: &str, to_url: &str) {
    let (Ok(from_cfg), Ok(to_cfg)) = (
        from_url.parse::<tokio_postgres::Config>(),
        to_url.parse::<tokio_postgres::Config>(),
    ) else {
        return;
    };
    let from_key = config_database_key(&from_cfg);
    let to_key = config_database_key(&to_cfg);
    if from_key == to_key {
        return;
    }
    let mut zones = TIME_ZONES.lock().unwrap_or_else(|e| e.into_inner());
    if let Some(zone) = zones.get(&from_key).cloned() {
        zones.insert(to_key, zone);
    }
}

fn pinned_zone(key: &str) -> Option<String> {
    TIME_ZONES
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .get(key)
        .cloned()
}

/// The startup `options` that give a replication session [`TEXT_SETTINGS`] and
/// the zone the SQL sessions of this database use.
pub fn replication_text_options(host: &str, port: u16, database: &str) -> String {
    let zone = pinned_zone(&database_key(host, port, database));
    TEXT_SETTINGS
        .iter()
        .map(|(name, value)| (*name, value.to_string()))
        .chain(zone.map(|zone| ("TimeZone", zone)))
        .map(|(name, value)| {
            format!(
                "-c {name}={}",
                value.replace('\\', "\\\\").replace(' ', "\\ ")
            )
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// Give a new session the text settings, after connecting rather than at
/// startup so that a pooler which drops startup options still takes them.
async fn set_text_settings(client: &Client, config: &tokio_postgres::Config) -> Result<()> {
    let key = config_database_key(config);
    let zone = match pinned_zone(&key) {
        Some(zone) => zone,
        None => {
            let zone: String = client
                .query_one("SELECT current_setting('TimeZone')", &[])
                .await
                .map_err(|e| SourceError::connect("cannot read TimeZone", e))?
                .get(0);
            TIME_ZONES
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .entry(key)
                .or_insert(zone)
                .clone()
        }
    };
    let mut statements: String = TEXT_SETTINGS
        .iter()
        .map(|(name, value)| format!("SET {name} TO '{value}'; "))
        .collect();
    statements.push_str(&format!("SET TimeZone TO '{}'", zone.replace('\'', "''")));
    client
        .batch_execute(&statements)
        .await
        .map_err(|e| SourceError::connect("cannot set how values read as text", e))
}

/// Connect and spawn the connection task using default SQL session options.
pub async fn connect(tls: &TlsSettings, url: &str) -> Result<Client> {
    connect_with_options(tls, url, &SqlSessionOptions::default()).await
}

/// Connect and spawn the connection task with explicit SQL timeouts and
/// `application_name`.
///
/// A pooler may not take session settings at startup: PgBouncer refuses the
/// ones it does not track, or with `ignore_startup_parameters` drops them
/// without a word. The connection is then used without them. Every read of
/// table rows switches row level security off in its own transaction
/// ([`begin_row_read`]), so only the timeouts are lost.
pub async fn connect_with_options(
    tls: &TlsSettings,
    url: &str,
    session: &SqlSessionOptions,
) -> Result<Client> {
    let config: tokio_postgres::Config = url
        .parse()
        .map_err(|e| SourceError::Config(format!("invalid connection url: {e}")))?;
    let mut config = config;
    notice_dead_peer(&mut config, url);
    let mut with_options = config.clone();
    apply_session_options(&mut with_options, session);
    let target = config.clone();

    let client = match open(tls, with_options).await {
        Ok(client) => client,
        Err(e) if refuses_startup_options(&whole_chain(&e)) => {
            warn_settings_not_applied("refuses them");
            let mut plain = config;
            if plain.get_application_name().is_none() {
                plain.application_name(&session.application_name);
            }
            let client = open(tls, plain).await?;
            set_text_settings(&client, &target).await?;
            return Ok(client);
        }
        Err(e) => return Err(e),
    };
    if !session.policies_filter_rows {
        let row_security: String = client
            .query_one("SELECT current_setting('row_security')", &[])
            .await
            .map_err(|e| SourceError::connect("cannot read row_security back", e))?
            .get(0);
        if row_security != "off" {
            warn_settings_not_applied("ignored them");
        }
    }
    set_text_settings(&client, &target).await?;
    Ok(client)
}

/// Have the kernel notice a server that is gone without closing, also in the
/// middle of a query: a `COPY` may run as long as it likes, its peer may not be
/// silent. What the URL sets itself is left alone. `TCP_USER_TIMEOUT` is
/// Linux's; elsewhere data the server never acknowledges is given up on when
/// the system's own retransmissions are.
fn notice_dead_peer(config: &mut tokio_postgres::Config, url: &str) {
    use std::time::Duration;
    if !url.contains("keepalives") {
        config
            .keepalives_idle(Duration::from_secs(30))
            .keepalives_interval(Duration::from_secs(10))
            .keepalives_retries(3);
    }
    if config.get_tcp_user_timeout().is_none() {
        config.tcp_user_timeout(Duration::from_secs(60));
    }
    if config.get_connect_timeout().is_none() {
        config.connect_timeout(Duration::from_secs(30));
    }
}

fn refuses_startup_options(message: &str) -> bool {
    message.contains("unsupported startup parameter")
}

/// Once per process: a pipeline opens connections all the time.
fn warn_settings_not_applied(what: &str) {
    static WARNED: std::sync::Once = std::sync::Once::new();
    WARNED.call_once(|| {
        tracing::warn!(target: "pg2osync::source",
            "the SQL connection does not take session settings at startup (the server or a \
             pooler in front of it {what}): lock_timeout, statement_timeout and \
             idle_in_transaction_session_timeout are not applied; set them on the role with \
             ALTER ROLE if you need them. Row level security stays switched off for every read \
             of table rows");
    });
}

/// Open the transaction a read of table rows runs in.
///
/// The settings are local to it, so they hold behind a transaction pooler and
/// are never left on a server session that another client gets next. The idle
/// timeout is off because a `COPY` that the server has finished sending still
/// has rows to be handed on.
pub async fn begin_row_read(
    client: &Client,
    policies_filter_rows: bool,
) -> std::result::Result<(), tokio_postgres::Error> {
    let row_security = if policies_filter_rows {
        ""
    } else {
        " SET LOCAL row_security = off;"
    };
    client
        .batch_execute(&format!(
            "BEGIN READ ONLY; SET LOCAL idle_in_transaction_session_timeout = 0;{row_security}"
        ))
        .await
}

/// Close what [`begin_row_read`] opened. A read that failed leaves its
/// connection to be dropped instead.
pub async fn end_row_read(client: &Client) -> std::result::Result<(), tokio_postgres::Error> {
    client.batch_execute("COMMIT").await
}

async fn open(tls: &TlsSettings, config: tokio_postgres::Config) -> Result<Client> {
    let mut attempts = addressed(&config).await?;
    let last = attempts.pop().unwrap_or(config);
    for attempt in attempts {
        // a server that answered and refused has had its say
        match open_one(tls, attempt).await {
            Err(e) if e.is_unreachable() => {}
            outcome => return outcome,
        }
    }
    open_one(tls, last).await
}

/// One configuration for each address of the server's name. `host` stays as it
/// was written, so TLS verifies the certificate against it.
///
/// Sockets, a given `hostaddr` and a list of hosts are left as they are.
async fn addressed(config: &tokio_postgres::Config) -> Result<Vec<tokio_postgres::Config>> {
    let [tokio_postgres::config::Host::Tcp(host)] = config.get_hosts() else {
        return Ok(vec![config.clone()]);
    };
    if !config.get_hostaddrs().is_empty() {
        return Ok(vec![config.clone()]);
    }
    let addresses = pg2osync_tls::resolve::resolve(host)
        .await
        .map_err(|e| SourceError::connect("connection failed", e))?;
    Ok(addresses
        .into_iter()
        .map(|address| {
            let mut config = config.clone();
            config.hostaddr(address);
            config
        })
        .collect())
}

async fn open_one(tls: &TlsSettings, mut config: tokio_postgres::Config) -> Result<Client> {
    if tls.mode == SslMode::Disable {
        let (client, connection) = config
            .connect(tokio_postgres::NoTls)
            .await
            .map_err(|e| connect_failure("connection failed".into(), e))?;
        spawn_connection_task(connection);
        return Ok(client);
    }

    // tokio-postgres only distinguishes "must be encrypted" from "try";
    // certificate and hostname checking is the connector's job.
    config.ssl_mode(if tls.mode.requires_tls() {
        tokio_postgres::config::SslMode::Require
    } else {
        tokio_postgres::config::SslMode::Prefer
    });

    let connector = tokio_postgres_rustls::MakeRustlsConnect::new(tls.client_config()?);
    let (client, connection) = match config.connect(connector).await {
        Ok(pair) => pair,
        Err(e) => {
            let context = match client_certificate_hint(tls, &whole_chain(&e)) {
                Some(hint) => format!("connection failed (sslmode={}): {hint}", tls.mode.as_str()),
                None => format!("connection failed (sslmode={})", tls.mode.as_str()),
            };
            return Err(connect_failure(context, e));
        }
    };
    spawn_connection_task(connection);
    Ok(client)
}

/// Whether the server answered at all.
///
/// A `db error` carries a SQLSTATE the server itself sent, so the connection
/// got there and was turned away — a password it will not accept, a database
/// that is not there, a role without the replication attribute. Anything else
/// (refused, timed out, no such host, a handshake that never completed) never
/// reached a server that could have an opinion, which is the only case where
/// trying again later is more than a delay.
fn connect_failure(context: String, e: tokio_postgres::Error) -> SourceError {
    match e.as_db_error() {
        Some(_) => SourceError::refused(context, e),
        None => SourceError::connect(context, e),
    }
}

/// One line holding every layer of a failure.
///
/// tokio-postgres summarises a rejected login as "db error" and leaves the
/// server's own sentence in the cause, so anything that reads the reason has
/// to walk the chain rather than trust the outermost message.
fn whole_chain(error: &(dyn std::error::Error + 'static)) -> String {
    let mut out = error.to_string();
    let mut cause = error.source();
    while let Some(next) = cause {
        out.push_str(&format!(": {next}"));
        cause = next.source();
    }
    out
}

/// What to try next when the server rejected us over a client certificate.
///
/// PostgreSQL says `connection requires a valid client certificate` both when
/// none was sent and when the one sent did not satisfy `clientcert=verify-full`,
/// so the advice has to turn on what we actually presented.
fn client_certificate_hint(tls: &TlsSettings, message: &str) -> Option<String> {
    let lower = message.to_ascii_lowercase();
    if !lower.contains("client certificate") && !lower.contains("certificate authentication") {
        return None;
    }
    Some(if tls.presents_client_certificate() {
        "the client certificate was presented and rejected: check that it chains to the CA \
         in the server's ssl_ca_file and that its CN matches the database user"
            .into()
    } else {
        "the server requires a client certificate; set [source] sslcert and sslkey".into()
    })
}

/// Point a replication connection at an address of its server, keeping the
/// configured name as the one TLS asks for and verifies.
pub(crate) async fn address_replication(
    mut config: pgwire_replication::ReplicationConfig,
) -> Result<pgwire_replication::ReplicationConfig> {
    if config.host.parse::<std::net::IpAddr>().is_ok() || config.host.starts_with('/') {
        return Ok(config);
    }
    let unresolved = |e| SourceError::connect("replication connect failed", e);
    let addresses = pg2osync_tls::resolve::resolve(&config.host)
        .await
        .map_err(unresolved)?;
    // The client connects from a task of its own, so which address answers
    // has to be found out before; with only one there is nothing to choose.
    let address = match addresses[..] {
        [only] => only,
        _ => pg2osync_tls::resolve::connect(&config.host, config.port)
            .await
            .and_then(|stream| stream.peer_addr())
            .map_err(unresolved)?
            .ip(),
    };
    let name = std::mem::replace(&mut config.host, address.to_string());
    config.tls.sni_hostname.get_or_insert(name);
    Ok(config)
}

/// The equivalent configuration for the replication transport.
pub fn replication_config(tls: &TlsSettings) -> pgwire_replication::TlsConfig {
    use pgwire_replication::SslMode as PgWire;
    pgwire_replication::TlsConfig {
        mode: match tls.mode {
            SslMode::Disable => PgWire::Disable,
            SslMode::Prefer => PgWire::Prefer,
            SslMode::Require => PgWire::Require,
            SslMode::VerifyCa => PgWire::VerifyCa,
            SslMode::VerifyFull => PgWire::VerifyFull,
        },
        ca_pem_path: tls.root_cert.clone(),
        sni_hostname: None,
        client_cert_pem_path: tls.client_cert.clone(),
        client_key_pem_path: tls.client_key.clone(),
    }
}

fn spawn_connection_task<S, T>(connection: tokio_postgres::Connection<S, T>)
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send + 'static,
    T: tokio_postgres::tls::TlsStream + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            tracing::debug!(target: "pg2osync::tls", "connection closed: {e}");
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture(name: &str) -> String {
        format!(
            "{}/../tls/tests/fixtures/{name}",
            env!("CARGO_MANIFEST_DIR")
        )
    }

    #[test]
    fn replication_config_mirrors_the_mode() {
        let tls = TlsSettings::resolve(
            "postgres://u:p@h/db",
            ConfiguredTls {
                sslmode: Some("require"),
                ..ConfiguredTls::default()
            },
        )
        .unwrap();
        assert_eq!(
            replication_config(&tls).mode,
            pgwire_replication::SslMode::Require
        );
        assert!(!replication_config(&tls).is_mtls());
    }

    #[test]
    fn the_replication_stream_carries_the_client_identity() {
        let cert = fixture("client.crt");
        let key = fixture("pkcs8.key");
        let tls = TlsSettings::resolve(
            "postgres://u:p@h/db",
            ConfiguredTls {
                sslmode: Some("require"),
                sslcert: Some(&cert),
                sslkey: Some(&key),
                ..ConfiguredTls::default()
            },
        )
        .unwrap();
        assert!(replication_config(&tls).is_mtls());
    }

    #[test]
    fn the_hint_names_the_missing_options_only_when_none_was_sent() {
        let none = TlsSettings::default();
        let hint = client_certificate_hint(
            &none,
            "FATAL: connection requires a valid client certificate",
        )
        .expect("must hint");
        assert!(hint.contains("sslcert"), "{hint}");
        assert!(
            client_certificate_hint(&none, "password authentication failed").is_none(),
            "an unrelated failure must not mention certificates"
        );
    }

    #[test]
    fn a_pooler_that_refuses_startup_options_is_recognised() {
        assert!(refuses_startup_options(
            "connection failed: db error: FATAL: unsupported startup parameter in options: \
             row_security"
        ));
        assert!(!refuses_startup_options(
            "connection failed: db error: FATAL: password authentication failed for user \"p\""
        ));
    }

    #[test]
    fn session_options_set_timeouts_and_disable_statement_timeout_for_copy() {
        let opts = SqlSessionOptions::default().with_application_name("pg2osync:orders");
        assert_eq!(opts.application_name, "pg2osync:orders");
        assert_eq!(
            opts.pg_options(),
            "-c lock_timeout=5000 -c statement_timeout=30000 -c idle_in_transaction_session_timeout=60000 -c row_security=off"
        );
        assert_eq!(
            opts.clone().for_copy().pg_options(),
            "-c lock_timeout=5000 -c statement_timeout=0 -c idle_in_transaction_session_timeout=60000 -c row_security=off"
        );

        let mut cfg: tokio_postgres::Config = "postgres://u:p@h/db?options=-c%20search_path=app"
            .parse()
            .unwrap();
        apply_session_options(&mut cfg, &opts);
        assert_eq!(cfg.get_application_name(), Some("pg2osync:orders"));
        assert!(
            cfg.get_options()
                .unwrap()
                .starts_with("-c search_path=app -c lock_timeout=5000")
        );
    }

    #[test]
    fn replication_text_options_pins_bytea_output_and_other_text_settings() {
        let opts = replication_text_options("pg-text-opts.internal", 5432, "opts_db");
        assert!(opts.contains("-c DateStyle=ISO"), "{opts}");
        assert!(opts.contains("-c IntervalStyle=postgres"), "{opts}");
        assert!(opts.contains("-c extra_float_digits=1"), "{opts}");
        assert!(opts.contains("-c bytea_output=hex"), "{opts}");
        assert!(opts.contains("-c standard_conforming_strings=on"), "{opts}");
    }

    #[test]
    fn share_pinned_zone_copies_zone_across_different_host_or_port() {
        let src = "postgres://u:p@pg-tz-src.internal:5432/tz_share_db";
        let pooler = "postgres://u:p@pgbouncer-tz.internal:6432/tz_share_db";
        {
            let mut zones = TIME_ZONES.lock().unwrap_or_else(|e| e.into_inner());
            zones.insert(
                "pg-tz-src.internal:5432/tz_share_db".into(),
                "Europe/Istanbul".into(),
            );
        }
        share_pinned_zone(src, pooler);
        assert_eq!(
            pinned_zone("pgbouncer-tz.internal:6432/tz_share_db").as_deref(),
            Some("Europe/Istanbul")
        );
        assert!(pinned_zone("other-pg.internal:5432/other_tz_db").is_none());
    }
}
