//! The command line: what the server needs before it can open the database
//! (its URL and its binding), each flag with
//! an environment fallback. Everything else is in the database.

use std::{env, error::Error, net::SocketAddr};

use error::{Context as _, Kind, Wrap as _, bail, ensure};

use tracing::{Level, Metadata, Subscriber, level_filters::LevelFilter};
use tracing_subscriber::{
    EnvFilter, Layer,
    filter::{FilterExt as _, filter_fn},
    layer::SubscriberExt as _,
};

use crate::{
    db::Db,
    usecase::logs::{DbLayer, Feed, Line},
};

/// This build's version: `HASHINBOX_VERSION` at build time, else
/// `git describe --tags --always --dirty`, else the crate version (`build.rs`).
pub(crate) const VERSION: &str = env!("HASHINBOX_VERSION");

pub(crate) type AnyError = Box<dyn Error + Send + Sync>;

/// The command line.
#[derive(clap::Parser)]
#[command(
    name = "hashinbox",
    version = VERSION,
    args_conflicts_with_subcommands = true
)]
pub(crate) struct Cli {
    /// Print the OpenAPI document instead of serving, so a typed client can
    /// be generated without a node, a database, or a bound port.
    #[arg(long)]
    pub(crate) openapi: bool,
    #[command(subcommand)]
    pub(crate) command: Option<Command>,
}

#[derive(clap::Subcommand)]
pub(crate) enum Command {
    /// Run the server; an empty database gets its schema first.
    Serve(Serve),
    /// Create the schema in an empty database and exit.
    Migration(Storage),
}

/// The database.
#[derive(clap::Args)]
pub(crate) struct Storage {
    /// The URL of this build's database. SQLite: `sqlite://folder/file.db`
    /// against the working directory, `sqlite:///folder/file.db` from the
    /// root. Postgres: `postgres://user:password@host/database`.
    #[arg(
        long,
        env = "HASHINBOX_DB",
        hide_env_values = true,
        default_value = DB
    )]
    db: String,
}

/// The database when none is given.
const DB: &str = dsql::choose!(
    [sqlite] => "sqlite://.data/hashinbox.db",
    [pg] => "postgres://localhost/hashinbox",
);

impl Storage {
    /// The database's URL.
    ///
    /// # Errors
    ///
    /// When it is none; said without its text, which may hold a password.
    pub(crate) fn url(&self) -> error::Result<dsql::Url> {
        (self.db.parse::<dsql::Url>())
            .wrap(Kind::InvalidArgument)
            .with_context(|| format!("--db (HASHINBOX_DB) must be a URL, as {DB}"))
    }
}

/// `serve`'s flags.
#[derive(clap::Args)]
pub(crate) struct Serve {
    #[command(flatten)]
    pub(crate) storage: Storage,
    /// The address the API listens on.
    #[arg(long, env = "HASHINBOX_BIND", default_value = "127.0.0.1:8080")]
    pub(crate) bind: SocketAddr,
    /// TLS is terminated by a proxy in front, so a non-loopback `bind` is
    /// accepted.
    #[arg(long, env = "HASHINBOX_TLS_TERMINATED_UPSTREAM")]
    tls_terminated_upstream: bool,
    /// The least severe event logged: off, error, warn, info, debug or
    /// trace.
    #[arg(long, env = "HASHINBOX_LOG_LEVEL", default_value = "info")]
    log_level: LevelFilter,
    /// One event's own level, `TARGET=LEVEL` (`rpc.http=debug`); repeatable.
    #[arg(long = "log", value_parser = target_level)]
    log: Vec<(String, LevelFilter)>,
    /// One event's level in the `log` table, `TARGET=LEVEL`; repeatable.
    /// The rest are kept from `debug`; a failed or broken `rpc.http.*` always is.
    #[arg(long = "log-db", value_parser = target_level)]
    log_db: Vec<(String, LevelFilter)>,
    /// A preset for an empty database: inline JSON (starting with `{`) or
    /// a JSON file's path, `{"root": {email, name, password}, "settings":
    /// {key: value}}`. Not read once a user exists.
    #[arg(long = "config", env = "HASHINBOX_CONFIG", hide_env_values = true)]
    pub(crate) bootstrap: Option<String>,
}

/// Parses `TARGET=LEVEL` the way `--log` and `--log-db` take it.
fn target_level(text: &str) -> error::Result<(String, LevelFilter)> {
    let Some((target, level)) = text.split_once('=') else {
        bail!(InvalidArgument, "`{text}` is not TARGET=LEVEL");
    };
    let level = level
        .parse()
        .wrap(Kind::InvalidArgument)
        .context(format_args!("`{level}` is not a log level"))?;
    Ok((target.to_owned(), level))
}

/// An `EnvFilter` at `level`, each of `targets` at its own, every span
/// let through so each event keeps its context.
fn filter<S: Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>>(
    level: LevelFilter,
    targets: &[(String, LevelFilter)],
) -> Result<impl tracing_subscriber::layer::Filter<S> + use<S>, AnyError> {
    let mut directives = level.to_string();
    for (target, level) in targets {
        directives.push_str(&format!(",{target}={level}"));
    }
    let env = EnvFilter::builder().parse(directives)?;
    Ok(env.or(filter_fn(|metadata: &Metadata<'_>| metadata.is_span())))
}

/// What `migration` logs, as `serve` does by default: lines on stdout.
pub(crate) fn stdout() -> impl Subscriber {
    let lines = tracing_subscriber::fmt::layer().event_format(Line);
    tracing_subscriber::registry().with(lines.with_filter(LevelFilter::INFO))
}

impl Serve {
    /// Where the browser page sends its API calls, from `HASHINBOX_UI_API_BASE`.
    /// Unset or empty means the page's own origin, which is right whenever
    /// this server serves the page; set it when a proxy or another origin
    /// fronts the API.
    pub(crate) fn api_base() -> Result<String, AnyError> {
        let base = env::var("HASHINBOX_UI_API_BASE").unwrap_or_default();
        let base = base.trim().trim_end_matches('/');
        let absolute = base.starts_with("https://") || base.starts_with("http://");
        ensure!(
            base.is_empty() || absolute || base.starts_with('/'),
            "HASHINBOX_UI_API_BASE must be an http(s) URL or a path starting with /"
        );
        Ok(base.to_owned())
    }

    /// The one subscriber, two layers, each with its own filter: every
    /// event at `--log-level` (or its `--log` level) as a line on stdout
    /// ([`Line`]); and every event from `debug` (or its `--log-db` level),
    /// and every failed or broken `rpc.http.*`, to the `log` table of `db`
    /// and to `feed` ([`DbLayer`]).
    ///
    /// # Errors
    ///
    /// A level that does not parse.
    pub(crate) fn subscriber(
        &self,
        db: &Db,
        feed: Feed,
    ) -> Result<impl Subscriber + use<>, AnyError> {
        let stdout = self.stdout()?;
        let failed_http = filter_fn(|metadata| {
            [rpc::events::RPC_HTTP_FAILED, rpc::events::RPC_HTTP_BROKEN]
                .contains(&metadata.target())
        });
        // Our events are named (`rpc.http.failed`, `index.step`); a library's are
        // its module path (`hyper_util::client`): kept from warn only, so
        // its connection chatter never fills the table.
        let ours = filter_fn(|metadata| {
            metadata.is_span()
                || !metadata.target().contains("::")
                || *metadata.level() <= Level::WARN
        });
        let kept = filter(LevelFilter::DEBUG, &self.log_db)?
            .and(ours)
            .or(failed_http);
        let database = DbLayer::new(db.clone(), feed).with_filter(kept);
        Ok(tracing_subscriber::registry().with(stdout).with(database))
    }

    /// [`Serve::subscriber`]'s stdout layer alone: what logs before the
    /// database, and its `log` table, are open.
    ///
    /// # Errors
    ///
    /// A level that does not parse.
    pub(crate) fn stdout_subscriber(&self) -> Result<impl Subscriber + use<>, AnyError> {
        Ok(tracing_subscriber::registry().with(self.stdout()?))
    }

    /// Every event at `--log-level` (or its `--log` level) as a line on
    /// stdout ([`Line`]).
    fn stdout<S: Subscriber + for<'a> tracing_subscriber::registry::LookupSpan<'a>>(
        &self,
    ) -> Result<impl Layer<S> + use<S>, AnyError> {
        Ok(tracing_subscriber::fmt::layer()
            .event_format(Line)
            .with_writer(std::io::stdout)
            .with_filter(filter(self.log_level, &self.log)?))
    }

    /// Refuses a non-loopback `bind` without `--tls-terminated-upstream`.
    ///
    /// # Errors
    ///
    /// When it is one.
    pub(crate) fn validate(&self) -> Result<(), AnyError> {
        ensure!(
            self.bind.ip().is_loopback() || self.tls_terminated_upstream,
            "a non-loopback listener requires upstream TLS termination"
        );
        Ok(())
    }
}
