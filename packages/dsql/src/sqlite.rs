//! SQLite: what `dsql` does its own way on it. `pg.rs` has the same names.

use std::{sync::Arc, time::Duration};

use diesel::{
    Connection as _, ConnectionError, ConnectionResult, QueryResult,
    connection::{AnsiTransactionManager, SimpleConnection as _},
};
use diesel_async::{
    pooled_connection::SetupCallback, sync_connection_wrapper::SyncConnectionWrapper,
};
use error::{Context as _, Wrap as _};
use url::Position;

use crate::{Config, Url};

/// A connection of the backend built: SQLite behind diesel-async's
/// blocking wrapper (each query on Tokio's blocking pool).
pub type Conn = SyncConnectionWrapper<diesel::SqliteConnection>;

/// SQLite's own synchronous connection, as [`OnConnect`] sees it.
pub type Raw = diesel::SqliteConnection;

/// Runs on each new SQLite connection before it is lent: SQL functions
/// written in Rust, pragmas of the application's own.
pub type OnConnect = Arc<dyn Fn(&mut Raw) -> QueryResult<()> + Send + Sync>;

/// How a write starts: the write lock at once, so a write never fails to
/// upgrade a read lock midway.
pub(crate) const WRITE: &str = "BEGIN IMMEDIATE";

/// How a read starts: one snapshot.
pub(crate) const READ: &str = "BEGIN";

/// Whether the file holds no table or view.
pub(crate) const EMPTY: &str = "NOT EXISTS (SELECT 1 FROM sqlite_schema)";

/// `url` as SQLite opens it, its options included: the file from the root;
/// its folder is created.
pub(crate) fn address(url: &Url) -> error::Result<String> {
    let text = &url[Position::BeforeUsername..Position::AfterQuery];
    let file = match url.scheme() {
        "file" => Some(url.clone()),
        // Refused: a URL drops a second `..`, so it names another folder's file.
        "sqlite" if !text.is_empty() && !text.starts_with("../") => {
            let here = std::env::current_dir().wrap(error::Kind::Internal)?;
            let here = Url::from_directory_path(here).ok();
            here.and_then(|here| here.join(text).ok())
        }
        _ => None,
    };
    // None for `file://data/file.db`: there `data` is a host, not a folder.
    let named = file.and_then(|file| Some((file.to_file_path().ok()?, file)));
    let Some((path, file)) = named else {
        error::bail!(
            InvalidArgument,
            "a SQLite database is sqlite://folder/file.db, or sqlite:///folder/file.db from the root"
        );
    };
    if let Some(folder) = path.parent() {
        std::fs::create_dir_all(folder)
            .wrap(error::Kind::Unavailable)
            .context("the SQLite file's folder was not created")?;
    }
    Ok(file.into())
}

/// How the pool of `config` opens a connection.
pub(crate) fn setup(config: &Config) -> error::Result<SetupCallback<Conn>> {
    let (busy, hook) = (config.busy_timeout, config.on_connect.clone());
    Ok(Box::new(move |url| {
        Box::pin(connect(url.to_owned(), busy, hook.clone()))
    }))
}

/// A connection to `url`, set up, on the blocking pool.
async fn connect(url: String, busy: Duration, hook: Option<OnConnect>) -> ConnectionResult<Conn> {
    let opened = tokio::task::spawn_blocking(move || {
        let mut raw = Raw::establish(&url)?;
        let pragmas = format!(
            "PRAGMA busy_timeout = {}; PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;",
            busy.as_millis()
        );
        raw.batch_execute(&pragmas)
            .map_err(ConnectionError::CouldntSetupConfiguration)?;
        #[cfg(feature = "decimal")]
        crate::decimal::register(&mut raw).map_err(ConnectionError::CouldntSetupConfiguration)?;
        if let Some(hook) = hook {
            hook(&mut raw).map_err(ConnectionError::CouldntSetupConfiguration)?;
        }
        Ok(Conn::new(raw))
    });
    opened
        .await
        .map_err(|error| ConnectionError::BadConnection(error.to_string()))?
}

/// Starts a transaction on `conn` with `sql`, on the blocking pool.
pub(crate) async fn start(conn: &mut Conn, sql: &'static str) -> QueryResult<()> {
    conn.spawn_blocking(move |raw| AnsiTransactionManager::begin_transaction_sql(raw, sql))
        .await
}

/// `sql` as it is: SQLite takes `?` and `?1`.
pub(crate) fn placeholders(sql: String) -> String {
    sql
}

/// Nothing to take: a write transaction holds the whole file already
/// ([`WRITE`]).
pub(crate) async fn lock(_conn: &mut Conn, _key: &str) -> QueryResult<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_url_names_a_file_and_its_folder_is_created() {
        let directory = tempfile::tempdir().unwrap();
        let root = directory.path().to_str().unwrap();
        let address = |url: &str| address(&url.parse().unwrap());
        for (scheme, folder) in [("sqlite", "A%20b"), ("file", "c")] {
            let file = format!("{root}/{folder}/file.db?mode=rwc");
            let opened = address(&format!("{scheme}://{file}")).unwrap();
            assert_eq!(opened, format!("file://{file}"));
        }
        assert!(directory.path().join("A b").is_dir() && directory.path().join("c").is_dir());
        let here = Url::from_directory_path(std::env::current_dir().unwrap()).unwrap();
        assert_eq!(
            address("sqlite://file.db").unwrap(),
            format!("{here}file.db")
        );
        for refused in [
            "postgres://localhost/hashinbox",
            "file://data/file.db",
            "sqlite://../../file.db",
            "sqlite:////data/file.db",
            "sqlite://",
        ] {
            let error = address(refused).unwrap_err();
            assert_eq!(error.kind, error::Kind::InvalidArgument, "{refused}");
        }
    }
}
