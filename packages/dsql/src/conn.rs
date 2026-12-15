//! The backend's connection and the pool lending it.

#[cfg(feature = "sqlite")]
use std::sync::Arc;
use std::time::Duration;

use error::Wrap as _;

use diesel_async::pooled_connection::{
    AsyncDieselConnectionManager, ManagerConfig, RecyclingMethod, deadpool,
};

/// A connection of the backend built: SQLite behind diesel-async's
/// blocking wrapper (each query on Tokio's blocking pool).
#[cfg(feature = "sqlite")]
pub type Conn =
    diesel_async::sync_connection_wrapper::SyncConnectionWrapper<diesel::SqliteConnection>;

/// A connection of the backend built: Postgres, natively async.
#[cfg(feature = "pg")]
pub type Conn = diesel_async::AsyncPgConnection;

/// The backend built, for `ToSql`/`FromSql` written once.
pub type Backend = <Conn as diesel_async::AsyncConnectionCore>::Backend;

/// SQLite's own synchronous connection, as [`OnConnect`] sees it.
#[cfg(feature = "sqlite")]
pub type Raw = diesel::SqliteConnection;

/// Runs on each new SQLite connection before it is lent: SQL functions
/// written in Rust, pragmas of the application's own.
#[cfg(feature = "sqlite")]
pub type OnConnect = Arc<dyn Fn(&mut Raw) -> diesel::QueryResult<()> + Send + Sync>;

/// A lent connection; `&mut pooled` is a `&mut Conn`. Dropped, it goes back
/// to the pool. Recycling discards connections with an open Diesel-managed
/// transaction instead of lending them again; closing rolls that transaction
/// back. Raw SQL transaction commands bypass that tracking: use [`crate::begin`]
/// and [`crate::read`].
pub type Pooled = deadpool::Object<Conn>;

/// How [`Pool::open`] opens the database.
pub struct Config {
    /// The database: a SQLite file path, or a Postgres URL; its `sslmode`
    /// (`disable`, `prefer`, `require`) decides TLS.
    pub url: String,
    /// Connections open at most.
    pub max_size: usize,
    /// How long [`Pool::conn`] waits for a free connection before it
    /// returns an error; a caller that holds one while asking for another
    /// fails instead of waiting forever. Needs Tokio's time driver
    /// (`enable_time`) on the runtime that asks.
    pub wait_timeout: Duration,
    /// SQLite: how long a statement waits for another connection's lock.
    #[cfg(feature = "sqlite")]
    pub busy_timeout: Duration,
    /// SQLite: run on each new connection, after the built-in pragmas.
    #[cfg(feature = "sqlite")]
    pub on_connect: Option<OnConnect>,
}

impl Config {
    /// `url`, at most 4 connections, waited for 5 s; SQLite waits 5 s for a
    /// lock and runs nothing of the application's own on connect.
    #[must_use]
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            max_size: 4,
            wait_timeout: Duration::from_secs(5),
            #[cfg(feature = "sqlite")]
            busy_timeout: Duration::from_secs(5),
            #[cfg(feature = "sqlite")]
            on_connect: None,
        }
    }
}

/// The pool: connections opened as they are asked for, up to
/// [`Config::max_size`], each waited for at most [`Config::wait_timeout`].
/// Clones share it.
#[derive(Clone)]
pub struct Pool(deadpool::Pool<Conn>, Duration);

impl Pool {
    /// The pool of `config`; opens no connection yet. Each SQLite connection
    /// runs `busy_timeout`, `journal_mode = WAL` and `foreign_keys = ON`,
    /// has `SUM_DECIMAL` (feature `decimal`), then runs
    /// [`Config::on_connect`]. Each Postgres connection uses TLS when the
    /// URL's `sslmode` and the server say so, the server's certificate
    /// checked against the system's roots.
    ///
    /// # Errors
    ///
    /// Internal when the pool, or Postgres' TLS, cannot be built.
    pub fn open(config: Config) -> error::Result<Self> {
        let mut manager = ManagerConfig::<Conn>::default();
        // A lent connection is not pinged first: a broken one fails its query.
        manager.recycling_method = RecyclingMethod::Fast;
        #[cfg(feature = "sqlite")]
        {
            let (busy, hook) = (config.busy_timeout, config.on_connect.clone());
            manager.custom_setup =
                Box::new(move |url| Box::pin(sqlite::connect(url.to_owned(), busy, hook.clone())));
        }
        #[cfg(feature = "pg")]
        {
            let tls = pg::tls().wrap(error::Kind::Internal)?;
            manager.custom_setup =
                Box::new(move |url| Box::pin(pg::connect(url.to_owned(), tls.clone())));
        }
        let manager = AsyncDieselConnectionManager::new_with_config(config.url, manager);
        let pool = deadpool::Pool::builder(manager)
            .max_size(config.max_size)
            .wait_timeout(Some(config.wait_timeout))
            .runtime(::deadpool::Runtime::Tokio1)
            .build()
            .wrap(error::Kind::Internal)?;
        Ok(Self(pool, config.wait_timeout))
    }

    /// A connection, opened if none is free.
    ///
    /// # Errors
    ///
    /// Unavailable when none is free within [`Config::wait_timeout`], or a
    /// new connection does not open or set up.
    pub async fn conn(&self) -> error::Result<Pooled> {
        self.0.get().await.map_err(|error| {
            let message = match &error {
                ::deadpool::managed::PoolError::Timeout(_) => {
                    format!("no connection within {:?}", self.1)
                }
                error => format!("no connection: {error}"),
            };
            error::Error::unavailable(message).caused_by(error)
        })
    }
}

impl AsRef<Self> for Pool {
    fn as_ref(&self) -> &Self {
        self
    }
}

/// Borrows a connection from `pool`, runs `work` on it and gives it back,
/// with no transaction (run [`crate::begin`] or [`crate::read`] inside for
/// one): `dsql::with_conn(&pool, model::db::find_all)`.
///
/// # Errors
///
/// When no connection is lent ([`Pool::conn`]), or `work`'s.
pub async fn with_conn<T, E>(
    pool: impl AsRef<Pool>,
    work: impl AsyncFnOnce(&mut Conn) -> Result<T, E>,
) -> error::Result<T>
where
    E: Into<error::Error>,
{
    let mut conn = pool.as_ref().conn().await?;
    work(&mut conn).await.map_err(Into::into)
}

#[cfg(feature = "sqlite")]
mod sqlite {
    use std::time::Duration;

    use diesel::{
        Connection as _, ConnectionError, ConnectionResult, connection::SimpleConnection as _,
    };

    use super::{Conn, OnConnect, Raw};

    /// A SQLite connection to `url`, set up, on the blocking pool.
    pub(super) async fn connect(
        url: String,
        busy: Duration,
        hook: Option<OnConnect>,
    ) -> ConnectionResult<Conn> {
        let opened = tokio::task::spawn_blocking(move || {
            let mut raw = Raw::establish(&url)?;
            let pragmas = format!(
                "PRAGMA busy_timeout = {}; PRAGMA journal_mode = WAL; PRAGMA foreign_keys = ON;",
                busy.as_millis()
            );
            raw.batch_execute(&pragmas)
                .map_err(ConnectionError::CouldntSetupConfiguration)?;
            #[cfg(feature = "decimal")]
            crate::decimal::register(&mut raw)
                .map_err(ConnectionError::CouldntSetupConfiguration)?;
            if let Some(hook) = hook {
                hook(&mut raw).map_err(ConnectionError::CouldntSetupConfiguration)?;
            }
            Ok(Conn::new(raw))
        });
        opened
            .await
            .map_err(|error| ConnectionError::BadConnection(error.to_string()))?
    }
}

#[cfg(feature = "pg")]
mod pg {
    use diesel::{ConnectionError, ConnectionResult};
    use rustls_platform_verifier::BuilderVerifierExt as _;
    use tokio_postgres_rustls::MakeRustlsConnect;

    use super::Conn;

    /// TLS for every connection of a pool: rustls, trusting the system's
    /// roots.
    pub(super) fn tls() -> Result<MakeRustlsConnect, rustls::Error> {
        let provider = rustls::crypto::ring::default_provider();
        let config = rustls::ClientConfig::builder_with_provider(provider.into())
            .with_safe_default_protocol_versions()?
            .with_platform_verifier()
            .with_no_client_auth();
        Ok(MakeRustlsConnect::new(config))
    }

    /// A Postgres connection to `url`, over `tls` as the URL's `sslmode`
    /// asks: `disable` never, `prefer` (the default) when the server offers
    /// it, `require` always. A certificate that does not verify fails the
    /// connection; it is never retried without TLS.
    pub(super) async fn connect(url: String, tls: MakeRustlsConnect) -> ConnectionResult<Conn> {
        let refused = |error: tokio_postgres::Error| {
            // The cause says which: the certificate, the password, the host.
            let cause = std::error::Error::source(&error);
            let cause = cause.map(|cause| format!(": {cause}")).unwrap_or_default();
            ConnectionError::BadConnection(format!("{error}{cause}"))
        };
        let config: tokio_postgres::Config = url.parse().map_err(refused)?;
        let (client, connection) = config.connect(tls).await.map_err(refused)?;
        Conn::try_from_client_and_connection(client, connection).await
    }
}
