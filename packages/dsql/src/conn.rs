//! The backend's connection and the pool lending it.

use std::time::Duration;

use error::Wrap as _;

use diesel_async::pooled_connection::{
    AsyncDieselConnectionManager, ManagerConfig, RecyclingMethod, deadpool,
};

use crate::{Conn, Url, driver};

/// The backend built, for `ToSql`/`FromSql` written once.
pub type Backend = <Conn as diesel_async::AsyncConnectionCore>::Backend;

/// A lent connection; `&mut pooled` is a `&mut Conn`. Dropped, it goes back
/// to the pool. Recycling discards connections with an open Diesel-managed
/// transaction instead of lending them again; closing rolls that transaction
/// back. Raw SQL transaction commands bypass that tracking: use [`crate::begin`]
/// and [`crate::read`].
pub type Pooled = deadpool::Object<Conn>;

/// How [`Pool::open`] opens the database.
pub struct Config {
    /// The database. SQLite: `sqlite://folder/file.db` against the working
    /// directory, `sqlite:///folder/file.db` (or `file:///`) from the root.
    /// Postgres: `postgres://user:password@host/database`; its `sslmode`
    /// (`disable`, `prefer`, `require`) decides TLS.
    pub url: Url,
    /// Connections open at most.
    pub max_size: usize,
    /// How long [`Pool::conn`] waits for a free connection before it
    /// returns an error; a caller that holds one while asking for another
    /// fails instead of waiting forever. Needs Tokio's time driver
    /// (`enable_time`) on the runtime that asks.
    pub wait_timeout: Duration,
    /// How long a statement waits for another connection's lock before it
    /// fails.
    pub busy_timeout: Duration,
    /// SQLite: run on each new connection, after the built-in pragmas.
    #[cfg(feature = "sqlite")]
    pub on_connect: Option<crate::OnConnect>,
}

impl Config {
    /// `url`, at most 4 connections, waited for 5 s; a lock is waited for
    /// 5 s; SQLite runs nothing of the application's own on connect.
    #[must_use]
    pub fn new(url: Url) -> Self {
        Self {
            url,
            max_size: 4,
            wait_timeout: Duration::from_secs(5),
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
    /// The pool of `config`; opens no connection yet, but creates a SQLite
    /// file's folder. Each SQLite connection
    /// runs `busy_timeout`, `journal_mode = WAL` and `foreign_keys = ON`,
    /// has `SUM_DECIMAL` (feature `decimal`), then runs
    /// [`Config::on_connect`]. Each Postgres connection uses TLS when the
    /// URL's `sslmode` and the server say so, the server's certificate
    /// checked against the system's roots.
    ///
    /// # Errors
    ///
    /// Invalid for a URL of another database; unavailable when SQLite's
    /// folder is not created; internal when the pool, or Postgres' TLS,
    /// cannot be built.
    pub fn open(config: Config) -> error::Result<Self> {
        let mut manager = ManagerConfig::<Conn>::default();
        // A lent connection is not pinged first: a broken one fails its query.
        manager.recycling_method = RecyclingMethod::Fast;
        manager.custom_setup = driver::setup(&config)?;
        let address = driver::address(&config.url)?;
        let manager = AsyncDieselConnectionManager::new_with_config(address, manager);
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
