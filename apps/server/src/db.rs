//! The build's database as one bounded pool ([`Db`], over `dsql`): the one
//! SQLite file or a Postgres database, opened by its URL; SQLite's pragmas
//! and SQL functions on every connection (Postgres has the functions in its
//! schema); and executing the schema. It knows no model, no schema and no
//! queue; anything may use it.
//!
//! Code takes a connection ([`Db::conn`]) and runs `dsql`'s transactions on
//! it. There are no migrations: an empty database gets the schema once
//! ([`Db::open`]).

use std::time::Duration;

use error::Context as _;

/// How long a statement waits for another connection's lock.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

/// The build's schema and its starting rows.
const SCHEMA: &str = dsql::choose!(
    [sqlite] => include_str!("../init.lite.sql"),
    [pg] => include_str!("../init.pg.sql"),
);

diesel::define_sql_function! {
    /// `COALESCE(a, b)`: `a`, or `b` when `a` is NULL. Built in on every
    /// backend; nothing registers it.
    #[sql_name = "COALESCE"]
    fn coalesce<T: diesel::sql_types::SingleValue>(a: diesel::sql_types::Nullable<T>, b: T) -> T;
}

dsql::sqlite! {
    use std::sync::Arc;

    use diesel::{connection::SimpleConnection as _, prelude::*};

    /// How the pool of `url` opens, each connection set up by [`on_connect`].
    fn config(url: dsql::Url) -> dsql::Config {
        let mut config = dsql::Config::new(url);
        config.on_connect = Some(Arc::new(on_connect));
        config
    }

    /// The server's own setup of every connection, after `dsql`'s
    /// (`busy_timeout`, WAL, foreign keys): its pragmas and SQL functions.
    fn on_connect(connection: &mut dsql::Raw) -> QueryResult<()> {
        connection.batch_execute("PRAGMA synchronous = FULL; PRAGMA temp_store = MEMORY;")?;
        register(connection)
    }

    diesel::define_sql_function! {
        /// Whether two job topics may not run at once ([`tasks::Topic::conflicts`]);
        /// false when either is not a topic.
        #[sql_name = "CONFLICTS"]
        fn conflicts(a: diesel::sql_types::Text, b: diesel::sql_types::Text) -> diesel::sql_types::Bool;
    }

    diesel::define_sql_function! {
        /// Whether job `id` (`status`, `run_at`, `attempts`) blocks job `job` at
        /// `now`, their topics conflicting ([`tasks::blocks`]).
        #[sql_name = "BLOCKS"]
        fn blocks(
            id: diesel::sql_types::BigInt,
            status: diesel::sql_types::Integer,
            run_at: diesel::sql_types::BigInt,
            attempts: diesel::sql_types::Integer,
            job: diesel::sql_types::BigInt,
            now: diesel::sql_types::BigInt
        ) -> diesel::sql_types::Bool;
    }

    /// Registers the SQL functions every connection has (`CONFLICTS`,
    /// `BLOCKS`; `SUM_DECIMAL` is `dsql`'s).
    ///
    /// # Errors
    ///
    /// When SQLite refuses one.
    pub(crate) fn register(connection: &mut dsql::Raw) -> QueryResult<()> {
        conflicts_utils::register_impl(connection, |a: String, b: String| {
            tasks::Topic::parse(&a)
                .zip(tasks::Topic::parse(&b))
                .is_some_and(|(a, b)| a.conflicts(&b))
        })?;
        blocks_utils::register_impl(
            connection,
            |id: i64, status: i32, run_at: i64, attempts: i32, job: i64, now: i64| {
                let unsigned = |value: i64| u64::try_from(value).unwrap_or(0);
                tasks::blocks(
                    tasks::Id(unsigned(id)),
                    crate::models::task::status_of(status),
                    unsigned(run_at),
                    u32::try_from(attempts).unwrap_or(0),
                    tasks::Id(unsigned(job)),
                    unsigned(now),
                )
            },
        )
    }
}

dsql::pg! {
    /// How the pool of `url` opens.
    fn config(url: dsql::Url) -> dsql::Config {
        dsql::Config::new(url)
    }
}

/// The database's bounded pool. Clones share the pool.
#[derive(Clone)]
pub(crate) struct Db {
    pool: dsql::Pool,
}

/// So `dsql::with_conn(&db, ..)` borrows from its pool.
impl AsRef<dsql::Pool> for Db {
    fn as_ref(&self) -> &dsql::Pool {
        &self.pool
    }
}

impl Db {
    /// Opens the database `url` of this build ([`dsql::Config::url`]). An
    /// empty one first gets the schema and its starting rows
    /// ([`Db::migrate`]), logged `app.db.created`.
    ///
    /// # Errors
    ///
    /// When `url` is another database's, the pool does not open or the
    /// schema does not apply.
    pub(crate) async fn open(url: dsql::Url) -> error::Result<Self> {
        // Logged without its user, password and options.
        let mut place = url.clone();
        let _none = place.set_username("");
        let _none = place.set_password(None);
        place.set_query(None);
        let mut config = config(url);
        config.max_size = std::thread::available_parallelism().map_or(4, |n| n.get().clamp(2, 16));
        config.busy_timeout = BUSY_TIMEOUT;
        let pool = dsql::Pool::open(config).context("the database did not open")?;
        let db = Self { pool };
        if db.migrate().await? {
            tracing::info!(target: crate::events::APP_DB_CREATED, path = %place);
        }
        Ok(db)
    }

    /// Creates the schema and its starting rows (`apps/server/init.lite.sql`
    /// or `apps/server/init.pg.sql`) when the database is empty, checked and
    /// done in one write; whether it did.
    ///
    /// # Errors
    ///
    /// When the schema or the rows do not apply.
    async fn migrate(&self) -> error::Result<bool> {
        let mut conn = self.conn().await?;
        dsql::begin(&mut conn, async |tx| {
            // Of two servers started at once, one creates it.
            dsql::lock(tx, "schema", "create").await?;
            if !dsql::empty(tx).await? {
                return Ok(false);
            }
            dsql::batch(tx, SCHEMA).await?;
            Ok(true)
        })
        .await
    }

    /// A pooled connection: `dsql::begin` / `dsql::read` on it.
    ///
    /// # Errors
    ///
    /// When no connection is lent.
    pub(crate) async fn conn(&self) -> error::Result<dsql::Pooled> {
        self.pool
            .conn()
            .await
            .context("the database could not lend a connection")
    }
}

#[cfg(test)]
mod tests {
    use diesel::{
        dsl::sql,
        sql_types::{BigInt, Bool, Integer, Text},
    };
    use dsql::prelude::RunQueryDsl as _;

    /// `CONFLICTS` and `BLOCKS`, SQLite's Rust functions or the Postgres
    /// schema's, answer as the `tasks` rules they stand for.
    #[tokio::test]
    async fn the_queue_rules_in_sql_are_the_tasks_rules() {
        let (db, _directory) = crate::tests::support::db::fresh().await;
        let mut conn = db.conn().await.unwrap();
        let topics = [
            "a", "a.b", "a.b.c", "a.bc", "ab", "b", "", ".", "a.", ".a", "a..b",
        ];
        for (a, b) in topics
            .iter()
            .flat_map(|a| topics.iter().map(move |b| (a, b)))
        {
            let asked = sql::<Bool>("CONFLICTS(")
                .bind::<Text, _>(a)
                .sql(", ")
                .bind::<Text, _>(b)
                .sql(")");
            let answer: bool = diesel::select(asked).get_result(&mut conn).await.unwrap();
            let rule = tasks::Topic::parse(a)
                .zip(tasks::Topic::parse(b))
                .is_some_and(|(a, b)| a.conflicts(&b));
            assert_eq!(answer, rule, "{a:?} and {b:?}");
        }
        let now = 5;
        for (id, status, run_at, attempts, job) in (1..=3_i64).flat_map(|id| {
            (0..=5).flat_map(move |status| {
                [0, now, 9].into_iter().flat_map(move |run_at| {
                    (0..=1).flat_map(move |attempts| {
                        (1..=3_i64).map(move |job| (id, status, run_at, attempts, job))
                    })
                })
            })
        }) {
            let asked = sql::<Bool>("BLOCKS(")
                .bind::<BigInt, _>(id)
                .sql(", ")
                .bind::<Integer, _>(status)
                .sql(", ")
                .bind::<BigInt, _>(run_at)
                .sql(", ")
                .bind::<Integer, _>(attempts)
                .sql(", ")
                .bind::<BigInt, _>(job)
                .sql(", ")
                .bind::<BigInt, _>(now)
                .sql(")");
            let answer: bool = diesel::select(asked).get_result(&mut conn).await.unwrap();
            let rule = tasks::blocks(
                tasks::Id(id.unsigned_abs()),
                crate::models::task::status_of(status),
                run_at.unsigned_abs(),
                attempts.unsigned_abs(),
                tasks::Id(job.unsigned_abs()),
                now.unsigned_abs(),
            );
            assert_eq!(answer, rule, "{id} {status} {run_at} {attempts} {job}");
        }
    }
}
