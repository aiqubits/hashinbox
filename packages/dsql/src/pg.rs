//! Postgres: what `dsql` does its own way on it. `sqlite.rs` has the same
//! names.

use std::time::Duration;

use diesel::{ConnectionError, ConnectionResult, QueryResult, sql_types::Text};
use diesel_async::{
    AnsiTransactionManager, RunQueryDsl as _, SimpleAsyncConnection as _,
    pooled_connection::SetupCallback,
};
use error::Wrap as _;
use rustls_platform_verifier::BuilderVerifierExt as _;
use tokio_postgres_rustls::MakeRustlsConnect;

use crate::{Config, Url};

/// A connection of the backend built: Postgres, natively async.
pub type Conn = diesel_async::AsyncPgConnection;

/// How a write starts: each statement sees what was committed before it.
pub(crate) const WRITE: &str = "BEGIN ISOLATION LEVEL READ COMMITTED";

/// How a read starts: one snapshot, in which Postgres refuses a write.
pub(crate) const READ: &str = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY";

/// Whether the current schema holds no table or view, an extension's own
/// aside.
pub(crate) const EMPTY: &str = "NOT EXISTS (
    SELECT 1 FROM pg_class
    JOIN pg_namespace ON pg_namespace.oid = pg_class.relnamespace
    WHERE pg_namespace.nspname = current_schema()
      AND pg_class.relkind IN ('r', 'p', 'v', 'm')
      AND NOT EXISTS (
          SELECT 1 FROM pg_depend
          WHERE pg_depend.classid = 'pg_class'::regclass
            AND pg_depend.objid = pg_class.oid
            AND pg_depend.deptype = 'e'
      )
)";

/// `url` as Postgres' client reads it.
pub(crate) fn address(url: &Url) -> error::Result<String> {
    error::ensure!(
        matches!(url.scheme(), "postgres" | "postgresql"),
        InvalidArgument,
        "a Postgres database is postgres://user:password@host/database"
    );
    Ok(url.as_str().to_owned())
}

/// How the pool of `config` opens a connection.
pub(crate) fn setup(config: &Config) -> error::Result<SetupCallback<Conn>> {
    let (busy, tls) = (config.busy_timeout, tls().wrap(error::Kind::Internal)?);
    Ok(Box::new(move |url| {
        Box::pin(connect(url.to_owned(), busy, tls.clone()))
    }))
}

/// TLS for every connection of a pool: rustls, trusting the system's roots.
fn tls() -> Result<MakeRustlsConnect, rustls::Error> {
    let provider = rustls::crypto::ring::default_provider();
    let config = rustls::ClientConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()?
        .with_platform_verifier()
        .with_no_client_auth();
    Ok(MakeRustlsConnect::new(config))
}

/// A connection to `url` whose statements wait at most `busy` for a lock,
/// over `tls` as the URL's `sslmode` asks: `disable` never, `prefer` (the
/// default) when the server offers it, `require` always. A certificate that
/// does not verify fails the connection; it is never retried without TLS.
async fn connect(url: String, busy: Duration, tls: MakeRustlsConnect) -> ConnectionResult<Conn> {
    let refused = |error: tokio_postgres::Error| {
        // The cause says which: the certificate, the password, the host.
        let cause = std::error::Error::source(&error);
        let cause = cause.map(|cause| format!(": {cause}")).unwrap_or_default();
        ConnectionError::BadConnection(format!("{error}{cause}"))
    };
    let config: tokio_postgres::Config = url.parse().map_err(refused)?;
    let (client, connection) = config.connect(tls).await.map_err(refused)?;
    let mut conn = Conn::try_from_client_and_connection(client, connection).await?;
    conn.batch_execute(&format!("SET lock_timeout = {}", busy.as_millis()))
        .await
        .map_err(ConnectionError::CouldntSetupConfiguration)?;
    Ok(conn)
}

/// Starts a transaction on `conn` with `sql`.
pub(crate) async fn start(conn: &mut Conn, sql: &'static str) -> QueryResult<()> {
    AnsiTransactionManager::begin_transaction_sql(conn, sql).await
}

/// Takes the advisory lock of `key` in the current schema, held until the
/// transaction ends.
pub(crate) async fn lock(conn: &mut Conn, key: &str) -> QueryResult<()> {
    diesel::sql_query(
        "SELECT pg_advisory_xact_lock(hashtextextended(current_schema() || '.' || $1, 0))",
    )
    .bind::<Text, _>(key)
    .execute(conn)
    .await
    .map(drop)
}

/// `sql` with its `?` (by order) and `?1` (by number) as `$1`.
pub(crate) fn placeholders(sql: String) -> String {
    let mut numbered = String::with_capacity(sql.len() + 8);
    let mut bare = 0;
    let mut rest = sql.chars().peekable();
    while let Some(symbol) = rest.next() {
        if symbol != '?' {
            numbered.push(symbol);
            continue;
        }
        numbered.push('$');
        if !rest.peek().is_some_and(char::is_ascii_digit) {
            bare += 1;
            numbered.push_str(&bare.to_string());
        }
    }
    numbered
}
