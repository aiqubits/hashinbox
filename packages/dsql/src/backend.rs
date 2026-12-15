//! What differs per backend, picked when building: a value
//! ([`choose!`](crate::choose)) or whole items
//! ([`sqlite!`](crate::sqlite) and [`pg!`](crate::pg)).

use diesel_async::SimpleAsyncConnection as _;

use crate::Conn;

/// The expression for the backend built, with explicit backend labels.
/// Only the selected expression is evaluated.
///
/// ```
/// let _sql = dsql::choose!(
///     [sqlite] => "SELECT ?1",
///     [pg] => "SELECT $1",
/// );
/// ```
#[macro_export]
macro_rules! choose {
    ([sqlite] => $sqlite:expr, [pg] => $pg:expr $(,)?) => {{
        $crate::sqlite! { let value = $sqlite; }
        $crate::pg! { let value = $pg; }
        value
    }};
}

/// Runs `sql`, statements separated by `;`, with no result: a schema.
///
/// # Errors
///
/// When a statement fails.
pub async fn batch(conn: &mut Conn, sql: &str) -> diesel::QueryResult<()> {
    conn.batch_execute(sql).await
}

/// Whether the database holds no table, view or index yet (Postgres: its
/// current schema): what a schema is installed into.
///
/// # Errors
///
/// When the catalog is not read.
pub async fn empty(conn: &mut Conn) -> diesel::QueryResult<bool> {
    use diesel_async::RunQueryDsl as _;

    let none = crate::choose!(
        [sqlite] => "NOT EXISTS (SELECT 1 FROM sqlite_schema)",
        [pg] => "NOT EXISTS (
            SELECT 1 FROM pg_class
            JOIN pg_namespace ON pg_namespace.oid = pg_class.relnamespace
            WHERE pg_namespace.nspname = current_schema()
        )",
    );
    diesel::select(diesel::dsl::sql::<diesel::sql_types::Bool>(none))
        .get_result(conn)
        .await
}

/// Its items or statements when built for SQLite, nothing otherwise: one of
/// a pair of functions with the same name, the other in [`pg!`](crate::pg).
#[cfg(feature = "sqlite")]
#[macro_export]
macro_rules! sqlite {
    ($($tokens:tt)*) => { $($tokens)* };
}

/// Its items or statements when built for SQLite, nothing otherwise: one of
/// a pair of functions with the same name, the other in [`pg!`](crate::pg).
#[cfg(not(feature = "sqlite"))]
#[macro_export]
macro_rules! sqlite {
    ($($tokens:tt)*) => {};
}

/// Its items or statements when built for Postgres, nothing otherwise: the
/// pair of [`sqlite!`](crate::sqlite).
#[cfg(feature = "pg")]
#[macro_export]
macro_rules! pg {
    ($($tokens:tt)*) => { $($tokens)* };
}

/// Its items or statements when built for Postgres, nothing otherwise: the
/// pair of [`sqlite!`](crate::sqlite).
#[cfg(not(feature = "pg"))]
#[macro_export]
macro_rules! pg {
    ($($tokens:tt)*) => {};
}
