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

crate::sqlite! {
    /// A raw query written once for every backend: its placeholders are `?`
    /// (bound in their order) or `?1`, `?2` (by number), as SQLite takes
    /// them; Postgres gets `$1`, `$2`. The text holds no other `?`.
    pub fn sql_query(sql: impl Into<String>) -> diesel::query_builder::SqlQuery {
        diesel::sql_query(sql)
    }
}

crate::pg! {
    /// A raw query written once for every backend: its placeholders are `?`
    /// (bound in their order) or `?1`, `?2` (by number), as SQLite takes
    /// them; Postgres gets `$1`, `$2`. The text holds no other `?`.
    pub fn sql_query(sql: impl Into<String>) -> diesel::query_builder::SqlQuery {
        let sql = sql.into();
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
        diesel::sql_query(numbered)
    }
}

/// Runs `sql`, statements separated by `;`, with no result: a schema.
///
/// # Errors
///
/// When a statement fails.
pub async fn batch(conn: &mut Conn, sql: &str) -> diesel::QueryResult<()> {
    conn.batch_execute(sql).await
}

/// Whether the database holds no table or view yet (Postgres: its current
/// schema, an extension's own aside): what a schema is installed into.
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
              AND pg_class.relkind IN ('r', 'p', 'v', 'm')
              AND NOT EXISTS (
                  SELECT 1 FROM pg_depend
                  WHERE pg_depend.classid = 'pg_class'::regclass
                    AND pg_depend.objid = pg_class.oid
                    AND pg_depend.deptype = 'e'
              )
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
