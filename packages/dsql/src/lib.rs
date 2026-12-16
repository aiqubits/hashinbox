//! One place that names the SQL backend, so an application never does.
//!
//! Diesel stays the query layer; `dsql` adds what has to be written once per
//! backend:
//!
//! - [`Conn`], [`Backend`] and [`Pool`]: the connection, its backend and the
//!   pool, opened by [`Pool::open`];
//! - [`with_conn`]: a connection borrowed for one piece of work;
//! - [`begin`] and [`read`]: a write and a read transaction on a connection,
//!   passing through when it is already in one;
//! - [`lock`]: one resource (a wallet) kept from the other transactions until
//!   this one ends;
//! - [`Json`] and [`text!`]: column types stored as text on every backend;
//! - `sql_types::Amount` and `sum_decimal` (feature `decimal`): exact
//!   amounts, `decimal::Decimal` in Rust;
//! - [`InsertAll`]: many rows in one go, `table.insert_all(conn, rows)`;
//!   never a loop of single inserts;
//! - [`Page`], [`Cursor`], [`Keyed`], [`Paged`], [`after`] and [`before`]:
//!   keyset paging, a key out as a cursor and back;
//! - [`choose!`], [`sqlite!`] and [`pg!`]: what differs per backend, picked
//!   when building;
//! - [`sql_query`]: a raw query whose placeholders are written once;
//! - [`batch`] and [`empty`]: a schema run on a database that holds none.
//!
//! One backend per build: feature `sqlite` (the default) or `pg`. Queries
//! use [`prelude`], which brings diesel's prelude with diesel-async's
//! `RunQueryDsl`.

#[cfg(all(feature = "sqlite", feature = "pg"))]
compile_error!("dsql builds one backend: enable `sqlite` or `pg`, not both");
#[cfg(not(any(feature = "sqlite", feature = "pg")))]
compile_error!("dsql needs a backend: enable `sqlite` or `pg`");

mod backend;
mod conn;
#[cfg(feature = "decimal")]
mod decimal;
mod insert;
mod page;
#[cfg(feature = "pg")]
mod pg;
#[cfg(feature = "sqlite")]
mod sqlite;
mod tx;
mod types;

/// The backend built: `pg.rs` and `sqlite.rs` have the same names.
#[cfg(feature = "pg")]
use pg as driver;
#[cfg(feature = "sqlite")]
use sqlite as driver;

pub use backend::{batch, empty, sql_query};
pub use conn::{Backend, Config, Pool, Pooled, with_conn};
#[cfg(feature = "decimal")]
pub use decimal::{PG_SUM_DECIMAL, sql_types, sum_decimal};
pub use driver::Conn;
pub use insert::InsertAll;
pub use page::{
    After, Before, Cursor, DEFAULT_LIMIT, Keyed, MAX_LIMIT, Page, PageError, Paged, after, before,
};
#[cfg(feature = "sqlite")]
pub use sqlite::{OnConnect, Raw};
pub use tx::{begin, in_transaction, lock, read};
pub use types::{Json, int, uint, write_text};

/// What [`Config::url`] is.
pub use url::Url;

/// Diesel, for the paths [`text!`] expands to.
pub use diesel;
/// diesel-async, for what [`prelude`] does not bring.
pub use diesel_async;

/// Diesel's prelude, with diesel-async's `RunQueryDsl` in place of diesel's:
/// `.load(conn).await`.
pub mod prelude {
    pub use diesel::prelude::*;
    pub use diesel_async::{AsyncConnection, RunQueryDsl, SimpleAsyncConnection};

    pub use crate::InsertAll;
}
