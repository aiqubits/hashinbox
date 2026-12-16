//! [`begin`] and [`read`]: one transaction on a connection, or the one it is
//! already in; [`lock`]: one resource kept from the other transactions.

use diesel::QueryResult;
use diesel_async::{AsyncConnection, TransactionManager};

use crate::{Conn, driver};

/// The connection's own transaction manager.
type Manager = <Conn as AsyncConnection>::TransactionManager;

/// Runs `work`, queries that belong together, in one write transaction on
/// `conn`: `Ok` commits, `Err` rolls back. When `conn` is already in a
/// transaction, `work` runs in it: no savepoint, the outer one commits or
/// rolls back all of it.
///
/// It locks nothing by itself: on Postgres another transaction may change
/// what `work` read before it commits. Work that decides by what it read
/// takes a [`lock`] first. SQLite runs one write transaction at a time.
///
/// `work` must propagate database errors. On Postgres a statement error aborts
/// the transaction: swallowing it can make `COMMIT` roll back without reporting
/// another error.
///
/// Dropping `work` before commit can leave the transaction open. Return the
/// connection to its pool ([`crate::Pooled`]); recycling discards it rather than
/// lending the open transaction to another caller. Once commit has started,
/// cancellation has an unknown outcome: it does not prove the write rolled back.
///
/// # Errors
///
/// `work`'s, or when the transaction does not start or commit.
pub async fn begin<T, E>(
    conn: &mut Conn,
    work: impl AsyncFnOnce(&mut Conn) -> Result<T, E>,
) -> Result<T, E>
where
    E: From<diesel::result::Error>,
{
    run(conn, driver::WRITE, work).await
}

/// Locks `id` of `resource` (a `wallet`, its id) until `conn`'s transaction
/// ends: another transaction that locks the same one waits for it, every
/// other goes on. Taken before the reads it protects. A transaction that
/// takes two takes them in the same order as any other, or the two wait for
/// each other and one fails.
///
/// On SQLite a write transaction holds the whole file already.
///
/// # Errors
///
/// Outside a transaction, where nothing would hold it; when it waits longer
/// than [`crate::Config::busy_timeout`].
pub async fn lock(conn: &mut Conn, resource: &str, id: &str) -> QueryResult<()> {
    if !in_transaction(conn)? {
        return Err(diesel::result::Error::NotInTransaction);
    }
    driver::lock(conn, &format!("{resource}.{id}")).await
}

/// Runs `work` in one read transaction (one snapshot) on `conn`, or reuses the
/// existing transaction without changing its isolation, as [`begin`].
/// A [`begin`] inside it passes through:
/// on SQLite the write then takes the lock midway and may fail busy; start
/// with [`begin`] when the work writes.
///
/// # Errors
///
/// `work`'s, or when the transaction does not start or commit.
pub async fn read<T, E>(
    conn: &mut Conn,
    work: impl AsyncFnOnce(&mut Conn) -> Result<T, E>,
) -> Result<T, E>
where
    E: From<diesel::result::Error>,
{
    run(conn, driver::READ, work).await
}

/// Whether `conn` is in a transaction.
///
/// # Errors
///
/// When its transaction state is broken.
pub fn in_transaction(conn: &mut Conn) -> QueryResult<bool> {
    let status = Manager::transaction_manager_status_mut(conn);
    Ok(status.transaction_depth()?.is_some())
}

async fn run<T, E>(
    conn: &mut Conn,
    sql: &'static str,
    work: impl AsyncFnOnce(&mut Conn) -> Result<T, E>,
) -> Result<T, E>
where
    E: From<diesel::result::Error>,
{
    if in_transaction(conn)? {
        return work(conn).await;
    }
    driver::start(conn, sql).await?;
    let done = work(conn).await;
    let ended = match &done {
        Ok(_) => Manager::commit_transaction(conn).await,
        Err(_) => Manager::rollback_transaction(conn).await,
    };
    match (done, ended) {
        (Ok(value), Ok(())) => Ok(value),
        // Not committed: rolled back, so nothing stays half done.
        (Ok(_), Err(commit)) => {
            let _rolled_back = Manager::rollback_transaction(conn).await;
            Err(commit.into())
        }
        // The work's error is the answer; a failed rollback leaves the
        // connection broken, and the pool closes it.
        (Err(error), _) => Err(error),
    }
}
