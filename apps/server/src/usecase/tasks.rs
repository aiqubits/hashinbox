//! The job queue: [`SqlStore`], `tasks::Store` on the database (every statement
//! is the [`Task`] model's), and [`Queue`], it telling each kind's queue
//! when to look again.

use error::{ResultExt as _, Wrap as _, ensure};
use tasks::{Admission, Claim, Id, Job, Notifying, OnLock, Store, StoreError};

use crate::{
    db::Db,
    models::{Task, int, task},
};

/// The job queue the server runs: the database's store, signalling its writes.
pub(crate) type Queue = Notifying<SqlStore>;

/// The queue on `db`.
pub(crate) fn queue(db: Db) -> Queue {
    Notifying::new(SqlStore { db })
}

/// `tasks::Store` on the database. Clones share the pool. Every call
/// is one transaction; the wait for a busy database is the database's own,
/// so an error is final for that call.
#[derive(Clone)]
pub(crate) struct SqlStore {
    db: Db,
}

/// `value` as a stored integer, or the job is not storable.
fn stored(value: u64) -> Result<i64, StoreError> {
    int(value).map_err(|error| StoreError::Invalid(format!("{error:#}")))
}

/// The row of `job`, or the job is not storable.
fn row(job: &Job) -> Result<Task, StoreError> {
    Task::try_from(job).map_err(|error| StoreError::Invalid(format!("{error:#}")))
}

#[async_trait::async_trait]
impl Store for SqlStore {
    async fn enqueue(&self, job: Job, unique: bool) -> Result<Admission, StoreError> {
        let (row, now) = (row(&job)?, stored(tasks::now())?);
        let mut conn = self.db.conn().await?;
        let admitted = dsql::begin(&mut conn, async |tx| {
            let held = match unique {
                true => {
                    // Of two at once, one is the duplicate.
                    dsql::lock(tx, "job", &row.topic).await?;
                    task::db::get_unfinished(tx, &row.kind, &row.topic)
                        .await
                        .optional()?
                }
                false => None,
            };
            if let Some(held) = held {
                return Ok(Admission::Duplicate(Id(
                    u64::try_from(held).wrap(error::Kind::Internal)?
                )));
            }
            let id = task::db::insert(tx, &row, now).await?;
            Ok::<_, error::Error>(Admission::Queued(Id(
                u64::try_from(id).wrap(error::Kind::Internal)?
            )))
        });
        Ok(admitted.await?)
    }

    async fn claim(&self, claim: Claim<'_>) -> Result<Vec<Job>, StoreError> {
        let kind = claim.kind.to_owned();
        let (now, until) = (stored(claim.now)?, stored(claim.until)?);
        let limit = claim.limit;
        let skip = claim.on_lock == OnLock::Skip;
        let mut conn = self.db.conn().await?;
        // A read first: most looks find nothing due, and a write would
        // queue behind every other writer of the file.
        let due = task::db::any_due(&mut conn, &kind, now).await;
        if !due.map_err(error::Error::from)? {
            return Ok(Vec::new());
        }
        // One claim at a time, of every kind: no job is claimed twice, nor two
        // whose topics conflict.
        let rows = dsql::begin(&mut conn, async |tx| {
            dsql::lock(tx, "tasks", "claim").await?;
            task::db::expire(tx, &kind, now).await?;
            let mut ids = Vec::new();
            for (id, blocker) in task::db::due(tx, &kind, now).await? {
                match blocker {
                    Some(holder) if skip => {
                        task::db::skip(tx, id, holder, now).await?;
                    }
                    Some(_) => {}
                    None if ids.len() < limit => ids.push(id),
                    None => {}
                }
            }
            Ok::<_, error::Error>(task::db::lease(tx, &ids, now, until).await?)
        });
        rows.await?
            .into_iter()
            .map(|(id, row)| Ok(row.into_job(id)?))
            .collect()
    }

    async fn update(&self, job: Job, attempt: u32) -> Result<(), StoreError> {
        let (row, now) = (row(&job)?, stored(tasks::now())?);
        let id = stored(job.id.0)?;
        let attempt = i32::try_from(attempt).map_err(|_| StoreError::Stale)?;
        let mut conn = self.db.conn().await?;
        let written = dsql::begin(&mut conn, async |tx| {
            Ok::<_, error::Error>(task::db::update(tx, id, attempt, &row, now).await?)
        });
        ensure!(written.await?, StoreError::Stale);
        Ok(())
    }

    async fn get(&self, id: Id) -> Result<Option<Job>, StoreError> {
        let id = stored(id.0)?;
        let row = dsql::with_conn(&self.db, async |c| {
            task::db::get_by_id(c, id).await.optional()
        });
        row.await?
            .map(|(id, row, _, _)| Ok(row.into_job(id)?))
            .transpose()
    }
}

#[cfg(test)]
mod tests {
    use futures_util::future::join_all;
    use serde_json::json;
    use tasks::{Status, Topic, testing::claim};

    use super::*;

    /// The store on a fresh file, and what keeps the file.
    async fn store() -> ((Db, tempfile::TempDir), SqlStore) {
        let (db, directory) = crate::tests::support::db::fresh().await;
        ((db.clone(), directory), SqlStore { db })
    }

    tasks::store_contract!(store);

    /// As the workers of two servers on one Postgres ask.
    #[tokio::test]
    async fn of_calls_at_once_one_queues_a_unique_job_and_one_claims_it() {
        let (_kept, store) = store().await;
        let job = |topic: &str| Job::new(Topic::parse(topic).unwrap(), "k", json!(null)).run_at(0);
        let admitted = join_all((0..4).map(|_| store.enqueue(job("one"), true))).await;
        let queued = |admitted: &Result<_, _>| matches!(admitted, Ok(Admission::Queued(_)));
        assert_eq!(admitted.iter().filter(|one| queued(one)).count(), 1);

        for n in 0..9 {
            store.enqueue(job(&format!("t{n}")), false).await.unwrap();
        }
        let claimed = join_all((0..4).map(|_| claim(&store, "k", 4, 0))).await;
        let mut ids: Vec<u64> = claimed.iter().flatten().map(|job| job.id.0).collect();
        ids.sort_unstable();
        assert_eq!(ids, (1..=10).collect::<Vec<_>>(), "each once");
    }

    #[tokio::test]
    async fn pruning_deletes_only_jobs_that_succeeded_before() {
        let ((db, _directory), store) = store().await;
        let mut ids = Vec::new();
        for status in [
            Status::Done,
            Status::Failed,
            Status::Pending,
            Status::Skipped,
        ] {
            let topic = Topic::parse(&format!("p{}", ids.len())).unwrap();
            let job = Job::new(topic, "k", json!(null)).run_at(0);
            let Admission::Queued(id) = store.enqueue(job, false).await.unwrap() else {
                panic!("a new job");
            };
            let ran = claim(&store, "k", 1, 0).await.remove(0);
            store.update(Job { status, ..ran }, 1).await.unwrap();
            ids.push(id);
        }
        let prune = |before: i64| {
            let db = db.clone();
            async move {
                dsql::with_conn(&db, async |c| {
                    task::db::delete_done_before(c, &["k"], before).await
                })
                .await
                .unwrap()
            }
        };
        assert_eq!(prune(0).await, 0, "written now, not before the epoch");
        assert_eq!(prune(i64::MAX).await, 2, "succeeded and skipped");
        assert_eq!(store.get(ids[0]).await.unwrap(), None);
        assert!(
            store.get(ids[1]).await.unwrap().is_some(),
            "a failure stays"
        );
        assert!(store.get(ids[2]).await.unwrap().is_some());
    }
}
