//! `trigger_run`: when a trigger's runs started, and the jobs each queued.

use diesel::prelude::*;

use ::trigger::Stats;

use super::{Json, schema::trigger_run};

/// One run of a trigger.
#[derive(Clone, Debug, Queryable, Selectable, Insertable)]
#[diesel(table_name = trigger_run, check_for_backend(dsql::Backend))]
pub(crate) struct TriggerRun {
    pub(crate) id: String,
    pub(crate) trigger: String,
    /// Unix ms.
    pub(crate) started_at: i64,
    /// The ids of the send jobs it queued.
    pub(crate) jobs: Json<Vec<String>>,
    /// What its round saw.
    pub(crate) stats: Json<Stats>,
}

impl TriggerRun {
    /// A run of `trigger` starting `now`.
    pub(crate) fn new(trigger: &str, now: i64) -> Self {
        Self {
            id: format!("{trigger}.{now}"),
            trigger: trigger.to_owned(),
            started_at: now,
            jobs: Json(Vec::new()),
            stats: Json(Stats::default()),
        }
    }
}

/// A run as a trigger's runs page shows it: when it started, and each send
/// job it queued that is still kept, as it is now, in the order queued.
#[derive(Clone, Debug)]
pub(crate) struct Run {
    pub(crate) started_at: i64,
    /// What its round saw.
    pub(crate) stats: Stats,
    pub(crate) jobs: Vec<RunJob>,
}

/// One send job of a [`Run`], as it is now.
#[derive(Clone, Debug)]
pub(crate) struct RunJob {
    pub(crate) id: i64,
    pub(crate) status: tasks::Status,
    pub(crate) reason: Option<String>,
}

/// Where a run's jobs are together.
#[derive(Clone, Copy, Debug, serde::Serialize, PartialEq, Eq, utoipa::ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum RunOutcome {
    /// One still waits or runs.
    Pending,
    /// Every one succeeded.
    Succeeded,
    /// None succeeded.
    Failed,
    /// Some succeeded, some did not.
    Mixed,
}

impl Run {
    /// Where its jobs are together; `None` for none.
    pub(crate) fn outcome(&self) -> Option<RunOutcome> {
        use tasks::Status;
        let succeeded = self.jobs.iter().filter(|job| job.status == Status::Done);
        let unfinished = self
            .jobs
            .iter()
            .any(|job| matches!(job.status, Status::Pending | Status::Running));
        Some(match succeeded.count() {
            _ if self.jobs.is_empty() => return None,
            _ if unfinished => RunOutcome::Pending,
            all if all == self.jobs.len() => RunOutcome::Succeeded,
            0 => RunOutcome::Failed,
            _ => RunOutcome::Mixed,
        })
    }
}

/// Its start.
impl dsql::Keyed for Run {
    type Key = i64;

    fn key(&self) -> i64 {
        self.started_at
    }
}

/// Its start.
impl dsql::Keyed for TriggerRun {
    type Key = i64;

    fn key(&self) -> i64 {
        self.started_at
    }
}

/// The `trigger_run` table's statements.
pub(crate) mod db {
    use diesel::prelude::*;
    use dsql::{Conn, Page, prelude::RunQueryDsl};

    use super::{Run, RunJob, TriggerRun};
    use crate::models::schema::{trigger_run, triggers};

    /// How many runs started in each hour from `since` (Unix seconds) on, as
    /// (hour, count); hour 0 starts at `since`.
    pub(crate) async fn count_by_hour(conn: &mut Conn, since: i64) -> QueryResult<Vec<(i64, i64)>> {
        use diesel::{dsl::sql, sql_types::BigInt};
        trigger_run::table
            .filter(trigger_run::started_at.ge(since * 1_000))
            .group_by(sql::<BigInt>("hour"))
            .select((
                sql::<BigInt>("(started_at / 1000 - ")
                    .bind::<BigInt, _>(since)
                    .sql(") / 3600 AS hour"),
                diesel::dsl::count_star(),
            ))
            .load(conn)
            .await
    }

    /// Stores `run` as its trigger's latest.
    ///
    /// # Errors
    ///
    /// When its trigger is unknown, its trigger already started a run at the
    /// same time, or the write fails.
    pub(crate) async fn insert(conn: &mut Conn, run: &TriggerRun) -> QueryResult<usize> {
        diesel::insert_into(trigger_run::table)
            .values(run)
            .execute(conn)
            .await?;
        diesel::update(triggers::table.find(&run.trigger))
            .set(triggers::last_run.eq(&run.id))
            .execute(conn)
            .await
    }

    /// At most `page.limit` runs of `trigger`, latest first, started before
    /// `page.after` when given, each with its send jobs still kept
    /// (`trigger_run_with_jobs`), in one query.
    pub(crate) async fn find_page(
        conn: &mut Conn,
        trigger: &str,
        page: Page<i64>,
    ) -> QueryResult<Vec<Run>> {
        use crate::models::schema::trigger_run_with_jobs as row;

        /// A run and one of its jobs (none: it queued none still kept).
        #[derive(Queryable)]
        struct Row {
            started_at: i64,
            stats: String,
            job: Option<i64>,
            status: Option<i32>,
            reason: Option<String>,
        }

        let runs = trigger_run::table
            .filter(trigger_run::trigger.eq(trigger))
            .filter(trigger_run::started_at.lt(page.after.unwrap_or(i64::MAX)))
            .order(trigger_run::started_at.desc())
            .limit(page.limit)
            .select(trigger_run::id);
        let rows: Vec<Row> = row::table
            .filter(row::run.eq_any(runs))
            .order((row::started_at.desc(), row::position))
            .select((
                row::started_at,
                row::stats,
                row::job,
                row::status,
                row::reason,
            ))
            .load(conn)
            .await?;
        let mut runs: Vec<Run> = Vec::new();
        for row in rows {
            if runs
                .last()
                .is_none_or(|run| run.started_at != row.started_at)
            {
                runs.push(Run {
                    started_at: row.started_at,
                    stats: serde_json::from_str(&row.stats).unwrap_or_default(),
                    jobs: Vec::new(),
                });
            }
            let (Some(id), Some(status), Some(run)) = (row.job, row.status, runs.last_mut()) else {
                continue;
            };
            run.jobs.push(RunJob {
                id,
                status: crate::models::task::status_of(status),
                reason: row.reason,
            });
        }
        Ok(runs)
    }
}
