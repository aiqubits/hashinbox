//! Triggers (docs/design/065-pipes.md, 077): the [`Round`] job, one round
//! of a network's triggers, queued by the index job at the tip. The round
//! itself is the `trigger` package's; this worker reads it over SQLite,
//! writes what it decided, and its actions are [`actions`].
//!
//! A round's topic is the whole network (`chain:network`), so it never runs
//! beside a broadcast of that network, and the jobs it starts run after it:
//! every round sees what earlier rounds sent as pending or mined, never in
//! flight. It is unique: at most one round of a network is pending or
//! running. It gives way (`OnLock::Skip`) to a job of its network queued
//! after it, such as a send from the API: it would decide without seeing it.
//!
//! A round runs in its network's span, each trigger in a `trigger` one
//! (`trigger_id`), and tells what it did: per trigger `trigger.fired` (info,
//! one per payment queued, under that payment's `job_id`), `trigger.skipped`
//! (debug, why) or `trigger.refused` (warn); then `trigger.round.acted` (info,
//! when one fired or was refused) or `trigger.round.idle` (debug) with its
//! counts.

pub(crate) mod actions;

use error::Wrap as _;
use std::{num::NonZeroUsize, sync::Arc, time::Instant};

use ::trigger::{Decision, actions::Registry};
use dsql::Conn;
use error::{ResultExt as _, ensure};
use tasks::{Ack, Job, OnLock, Policy, Status, Topic, Worker};
use tracing::Instrument as _;

use super::{TIMEOUT, broadcast::SendIntent, index::Target};
use crate::{
    db::Db,
    models::{Json, Task as Row, TriggerRun, int, network_index, task, trigger, trigger_run, uint},
    usecase::{tasks::Queue, trigger::SqlStore},
};

/// The job kind.
pub(crate) const KIND: &str = "triggers";

/// Runs a network's triggers: the triggers job.
pub(crate) struct Round {
    container: Arc<base::Container<crate::usecase::Transport>>,
    db: Db,
    queue: Queue,
    actions: Arc<Registry<Job>>,
}

impl Round {
    pub(crate) fn new(
        container: Arc<base::Container<crate::usecase::Transport>>,
        db: Db,
        queue: Queue,
        actions: Arc<Registry<Job>>,
    ) -> Self {
        Self {
            container,
            db,
            queue,
            actions,
        }
    }
}

impl Worker for Round {
    const KIND: &'static str = KIND;
    /// One round per network unfinished, two networks' rounds at once; each
    /// gives way to a later job of its network.
    const POLICY: Policy = Policy {
        on_lock: OnLock::Skip,
        unique: true,
        concurrency: NonZeroUsize::new(2).unwrap(),
        timeout: TIMEOUT,
        ..Policy::DEFAULT
    };
    type Input = Target;
    type State = ();

    /// `chain:network`: the whole network.
    fn topic(target: &Target) -> Option<Topic> {
        Topic::new([target.segment()])
    }

    /// One round: every enabled trigger decides at the last kept block, on
    /// spendable balances (pending sends already taken off); each action's
    /// jobs become one run with them, every run of the round kept in one
    /// write.
    async fn run(&self, cx: tasks::Context<'_, Target, ()>) -> Ack {
        let network = cx.input().network();
        let job = cx.job().clone();
        let span = crate::usecase::network_span(&network);
        let round = async {
            let started = Instant::now();
            let service = self.container.service(&network)?;
            let fees = service.wallets.factory.fees();
            let now = tasks::now();
            // One read: the confirmed position and the triggers; the
            // connection goes back before the round prices with nodes.
            let read = dsql::with_conn(&self.db, async |c| {
                dsql::read(c, async |tx| {
                    let Some(confirmed) = network_index::db::get_confirmed(tx, &network)
                        .await
                        .optional()?
                    else {
                        return Ok::<_, error::Error>(None);
                    };
                    let triggers = trigger::db::find_enabled(tx, &network).await?;
                    Ok(Some((confirmed, triggers)))
                })
                .await
            });
            let Some((confirmed, triggers)) = read.await? else {
                return Ok::<_, error::Error>(Ack::Idle);
            };
            let round = ::trigger::Round::new(
                &self.actions,
                fees,
                &service.assets,
                network.clone(),
                uint(confirmed)?,
                now,
            );
            // Its wallet reads are pinned to `confirmed`, and the round's
            // topic keeps the network's broadcasts out: no snapshot needed.
            let mut store = SqlStore::new(self.db.clone(), network.clone(), confirmed);
            let decided = round.run(&mut store, triggers).await;
            let (evaluated, mut fired, mut refused, mut wallets) = (decided.len(), 0, 0, 0);
            for one in &decided {
                let (trigger_id, stats) = (one.trigger.as_str(), one.last.stats);
                wallets += stats.selected;
                if let Some(reason) = &one.last.refused {
                    refused += 1;
                    tracing::warn!(target: crate::events::TRIGGER_REFUSED, trigger_id, reason);
                    continue;
                }
                if one.effects.is_empty() {
                    let reason = if stats.selected == 0 {
                        "nothing selected"
                    } else if stats.kept == 0 {
                        "filter kept none"
                    } else if !stats.checked {
                        "check did not hold"
                    } else {
                        "action queued nothing"
                    };
                    tracing::debug!(target: crate::events::TRIGGER_SKIPPED, trigger_id, reason);
                    continue;
                }
                fired += 1;
            }
            // What every trigger saw, and every acting trigger's jobs and
            // run, in one write: all or none, so a rerun never decides again
            // what this one kept.
            let jobs = if decided.is_empty() {
                Vec::new()
            } else {
                let save = async |c: &mut Conn| {
                    dsql::begin(c, async |tx| save(tx, &job, now, &decided).await).await
                };
                dsql::with_conn(&self.db, save).await?
            };
            let queued = decided.iter().zip(&jobs).flat_map(|(one, ids)| {
                let effects = one.effects.iter().zip(ids);
                effects.map(|(effect, id)| (one.trigger.as_str(), effect, *id))
            });
            for (trigger_id, effect, job_id) in queued {
                let send = serde_json::from_value::<SendIntent>(effect.input.clone()).ok();
                let (wallet, asset, amount) = send
                    .map(|send| (send.address, send.asset, send.amount))
                    .unwrap_or_default();
                tracing::info!(
                    target: crate::events::TRIGGER_FIRED,
                    trigger_id,
                    wallet,
                    asset,
                    amount,
                    job_id
                );
            }
            let skipped = evaluated - fired - refused;
            let ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
            if fired + refused > 0 {
                tracing::info!(
                    target: crate::events::TRIGGER_ROUND_ACTED,
                    evaluated, fired, skipped, refused, wallets, ms
                );
            } else {
                tracing::debug!(
                    target: crate::events::TRIGGER_ROUND_IDLE,
                    evaluated, fired, skipped, refused, wallets, ms
                );
            }
            if jobs.iter().all(Vec::is_empty) {
                return Ok::<_, error::Error>(Ack::Idle);
            }
            self.queue.notify();
            Ok::<_, error::Error>(Ack::Done)
        };
        round.instrument(span).await.unwrap_or_else(Ack::from)
    }
}

/// Every trigger's last round, and each acting one's jobs and run, at
/// `now`; each decision's job ids, in effect order. A trigger disabled or
/// deleted since the round read it keeps nothing and queues nothing (no
/// ids). The one write to
/// the queue outside its store, allowed because the jobs are not unique:
/// each is admitted. The `round` itself ends in the same write, fenced by
/// its attempt: a crash before its ack never runs it again to decide
/// twice, and a run that lost its claim writes nothing.
async fn save(
    conn: &mut Conn,
    round: &Job,
    now: u64,
    decided: &[Decision<Job>],
) -> error::Result<Vec<Vec<i64>>> {
    let now = int(now)?;
    let mut queued = Vec::with_capacity(decided.len());
    for one in decided {
        let kept = trigger::db::update_last_round(conn, &one.trigger, &one.last).await?;
        if kept == 0 || one.effects.is_empty() {
            queued.push(Vec::new());
            continue;
        }
        let mut jobs = Vec::with_capacity(one.effects.len());
        for job in &one.effects {
            jobs.push(task::db::insert(conn, &Row::try_from(job)?, now).await?);
        }
        let run = TriggerRun {
            jobs: Json(jobs.iter().map(ToString::to_string).collect()),
            stats: Json(one.last.stats),
            ..TriggerRun::new(&one.trigger, now)
        };
        trigger_run::db::insert(conn, &run).await?;
        queued.push(jobs);
    }
    let status = if queued.iter().all(Vec::is_empty) {
        Status::Idle
    } else {
        Status::Done
    };
    let row = Row::try_from(&Job {
        status,
        ..round.clone()
    })?;
    let (id, attempt) = (
        int(round.id.0)?,
        i32::try_from(round.attempts).wrap(error::Kind::Internal)?,
    );
    ensure!(
        task::db::update(conn, id, attempt, &row, now).await?,
        Aborted,
        "the round has ended"
    );
    Ok(queued)
}
