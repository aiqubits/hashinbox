//! What each network's indexer last wrote: the `network_index` table. The
//! server indexes exactly the networks that have a row.

use serde::Serialize;

/// One network's indexing as its indexer last wrote it; the counters since
/// the row was made, across restarts. Written the first time the tip is
/// known: no row, no tip yet.
#[derive(Clone, Debug, Default, Serialize, PartialEq, Eq, utoipa::ToSchema)]
pub(crate) struct NetworkIndex {
    /// The node's newest block at the indexer's last read.
    pub(crate) tip: u64,
    /// The chain's final position, absent before the first report.
    #[schema(required)]
    pub(crate) confirmed: Option<u64>,
    /// The last kept block; always present, null: none yet.
    #[schema(required)]
    pub(crate) indexed: Option<u64>,
    /// Unix ms of the indexer's last read whose tip moved; always present.
    #[schema(required)]
    pub(crate) checked_at: Option<u64>,
    /// Blocks kept.
    pub(crate) blocks: u64,
    /// Kept blocks reorged because the chain took them back.
    pub(crate) reorgs: u64,
    /// Failed steps; why the last failed is the index job's `reason`.
    pub(crate) failures: u64,
}

impl NetworkIndex {
    /// One indexer step, what [`db::upsert`] writes: the tip as `after` has
    /// it, the final position the chain supplied at that tip,
    /// `checked_at` `now`, and each counter what it grew by since `before`
    /// (the stats last saved). `None` while no tip is known: nothing to
    /// write.
    pub(crate) fn step(before: &base::Stats, after: &base::Stats, now: u64) -> Option<Self> {
        let tip = after.tip?;
        Some(Self {
            tip,
            confirmed: after.confirmed,
            indexed: after.last.as_ref().map(|last| last.position),
            checked_at: Some(now),
            blocks: after.blocks.saturating_sub(before.blocks),
            reorgs: after.reorgs.saturating_sub(before.reorgs),
            failures: after.failures.saturating_sub(before.failures),
        })
    }
}

/// The `network_index` table's statements.
pub(crate) mod db {
    #[allow(clippy::wildcard_imports, reason = "the model file's own items")]
    use super::*;
    use diesel::{
        prelude::*,
        sql_types::{BigInt, Bool, Nullable},
    };
    use dsql::{Conn, prelude::RunQueryDsl};

    use crate::models::{int, schema::network_index};

    /// Writes one step ([`NetworkIndex::step`]) to `network`'s row, the row
    /// made by the first. Known positions only move forward unless the step
    /// reorged blocks. An unknown final position clears the previous one:
    /// a height alone cannot establish finality after a restart. `indexed` takes
    /// a known position. `checked_at` moves only when the tip does (a node
    /// that stopped producing does not look fresh), and the counters add up.
    ///
    /// # Errors
    ///
    /// When a value is out of range or the write fails.
    pub(crate) async fn upsert(
        conn: &mut Conn,
        network: &base::Network,
        step: &NetworkIndex,
    ) -> error::Result<()> {
        use diesel::dsl::case_when;
        use network_index::{blocks, checked_at, confirmed, failures, indexed, reorgs, tip};

        let position = |value: Option<u64>| value.map(int).transpose();
        let (new_tip, new_confirmed) = (int(step.tip)?, position(step.confirmed)?);
        let (new_indexed, new_checked_at) = (position(step.indexed)?, position(step.checked_at)?);
        let (new_blocks, new_reorgs, new_failures) =
            (int(step.blocks)?, int(step.reorgs)?, int(step.failures)?);
        let reorged = || (new_reorgs > 0).into_sql::<Bool>();
        let reset = new_reorgs > 0 || new_confirmed.is_none();
        let advance = confirmed
            .is_null()
            .or(confirmed
                .assume_not_null()
                .lt(new_confirmed.unwrap_or_default()))
            .or(reset.into_sql::<Bool>());
        let known = new_indexed.into_sql::<Nullable<BigInt>>();
        diesel::insert_into(network_index::table)
            .values((
                network_index::chain.eq(network.chain.as_str()),
                network_index::network.eq(&network.name),
                tip.eq(new_tip),
                confirmed.eq(new_confirmed),
                indexed.eq(new_indexed),
                checked_at.eq(new_checked_at),
                blocks.eq(new_blocks),
                reorgs.eq(new_reorgs),
                failures.eq(new_failures),
            ))
            .on_conflict((network_index::chain, network_index::network))
            .do_update()
            .set((
                checked_at.eq(case_when(
                    tip.lt(new_tip).or(reorged().and(tip.ne(new_tip))),
                    new_checked_at.into_sql::<Nullable<BigInt>>(),
                )
                .otherwise(checked_at)),
                tip.eq(
                    case_when(tip.lt(new_tip).or(reorged()), new_tip.into_sql::<BigInt>())
                        .otherwise(tip),
                ),
                confirmed.eq(
                    case_when(advance, new_confirmed.into_sql::<Nullable<BigInt>>())
                        .otherwise(confirmed),
                ),
                indexed.eq(case_when(known.is_not_null(), known).otherwise(indexed)),
                blocks.eq(blocks + new_blocks),
                reorgs.eq(reorgs + new_reorgs),
                failures.eq(failures + new_failures),
            ))
            .execute(conn)
            .await?;
        Ok(())
    }

    /// Older databases required a height before the node reported one.
    /// Drop just that constraint inside the startup transaction. On SQLite
    /// refuse to rebuild a table with additional columns, indexes or triggers.
    pub(crate) async fn prepare(conn: &mut Conn, chains: &[base::Chain]) -> QueryResult<()> {
        use network_index::{chain, confirmed, table};

        #[derive(QueryableByName)]
        struct Column {
            #[diesel(sql_type = Bool)]
            required: bool,
        }

        let required = dsql::choose!(
            [sqlite] => "SELECT [notnull] AS required FROM pragma_table_xinfo('network_index')
             WHERE name = 'confirmed'
               AND (SELECT count(*) FROM sqlite_schema WHERE type = 'view'
                    AND name IN ('network_state', 'wallet_index_with_balance')) = 2
               AND ([notnull] = 0 OR (
                   (SELECT count(*) FROM pragma_table_xinfo('network_index')) = 9
                   AND NOT EXISTS (SELECT 1 FROM sqlite_schema WHERE tbl_name = 'network_index'
                       AND type IN ('index', 'trigger') AND sql IS NOT NULL)))",
            [pg] => "SELECT is_nullable = 'NO' AS required FROM information_schema.columns
                     WHERE table_schema = current_schema() AND table_name = 'network_index'
                       AND column_name = 'confirmed'",
        );
        if dsql::sql_query(required)
            .get_result::<Column>(conn)
            .await?
            .required
        {
            let sql = dsql::choose!(
                [sqlite] => include_str!("network_index.sql"),
                [pg] => "ALTER TABLE network_index ALTER COLUMN confirmed DROP NOT NULL",
            );
            dsql::batch(conn, sql).await?;
        }

        // Never reuse a previous process's unverified height. Leave depth-based
        // networks and all indexing progress alone.
        diesel::update(
            table
                .filter(chain.eq_any(chains.iter().map(base::Chain::as_str)))
                .filter(confirmed.is_not_null()),
        )
        .set(confirmed.eq(None::<i64>))
        .execute(conn)
        .await?;
        Ok(())
    }

    /// Not found before the first tip or while finality is unknown.
    pub(crate) async fn get_confirmed(
        conn: &mut Conn,
        network: &base::Network,
    ) -> QueryResult<i64> {
        network_index::table
            .filter(network_index::chain.eq(network.chain.as_str()))
            .filter(network_index::network.eq(&network.name))
            .filter(network_index::confirmed.is_not_null())
            .select(network_index::confirmed.assume_not_null())
            .first::<i64>(conn)
            .await
    }
}
