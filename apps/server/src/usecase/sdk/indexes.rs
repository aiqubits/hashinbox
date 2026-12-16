//! `WalletIndexStore` on the `wallet_index` model; an index's wallet is kept
//! with it (watch-only when its key is not kept). A settle and a restart
//! write on the `leg`, `transaction` and `transaction_index` models too.

use base::{Holding, IndexState, IntoIndex, Network, WalletIndex, WalletIndexStore};

use super::Stores;
use crate::models::{
    Leg, Wallet, int,
    leg::{self, Legs},
    transaction,
    transaction_index::Why,
    uint, wallet, wallet_index,
    wallet_index::WalletIndexId,
};
use crate::usecase::{
    indexes::{transaction as transactions, wallet as wallets},
    network_label,
};

#[async_trait::async_trait]
impl WalletIndexStore for Stores {
    /// The index first (the chain's reads), then one write: its wallet and
    /// the index.
    async fn insert(&self, index: &dyn IntoIndex<WalletIndex>) -> ::error::Result<()> {
        let index = index.index().await?;
        let mut conn = self.db.conn().await?;
        dsql::begin(&mut conn, async |tx| {
            wallet::db::insert(tx, &Wallet::from_address(&index.address)?).await?;
            wallet_index::db::insert(tx, &index).await
        })
        .await
    }

    async fn find_next(
        &self,
        network: &Network,
        from: u64,
        through: Option<u64>,
    ) -> ::error::Result<Option<u64>> {
        let from = int(from)?;
        // Above SQLite's range bounds nothing.
        let through = through.map(|through| int(through).unwrap_or(i64::MAX));
        dsql::with_conn(&self.db, async |c| {
            wallet_index::db::get_next(c, network, from, through).await
        })
        .await?
        .map(uint)
        .transpose()
    }

    async fn find_all(&self, network: &Network) -> ::error::Result<Vec<WalletIndex>> {
        dsql::with_conn(&self.db, async |c| {
            wallet_index::db::find_all(c, network).await
        })
        .await
    }

    async fn find_behind(
        &self,
        network: &Network,
        below: u64,
        limit: usize,
    ) -> ::error::Result<Vec<WalletIndex>> {
        // Above SQLite's range: every index is below it; take them all.
        let below = int(below).unwrap_or(i64::MAX);
        let limit = i64::try_from(limit).unwrap_or(i64::MAX);
        dsql::with_conn(&self.db, async |c| {
            wallet_index::db::find_behind(c, network, below, limit).await
        })
        .await
    }

    async fn move_start(&self, index: &WalletIndex, start: u64) -> ::error::Result<()> {
        dsql::with_conn(&self.db, async |c| {
            dsql::begin(c, async |tx| {
                wallet_index::db::move_start(tx, index, start).await
            })
            .await
        })
        .await
    }

    async fn set_state(
        &self,
        index: &WalletIndex,
        state: IndexState,
        reason: Option<&str>,
    ) -> ::error::Result<()> {
        let (address, asset) = (&index.address, Some(index.asset.id.as_str()));
        dsql::with_conn(&self.db, async |c| {
            dsql::begin(c, async |tx| {
                wallet_index::db::update_state(tx, address, asset, state, reason).await
            })
            .await
        })
        .await?;
        Ok(())
    }
    /// One write, no block kept: the adjustment at `S` (already kept:
    /// `false`; none when it would be zero), the index continuing from
    /// `S + 1`. Its pending sends stay: each one's transaction index settles
    /// itself. Once written, logged (`wallet asset position stored_total
    /// chain_balance adjustment`) as `index.settle.unchanged` (debug) or,
    /// when the balance was adjusted, `index.settle.adjusted` (warn).
    async fn settle(&self, index: &WalletIndex, holding: &Holding) -> ::error::Result<bool> {
        let mut conn = self.db.conn().await?;
        let settled = dsql::begin(&mut conn, async |tx| {
            dsql::lock(tx, "network", &network_label(&index.address.network)).await?;
            let id = WalletIndexId::of(&index.address, &index.asset)?;
            let position = int(holding.position)?;
            let stored = leg::db::get_total(tx, &id, position).await?;
            let amount = &holding.amount - &stored;
            if amount != base::Decimal::zero() {
                let adjustment = Leg::adjustment(position, &id, 0, &amount)?;
                if leg::db::is_kept(tx, &adjustment.id).await? {
                    return Ok::<_, error::Error>(None);
                }
                leg::db::append(tx, &mut Legs::from(vec![adjustment]), position).await?;
            }
            wallet_index::db::settle(tx, &id, position).await?;
            Ok(Some((stored, amount)))
        });
        let Some((stored_total, adjustment)) = settled.await? else {
            return Ok(false);
        };
        let (wallet, asset) = (index.address.value.as_str(), index.asset.id.as_str());
        let (position, chain_balance) = (holding.position, &holding.amount);
        if adjustment == base::Decimal::zero() {
            tracing::debug!(
                target: crate::events::INDEX_SETTLE_UNCHANGED,
                wallet, asset, position,
                stored_total = %stored_total, chain_balance = %chain_balance, adjustment = %adjustment
            );
        } else {
            tracing::warn!(
                target: crate::events::INDEX_SETTLE_ADJUSTED,
                wallet, asset, position,
                stored_total = %stored_total, chain_balance = %chain_balance, adjustment = %adjustment
            );
        }
        Ok(true)
    }

    /// One write: the coins the index still shows unspent archived and
    /// written off ([`wallets::write_off`]), the index restarted, its pending sends
    /// forgotten (`jump`).
    async fn restart(&self, index: &WalletIndex, birthday: u64) -> ::error::Result<()> {
        let mut conn = self.db.conn().await?;
        dsql::begin(&mut conn, async |tx| {
            let id = WalletIndexId::of(&index.address, &index.asset)?;
            dsql::lock(tx, "network", &network_label(&index.address.network)).await?;
            dsql::lock(tx, "wallet", id.wallet.as_ref()).await?;
            if let Some(at) = index.progress.indexed_at {
                wallets::write_off(tx, &id, at, birthday).await?;
            }
            wallet_index::db::restart(tx, &id, birthday).await?;
            let sent = transaction::db::find_sent(tx, &id).await?;
            transactions::forget(tx, &sent, Why::Jump).await?;
            Ok::<_, error::Error>(())
        })
        .await
    }
}
