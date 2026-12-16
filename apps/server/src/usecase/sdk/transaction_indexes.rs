//! `TransactionIndexStore` on the `transaction_index` model. Giving one up
//! forgets its transaction ([`indexes::forget`]); the sends in flight
//! are the `transaction` model's pending rows.

use base::{
    Address, Confirmed, IndexState, IntoIndex, Network, Networked as _, TransactionIndex,
    TransactionIndexStore,
};

use super::Stores;

use crate::models::{
    transaction::{self, Transaction, TransactionId},
    transaction_index::{self, Why},
};
use crate::usecase::{indexes::transaction as indexes, network_label};

/// Index `index`'s id: its transaction's.
fn id(index: &TransactionIndex) -> error::Result<TransactionId> {
    Ok(TransactionId::new(index.network(), &index.transaction.id)?)
}

#[async_trait::async_trait]
impl TransactionIndexStore for Stores {
    /// The index first (the chain's reads), then its write.
    async fn insert(&self, index: &dyn IntoIndex<TransactionIndex>) -> ::error::Result<()> {
        let index = index.index().await?;
        dsql::with_conn(&self.db, async |c| {
            dsql::begin(c, async |tx| {
                transaction_index::db::insert(tx, &index).await
            })
            .await
        })
        .await
    }

    async fn find_all(&self, network: &Network) -> ::error::Result<Vec<TransactionIndex>> {
        dsql::with_conn(&self.db, async |c| {
            transaction_index::db::find_all(c, network).await
        })
        .await
    }

    async fn move_start(&self, index: &TransactionIndex, start: u64) -> ::error::Result<()> {
        let id = id(index)?;
        dsql::with_conn(&self.db, async |c| {
            dsql::begin(c, async |tx| {
                transaction_index::db::move_start(tx, &id, start).await
            })
            .await
        })
        .await
    }

    async fn set_state(
        &self,
        index: &TransactionIndex,
        state: IndexState,
        reason: Option<&str>,
    ) -> ::error::Result<()> {
        let id = id(index)?;
        dsql::with_conn(&self.db, async |c| {
            dsql::begin(c, async |tx| {
                transaction_index::db::update_state(tx, &id, state, reason).await
            })
            .await
        })
        .await?;
        Ok(())
    }

    /// One write, no block kept.
    async fn settle(&self, index: &TransactionIndex, confirmed: &Confirmed) -> ::error::Result<()> {
        let id = id(index)?;
        let mut conn = self.db.conn().await?;
        dsql::begin(&mut conn, async |tx| {
            dsql::lock(tx, "network", &network_label(index.network())).await?;
            // Found: its outcome on its transaction row, as a block
            // read would leave it.
            if let Some(found) = confirmed.found {
                transaction::db::update_mined(tx, &id, found, confirmed.reverted).await?;
            }
            transaction_index::db::settle(tx, &id, confirmed).await
        })
        .await
    }

    /// One write: `no_data`, and its transaction forgotten while pending
    /// (`jump`).
    async fn give_up(&self, index: &TransactionIndex) -> ::error::Result<()> {
        let id = id(index)?;
        let mut conn = self.db.conn().await?;
        dsql::begin(&mut conn, async |tx| {
            dsql::lock(tx, "network", &network_label(index.network())).await?;
            indexes::forget(tx, &[&id], Why::Jump).await?;
            // Given up whether or not its transaction is pending; after it, as
            // a payment's own writes go, so the two never wait for each other.
            transaction_index::db::give_up(tx, &[&id], Why::Jump.as_str()).await?;
            Ok::<_, error::Error>(())
        })
        .await
    }

    async fn delete(&self, index: &TransactionIndex) -> ::error::Result<()> {
        let id = id(index)?;
        dsql::with_conn(&self.db, async |c| {
            dsql::begin(c, async |tx| transaction_index::db::delete(tx, &id).await).await
        })
        .await?;
        Ok(())
    }

    async fn find_sent(&self, sender: &Address) -> ::error::Result<Vec<base::Transaction>> {
        dsql::with_conn(&self.db, async |c| {
            transaction::db::find_sent_by(c, sender).await
        })
        .await?
        .into_iter()
        .map(Transaction::transaction)
        .collect::<error::Result<_>>()
    }
}
