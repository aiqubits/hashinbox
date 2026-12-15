//! The `trigger` package's [`Store`] over SQLite: a network's wallet indexes
//! at its confirmed block, each read on a connection borrowed for it alone,
//! every statement `wallet_index`'s. Reads at a fixed `confirmed` agree
//! without one snapshot.

use ::trigger::{
    Store,
    selection::{Index, Selector},
};
use base::{Address, Asset, Network};

use crate::{db::Db, models::wallet_index};

/// [`Store`] of `network` at its confirmed position, over the pool.
pub(crate) struct SqlStore {
    db: Db,
    network: Network,
    confirmed: i64,
}

impl SqlStore {
    /// `network`'s indexes over `db`, read at `confirmed`.
    pub(crate) const fn new(db: Db, network: Network, confirmed: i64) -> Self {
        Self {
            db,
            network,
            confirmed,
        }
    }
}

#[async_trait::async_trait]
impl Store for SqlStore {
    async fn select(&mut self, selector: &Selector) -> ::error::Result<Vec<Index>> {
        let (network, confirmed) = (&self.network, self.confirmed);
        dsql::with_conn(&self.db, async |c| {
            wallet_index::db::find_selected(c, network, selector, confirmed).await
        })
        .await
    }

    async fn find(&mut self, wanted: &[(Address, Asset)]) -> ::error::Result<Vec<Index>> {
        let (network, confirmed) = (&self.network, self.confirmed);
        dsql::with_conn(&self.db, async |c| {
            wallet_index::db::find(c, network, wanted, confirmed).await
        })
        .await
    }
}
