//! `base::BlockStore` on the `block`, `wallet_index`, `transaction_index`
//! and `leg` models.

use error::ResultExt as _;

use base::{BlockHeader, BlockStore, Blocks, Kept, Network};

use super::Stores;
use crate::models::{block, int, network_finality};
use crate::usecase::blocks;

#[async_trait::async_trait]
impl BlockStore for Stores {
    async fn finalized(&self, network: &Network) -> error::Result<Option<base::FinalizedBlock>> {
        dsql::with_conn(&self.db, async |c| {
            network_finality::db::get(c, network).await
        })
        .await
    }

    async fn finalize(
        &self,
        network: &Network,
        previous: Option<&base::FinalizedBlock>,
        next: &base::FinalizedBlock,
    ) -> error::Result<()> {
        dsql::with_conn(&self.db, async |c| {
            network_finality::db::advance(c, network, previous, next).await
        })
        .await
    }

    /// One write ([`blocks::keep`]); once it commits, each block is logged
    /// as `index.block.unmatched` (debug) or `index.block.matched` (info)
    /// (`position transactions matched legs`), each leg kept as `index.leg`
    /// (`wallet asset kind amount txid position total`, info), and each
    /// watched transaction found as `index.found` (`txid position
    /// reverted`, info).
    async fn insert(&self, blocks: &Blocks) -> ::error::Result<Kept> {
        let kept = dsql::with_conn(&self.db, async |c| {
            blocks::keep(c, blocks, &self.candles).await
        })
        .await?;
        let mut summary = Kept::default();
        for block in &kept {
            let (position, transactions, matched) =
                (block.position, block.transactions, block.matched);
            let legs = block.legs.len();
            if matched > 0 {
                tracing::info!(target: crate::events::INDEX_BLOCK_MATCHED, position, transactions, matched, legs);
            } else {
                tracing::debug!(target: crate::events::INDEX_BLOCK_UNMATCHED, position, transactions, matched, legs);
            }
            for leg in block.legs.iter() {
                let txid = leg.transaction.as_ref().map_or("-", |id| id.txid.as_str());
                let total = leg.total.as_ref().map(ToString::to_string);
                let total = total.as_deref().unwrap_or("-");
                tracing::info!(
                    target: crate::events::INDEX_LEG,
                    wallet = %leg.address, asset = %leg.asset, kind = leg.kind_name(),
                    amount = %leg.amount, txid, position, total
                );
            }
            for (txid, reverted) in &block.found {
                let (txid, reverted) = (txid.as_str(), *reverted);
                tracing::info!(target: crate::events::INDEX_FOUND, txid, position, reverted);
            }
            summary.matched += matched as u64;
            summary.legs += legs as u64;
        }
        Ok(summary)
    }

    async fn find_last(&self, network: &Network) -> ::error::Result<Option<BlockHeader>> {
        dsql::with_conn(&self.db, async |c| {
            block::db::get_below(c, network, i64::MAX).await.optional()
        })
        .await?
        .map(|block| BlockHeader::try_from(&block))
        .transpose()
    }

    async fn delete(&self, network: &Network, from: u64) -> ::error::Result<()> {
        let from = int(from)?;
        dsql::with_conn(&self.db, async |c| {
            blocks::delete_from(c, network, from).await
        })
        .await
    }
}
