//! [`Chain`]: Ethereum and BNB wait for a verified finalized block.

use alloy_primitives::B256;
use base::{
    Addressed as _, Asset, Balances, Block, Blocks, Chained, Confirmed, Confirmer, Dated, Holding,
    Line, Network, Networked, Tips, TransactionId,
};
use error::{Context as _, Kind, Wrap as _, ensure};

use crate::{Address, Client, Tokens};

/// One Ethereum network read from its node. Position and height are both the
/// block number. Legs are of ether and of the allowlisted tokens only; ether a
/// contract moves internally is not seen (standard RPC records it nowhere).
pub struct Chain {
    rpc: Client,
    network: Network,
    tokens: Tokens,
    confirmations: u64,
}

impl Chain {
    /// Reads over `rpc`, using `confirmations` for the initial wallet window.
    #[must_use]
    pub fn new(rpc: Client, tokens: Tokens, confirmations: u64) -> Self {
        let network = rpc.network().into();
        Self {
            rpc,
            network,
            tokens,
            confirmations,
        }
    }
}

impl Networked for Chain {
    fn network(&self) -> &Network {
        &self.network
    }
}

#[async_trait::async_trait]
impl Chained for Chain {
    async fn tips(&self) -> error::Result<Tips> {
        self.rpc.tips().await
    }

    fn confirmations(&self) -> u64 {
        self.confirmations
    }

    async fn finality(&self, tips: Tips) -> error::Result<Option<u64>> {
        self.rpc.finality(tips).await
    }

    /// Ethereum skips no height: a block the node does not hold yet is an
    /// error, not `None`.
    async fn block(&self, position: u64) -> error::Result<Option<Block>> {
        let block = self.blocks(position, position).await?.first().cloned();
        ensure!(
            block.is_some(),
            OutOfRange,
            reason = "not_yet",
            "Ethereum block {position} is not available yet"
        );
        Ok(block)
    }

    async fn blocks(&self, start: u64, end: u64) -> error::Result<Blocks> {
        self.rpc.blocks(start, end, &self.tokens).await
    }

    /// The block after the confirmed one: an index behind it settles at the
    /// chain's balance.
    fn line(&self) -> Line {
        Line::Final
    }
}

/// Finds blocks by time through header-only reads.
#[async_trait::async_trait]
impl Dated for Chain {
    async fn time(&self, position: u64) -> error::Result<Option<u64>> {
        Ok(Some(self.rpc.time(position).await?))
    }
}

/// Ether by `eth_getBalance`, a token by its `balanceOf`; both at the
/// confirmed block.
#[async_trait::async_trait]
impl Balances for Chain {
    /// `None` while the confirmed block is below `at`.
    async fn balance(
        &self,
        address: &base::Address,
        asset: &Asset,
        at: u64,
    ) -> error::Result<Option<Holding>> {
        let owner = Address::parse(&address.value, self.rpc.network())?;
        ensure!(
            owner.address() == address && asset.network == self.network,
            InvalidArgument,
            reason = "wrong_network",
            "not an address or asset of this Ethereum network"
        );
        let token = self.tokens.contract(asset)?;
        let Some(position) = self.finality(self.tips().await?).await? else {
            return Ok(None);
        };
        if position < at {
            return Ok(None);
        }
        let amount = self
            .rpc
            .balance(owner.as_native(), token.as_ref(), position)
            .await?;
        Ok(Some(Holding { position, amount }))
    }
}

/// Mined by its receipt, judged at the confirmed block; reverted by its
/// status.
#[async_trait::async_trait]
impl Confirmer for Chain {
    /// `None` while the confirmed block is below `at`; found only at or
    /// below it, confirmed.
    async fn confirm(&self, id: &TransactionId, at: u64) -> error::Result<Option<Confirmed>> {
        ensure!(
            id.network == self.network,
            InvalidArgument,
            reason = "wrong_network",
            "not a transaction of this Ethereum network"
        );
        let hash: B256 = id
            .id
            .parse()
            .wrap(Kind::InvalidArgument)
            .context("not an Ethereum transaction id")?;
        let Some(position) = self.finality(self.tips().await?).await? else {
            return Ok(None);
        };
        if position < at {
            return Ok(None);
        }
        let mined = self.rpc.mined_in(hash).await?;
        let mined = mined.filter(|(block, _)| *block <= position);
        Ok(Some(Confirmed {
            position,
            found: mined.map(|(block, _)| block),
            reverted: mined.is_some_and(|(_, reverted)| reverted),
        }))
    }
}
