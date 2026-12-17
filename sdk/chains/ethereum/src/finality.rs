//! A wallet may observe the first finalized block before the indexer runs.
//! Commit it before returning, independently of the indexer's progress.

use std::sync::{Arc, Mutex, PoisonError};

use alloy_primitives::{B256, U64};
use base::{BlockHash, BlockStore, FinalizedBlock, Network, Tips};
use error::{Context as _, Kind, Wrap as _, ensure};
use serde::Deserialize;

/// Both fields are mandatory: never trust a height without its hash.
#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
pub(crate) struct Identity {
    pub(crate) number: U64,
    pub(crate) hash: B256,
}

impl Identity {
    pub(crate) fn height(self) -> u64 {
        self.number.to()
    }
}

impl From<Identity> for FinalizedBlock {
    fn from(block: Identity) -> Self {
        Self {
            position: block.height(),
            hash: BlockHash(block.hash.to_vec()),
        }
    }
}

/// Standalone clients share a checkpoint across clones. A service uses its
/// block store so restarts and independently built readers agree too.
pub(crate) enum Checkpoints {
    Local(Mutex<Option<Identity>>),
    Stored {
        network: Network,
        blocks: Arc<dyn BlockStore>,
    },
}

impl Checkpoints {
    pub(crate) async fn get(&self) -> error::Result<Option<Identity>> {
        match self {
            Self::Local(last) => Ok(*last.lock().unwrap_or_else(PoisonError::into_inner)),
            Self::Stored { network, blocks } => {
                let Some(block) = blocks.finalized(network).await? else {
                    return Ok(None);
                };
                let hash = B256::try_from(block.hash.0.as_slice())
                    .wrap(Kind::DataLoss)
                    .context("invalid stored Ethereum block hash")?;
                Ok(Some(Identity {
                    number: U64::from(block.position),
                    hash,
                }))
            }
        }
    }

    /// The caller checks the previous block alongside the new report.
    /// Do not hold a lock or a database connection over the RPC call.
    pub(crate) async fn observe(
        &self,
        tips: Tips,
        previous: Option<Identity>,
        report: Option<Identity>,
    ) -> error::Result<Option<u64>> {
        if let Some(old) = previous {
            ensure!(
                old.height() <= tips.position,
                Unavailable,
                "tip behind finalized block"
            );
            if let Some(new) = report
                && new.number == old.number
            {
                ensure!(new == old, Unavailable, "conflicting finalized block");
            }
            if report.is_none_or(|new| new.number <= old.number) {
                return Ok(Some(old.height()));
            }
        }
        let Some(next) = report else {
            return Ok(None);
        };
        ensure!(
            next.height() <= tips.position,
            Unavailable,
            "finalized block above tip"
        );
        match self {
            Self::Stored { network, blocks } => {
                let verified = previous.map(FinalizedBlock::from);
                blocks
                    .finalize(network, verified.as_ref(), &next.into())
                    .await?;
            }
            Self::Local(last) => {
                let mut last = last.lock().unwrap_or_else(PoisonError::into_inner);
                ensure!(
                    *last == previous || *last == report,
                    Aborted,
                    "finalized block changed, retry"
                );
                *last = Some(next);
            }
        }
        Ok(Some(next.height()))
    }
}
