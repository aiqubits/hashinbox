//! A wallet's index: one asset of one address ([`WalletIndex`]), what a
//! caller asks to watch ([`WalletIndexTarget`]), where indexes are kept
//! ([`WalletIndexStore`]), and the part of the indexer that closes their
//! gaps ([`WalletIndexer`]).

use std::sync::Arc;

use tracing::Instrument as _;

use error::{Result, ensure};

use super::{CLOSES, IndexState, Indexed, IntoIndex, Progress, Skipped, behind, lowest_next};
use crate::{
    Address, Addressed, Asset, Balances, Chained, Holding, Indexes, Line, Network, Networked,
    NotServed,
};

/// Where a new watch starts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Birthday {
    /// At the chain's produced tip: no history.
    Fresh,
    /// At this position: history from there on.
    At(u64),
}

/// How far one asset of one address has been indexed. Progress is per
/// asset, so an asset added later backfills from its own birthday without
/// disturbing the address's other assets.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WalletIndex {
    /// The indexed address; keyed or watch-only.
    pub address: Address,
    /// The indexed asset, of the address's network.
    pub asset: Asset,
    /// The start asked for.
    pub requested_from: u64,
    /// The first block it reads: `requested_from`, the first block the node
    /// served when it no longer served that one, or where a jump or a
    /// settle moved it (on a chain that reads balances, a watch starts just
    /// below the line, so the next step settles it).
    pub birthday: u64,
    /// How far it has read.
    pub progress: Progress,
}

impl Indexed for WalletIndex {
    fn start(&self) -> u64 {
        self.birthday
    }

    fn progress(&self) -> &Progress {
        &self.progress
    }
}

/// A finished index is its own target.
#[async_trait::async_trait]
impl IntoIndex<Self> for WalletIndex {
    async fn index(&self) -> Result<Self> {
        let index = self.clone();
        Ok(index)
    }
}

impl Addressed for WalletIndex {
    fn address(&self) -> &Address {
        &self.address
    }
}

impl Networked for WalletIndex {
    fn network(&self) -> &Network {
        &self.address.network
    }
}

/// An asset of an address a caller wants indexed, from a start; the chain
/// fills in the rest ([`IntoIndex`]).
pub struct WalletIndexTarget {
    chain: Arc<dyn Chained>,
    address: Address,
    asset: Asset,
    start: Birthday,
    settles: bool,
}

impl WalletIndexTarget {
    /// `asset` of `address`, on `chain`, from its tip ([`Birthday::Fresh`]).
    #[must_use]
    pub fn new(chain: Arc<dyn Chained>, address: Address, asset: Asset) -> Self {
        Self {
            chain,
            address,
            asset,
            start: Birthday::Fresh,
            settles: false,
        }
    }

    /// Whether the chain reads balances ([`Balances`]): its index is opened
    /// by a settle, not read from its start.
    #[must_use]
    pub const fn with_settle(mut self, settles: bool) -> Self {
        self.settles = settles;
        self
    }

    /// From `start` instead.
    #[must_use]
    pub const fn with_birthday(mut self, start: Birthday) -> Self {
        self.start = start;
        self
    }
}

/// The tips; `requested_from` the start (the produced tip when fresh),
/// refused above the produced tip; the birthday: on a chain that settles or whose line is [`Line::Final`], the
/// block below the line, whatever the start (the next step settles it; the
/// finalized block on [`Line::Final`], or a depth estimate while unknown);
/// else ([`Line::Depth`]) the start,
/// refused when older than the tip less the depth.
#[async_trait::async_trait]
impl IntoIndex<WalletIndex> for WalletIndexTarget {
    async fn index(&self) -> Result<WalletIndex> {
        let network = self.chain.network();
        ensure!(
            self.address.network == *network && self.asset.network() == network,
            InvalidArgument,
            reason = "wrong_network",
            "{:?} or {:?} is not of {network:?}",
            self.address.network,
            self.asset
        );
        let tips = self.chain.tips().await?;
        let requested_from = match self.start {
            Birthday::Fresh => tips.position,
            Birthday::At(position) => position,
        };
        ensure!(
            requested_from <= tips.position,
            InvalidArgument,
            reason = "invalid_start",
            "start {requested_from} is above the tip {}: start at it or below",
            tips.position
        );
        let confirmations = self.chain.confirmations();
        let birthday = match self.chain.line() {
            // Before the first report depth only chooses a starting point.
            Line::Final => self
                .chain
                .finality(tips)
                .await?
                .unwrap_or_else(|| tips.confirmed(confirmations)),
            line @ Line::Depth(depth) if !self.settles => {
                let earliest = line.at(tips, confirmations);
                ensure!(
                    requested_from >= earliest,
                    InvalidArgument,
                    reason = "invalid_start",
                    "start {requested_from} is more than this network's max_depth \
                         of {depth} positions below the tip: start at {earliest} or later"
                );
                requested_from
            }
            line => line.at(tips, confirmations).saturating_sub(1),
        };
        Ok(WalletIndex {
            address: self.address.clone(),
            asset: self.asset.clone(),
            requested_from,
            birthday,
            progress: Progress::default(),
        })
    }
}

/// Where wallet indexes are kept.
#[async_trait::async_trait]
pub trait WalletIndexStore: Send + Sync {
    /// Keeps the index `index` becomes; one already kept keeps its birthday
    /// and progress.
    ///
    /// # Errors
    ///
    /// When the chain refuses the target, or the store cannot write.
    async fn insert(&self, index: &dyn IntoIndex<WalletIndex>) -> Result<()>;

    /// Every index of `network`, whatever its state.
    ///
    /// # Errors
    ///
    /// When the store cannot read.
    async fn find_all(&self, network: &Network) -> Result<Vec<WalletIndex>>;

    /// The lowest [`Indexed::next`] of `network`'s [`IndexState::Indexing`]
    /// indexes at or above `from` and at or below `through`; with `None`,
    /// at or above `from`. `None` when no index qualifies. By default
    /// from [`Self::find_all`].
    ///
    /// # Errors
    ///
    /// When the store cannot read.
    async fn find_next(
        &self,
        network: &Network,
        from: u64,
        through: Option<u64>,
    ) -> Result<Option<u64>> {
        Ok(lowest_next(&self.find_all(network).await?, from, through))
    }

    /// `network`'s [`IndexState::Indexing`] indexes whose [`Indexed::next`]
    /// is below `below`, furthest behind first, at most `limit`. By default
    /// from [`Self::find_all`].
    ///
    /// # Errors
    ///
    /// When the store cannot read.
    async fn find_behind(
        &self,
        network: &Network,
        below: u64,
        limit: usize,
    ) -> Result<Vec<WalletIndex>> {
        Ok(behind(self.find_all(network).await?, below, limit))
    }

    /// Moves the birthday of `index` to `start`, only while it has not
    /// started (`indexed_at` unset); its `requested_from` stays.
    ///
    /// # Errors
    ///
    /// When the store cannot write.
    async fn move_start(&self, index: &WalletIndex, start: u64) -> Result<()>;

    /// Sets the state of `index`, and its reason (`None` clears it).
    ///
    /// # Errors
    ///
    /// When the store cannot write.
    async fn set_state(
        &self,
        index: &WalletIndex,
        state: IndexState,
        reason: Option<&str>,
    ) -> Result<()>;

    /// Settles `index` at `holding`, what the chain says it holds at a
    /// final position `S` (`holding.position`), in one write, no block
    /// kept: at `S`, an `adjustment` of `holding.amount` less the index's
    /// total (its live legs, none above `S`), none when that is zero; the
    /// index continuing from `S + 1`. Its pending sends stay:
    /// each one's transaction index settles itself. `false`: `S` already
    /// holds its adjustment; nothing written; try again later.
    ///
    /// # Errors
    ///
    /// When the store cannot read or write.
    async fn settle(&self, index: &WalletIndex, holding: &Holding) -> Result<bool>;

    /// Restarts `index` at `birthday`, the jump line it fell below, in one
    /// write: its birthday there, `indexed_at` unset, indexing; its
    /// `requested_from` and legs stay. Its pending sends are forgotten: one
    /// mined below `birthday` is never read. A store keeping coins archives
    /// those `index` still shows unspent and writes them off on its
    /// `indexed_at`.
    ///
    /// # Errors
    ///
    /// When the store cannot write.
    async fn restart(&self, index: &WalletIndex, birthday: u64) -> Result<()>;
}

/// The wallet indexes of one network, as one part of its
/// [`Indexer`](crate::Indexer): their gaps below the line closed by the
/// chain's balance ([`Balances`]: a settle) or, without one, by a jump.
pub struct WalletIndexer {
    store: Arc<dyn WalletIndexStore>,
    chain: Arc<dyn Chained>,
    balances: Option<Arc<dyn Balances>>,
}

impl WalletIndexer {
    /// The indexes of `store` on `chain`, settled through `balances` when
    /// the chain reads them.
    #[must_use]
    pub fn new(
        store: Arc<dyn WalletIndexStore>,
        chain: Arc<dyn Chained>,
        balances: Option<Arc<dyn Balances>>,
    ) -> Self {
        Self {
            store,
            chain,
            balances,
        }
    }

    /// Closes `index`'s gap. With balances, settles it at a final block at
    /// or above `at`: reads its balance there (`S`) and, once the chain
    /// answers, writes it ([`WalletIndexStore::settle`]); it reads on from
    /// `S + 1`. Not answerable yet: it stays as it is for the next step.
    /// Without (Bitcoin), restarts it at `line`
    /// ([`WalletIndexStore::restart`]): the gap below is never read.
    async fn close_one(&self, index: &WalletIndex, line: u64, at: u64) -> Result<()> {
        let Some(balances) = &self.balances else {
            return self.store.restart(index, line).await;
        };
        let read = balances.balance(&index.address, &index.asset, at);
        let Some(holding) = read.await? else {
            return Ok(());
        };
        self.store.settle(index, &holding).await?;
        Ok(())
    }
}

impl Networked for WalletIndexer {
    fn network(&self) -> &Network {
        self.chain.network()
    }
}

#[async_trait::async_trait]
impl Indexes for WalletIndexer {
    async fn next(&self, from: u64, through: Option<u64>) -> Result<Option<u64>> {
        self.store.find_next(self.network(), from, through).await
    }

    /// Closes the gaps of at most a few indexes whose next block is below
    /// `line` (`close_one`), at `confirmed`, the confirmed position;
    /// one failing does not stop the others, and the first failure, naming
    /// its index, is the answer. Each runs in an `index.close` span
    /// (`wallet asset`).
    async fn close(&self, line: u64, confirmed: u64) -> Result<()> {
        let behind = self.store.find_behind(self.network(), line, CLOSES);
        let mut failed = None;
        for index in &behind.await? {
            let (address, asset) = (&index.address.value, &index.asset.id);
            let span = tracing::info_span!("index.close", wallet = %address, asset = %asset);
            let closed = self.close_one(index, line, confirmed).instrument(span);
            if let Err(error) = closed.await {
                failed.get_or_insert(error.context(format!("wallet index {address} {asset}")));
            }
        }
        failed.map_or(Ok(()), Err)
    }

    async fn skip(&self, below: u64, start: u64) -> Result<Skipped> {
        let mut skipped = Skipped::default();
        let behind = self.store.find_behind(self.network(), below, usize::MAX);
        for index in &behind.await? {
            let Some(position) = index.next() else {
                continue;
            };
            if index.progress.indexed_at.is_none() {
                self.store.move_start(index, start).await?;
                skipped.moved = true;
            } else {
                let reason = NotServed { position }.to_string();
                let state = IndexState::NoData;
                self.store.set_state(index, state, Some(&reason)).await?;
                skipped.stopped = true;
            }
        }
        Ok(skipped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Chain,
        testing::{Served, fixtures},
    };

    /// What alice's native index from `start` becomes on a chain with
    /// `line`, settling or not.
    async fn index(line: Line, settles: bool, start: Birthday) -> Result<WalletIndex> {
        let network = Network::new(Chain::from_static("test"), "lined");
        let (address, asset) = (
            Address::new(network.clone(), "alice"),
            Asset::native(network.clone()),
        );
        // At tip 100, confirmed through 90.
        let chain =
            Served::new(vec![fixtures::block(&network, 100, 0, vec![])], 10).with_line(line);
        let target = WalletIndexTarget::new(Arc::new(chain), address, asset);
        target
            .with_birthday(start)
            .with_settle(settles)
            .index()
            .await
    }

    #[tokio::test]
    async fn a_start_older_than_the_depth_line_is_refused() {
        let error = index(Line::Depth(30), false, Birthday::At(69))
            .await
            .unwrap_err();
        assert_eq!(error.reason.as_deref(), Some("invalid_start"));
        assert!(error.message.contains("start at 70"), "{error}");
        for (start, from) in [(Birthday::At(70), 70), (Birthday::Fresh, 100)] {
            let index = index(Line::Depth(30), false, start).await.unwrap();
            assert_eq!((index.requested_from, index.birthday), (from, from));
            assert_eq!(index.progress, Progress::default());
        }
    }

    #[tokio::test]
    async fn a_start_above_the_tip_is_refused() {
        for (line, settles) in [
            (Line::Depth(30), false),
            (Line::Final, false),
            (Line::Depth(30), true),
        ] {
            for start in [101, u64::MAX] {
                let error = index(line, settles, Birthday::At(start)).await.unwrap_err();
                assert_eq!(error.reason.as_deref(), Some("invalid_start"), "{error}");
            }
            assert!(index(line, settles, Birthday::At(100)).await.is_ok());
        }
    }

    #[tokio::test]
    async fn a_final_line_starts_at_the_final_block_whatever_the_start() {
        for (start, from) in [(Birthday::At(2), 2), (Birthday::Fresh, 100)] {
            let index = index(Line::Final, false, start).await.unwrap();
            assert_eq!((index.requested_from, index.birthday), (from, 90));
        }
    }

    #[tokio::test]
    async fn a_settling_depth_line_starts_below_the_line_whatever_the_start() {
        for (start, from) in [(Birthday::At(2), 2), (Birthday::Fresh, 100)] {
            let index = index(Line::Depth(30), true, start).await.unwrap();
            assert_eq!((index.requested_from, index.birthday), (from, 69));
        }
    }
}
