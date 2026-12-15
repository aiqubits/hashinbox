//! `leg`: the kept legs of transactions (no block while pending), the kept rewards of
//! blocks, and the adjustments of indexes (design 083; no block, a position,
//! design 087); a `Received` leg with a coin is a UTXO, spent while a `Spent` leg
//! in a block names it, never spendable once archived (a jump wrote it
//! off). A mined leg is its wallet index's and carries
//! the index's running balance (`total`, design 072) and what the chain
//! showed it receive and send so far, in (`position`, `seq`) order.

use error::Wrap as _;
use std::collections::{BTreeMap, BTreeSet};

use base::{Address, Addressed as _, Asset, Coin, Decimal, Input, Network, Networked, Reward};
use diesel::{
    prelude::*,
    sql_types::{BigInt, Text},
};
use error::Context as _;

use super::{
    Id, IdError, Json, NetworkAsset, block::BlockId, int,
    market_candle_1h::MarketCandles1hExchangeAssetMapCached, schema::leg,
    transaction::TransactionId, uint, wallet_index::WalletIndexId,
};

/// A leg's id: under its transaction, `{transaction}.{index}`; a block
/// reward, `{block}.reward.{index}`; an adjustment,
/// `{wallet_index_id}.adjustment.{position}.{index}`.
pub(crate) enum LegId<'a> {
    /// Leg `index` of transaction id `.0`.
    Transaction(&'a str, u32),
    /// Reward `index` of block id `.0`.
    Reward(&'a str, i64),
    /// Adjustment `index` of wallet index id `.0` at position `.1`.
    Adjustment(&'a str, i64, i64),
}

impl LegId<'_> {
    /// The row id.
    ///
    /// # Errors
    ///
    /// When a part holds a dot.
    pub(crate) fn id(&self) -> Result<Id, IdError> {
        match self {
            Self::Transaction(transaction, index) => Id::child(transaction, &[&index.to_string()]),
            Self::Reward(block, index) => Id::child(block, &["reward", &index.to_string()]),
            Self::Adjustment(index, position, leg) => Id::child(
                index,
                &["adjustment", &position.to_string(), &leg.to_string()],
            ),
        }
    }
}

/// The `kind` of a reward row.
const REWARD: i32 = 5;
/// The `kind` of an adjustment row (design 083 §7).
pub(crate) const ADJUSTMENT: i32 = 6;

/// One `leg` row: a transaction's leg, a block's reward, or an index's
/// adjustment; the API shows it as is.
#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    Queryable,
    Selectable,
    Insertable,
    serde::Serialize,
    serde::Deserialize,
    utoipa::ToSchema,
)]
#[diesel(table_name = leg, check_for_backend(dsql::Backend))]
pub(crate) struct Leg {
    pub(crate) id: String,
    /// Its block; null while pending, and for an adjustment.
    #[schema(value_type = Option<String>)]
    pub(crate) block: Option<BlockId>,
    /// Its transaction; null for a reward or an adjustment.
    #[schema(value_type = Option<String>)]
    pub(crate) transaction: Option<TransactionId>,
    pub(crate) leg_index: i64,
    /// 0 received, 1 spent, 2 burned, 3 minted, 4 fee, 5 reward, 6
    /// adjustment (signed; leg 0: what the chain's balance read corrects the
    /// index's total by, at the position it was read at; leg 1: the coins a
    /// jump archived).
    pub(crate) kind: i32,
    pub(crate) address: String,
    pub(crate) asset: String,
    /// Exact atomic decimal text; signed for a reward or an adjustment.
    #[schema(value_type = String)]
    pub(crate) amount: Decimal,
    pub(crate) coin_txid: Option<String>,
    pub(crate) coin_index: Option<i64>,
    /// The wallet index it is kept for: its address's index in its asset.
    #[schema(value_type = String)]
    pub(crate) wallet_index_id: WalletIndexId,
    /// Its block's position, or an adjustment's own; `None` while pending.
    pub(crate) position: Option<i64>,
    /// Its index's leg sequence: 1 + the highest the index has kept,
    /// unique per index; `None` while pending.
    pub(crate) seq: Option<i64>,
    /// Its index's balance right after it; `None` while pending.
    #[schema(value_type = Option<String>)]
    pub(crate) total: Option<Decimal>,
    /// What its index has received (received, minted, reward) through it;
    /// `None` while pending. No adjustment counts.
    #[schema(value_type = Option<String>)]
    pub(crate) total_received: Option<Decimal>,
    /// What its index has sent (spent, burned, fee) through it; `None` while
    /// pending. `total` is `total_received - total_sent` plus its index's
    /// adjustments so far.
    #[schema(value_type = Option<String>)]
    pub(crate) total_sent: Option<Decimal>,
    /// A received coin a jump wrote off: that jump's position; never
    /// spendable again. Null otherwise.
    pub(crate) archived_at: Option<i64>,
    /// Its value in USD, exact decimal, signed as it adds to the balance
    /// (negative for a spent, burned or fee leg): `amount` in display units
    /// times its asset's USD price at its hour (its block's
    /// time, else when its transaction was recorded) when it was mined;
    /// null when there was none, while pending, and for an adjustment.
    /// Never filled later.
    #[schema(value_type = Option<String>, required)]
    pub(crate) amount_usd: Option<Decimal>,
    /// `total_received` in USD: each received leg's `amount_usd` (null: 0)
    /// added; `None` while pending.
    #[schema(value_type = Option<String>, required)]
    pub(crate) total_received_usd: Option<Decimal>,
    /// `total_sent` in USD: each sent leg's `amount_usd` (null: 0) added;
    /// `None` while pending.
    #[schema(value_type = Option<String>, required)]
    pub(crate) total_sent_usd: Option<Decimal>,
}

/// Legs parsed from a JSON column (an array SQLite built).
impl From<Json<Vec<Leg>>> for Vec<Leg> {
    fn from(Json(legs): Json<Vec<Leg>>) -> Self {
        legs
    }
}

/// Leg `index` of transaction `transaction`, pending: id
/// `"{transaction}.{index}"`, no block, position, seq or total ([`Block`]
/// mines it, [`db::append`] numbers it).
///
/// [`Block`]: super::Block
impl TryFrom<(&TransactionId, u32, &base::Leg)> for Leg {
    type Error = error::Error;

    fn try_from(
        (transaction, index, leg): (&TransactionId, u32, &base::Leg),
    ) -> error::Result<Self> {
        let (kind, coin) = match leg {
            base::Leg::Received { coin, .. } => (0, coin.as_ref()),
            base::Leg::Spent { coin, .. } => (1, coin.as_ref()),
            base::Leg::Burned { .. } => (2, None),
            base::Leg::Minted { .. } => (3, None),
            base::Leg::Fee { .. } => (4, None),
        };
        Ok(Self {
            id: LegId::Transaction(transaction.as_ref(), index).id()?.into(),
            block: None,
            transaction: Some(transaction.clone()),
            leg_index: i64::from(index),
            kind,
            address: leg.address().value.clone(),
            asset: leg.asset().id.clone(),
            amount: leg.amount().clone(),
            coin_txid: coin.map(|coin| coin.transaction.id.clone()),
            coin_index: coin.map(|coin| i64::from(coin.index)),
            wallet_index_id: WalletIndexId::of(leg.address(), leg.asset())?,
            position: None,
            seq: None,
            total: None,
            total_received: None,
            total_sent: None,
            archived_at: None,
            amount_usd: None,
            total_received_usd: None,
            total_sent_usd: None,
        })
    }
}

/// `reward` of block `block`: id `"{block}.reward.{index}"`, no position,
/// seq or total yet.
impl TryFrom<(&BlockId, &Reward)> for Leg {
    type Error = error::Error;

    fn try_from((block, reward): (&BlockId, &Reward)) -> error::Result<Self> {
        let index = int(reward.index)?;
        Ok(Self {
            id: LegId::Reward(block.as_ref(), index).id()?.into(),
            block: Some(block.clone()),
            transaction: None,
            leg_index: index,
            kind: REWARD,
            address: reward.address.value.clone(),
            asset: reward.asset.id.clone(),
            amount: reward.amount.clone(),
            coin_txid: None,
            coin_index: None,
            wallet_index_id: WalletIndexId::of(&reward.address, &reward.asset)?,
            position: None,
            seq: None,
            total: None,
            total_received: None,
            total_sent: None,
            archived_at: None,
            amount_usd: None,
            total_received_usd: None,
            total_sent_usd: None,
        })
    }
}

impl Networked for Leg {
    fn network(&self) -> &Network {
        self.wallet_index_id.network()
    }
}

/// Where an index's legs continue from (`db::find_running`): its highest
/// seq ever kept, and its last mined leg's total, received and sent, in
/// units and in USD.
pub(crate) struct Running {
    pub(crate) seq: i64,
    pub(crate) total: Decimal,
    pub(crate) received: Decimal,
    pub(crate) sent: Decimal,
    pub(crate) received_usd: Decimal,
    pub(crate) sent_usd: Decimal,
}

/// Fractional digits a USD value keeps, cut toward zero.
const USD_DIGITS: u32 = 8;

impl Leg {
    /// Adjustment `leg_index` (0: a settle, 1: a write-off) of index
    /// `index` at `position`, no block: `amount`, signed; numbered by
    /// [`Self::follow`].
    ///
    /// # Errors
    ///
    /// When a part of its id holds a dot.
    pub(crate) fn adjustment(
        position: i64,
        index: &WalletIndexId,
        leg_index: i64,
        amount: &Decimal,
    ) -> Result<Self, IdError> {
        Ok(Self {
            id: LegId::Adjustment(index.as_ref(), position, leg_index)
                .id()?
                .into(),
            block: None,
            transaction: None,
            leg_index,
            kind: ADJUSTMENT,
            address: index.address().value.clone(),
            asset: index.asset.clone(),
            amount: amount.clone(),
            coin_txid: None,
            coin_index: None,
            wallet_index_id: index.clone(),
            position: Some(position),
            seq: None,
            total: None,
            total_received: None,
            total_sent: None,
            archived_at: None,
            amount_usd: None,
            total_received_usd: None,
            total_sent_usd: None,
        })
    }

    /// Numbers it after `running`, its index's highest seq and totals so
    /// far (`db::find_running`), and moves them on to it: it takes the
    /// next seq and adds its signed amount to the total; a received,
    /// minted or reward leg counts as received, a spent, burned or fee leg
    /// as sent, an adjustment as neither. Its `amount_usd` ([`Self::price`])
    /// counts in the USD totals the same way; null counts 0.
    ///
    /// # Errors
    ///
    /// When its kind does not decode.
    pub(crate) fn follow(&mut self, running: &mut Running) -> error::Result<()> {
        let signed = self.signed()?;
        let counted = self.amount_usd.clone().unwrap_or_else(Decimal::zero);
        running.total += &signed;
        match self.kind {
            ADJUSTMENT => {}
            0 | 3 | REWARD => {
                running.received += signed;
                running.received_usd += counted;
            }
            _ => {
                running.sent -= signed;
                running.sent_usd -= counted;
            }
        }
        running.seq += 1;
        self.seq = Some(running.seq);
        self.total = Some(running.total.clone());
        self.total_received = Some(running.received.clone());
        self.total_sent = Some(running.sent.clone());
        self.total_received_usd = Some(running.received_usd.clone());
        self.total_sent_usd = Some(running.sent_usd.clone());
        Ok(())
    }

    /// Values it at `usd`, the USD price of one display unit of `asset`
    /// (its own): `amount_usd` is its signed amount in USD, cut toward
    /// zero to [`USD_DIGITS`] digits.
    ///
    /// # Errors
    ///
    /// When its kind does not decode.
    pub(crate) fn price(&mut self, asset: &NetworkAsset, usd: &Decimal) -> error::Result<()> {
        let unit =
            (0..asset.decimals).fold(Decimal::from(1_u64), |unit, _| unit * Decimal::from(10_u64));
        let value = (self.signed()? * usd.clone()).checked_div(&unit);
        let value = value.unwrap_or_else(Decimal::zero).truncate(USD_DIGITS);
        self.amount_usd = Some(value);
        Ok(())
    }

    /// What it adds to its address's balance: [`base::Leg::signed`]'s rule,
    /// and a reward's or an adjustment's own sign.
    ///
    /// # Errors
    ///
    /// When the stored kind does not decode.
    pub(crate) fn signed(&self) -> error::Result<Decimal> {
        let amount = self.amount.clone();
        Ok(match self.kind {
            0 | 3 | REWARD | ADJUSTMENT => amount,
            1 | 2 | 4 => Decimal::zero() - amount,
            _ => error::bail!(Internal, "a stored leg kind is unknown"),
        })
    }
}

impl Leg {
    /// The transaction leg this row was written from.
    ///
    /// # Errors
    ///
    /// When a stored value does not decode, or it is a reward or an
    /// adjustment.
    pub(crate) fn leg(self) -> error::Result<base::Leg> {
        let network = self.wallet_index_id.network();
        let address = Address::new(network.clone(), self.address);
        let asset = Asset {
            network: network.clone(),
            id: self.asset,
        };
        let amount = self.amount;
        let coin = match (self.coin_txid, self.coin_index) {
            (Some(txid), Some(index)) => Some(Coin {
                transaction: base::TransactionId::new(network.clone(), txid),
                index: u32::try_from(uint(index)?)
                    .wrap(error::Kind::Internal)
                    .context("a stored coin index is out of range")?,
            }),
            _ => None,
        };
        Ok(match self.kind {
            0 => base::Leg::Received {
                address,
                asset,
                amount,
                coin,
            },
            1 => base::Leg::Spent {
                address,
                asset,
                amount,
                coin,
            },
            2 => base::Leg::Burned {
                address,
                asset,
                amount,
            },
            3 => base::Leg::Minted {
                address,
                asset,
                amount,
            },
            4 => base::Leg::Fee {
                address,
                asset,
                amount,
            },
            _ => error::bail!(Internal, "a stored leg kind is not a transaction leg"),
        })
    }
}

collection! {
    /// Legs of one position, in their order there: a block's (each
    /// transaction's in order, then its rewards; 072's order) or an
    /// adjustment.
    Legs(Leg)
}

impl Leg {
    /// Its kind's name: `received`, `spent`, `burned`, `minted`, `fee`,
    /// `reward` or `adjustment`.
    pub(crate) const fn kind_name(&self) -> &'static str {
        match self.kind {
            0 => "received",
            1 => "spent",
            2 => "burned",
            3 => "minted",
            4 => "fee",
            REWARD => "reward",
            ADJUSTMENT => "adjustment",
            _ => "unknown",
        }
    }
}

impl Legs {
    /// Values each at its asset's latest price in `candles`, its asset
    /// (ticker, decimals) found in `assets` (its network's); a leg of an
    /// asset not there or with no price stays unvalued.
    ///
    /// # Errors
    ///
    /// When a kind does not decode.
    pub(crate) fn price(
        &mut self,
        assets: &[NetworkAsset],
        candles: &MarketCandles1hExchangeAssetMapCached,
    ) -> error::Result<()> {
        for leg in &mut self.0 {
            let Some(asset) = assets.iter().find(|asset| asset.asset == leg.asset) else {
                continue;
            };
            let Some(usd) = candles.close(&asset.ticker) else {
                continue;
            };
            leg.price(asset, &usd)?;
        }
        Ok(())
    }

    /// The wallet indexes (ids) they are of.
    pub(crate) fn indexes(&self) -> BTreeSet<String> {
        self.0
            .iter()
            .map(|leg| leg.wallet_index_id.clone().into())
            .collect()
    }
}

/// A page key: (block position, seq), written `"{position}:{seq}"`.
pub(crate) type Key = (i64, i64);

/// Its place in its index's legs, a null as `0`.
impl dsql::Keyed for Leg {
    type Key = Key;

    fn key(&self) -> Key {
        (self.position.unwrap_or(0), self.seq.unwrap_or(0))
    }
}

/// A mined leg with its transaction's txid and state (null for a reward or
/// an adjustment) and its block's time: a row of [`db::find_page`].
#[derive(Queryable, serde::Serialize, utoipa::ToSchema)]
pub(crate) struct Movement {
    #[serde(flatten)]
    pub(crate) leg: Leg,
    pub(crate) txid: Option<String>,
    /// 0 pending, 1 succeeded, 2 reverted.
    pub(crate) state: Option<i32>,
    /// Its block's time, Unix seconds, when the node reported one.
    #[schema(required)]
    pub(crate) timestamp: Option<i64>,
}

/// Its leg's key.
impl dsql::Keyed for Movement {
    type Key = Key;

    fn key(&self) -> Key {
        dsql::Keyed::key(&self.leg)
    }
}

/// The `leg` table's statements.
pub(crate) mod db {
    #[allow(clippy::wildcard_imports, reason = "the model file's own items")]
    use super::*;
    use dsql::{Conn, InsertAll as _, Page, prelude::RunQueryDsl};

    /// The legs of `network`'s wallet indexes at or above `from`. An index
    /// id starts `{chain}.{network}.` and holds no other dot there: those
    /// of `network` sort between that and the same with `/`, the character
    /// after `.` (one seek of `leg_wallet_index`).
    macro_rules! of_network_from {
        ($network:expr, $from:expr) => {{
            let of = format!("{}.{}", $network.chain, $network.name);
            leg::table
                .filter(leg::wallet_index_id.gt(format!("{of}.")))
                .filter(leg::wallet_index_id.lt(format!("{of}/")))
                .filter(leg::position.ge($from))
        }};
    }

    /// At most `page.limit` mined legs of wallet index `index` below
    /// (position, seq) `page.after` when given, latest first, each with its
    /// transaction's txid and state.
    pub(crate) async fn find_page(
        conn: &mut Conn,
        index: impl AsRef<str>,
        page: Page<Key>,
    ) -> QueryResult<Vec<Movement>> {
        // At most `?4` mined legs of wallet index `?1` below (position
        // `?2`, seq `?3`) (`?2` NULL: from the latest), latest first: by
        // (position, seq), the legs' order, as an adjustment takes the next
        // seq at a lower position; a reward or an adjustment has no
        // transaction, an adjustment no block.
        use crate::models::schema::{block, transactions};

        let mut query = leg::table
            .left_join(block::table.on(block::id.nullable().eq(leg::block)))
            .left_join(transactions::table.on(transactions::id.nullable().eq(leg::transaction)))
            .filter(leg::wallet_index_id.eq(index.as_ref()))
            .filter(leg::position.is_not_null())
            .order((leg::position.desc(), leg::seq.desc()))
            .limit(page.limit)
            .select((
                Leg::as_select(),
                transactions::txid.nullable(),
                transactions::state.nullable(),
                block::timestamp.nullable(),
            ))
            .into_boxed();
        if let Some((position, seq)) = page.after {
            // (position, seq) < the key; both columns nullable.
            let below = leg::position.eq(position).and(leg::seq.lt(seq));
            query = query.filter(leg::position.lt(position).or(below));
        }
        query.load(conn).await
    }

    /// Where each of wallet indexes `indexes` continues from at
    /// `position`: its highest seq ever kept and its totals there, by id.
    ///
    /// # Errors
    ///
    /// When the read fails or a stored total does not decode.
    async fn find_running(
        conn: &mut Conn,
        indexes: &BTreeSet<String>,
        position: i64,
    ) -> error::Result<BTreeMap<String, Running>> {
        #[derive(QueryableByName)]
        struct Row {
            #[diesel(sql_type = Text)]
            id: String,
            #[diesel(sql_type = BigInt)]
            seq: i64,
            #[diesel(sql_type = dsql::sql_types::Amount)]
            total: Decimal,
            #[diesel(sql_type = dsql::sql_types::Amount)]
            total_received: Decimal,
            #[diesel(sql_type = dsql::sql_types::Amount)]
            total_sent: Decimal,
            #[diesel(sql_type = dsql::sql_types::Amount)]
            total_received_usd: Decimal,
            #[diesel(sql_type = dsql::sql_types::Amount)]
            total_sent_usd: Decimal,
        }
        // Where each wallet index of `?1` (a JSON list of ids) continues from
        // at position `?2`: the highest seq it has ever kept (0: none) and the
        // totals of its last mined leg (or adjustment) at or below `?2`
        // (`last`; '0': none, or USD totals of a leg kept before they were).
        let rows: Vec<Row> = diesel::sql_query(dsql::choose!(
            [sqlite] => "
            SELECT
                i.value AS id,
                (
                    SELECT COALESCE(MAX(seq), 0)
                    FROM leg
                    WHERE wallet_index_id = i.value
                ) AS seq,
                COALESCE(last.total, '0') AS total,
                COALESCE(last.total_received, '0') AS total_received,
                COALESCE(last.total_sent, '0') AS total_sent,
                COALESCE(last.total_received_usd, '0') AS total_received_usd,
                COALESCE(last.total_sent_usd, '0') AS total_sent_usd
            FROM json_each(?1) i
            LEFT JOIN leg last ON last.id = (
                SELECT l.id
                FROM leg l
                WHERE l.wallet_index_id = i.value
                  AND l.position <= ?2
                ORDER BY l.position DESC, l.seq DESC
                LIMIT 1
            )",
            [pg] => "
            SELECT
                i.value AS id,
                (
                    SELECT COALESCE(MAX(seq), 0)
                    FROM leg
                    WHERE wallet_index_id = i.value
                ) AS seq,
                COALESCE(last.total, 0) AS total,
                COALESCE(last.total_received, 0) AS total_received,
                COALESCE(last.total_sent, 0) AS total_sent,
                COALESCE(last.total_received_usd, 0) AS total_received_usd,
                COALESCE(last.total_sent_usd, 0) AS total_sent_usd
            FROM json_array_elements_text($1::json) AS i (value)
            LEFT JOIN leg last ON last.id = (
                SELECT l.id
                FROM leg l
                WHERE l.wallet_index_id = i.value
                  AND l.position <= $2
                ORDER BY l.position DESC, l.seq DESC NULLS LAST
                LIMIT 1
            )",
        ))
        .bind::<Text, _>(serde_json::to_string(indexes).wrap(error::Kind::Internal)?)
        .bind::<BigInt, _>(position)
        .load(conn)
        .await?;
        Ok(rows
            .into_iter()
            .map(|row| {
                let running = Running {
                    seq: row.seq,
                    total: row.total,
                    received: row.total_received,
                    sent: row.total_sent,
                    received_usd: row.total_received_usd,
                    sent_usd: row.total_sent_usd,
                };
                (row.id, running)
            })
            .collect())
    }

    /// Appends `legs`, all at `position`, to their indexes' legs: each
    /// index's seq and totals there are read once, and each leg, in order,
    /// takes the next of its index ([`Leg::follow`]); a spend of a coin the
    /// index archived (or never saw) subtracts as any other. Then inserts
    /// them, in one statement. The read and the insert in one transaction
    /// (the caller's, when in one).
    ///
    /// # Errors
    ///
    /// When a read or the write fails (a seq an index holds), or a stored
    /// value does not decode.
    pub(crate) async fn append(
        conn: &mut Conn,
        legs: &mut Legs,
        position: i64,
    ) -> error::Result<()> {
        dsql::begin(conn, async |tx| {
            let indexes = legs.indexes();
            let mut running = find_running(tx, &indexes, position).await?;
            for leg in &mut legs.0 {
                let totals = running
                    .get_mut(leg.wallet_index_id.as_ref())
                    .context("a leg's index was not read")?;
                leg.follow(totals)?;
            }
            insert(tx, legs.to_vec()).await?;
            Ok(())
        })
        .await
    }

    /// Index `index`'s balance at `position`: the total of its last mined
    /// leg (or adjustment) at or below it; 0: none.
    ///
    /// # Errors
    ///
    /// When the read fails or a stored total does not decode.
    pub(crate) async fn get_total(
        conn: &mut Conn,
        index: &WalletIndexId,
        position: i64,
    ) -> error::Result<Decimal> {
        let indexes = BTreeSet::from([String::from(index.clone())]);
        find_running(conn, &indexes, position)
            .await?
            .remove(index.as_ref())
            .map(|running| running.total)
            .context("the index's totals were not read")
    }

    /// Deletes the legs of block `block` at `position` kept for wallet
    /// indexes `indexes` (a block kept again writes them again). The
    /// position lets `leg_wallet_index` seek to the block's legs instead of
    /// reading every leg of each index.
    pub(crate) async fn delete_in(
        conn: &mut Conn,
        block: impl AsRef<str>,
        position: i64,
        indexes: &BTreeSet<String>,
    ) -> QueryResult<usize> {
        diesel::delete(
            leg::table
                .filter(leg::wallet_index_id.eq_any(indexes))
                .filter(leg::position.eq(position))
                .filter(leg::block.eq(block.as_ref())),
        )
        .execute(conn)
        .await
    }

    /// Deletes the mined legs of wallet index `index` above `position`;
    /// its pending legs stay. How many.
    pub(crate) async fn delete_above(
        conn: &mut Conn,
        index: impl AsRef<str>,
        position: i64,
    ) -> QueryResult<usize> {
        diesel::delete(
            leg::table
                .filter(leg::wallet_index_id.eq(index.as_ref()))
                .filter(leg::position.gt(position)),
        )
        .execute(conn)
        .await
    }

    /// Archives at `at`, a jump's position, every coin wallet index `index`
    /// still shows unspent: its received legs with a coin in a block below
    /// `at` (one at or above is read again), not archived, that none of its
    /// spent legs in a block names.
    /// What they add up to; `None`: there was none.
    ///
    /// # Errors
    ///
    /// When the write fails or a stored amount does not decode.
    pub(crate) async fn archive(
        conn: &mut Conn,
        index: impl AsRef<str>,
        at: i64,
    ) -> error::Result<Option<Decimal>> {
        // A mined spent leg of the same index naming the coin.
        let s = diesel::alias!(leg as s);
        let spent = s
            .filter(s.field(leg::wallet_index_id).eq(leg::wallet_index_id))
            .filter(s.field(leg::kind).eq(1))
            .filter(s.field(leg::coin_txid).eq(leg::coin_txid))
            .filter(s.field(leg::coin_index).eq(leg::coin_index))
            .filter(s.field(leg::block).is_not_null());
        let amounts: Vec<Decimal> = diesel::update(
            leg::table
                .filter(leg::wallet_index_id.eq(index.as_ref()))
                .filter(leg::kind.eq(0))
                .filter(leg::coin_txid.is_not_null())
                .filter(leg::archived_at.is_null())
                .filter(leg::block.is_not_null())
                .filter(leg::position.lt(at))
                .filter(diesel::dsl::not(diesel::dsl::exists(spent))),
        )
        .set(leg::archived_at.eq(at))
        .returning(leg::amount)
        .load(conn)
        .await?;
        Ok((!amounts.is_empty()).then(|| Decimal::total(&amounts)))
    }

    /// Deletes the legs of `kind` of `network`'s wallet indexes at or above
    /// `from` (a reorg's: [`ADJUSTMENT`], which hold no block to go with).
    pub(crate) async fn delete_kind_from(
        conn: &mut Conn,
        network: &Network,
        from: i64,
        kind: i32,
    ) -> QueryResult<usize> {
        diesel::delete(of_network_from!(network, from).filter(leg::kind.eq(kind)))
            .execute(conn)
            .await
    }

    /// Sets the transaction legs of `network`'s wallet indexes at or above
    /// `from` pending (no block, position, seq or totals): a reorg's, once
    /// only this server's sends' are left there. Rewards keep their block
    /// and go with it. How many.
    pub(crate) async fn update_pending_from(
        conn: &mut Conn,
        network: &Network,
        from: i64,
    ) -> QueryResult<usize> {
        diesel::update(of_network_from!(network, from).filter(leg::transaction.is_not_null()))
            .set((
                leg::block.eq(None::<String>),
                leg::position.eq(None::<i64>),
                leg::seq.eq(None::<i64>),
                leg::total.eq(None::<Decimal>),
                leg::total_received.eq(None::<Decimal>),
                leg::total_sent.eq(None::<Decimal>),
                leg::total_received_usd.eq(None::<Decimal>),
                leg::total_sent_usd.eq(None::<Decimal>),
            ))
            .execute(conn)
            .await
    }

    /// The position of the last mined leg (or adjustment) of wallet index
    /// `index` below `below`, if any.
    pub(crate) async fn get_last_position(
        conn: &mut Conn,
        index: impl AsRef<str>,
        below: i64,
    ) -> QueryResult<Option<i64>> {
        leg::table
            .filter(leg::wallet_index_id.eq(index.as_ref()))
            .filter(leg::position.lt(below))
            .select(diesel::dsl::max(leg::position))
            .first(conn)
            .await
    }

    /// Whether leg `id` is kept.
    pub(crate) async fn is_kept(conn: &mut Conn, id: &str) -> QueryResult<bool> {
        diesel::select(diesel::dsl::exists(leg::table.find(id)))
            .get_result(conn)
            .await
    }

    /// Keeps `rows`, in one statement.
    pub(crate) async fn insert(conn: &mut Conn, rows: Vec<Leg>) -> QueryResult<usize> {
        leg::table.insert_all(conn, rows).await
    }

    /// Deletes the legs of transaction `transaction` of any block but
    /// `block`, or none (pending): it is mined in `block` now.
    pub(crate) async fn delete_moved(
        conn: &mut Conn,
        block: impl AsRef<str>,
        transaction: impl AsRef<str>,
    ) -> QueryResult<usize> {
        diesel::delete(
            leg::table
                .filter(leg::transaction.eq(transaction.as_ref()))
                .filter(leg::block.is_null().or(leg::block.ne(block.as_ref()))),
        )
        .execute(conn)
        .await
    }

    /// How many legs (movements and rewards) every network keeps.
    pub(crate) async fn count(conn: &mut Conn) -> QueryResult<i64> {
        leg::table.count().get_result(conn).await
    }

    /// Every unspent coin of `addresses` (all of `network`), as inputs, in
    /// chain order; an archived one is not.
    ///
    /// # Errors
    ///
    /// When the read fails or a stored value does not decode.
    pub(crate) async fn find_unspent(
        conn: &mut Conn,
        network: &Network,
        addresses: &[&str],
    ) -> error::Result<Vec<Input>> {
        // The `Received` legs of an address with a coin, in blocks, not
        // archived, that no `Spent` leg of the same network consumes, in a
        // block or in a pending transaction (spent from broadcast on).
        use crate::models::schema::{block, transactions};

        let (s, sb, st) = diesel::alias!(leg as s, block as sb, transactions as st);
        // A spend of the coin in a block of the network.
        let mined = s
            .inner_join(sb.on(sb.field(block::id).nullable().eq(s.field(leg::block))))
            .filter(s.field(leg::kind).eq(1))
            .filter(s.field(leg::coin_txid).eq(leg::coin_txid))
            .filter(s.field(leg::coin_index).eq(leg::coin_index))
            .filter(sb.field(block::chain).eq(block::chain))
            .filter(sb.field(block::network).eq(block::network));
        // A spend of the coin in a pending transaction of the network.
        let pending = s
            .inner_join(
                st.on(st
                    .field(transactions::id)
                    .nullable()
                    .eq(s.field(leg::transaction))),
            )
            .filter(s.field(leg::kind).eq(1))
            .filter(s.field(leg::coin_txid).eq(leg::coin_txid))
            .filter(s.field(leg::coin_index).eq(leg::coin_index))
            .filter(s.field(leg::block).is_null())
            .filter(st.field(transactions::block).is_null())
            .filter(st.field(transactions::chain).eq(block::chain))
            .filter(st.field(transactions::network).eq(block::network));
        let rows: Vec<(Leg, i64)> = leg::table
            .inner_join(block::table.on(block::id.nullable().eq(leg::block)))
            .inner_join(transactions::table.on(transactions::id.nullable().eq(leg::transaction)))
            .filter(block::chain.eq(network.chain.as_str()))
            .filter(block::network.eq(&network.name))
            .filter(leg::address.eq_any(addresses))
            .filter(leg::kind.eq(0))
            .filter(leg::coin_txid.is_not_null())
            .filter(leg::archived_at.is_null())
            .filter(diesel::dsl::not(diesel::dsl::exists(mined)))
            .filter(diesel::dsl::not(diesel::dsl::exists(pending)))
            .order((block::position, transactions::order, leg::leg_index))
            .select((Leg::as_select(), block::height))
            .load(conn)
            .await?;
        rows.into_iter()
            .map(|(leg, height)| {
                let height = uint(height)?;
                match leg.leg()? {
                    base::Leg::Received {
                        address,
                        asset,
                        amount,
                        coin: Some(coin),
                    } => Ok(Input {
                        coin,
                        address,
                        asset,
                        amount,
                        height,
                    }),
                    _ => error::bail!(Internal, "a stored coin is not a received leg"),
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use base::{Address, Asset, Chain, Decimal, Network};

    use super::{ADJUSTMENT, Leg, Running};
    use crate::models::wallet_index::WalletIndexId;
    use crate::models::{NetworkAsset, network_asset::NetworkAssetKind};

    /// A leg of `kind` of `amount` satoshi, unnumbered.
    fn leg(kind: i32, amount: u64) -> Leg {
        let network = Network::new(Chain::new("bitcoin"), "regtest");
        let asset = Asset {
            network: network.clone(),
            id: "native".to_owned(),
        };
        let index = WalletIndexId::of(&Address::new(network, "alice"), &asset).unwrap();
        let mut leg = Leg::adjustment(0, &index, 0, &Decimal::from(amount)).unwrap();
        leg.kind = kind;
        leg
    }

    /// Nothing kept yet.
    fn start() -> Running {
        Running {
            seq: 0,
            total: Decimal::zero(),
            received: Decimal::zero(),
            sent: Decimal::zero(),
            received_usd: Decimal::zero(),
            sent_usd: Decimal::zero(),
        }
    }

    /// `leg` valued at BTC's `usd`, then numbered after `running`.
    fn follow_at(leg: &mut Leg, running: &mut Running, usd: &str) {
        let btc = NetworkAsset {
            asset: "native".to_owned(),
            kind: NetworkAssetKind::Native,
            contract: None,
            ticker: "BTC".to_owned(),
            decimals: 8,
            display_decimals: None,
        };
        leg.price(&btc, &usd.parse().unwrap()).unwrap();
        leg.follow(running).unwrap();
    }

    /// `leg`'s amount_usd and USD totals.
    fn usd(leg: &Leg) -> [Option<String>; 3] {
        [
            &leg.amount_usd,
            &leg.total_received_usd,
            &leg.total_sent_usd,
        ]
        .map(|usd| usd.as_ref().map(ToString::to_string))
    }

    #[test]
    fn follow_counts_usd_as_received_and_sent_move() {
        let some = |usd: &str| Some(usd.to_owned());
        let mut running = start();
        let mut received = leg(0, 150_000_000);
        follow_at(&mut received, &mut running, "64000.5");
        assert_eq!(
            usd(&received),
            [some("96000.75"), some("96000.75"), some("0")]
        );
        let mut spent = leg(1, 1);
        follow_at(&mut spent, &mut running, "64000");
        assert_eq!(
            usd(&spent),
            [some("-0.00064"), some("96000.75"), some("0.00064")],
            "signed; cut to 8 digits"
        );
        let mut adjusted = leg(ADJUSTMENT, 5);
        follow_at(&mut adjusted, &mut running, "1");
        assert_eq!(
            usd(&adjusted)[1..],
            [some("96000.75"), some("0.00064")],
            "an adjustment counts as neither"
        );
        let mut unpriced = leg(0, 100_000_000);
        unpriced.follow(&mut running).unwrap();
        assert_eq!(
            usd(&unpriced),
            [None, some("96000.75"), some("0.00064")],
            "no price: null, counts 0"
        );
        let mut tiny = leg(0, 1);
        follow_at(&mut tiny, &mut running, "3000");
        assert_eq!(usd(&tiny)[0], some("0.00003"));
    }
}
