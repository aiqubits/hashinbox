//! The Ethereum JSON-RPC calls this crate makes, over `::rpc`, answered in
//! `base` types.

use std::{
    collections::BTreeMap,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicBool, Ordering},
    },
};

use ::rpc::{Answer, Batch, Call, Client as _, RawJson, Request};
use alloy_consensus::TxEip1559;
use alloy_primitives::{B256, Bytes, U64, U256, hex, keccak256};
use alloy_rpc_types_eth::Block as RpcBlock;
use base::{
    Asset, Block, BlockHash, BlockHeader, BlockParent, Blocks, Decimal, InfoClient as _, NotServed,
    Reason, Reward, Tips, TransactionError, TransactionErrorKind, Transactions,
};
use error::{Context as _, bail, ensure};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::{
    Address, Info, Network, Tokens, erc20,
    rpc_info::decode,
    transaction::{Log, Transaction, decimal},
};

/// JSON-RPC "method not found": a node without `eth_getBlockReceipts`.
const METHOD_NOT_FOUND: i64 = -32_601;
/// EIP-4444 "history expired": the node pruned the block's body.
const HISTORY_EXPIRED: i64 = 4_444;
/// Wei in one Gwei: withdrawal amounts are the only Gwei this crate meets.
const WEI_PER_GWEI: u64 = 1_000_000_000;

/// A block as `eth_getBlockByNumber(n, true)` answers it; alloy owns the
/// header shape, transaction objects stay JSON for [`Transaction::from_rpc`].
type WireBlock = RpcBlock<Value>;

/// An Ethereum JSON-RPC client of one network: its [`Info`] client and
/// every call this crate makes; cheap to clone, clones share it.
#[derive(Clone)]
pub struct Client(Arc<Inner>);

struct Inner {
    node: Info,
    network: Network,
    finalized: Mutex<Option<Identity>>,
    /// Set once the node refuses `eth_getBlockReceipts`: receipts then come
    /// one per transaction.
    receipts_by_transaction: AtomicBool,
}

impl Client {
    /// A client of `network` over `transport`.
    #[must_use]
    pub fn new(transport: Arc<dyn ::rpc::Client>, network: Network) -> Self {
        Self(Arc::new(Inner {
            node: Info::new(transport),
            network,
            finalized: Mutex::default(),
            receipts_by_transaction: AtomicBool::new(false),
        }))
    }

    /// The network it serves.
    #[must_use]
    pub fn network(&self) -> &Network {
        &self.0.network
    }

    /// The newest block (`eth_blockNumber`).
    ///
    /// # Errors
    ///
    /// A node failure.
    pub async fn tips(&self) -> error::Result<Tips> {
        let position: U64 = self.0.node.call("eth_blockNumber", json!([])).await?;
        Ok(Tips {
            position: position.to::<u64>(),
        })
    }

    /// A request may reach a different node. Verify the saved height and
    /// hash alongside the read before using its result.
    async fn checked<T: serde::de::DeserializeOwned>(
        &self,
        method: &str,
        params: Value,
        anchor: Option<Identity>,
    ) -> error::Result<T> {
        let Some(anchor) = anchor else {
            return self.0.node.call(method, params).await;
        };
        let [reply] = self
            .checked_batch(vec![Call::new(method, params)], Some(anchor))
            .await?
            .try_into()
            .map_err(|_| error::Error::unavailable("missing Ethereum reply"))?;
        decode(method, reply)
    }

    async fn checked_batch(
        &self,
        mut calls: Vec<Call>,
        anchor: Option<Identity>,
    ) -> error::Result<Vec<Result<RawJson, ::rpc::Error>>> {
        let Some(anchor) = anchor else {
            return self.batch(calls).await;
        };
        let height = anchor.height();
        calls.push(header_at(height));
        let mut replies = self.batch(calls).await?;
        let proof = replies.pop().context("missing Ethereum block proof")?;
        let block: Option<Identity> = decode("eth_getBlockByNumber", proof)?;
        ensure!(
            block == Some(anchor),
            Unavailable,
            "Ethereum node cannot verify finalized block {height}"
        );
        Ok(replies)
    }

    /// Client clones share the finalized block. Do not hold the lock across
    /// the node call or overwrite a newer report from a concurrent reader.
    pub(crate) async fn finality(&self, tips: Tips) -> error::Result<Option<u64>> {
        let previous = self.checkpoint();
        let report: Option<Identity> = self
            .checked(
                "eth_getBlockByNumber",
                json!(["finalized", false]),
                previous,
            )
            .await?;
        self.observe(tips, previous, report)
    }

    fn observe(
        &self,
        tips: Tips,
        previous: Option<Identity>,
        report: Option<Identity>,
    ) -> error::Result<Option<u64>> {
        let mut last = self
            .0
            .finalized
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        ensure!(
            *last == previous || *last == report,
            Aborted,
            "finalized block changed, retry"
        );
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
        *last = Some(next);
        Ok(Some(next.height()))
    }

    fn checkpoint(&self) -> Option<Identity> {
        *self
            .0
            .finalized
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Blocks `start..=end`, linked, legs of ether and of `tokens` only. Two
    /// batches, the blocks then their receipts (still needed for every
    /// transaction's status and fee), and one `eth_getLogs` of the `tokens`'
    /// `Transfer`s over the blocks fetched, for the token legs.
    ///
    /// # Errors
    ///
    /// A node failure, a block the node does not hold yet, a block or
    /// receipts it keeps no history for ([`NotServed`], EIP-4444; `null`
    /// receipts count as pruned only after a retry at a finalized block),
    /// or a run that does not link (retry).
    pub async fn blocks(&self, start: u64, end: u64, tokens: &Tokens) -> error::Result<Blocks> {
        let network = self.network();
        let mut run = Blocks::new(network.into());
        if start > end {
            return Ok(run);
        }
        let calls = (start..=end)
            .map(|height| {
                Call::new(
                    "eth_getBlockByNumber",
                    json!([format!("{height:#x}"), true]),
                )
            })
            .collect();
        let mut wires = Vec::new();
        for (height, reply) in (start..).zip(self.batch(calls).await?) {
            expired(height, &reply)?;
            // `null`: this node does not have it yet; the run ends before it.
            let Some(wire) = decode::<Option<WireBlock>>("eth_getBlockByNumber", reply)? else {
                break;
            };
            ensure!(
                wire.number() == height,
                Unavailable,
                reason = "invalid_response",
                "Ethereum node returned another block for {height}"
            );
            wires.push(wire);
        }
        let receipts = self.receipts(&wires).await?;
        let (logs, ahead) = self.transfers(&wires, tokens).await?;
        // A block the logs' node is not at yet: the run ends before it.
        if let Some(ahead) = ahead {
            wires.retain(|wire| wire.number() < ahead);
        }
        for (wire, receipts) in wires.into_iter().zip(receipts) {
            let height = wire.number();
            let receipts = match receipts {
                Some(receipts) => receipts,
                None => match self.retry_receipts(&wire).await? {
                    Some(receipts) => receipts,
                    None => break,
                },
            };
            let block = block(wire, &receipts, &logs, network, tokens)
                .with_context(|| format!("Ethereum block {height}"))?;
            ensure!(
                run.push(block),
                Aborted,
                reason = "unlinked",
                "Ethereum block {height} does not link; retry"
            );
        }
        Ok(run)
    }

    /// The time of block `height`: `eth_getBlockByNumber(n, false)`, no
    /// transactions and no receipts.
    ///
    /// # Errors
    ///
    /// A node failure, a block the node does not hold yet, or a node that
    /// keeps no history for it ([`NotServed`], EIP-4444).
    pub async fn time(&self, height: u64) -> error::Result<u64> {
        let method = "eth_getBlockByNumber";
        let reply = self
            .0
            .node
            .request(Request::new(method, json!([format!("{height:#x}"), false])))
            .await;
        expired(height, &reply)?;
        let timed: Option<Timed> = decode(method, reply)?;
        let Some(timed) = timed else {
            bail!(
                OutOfRange,
                reason = "not_yet",
                "Ethereum block {height} is not available yet"
            );
        };
        ensure!(
            timed.number == U64::from(height),
            Unavailable,
            reason = "invalid_response",
            "Ethereum node returned another block for {height}"
        );
        Ok(timed.timestamp.to())
    }

    /// The next nonce of `address`, counting its pending transactions.
    ///
    /// # Errors
    ///
    /// A node failure.
    pub async fn nonce(&self, address: &Address) -> error::Result<u64> {
        let nonce: U64 = self
            .0
            .node
            .call(
                "eth_getTransactionCount",
                json!([address.to_string(), "pending"]),
            )
            .await?;
        Ok(nonce.to())
    }

    /// The latest block's base fee and the node's suggested priority fee,
    /// per gas.
    ///
    /// # Errors
    ///
    /// A node failure, or a latest block without an EIP-1559 base fee.
    pub async fn fees(&self) -> error::Result<(U256, U256)> {
        let [priority, latest] = self
            .batch(vec![
                Call::new("eth_maxPriorityFeePerGas", json!([])),
                Call::new("eth_getBlockByNumber", json!(["latest", false])),
            ])
            .await?
            .try_into()
            .map_err(|_| {
                error::Error::unavailable("Ethereum fee batch is not two answers")
                    .with_reason("invalid_response")
            })?;
        let priority: U256 = decode("eth_maxPriorityFeePerGas", priority)?;
        let latest: Latest = decode("eth_getBlockByNumber", latest)?;
        let base = latest
            .base_fee_per_gas
            .context("latest Ethereum block has no EIP-1559 base fee")?;
        Ok((base, priority))
    }

    /// `eth_estimateGas` of `request` from `from`, as if `from` held ample
    /// ether: the gas does not depend on it, so a sender without ether (yet)
    /// is estimated too.
    ///
    /// # Errors
    ///
    /// `Failed` when the call would revert (`Reason::Reverted`) or the node
    /// refuses it; `Unavailable` for a transient failure.
    pub async fn estimate(
        &self,
        from: &Address,
        request: &TxEip1559,
    ) -> Result<u64, TransactionError> {
        let params = json!([
            {
                "from": from.to_string(),
                "to": request.to.to().map(hex::encode_prefixed),
                "value": format!("{:#x}", request.value),
                "data": hex::encode_prefixed(&request.input),
            },
            "latest",
            { from.to_string(): { "balance": "0xffffffffffffffffffffffff" } },
        ]);
        let reply = self
            .0
            .node
            .request(Request::new("eth_estimateGas", params))
            .await;
        let failure = match reply {
            Ok(raw) => {
                let gas = raw.deserialize::<U64>().map_err(TransactionError::failed)?;
                return Ok(gas.to());
            }
            Err(error) if error.is_retryable() => {
                bail!(TransactionError::unavailable(format!(
                    "Ethereum eth_estimateGas: {error}"
                )));
            }
            Err(::rpc::Error::Remote(failure)) => failure,
            Err(error) => {
                bail!(TransactionError::failed(format!(
                    "Ethereum eth_estimateGas: {error}"
                )));
            }
        };
        let message = failure.message.to_ascii_lowercase();
        let failed = TransactionError::failed(&failure);
        if message.contains("execution reverted") {
            Err(failed.with_reason(Reason::Reverted))
        } else if let Some(reason) = reason(&message) {
            Err(failed.with_reason(reason))
        } else if failure.is_server_error() {
            Err(TransactionError::unavailable(&failure))
        } else {
            Err(failed)
        }
    }

    /// What the ERC-20 contract `token` reports as its `decimals()`.
    ///
    /// # Errors
    ///
    /// A node failure, or a contract that does not answer one `uint8`.
    pub async fn decimals(&self, token: &alloy_primitives::Address) -> error::Result<u8> {
        let call = json!({
            "to": hex::encode_prefixed(token),
            "data": hex::encode_prefixed(erc20::decimals()),
        });
        let word: Bytes = self
            .0
            .node
            .call("eth_call", json!([call, "latest"]))
            .await?;
        erc20::decode_decimals(&word).with_context(|| format!("ERC-20 {token}"))
    }

    /// What `owner` holds at block `height`: wei (`eth_getBalance`), or with
    /// `token` its `balanceOf` (`eth_call`).
    ///
    /// # Errors
    ///
    /// A node failure, or a contract that does not answer one `uint256`.
    pub async fn balance(
        &self,
        owner: &alloy_primitives::Address,
        token: Option<&alloy_primitives::Address>,
        height: u64,
    ) -> error::Result<Decimal> {
        let at = format!("{height:#x}");
        let anchor = self.checkpoint();
        let Some(token) = token else {
            let wei: U256 = self
                .checked(
                    "eth_getBalance",
                    json!([hex::encode_prefixed(owner), at]),
                    anchor,
                )
                .await?;
            return Ok(decimal(wei));
        };
        let call = json!({
            "to": hex::encode_prefixed(token),
            "data": hex::encode_prefixed(erc20::balance_of(*owner)),
        });
        let word: Bytes = self.checked("eth_call", json!([call, at]), anchor).await?;
        let amount = erc20::decode_balance(&word).with_context(|| format!("ERC-20 {token}"))?;
        Ok(decimal(amount))
    }

    /// Submits `bytes` with `eth_sendRawTransaction` to every node the
    /// transport reaches. A refusal of bytes the node holds ("already known",
    /// or "nonce too low" for this very transaction) is acceptance.
    ///
    /// # Errors
    ///
    /// `Rejected` with its reason for a definite refusal; `Unavailable` when
    /// the outcome is unknown: retry with the same bytes.
    pub async fn send(&self, bytes: &[u8]) -> Result<(), TransactionError> {
        let request = Request::once(
            "eth_sendRawTransaction",
            json!([hex::encode_prefixed(bytes)]),
        )
        .with_timeout(::rpc::SEND_TIMEOUT);
        let failure = match self.0.node.broadcast(request).await {
            Ok(()) => return Ok(()),
            Err(::rpc::Error::Remote(failure)) => failure,
            Err(error) => {
                bail!(TransactionError::unavailable(format!(
                    "Ethereum eth_sendRawTransaction: {error}"
                )));
            }
        };
        let message = failure.message.to_ascii_lowercase();
        let reason = reason(&message);
        let held = message.contains("already known") || message.contains("known transaction");
        if (held || reason.is_some())
            && self
                .known(keccak256(bytes))
                .await
                .map_err(TransactionError::unavailable)?
        {
            return Ok(());
        }
        match reason {
            Some(reason) => Err(TransactionError::new(
                TransactionErrorKind::Rejected,
                failure.shown(),
            )
            .with_reason(reason)),
            None => Err(TransactionError::unavailable(format!(
                "Ethereum submission outcome unknown: code {}",
                failure.code
            ))),
        }
    }

    /// The block transaction `id` is mined in, and whether it reverted there
    /// (status 0), by its receipt; `None` while it has none.
    ///
    /// # Errors
    ///
    /// A node failure.
    pub async fn mined_in(&self, id: B256) -> error::Result<Option<(u64, bool)>> {
        let anchor = self.checkpoint();
        let receipt: Option<Receipt> = self
            .checked(
                "eth_getTransactionReceipt",
                json!([hex::encode_prefixed(id)]),
                anchor,
            )
            .await?;
        Ok(receipt.map(|receipt| {
            let reverted = receipt.status == Some(U64::ZERO);
            (receipt.block_number.to::<u64>(), reverted)
        }))
    }

    /// Whether the node holds the transaction `id`, mined or pending.
    async fn known(&self, id: B256) -> error::Result<bool> {
        let found: Option<Value> = self
            .0
            .node
            .call(
                "eth_getTransactionByHash",
                json!([hex::encode_prefixed(id)]),
            )
            .await?;
        Ok(found.is_some())
    }

    /// Every block's receipts, in one batch; `None` for a block whose
    /// receipts the node does not have yet. A node without
    /// `eth_getBlockReceipts` is asked once per transaction from then on, so
    /// this loops at most twice.
    async fn receipts(&self, wires: &[WireBlock]) -> error::Result<Vec<Option<Vec<Value>>>> {
        loop {
            let by_transaction = self.0.receipts_by_transaction.load(Ordering::Acquire);
            let calls = calls(wires, by_transaction);
            let replies = if calls.is_empty() {
                Vec::new()
            } else {
                self.batch(calls).await?
            };
            if let Some(receipts) = collect(wires, by_transaction, replies)? {
                return Ok(receipts);
            }
            self.0
                .receipts_by_transaction
                .store(true, Ordering::Release);
        }
    }

    /// Retry one missing set. A batch may be split across requests, so
    /// check the block and each receipt against the original block.
    async fn retry_receipts(&self, wire: &WireBlock) -> error::Result<Option<Vec<Value>>> {
        let height = wire.number();
        let one = std::slice::from_ref(wire);
        let by_tx = self.0.receipts_by_transaction.load(Ordering::Acquire);
        let mut retry = calls(one, by_tx);
        let count = retry.len();
        let method = "eth_getBlockByNumber";
        retry.extend([
            header_at(height),
            Call::new("eth_blockNumber", json!([])),
            Call::new(method, json!(["finalized", false])),
        ]);
        // batch checks the length and the transport restores call order by ID.
        let previous = self.checkpoint();
        let mut replies = self.checked_batch(retry, previous).await?;
        let [header, tip, finalized] = replies
            .split_off(count)
            .try_into()
            .map_err(|_| error::Error::unavailable("missing receipt retry headers"))?;
        let Some(header) = decode::<Option<RetryHeader>>(method, header)? else {
            return Ok(None);
        };
        ensure!(
            header.number == U64::from(height) && header.hash == wire.header.hash,
            Aborted,
            "Ethereum block {height} changed while fetching receipts"
        );
        let receipts = collect(one, by_tx, replies)?
            .context("Ethereum receipt method changed during retry")?
            .into_iter()
            .next()
            .context("missing Ethereum receipts")?;
        let tip: U64 = decode("eth_blockNumber", tip)?;
        let report: Option<RetryHeader> = decode(method, finalized)?;
        ensure!(header.number <= tip, Unavailable, "receipt block above tip");
        if let Some(end) = &report {
            ensure!(end.number <= tip, Unavailable, "finalized block above tip");
            let finalized_height = end.number.to::<u64>();
            let consistent = match finalized_height.abs_diff(height) {
                0 => end.hash == header.hash,
                1 if finalized_height > height => end.parent_hash == header.hash,
                1 => end.hash == wire.header.parent_hash,
                // A distant tag cannot link directly. Before calling history
                // pruned, cross-check the tag against a numbered block read.
                _ if finalized_height > height && receipts.is_none() => {
                    let at = format!("{finalized_height:#x}");
                    let canonical: Option<RetryHeader> =
                        self.0.node.call(method, json!([at, false])).await?;
                    canonical
                        .is_some_and(|block| block.number == end.number && block.hash == end.hash)
                }
                _ => true,
            };
            ensure!(consistent, Unavailable, "conflicting finalized block");
        }
        if receipts.is_none() {
            let report = report.map(|end| Identity {
                number: end.number,
                hash: end.hash,
            });
            self.observe(Tips { position: tip.to() }, previous, report)?;
            ensure!(
                report.is_none_or(|end| height > end.height()),
                NotServed { position: height }
            );
        }
        Ok(receipts)
    }

    /// The `Transfer` logs of `tokens` in the blocks of `wires`, by
    /// transaction hash; none without tokens. A range the node refuses (an
    /// error object: too wide, too many results; or too large an answer) is
    /// halved until one block, which must answer, unless the node is not at
    /// that block yet: a node behind one URL can trail the one the blocks
    /// came from. Then the logs stop below it, and that block is returned:
    /// the run must end before it.
    ///
    /// # Errors
    ///
    /// A node failure, or a log of another block than the one fetched (the
    /// chain moved mid-fetch; retry).
    async fn transfers(
        &self,
        wires: &[WireBlock],
        tokens: &Tokens,
    ) -> error::Result<(BTreeMap<B256, Vec<Log>>, Option<u64>)> {
        let mut transfers = BTreeMap::<B256, Vec<Log>>::new();
        let (Some(first), Some(last)) = (wires.first(), wires.last()) else {
            return Ok((transfers, None));
        };
        let contracts: Vec<_> = tokens.iter().map(hex::encode_prefixed).collect();
        if contracts.is_empty() {
            return Ok((transfers, None));
        }
        let mut ranges = vec![(first.number(), last.number())];
        while let Some((from, to)) = ranges.pop() {
            let filter = json!([{
                "fromBlock": format!("{from:#x}"),
                "toBlock": format!("{to:#x}"),
                "address": contracts,
                "topics": [hex::encode_prefixed(erc20::TRANSFER)],
            }]);
            let reply = self
                .0
                .node
                .request(Request::new("eth_getLogs", filter))
                .await;
            let refused = match &reply {
                Ok(_) => false,
                Err(error) if error.is_rate_limited() => false,
                Err(error) => matches!(error, ::rpc::Error::Remote(_) | ::rpc::Error::TooLarge(_)),
            };
            if refused && from < to {
                let middle = from + (to - from) / 2;
                ranges.push((middle + 1, to));
                ranges.push((from, middle));
                continue;
            }
            // Lower halves go first, so every range left is above this one.
            // The node is not at the block asked yet (`rpc::Failure::is_not_ready`).
            if let Err(error) = &reply
                && error.is_not_ready()
            {
                return Ok((transfers, Some(from)));
            }
            expired(from, &reply)?;
            for log in decode::<Vec<Log>>("eth_getLogs", reply)? {
                let height = log.block_number.to::<u64>();
                if !wires
                    .iter()
                    .any(|wire| wire.number() == height && wire.header.hash == log.block_hash)
                {
                    bail!(
                        Aborted,
                        reason = "unlinked",
                        "Ethereum logs of block {height} are of another block; retry"
                    );
                }
                transfers.entry(log.transaction_hash).or_default().push(log);
            }
        }
        Ok((transfers, None))
    }

    /// Repeatable calls as one batch; one answer per call, in call order,
    /// an error object as the [`::rpc::Error`] a single call returns.
    async fn batch(&self, calls: Vec<Call>) -> error::Result<Vec<Result<RawJson, ::rpc::Error>>> {
        let count = calls.len();
        let replies = self
            .0
            .node
            .batch(Batch::new(calls)?)
            .await
            .context("Ethereum JSON-RPC batch")?;
        ensure!(
            replies.len() == count,
            Unavailable,
            reason = "invalid_response",
            "Ethereum JSON-RPC batch answered {} of {count} calls",
            replies.len()
        );
        let replies = replies.into_iter().map(|reply| reply.map_err(Into::into));
        Ok(replies.collect())
    }
}

/// Submits exact signed bytes to every node it reaches ([`Client::send`]).
#[async_trait::async_trait]
impl base::Broadcaster for Client {
    async fn broadcast(&self, transaction: &base::Transaction) -> Result<(), TransactionError> {
        self.send(&transaction.bytes).await
    }
}

/// The node it reaches, as is.
#[async_trait::async_trait]
impl ::rpc::Client for Client {
    async fn request(&self, request: Request) -> Result<RawJson, ::rpc::Error> {
        self.0.node.request(request).await
    }

    async fn batch(&self, batch: Batch) -> Result<Vec<Answer>, ::rpc::Error> {
        self.0.node.batch(batch).await
    }

    async fn broadcast(&self, request: Request) -> Result<(), ::rpc::Error> {
        self.0.node.broadcast(request).await
    }
}

/// `wire` with its receipts and token logs, as a base block; withdrawals are
/// its rewards.
fn block(
    wire: WireBlock,
    receipts: &[Value],
    logs: &BTreeMap<B256, Vec<Log>>,
    network: &Network,
    tokens: &Tokens,
) -> error::Result<Block> {
    let listed = listed(&wire);
    ensure!(
        receipts.len() == listed.len(),
        Unavailable,
        reason = "invalid_response",
        "Ethereum receipt count does not match the transaction count"
    );
    let position = wire.number();
    let header = BlockHeader {
        position,
        height: position,
        hash: BlockHash(wire.header.hash.to_vec()),
        parent: position.checked_sub(1).map(|position| BlockParent {
            position,
            hash: BlockHash(wire.header.parent_hash.to_vec()),
        }),
        timestamp: Some(wire.header.timestamp),
    };
    let transactions = listed
        .iter()
        .zip(receipts)
        .map(|(transaction, receipt)| {
            Ok(Transaction::from_rpc(transaction, receipt, logs, network, tokens)?.into())
        })
        .collect::<error::Result<_>>()?;
    let rewards = wire
        .withdrawals
        .as_deref()
        .map_or(&[][..], Vec::as_slice)
        .iter()
        .filter(|withdrawal| withdrawal.amount != 0)
        .map(|withdrawal| Reward {
            index: withdrawal.index,
            address: Address::new(withdrawal.address, network).into(),
            asset: Asset::native(network.into()),
            amount: Decimal::from(withdrawal.amount) * Decimal::from(WEI_PER_GWEI),
        })
        .collect();
    Ok(Block {
        network: network.into(),
        header,
        transactions: Transactions(transactions),
        rewards,
    })
}

fn header_at(height: u64) -> Call {
    Call::new(
        "eth_getBlockByNumber",
        json!([format!("{height:#x}"), false]),
    )
}

/// The transaction objects of `wire`.
fn listed(wire: &WireBlock) -> &[Value] {
    wire.transactions.as_transactions().unwrap_or_default()
}

/// A transaction can be mined again on a different fork. Check the block
/// as well as the transaction before using the receipt's status and fee.
trait WireBlockExt {
    fn check_receipt(&self, index: usize, receipt: &Value) -> error::Result<()>;
}

impl WireBlockExt for WireBlock {
    fn check_receipt(&self, index: usize, receipt: &Value) -> error::Result<()> {
        let height = self.number();
        let expected = listed(self)
            .get(index)
            .and_then(|tx| B256::deserialize(&tx["hash"]).ok());
        ensure!(
            B256::deserialize(&receipt["blockHash"]).ok() == Some(self.header.hash)
                && U64::deserialize(&receipt["blockNumber"]).ok() == Some(U64::from(height))
                && U64::deserialize(&receipt["transactionIndex"]).ok() == Some(U64::from(index))
                && B256::deserialize(&receipt["transactionHash"])
                    .is_ok_and(|hash| Some(hash) == expected),
            Aborted,
            "receipt does not match transaction {index} in Ethereum block {height}"
        );
        Ok(())
    }
}

/// The receipt calls of every non-empty block, in block order.
fn calls(wires: &[WireBlock], by_transaction: bool) -> Vec<Call> {
    let mut calls = Vec::new();
    for wire in wires.iter().filter(|wire| !listed(wire).is_empty()) {
        let hash = hex::encode_prefixed(wire.header.hash);
        if by_transaction {
            calls.extend(listed(wire).iter().map(|transaction| {
                Call::new("eth_getTransactionReceipt", json!([transaction["hash"]]))
            }));
        } else {
            calls.push(Call::new("eth_getBlockReceipts", json!([hash])));
        }
    }
    calls
}

/// The answers to [`calls`], per block, `None` for a block the node answered
/// `null` for (it does not have it yet); `None` overall when the node does
/// not serve `eth_getBlockReceipts`.
fn collect(
    wires: &[WireBlock],
    by_transaction: bool,
    replies: Vec<Result<RawJson, ::rpc::Error>>,
) -> error::Result<Option<Vec<Option<Vec<Value>>>>> {
    let mut replies = replies.into_iter();
    let mut next = || {
        replies
            .next()
            .context("Ethereum batch is missing an answer")
    };
    let mut collected = Vec::with_capacity(wires.len());
    for wire in wires {
        let count = listed(wire).len();
        if count == 0 {
            collected.push(Some(Vec::new()));
            continue;
        }
        let height = wire.number();
        let receipts = if by_transaction {
            // A null leaves this block incomplete. Still consume its remaining
            // replies so each receipt or error stays with the right block.
            let mut found = Vec::with_capacity(count);
            for index in 0..count {
                let reply = next()?;
                expired(height, &reply)?;
                if let Some(receipt) = decode::<Option<Value>>("eth_getTransactionReceipt", reply)?
                {
                    wire.check_receipt(index, &receipt)?;
                    found.push(receipt);
                }
            }
            (found.len() == count).then_some(found)
        } else {
            match next()? {
                Err(::rpc::Error::Remote(failure)) if failure.code == METHOD_NOT_FOUND => {
                    return Ok(None);
                }
                reply => {
                    expired(height, &reply)?;
                    let found = decode::<Option<Vec<Value>>>("eth_getBlockReceipts", reply)?;
                    if let Some(receipts) = &found {
                        for (index, receipt) in receipts.iter().enumerate() {
                            wire.check_receipt(index, receipt)?;
                        }
                    }
                    found
                }
            }
        };
        collected.push(receipts);
    }
    Ok(Some(collected))
}

/// [`NotServed`] when `reply` says the node keeps no history for block
/// `height` (EIP-4444).
fn expired(height: u64, reply: &Result<RawJson, ::rpc::Error>) -> Result<(), NotServed> {
    match reply {
        Err(::rpc::Error::Remote(failure)) if failure.code == HISTORY_EXPIRED => {
            Err(NotServed { position: height })
        }
        _ => Ok(()),
    }
}

/// Why the node definitively refused a transaction, when its message says.
fn reason(message: &str) -> Option<Reason> {
    if message.contains("nonce too low") || message.contains("nonce has already been used") {
        Some(Reason::NonceUsed)
    } else if message.contains("insufficient funds") {
        Some(Reason::InsufficientFunds)
    } else if message.contains("underpriced")
        || message.contains("fee too low")
        || message.contains("max fee per gas less than block base fee")
    {
        Some(Reason::FeeTooLow)
    } else if message.contains("invalid sender")
        || message.contains("invalid signature")
        || message.contains("intrinsic gas too low")
    {
        Some(Reason::Invalid)
    } else {
        None
    }
}

/// `eth_getTransactionReceipt`, for its block and outcome.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Receipt {
    block_number: U64,
    /// 1 succeeded, 0 reverted; absent before Byzantium.
    status: Option<U64>,
}

/// Fields used to check a receipt retry against the finalized block.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RetryHeader {
    number: U64,
    hash: B256,
    parent_hash: B256,
}

/// A finality checkpoint always includes a hash.
#[derive(Clone, Copy, Deserialize, PartialEq, Eq)]
struct Identity {
    number: U64,
    hash: B256,
}

impl Identity {
    fn height(self) -> u64 {
        self.number.to()
    }
}

/// `eth_getBlockByNumber(n, false)`, for its time.
#[derive(Deserialize)]
struct Timed {
    number: U64,
    timestamp: U64,
}

/// `eth_getBlockByNumber("latest", false)`, for its base fee.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Latest {
    base_fee_per_gas: Option<U256>,
}

#[cfg(test)]
mod tests {
    use base::Reason;

    use super::reason;

    #[test]
    fn a_null_receipt_keeps_history_errors_at_their_own_height() {
        use ::rpc::{Error, Failure, RawJson};
        use alloy_rpc_types_eth::BlockTransactions;
        use base::NotServed;
        use serde_json::Value;

        let block = |height, count| {
            let mut wire = super::WireBlock::default();
            wire.header.inner.number = height;
            wire.transactions = BlockTransactions::Full(vec![Value::Null; count]);
            wire
        };
        let wires = [block(5, 2), block(6, 1)];
        // The error can belong to either side of the block boundary.
        for (height, index) in [(5, 1), (6, 2)] {
            let mut replies = vec![Ok(RawJson::new(b"null".to_vec()).unwrap()); 3];
            replies[index] = Err(Error::Remote(Failure {
                code: super::HISTORY_EXPIRED,
                message: "history expired".into(),
                data: None,
            }));
            let error = super::collect(&wires, true, replies).unwrap_err();
            assert_eq!(
                error.find::<NotServed>(),
                Some(&NotServed { position: height })
            );
        }
    }

    #[test]
    fn a_refusal_is_read_from_what_geth_and_reth_say() {
        for (message, expected) in [
            ("nonce too low: next nonce 5, tx nonce 4", Reason::NonceUsed),
            (
                "insufficient funds for gas * price + value",
                Reason::InsufficientFunds,
            ),
            ("replacement transaction underpriced", Reason::FeeTooLow),
            (
                "max fee per gas less than block base fee: address 0x1, maxFeePerGas: 1, baseFee: 7",
                Reason::FeeTooLow,
            ),
            (
                "intrinsic gas too low: gas 20000, minimum needed 21000",
                Reason::Invalid,
            ),
            ("invalid sender", Reason::Invalid),
        ] {
            assert_eq!(reason(message), Some(expected), "{message}");
        }
        assert_eq!(reason("something else"), None);
    }
}
