//! `Chain` over a scripted node: tips and finality, block -> legs, batched
//! fetches, linking, a reorg-shaped refetch, and the receipt fallback.

use std::sync::Arc;

use ::rpc::testing::{Faults, Reply, Script};
use base::{
    Asset, Balances as _, Chained as _, Confirmed, Confirmer as _, Dated as _, Decimal, Holding,
    InfoClient, Leg, NotServed, Reason, Reward, ServiceFactory as _, Tips, TransactionId,
    TransactionState, testing::Memory,
};
use chain_ethereum::{
    Chain, Client, Config, Factory, Info, Network,
    testing::fixtures::{self, TOKEN, atomic, network},
};
use futures_executor::block_on;
use serde_json::{Value, json};

const OTHER_TOKEN: &str = "0x00000000000000000000000000000000000000c1";
/// The block every transaction fixture sits in.
const HEIGHT: u64 = 5;
const OWN: u64 = 0x55;
const TRANSFER: &str = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef";

fn hash(byte: u64) -> String {
    format!("0x{byte:064x}")
}

fn account(byte: u64) -> String {
    format!("0x{byte:040x}")
}

fn topic(address: &str) -> String {
    format!("0x{:0>64}", &address[2..])
}

fn address(byte: u64) -> base::Address {
    base::Address::new(network(), account(byte))
}

fn block(
    height: u64,
    own: u64,
    parent: u64,
    transactions: Vec<Value>,
    withdrawals: Value,
) -> Value {
    json!({
        "hash": hash(own), "parentHash": hash(parent), "number": format!("{height:#x}"),
        "sha3Uncles": hash(0), "miner": account(0), "stateRoot": hash(0),
        "transactionsRoot": hash(0), "receiptsRoot": hash(0),
        "logsBloom": format!("0x{}", "0".repeat(512)), "difficulty": "0x0",
        "gasLimit": "0x1c9c380", "gasUsed": "0x0", "timestamp": "0x64",
        "extraData": "0x", "mixHash": hash(0), "nonce": "0x0000000000000000",
        "baseFeePerGas": "0x1", "uncles": [], "transactions": transactions,
        "withdrawals": withdrawals,
    })
}

/// Transaction `index` of block [`HEIGHT`]: `from` sends `value` to `to`.
fn transaction(index: u64, from: u64, to: &str, value: u64) -> Value {
    json!({
        "hash": hash(0x100 + index), "from": account(from), "to": to,
        "value": format!("{value:#x}"), "transactionIndex": format!("{index:#x}"),
        "blockHash": hash(OWN), "blockNumber": format!("{HEIGHT:#x}"),
    })
}

fn receipt(index: u64, from: u64, to: &str, status: u64, logs: Vec<Value>) -> Value {
    json!({
        "transactionHash": hash(0x100 + index), "transactionIndex": format!("{index:#x}"),
        "blockHash": hash(OWN), "blockNumber": format!("{HEIGHT:#x}"),
        "from": account(from), "to": to, "status": format!("{status:#x}"),
        "gasUsed": "0x5208", "effectiveGasPrice": "0x2", "contractAddress": null, "logs": logs,
    })
}

/// An ERC-20 `Transfer` of `amount` from `from` to `to`, log `index`.
fn log(transaction: u64, contract: &str, from: &str, to: &str, amount: u64, index: u64) -> Value {
    json!({
        "address": contract, "topics": [TRANSFER, topic(from), topic(to)],
        "data": format!("0x{amount:064x}"), "logIndex": format!("{index:#x}"),
        "transactionHash": hash(0x100 + transaction), "transactionIndex": format!("{transaction:#x}"),
        "blockHash": hash(OWN), "blockNumber": format!("{HEIGHT:#x}"), "removed": false,
    })
}

/// The `eth_getLogs` filter of [`TOKEN`]'s `Transfer`s over `from..=to`.
fn filter(from: &str, to: &str) -> Value {
    json!([{"fromBlock": from, "toBlock": to, "address": [TOKEN], "topics": [TRANSFER]}])
}

/// No token logs in the range.
fn no_logs() -> Reply {
    Reply::ok("eth_getLogs", json!([]))
}

fn connect(script: &Script, config: &Config) -> Chain {
    Factory::from(config.clone()).chain(&Client::new(Arc::new(script.clone()), config.native()))
}

fn config() -> Config {
    let mut config = fixtures::config();
    // The tip 16 of these tests confirmed through 12.
    config.confirmations = 4;
    config
}

#[test]
fn info_reports_the_chain_id_and_tip() {
    let script = Script::new([]);
    let info = Info::new(Arc::new(script.clone()));
    script.push([
        Reply::ok("eth_chainId", json!("0x1")),
        Reply::ok("eth_blockNumber", json!("0x10")),
        Reply::ok("eth_chainId", json!("0xaa36a7")),
        Reply::ok("eth_blockNumber", json!("0x11")),
    ]);
    let node = block_on(info.info()).unwrap();
    assert_eq!((node.chain_id.as_str(), node.tip), ("1", 16));
    let other = block_on(info.info()).unwrap();
    assert_eq!((other.chain_id.as_str(), other.tip), ("11155111", 17));
    script.exhausted();
}

#[test]
fn the_tip_is_the_newest_block_and_confirmed_is_confirmations_below() {
    assert_eq!(
        Config::new(Network::new(1, "mainnet")).confirmations,
        64,
        "about two epochs, where finalized sits"
    );
    let script = Script::new([]);
    let chain = connect(&script, &config());
    script.push([Reply::ok("eth_blockNumber", json!("0x10")).expecting(json!([]))]);
    let tips = block_on(chain.tips()).unwrap();
    assert_eq!(tips, Tips { position: 16 });
    assert_eq!(chain.confirmations(), 4);
    assert_eq!(tips.confirmed(chain.confirmations()), 12);
    script.exhausted();
}

#[test]
fn finality_uses_the_node_finalized_block() {
    let script = Script::new([Reply::ok(
        "eth_getBlockByNumber",
        block(9, 0xcc, 0xbb, vec![], json!([])),
    )
    .expecting(json!(["finalized", false]))]);
    let chain = connect(&script, &config());

    let finality = block_on(chain.finality(Tips { position: 16 })).unwrap();
    assert_eq!(finality, Some(9));
    script.exhausted();
}

fn proof(height: u64, own: u64) -> Reply {
    Reply::ok(
        "eth_getBlockByNumber",
        block(height, own, 0, vec![], json!([])),
    )
    .expecting(json!([format!("{height:#x}"), false]))
}

#[test]
fn a_null_tag_is_unknown_until_a_verified_report() {
    let tag =
        |block| Reply::ok("eth_getBlockByNumber", block).expecting(json!(["finalized", false]));
    let script = Script::new([
        tag(Value::Null),
        tag(block(90, 0xaa, 0, vec![], json!([]))),
        tag(Value::Null),
        proof(90, 0xaa),
    ]);
    let chain = connect(&script, &config());
    let tips = Tips { position: 102 };
    for expected in [None, Some(90), Some(90)] {
        assert_eq!(block_on(chain.finality(tips)).unwrap(), expected);
    }
    script.exhausted();
}

#[test]
fn depth_cannot_settle_a_payment_or_balance_before_the_first_report() {
    let script = Script::new([]);
    let chain = connect(&script, &config());
    let id = TransactionId::new(network(), hash(0xab));
    for _ in 0..2 {
        script.push([
            Reply::ok("eth_blockNumber", json!("0x64")),
            Reply::ok("eth_getBlockByNumber", Value::Null).expecting(json!(["finalized", false])),
        ]);
    }
    assert_eq!(block_on(chain.confirm(&id, 95)).unwrap(), None);
    let balance = block_on(chain.balance(&address(1), &Asset::native(network()), 95));
    assert_eq!(balance.unwrap(), None);
    script.exhausted();
}

#[test]
fn a_receipt_requires_the_same_finalized_block_on_the_node_serving_it() {
    let script = Script::new([]);
    let chain = connect(&script, &config());
    let id = TransactionId::new(network(), hash(0xab));
    let tag = |height| {
        Reply::ok(
            "eth_getBlockByNumber",
            block(height, 0xaa, 0, vec![], json!([])),
        )
        .expecting(json!(["finalized", false]))
    };
    script.push([tag(90)]);
    block_on(chain.finality(Tips { position: 100 })).unwrap();
    let lagging = || [Reply::ok("eth_blockNumber", json!("0x64")), tag(85)];
    // A different fork already at the tag read.
    script.push(lagging());
    script.push([proof(90, 0xbb)]);
    assert!(block_on(chain.confirm(&id, 88)).is_err());
    script.push(lagging());
    script.push([Reply::ok("eth_getBlockByNumber", Value::Null)]);
    assert!(block_on(chain.confirm(&id, 88)).is_err());
    // The receipt can be routed to a different node after reading the tag.
    for own in [0xbb, 0xaa] {
        script.push(lagging());
        script.push([
            proof(90, 0xaa),
            Reply::ok(
                "eth_getTransactionReceipt",
                json!({"blockNumber": "0x58", "status": "0x1"}),
            ),
            proof(90, own),
        ]);
        let confirmed = block_on(chain.confirm(&id, 88));
        if own == 0xaa {
            assert_eq!(confirmed.unwrap().unwrap().found, Some(88));
        } else {
            assert!(confirmed.is_err());
        }
    }
    script.exhausted();
}

#[test]
fn a_conflicting_report_cannot_replace_a_verified_block() {
    let tag = |own| {
        Reply::ok("eth_getBlockByNumber", block(90, own, 0, vec![], json!([])))
            .expecting(json!(["finalized", false]))
    };
    let script = Script::new([
        tag(0xaa),
        tag(0xbb),
        proof(90, 0xaa),
        Reply::ok("eth_getBlockByNumber", Value::Null).expecting(json!(["finalized", false])),
        proof(90, 0xaa),
    ]);
    let chain = connect(&script, &config());
    let tips = Tips { position: 100 };
    assert_eq!(block_on(chain.finality(tips)).unwrap(), Some(90));
    assert!(block_on(chain.finality(tips)).is_err());
    assert_eq!(block_on(chain.finality(tips)).unwrap(), Some(90));
    script.exhausted();
}

#[test]
fn finality_propagates_a_node_error() {
    let error = Reply::failure("eth_getBlockByNumber", -32_601, "the method does not exist");
    let script = Script::new([error.expecting(json!(["finalized", false]))]);
    let chain = connect(&script, &config());

    assert!(block_on(chain.finality(Tips { position: 16 })).is_err());
    script.exhausted();
}

#[test]
fn a_finality_error_stops_the_index_step_until_the_node_recovers() {
    let script = Script::new([
        Reply::ok("eth_blockNumber", json!("0x14")),
        Reply::failure("eth_getBlockByNumber", -32_000, "temporarily unavailable")
            .expecting(json!(["finalized", false])),
    ]);
    let storage = Arc::new(Memory::new()).storage(Arc::new(base::NoHoldings));
    let service = Factory::from(config())
        .service(&storage, Arc::new(script.clone()))
        .unwrap();
    let indexer = service.indexer;
    assert!(block_on(indexer.next()).is_err());
    let stats = indexer.stats();
    assert_eq!((stats.tip, stats.confirmed), (None, None));

    script.push(confirmed_at_12());
    block_on(indexer.next()).unwrap();
    let stats = indexer.stats();
    assert_eq!((stats.tip, stats.confirmed), (Some(20), Some(12)));
    script.exhausted();
}

#[test]
fn client_blocks_keeps_the_checkpoint_across_calls_and_clones() {
    let script = Script::new([]);
    let client = Client::new(Arc::new(script.clone()), config().native());
    let tokens = chain_ethereum::Tokens::new(network(), [(TOKEN.parse().unwrap(), 6)]);
    let tx = transaction(0, 1, &account(2), 1);
    let wire = block(HEIGHT, OWN, 4, vec![tx], json!([]));
    for (index, reader) in [client.clone(), client].iter().enumerate() {
        let tag = if index == 0 {
            block(4, 4, 0, vec![], json!([]))
        } else {
            Value::Null
        };
        script.push([
            Reply::ok("eth_getBlockByNumber", wire.clone()),
            Reply::ok("eth_getBlockReceipts", Value::Null),
            no_logs(),
            Reply::ok("eth_getBlockReceipts", Value::Null),
            proof(HEIGHT, OWN),
            Reply::ok("eth_blockNumber", json!("0x10")),
            Reply::ok("eth_getBlockByNumber", tag).expecting(json!(["finalized", false])),
        ]);
        if index == 1 {
            script.push([proof(4, 4)]);
        }
        let run = block_on(reader.blocks(HEIGHT, HEIGHT, &tokens)).unwrap();
        assert!(run.is_empty());
    }
    script.exhausted();
}

#[test]
fn missing_receipts_are_pruned_only_through_the_finalized_block() {
    let script = Script::new([]);
    let node = Faults::new(script.clone());
    let switch = node.switch();
    let config = config();
    let rpc = Client::new(Arc::new(node), config.native());
    let chain = Factory::from(config).chain(&rpc);
    let tx = transaction(0, 1, &account(2), 1);
    let wire = block(HEIGHT, OWN, 4, vec![tx], json!([]));
    let read = |header: Value, previous: Option<(u64, u64)>| {
        script.push([
            Reply::ok("eth_getBlockByNumber", wire.clone()),
            Reply::ok("eth_getBlockReceipts", Value::Null),
            no_logs(),
            Reply::ok("eth_getBlockReceipts", Value::Null),
            proof(HEIGHT, OWN),
            Reply::ok("eth_blockNumber", json!("0x10")),
            Reply::ok("eth_getBlockByNumber", header).expecting(json!(["finalized", false])),
        ]);
        if let Some((h, own)) = previous {
            script.push([proof(h, own)]);
        }
        block_on(chain.blocks(HEIGHT, HEIGHT))
    };
    let tag = |height, own| block(height, own, 0, vec![], json!([]));
    assert!(read(Value::Null, None).unwrap().is_empty());
    // Blocks, receipts, logs, then one batch for the retry and its proofs.
    assert_eq!(switch.requests(), 4);
    assert!(read(tag(4, 4), None).unwrap().is_empty());
    for invalid in [
        tag(4, 0xbb),
        tag(HEIGHT, 0xbb),
        tag(HEIGHT + 1, 0x66),
        tag(17, 17),
    ] {
        assert!(
            read(invalid, Some((4, 4)))
                .unwrap_err()
                .find::<NotServed>()
                .is_none()
        );
    }
    for (valid, previous) in [
        (tag(HEIGHT, OWN), (4, 4)),
        (
            block(HEIGHT + 1, 0x66, OWN, vec![], json!([])),
            (HEIGHT, OWN),
        ),
    ] {
        let error = read(valid, Some(previous)).unwrap_err();
        assert_eq!(
            error.find::<NotServed>(),
            Some(&NotServed { position: HEIGHT })
        );
    }
    script.exhausted();
}

#[test]
fn a_distant_finalized_tag_must_match_the_block_at_its_height() {
    let tx = transaction(0, 1, &account(2), 1);
    let wire = block(HEIGHT, OWN, 4, vec![tx], json!([]));
    for hash_at_ten in [0xbb, 0xaa] {
        let script = Script::new([
            Reply::ok("eth_getBlockByNumber", wire.clone()),
            Reply::ok("eth_getBlockReceipts", Value::Null),
            no_logs(),
            Reply::ok("eth_getBlockReceipts", Value::Null),
            proof(HEIGHT, OWN),
            Reply::ok("eth_blockNumber", json!("0x10")),
            Reply::ok(
                "eth_getBlockByNumber",
                block(10, 0xaa, 9, vec![], json!([])),
            )
            .expecting(json!(["finalized", false])),
            proof(10, hash_at_ten),
        ]);
        let chain = connect(&script, &config());
        let error = block_on(chain.blocks(HEIGHT, HEIGHT)).unwrap_err();
        assert_eq!(error.find::<NotServed>().is_some(), hash_at_ten == 0xaa);
        script.exhausted();
    }
}

#[test]
fn a_receipt_retry_rejects_a_different_fork() {
    let script = Script::new([]);
    let chain = connect(&script, &config());
    let to = account(2);
    let wire = block(HEIGHT, OWN, 4, vec![transaction(0, 1, &to, 1)], json!([]));
    for (header, mined) in [(0xbb, OWN), (OWN, 0xbb), (OWN, OWN)] {
        let mut retry = receipt(0, 1, &to, 1, vec![]);
        retry["blockHash"] = json!(hash(mined));
        script.push([
            Reply::ok("eth_getBlockByNumber", wire.clone()),
            Reply::ok("eth_getBlockReceipts", Value::Null),
            no_logs(),
            Reply::ok("eth_getBlockReceipts", json!([retry])),
            proof(HEIGHT, header),
            Reply::ok("eth_blockNumber", json!("0x10")),
            Reply::ok("eth_getBlockByNumber", Value::Null),
        ]);
        let run = block_on(chain.blocks(HEIGHT, HEIGHT));
        if header == OWN && mined == OWN {
            assert_eq!(run.unwrap().len(), 1);
        } else {
            assert!(run.unwrap_err().find::<NotServed>().is_none());
        }
    }
    script.exhausted();
}

#[test]
fn a_split_retry_checks_even_the_receipts_after_a_null() {
    let to = account(2);
    let txs = vec![transaction(0, 1, &to, 1), transaction(1, 1, &to, 1)];
    let wire = block(HEIGHT, OWN, 4, txs, json!([]));
    let mut other = receipt(1, 1, &to, 1, vec![]);
    other["transactionHash"] = json!(hash(0x100));
    let missing = || Reply::ok("eth_getTransactionReceipt", Value::Null);
    let script = Script::new([
        Reply::ok("eth_getBlockByNumber", wire.clone()),
        Reply::failure("eth_getBlockReceipts", -32_601, "unsupported"),
        missing(),
        missing(),
        no_logs(),
        missing(),
        Reply::ok("eth_getTransactionReceipt", other),
        proof(HEIGHT, OWN),
        Reply::ok("eth_blockNumber", json!("0x10")),
        Reply::ok("eth_getBlockByNumber", wire).expecting(json!(["finalized", false])),
    ]);
    let split = ::rpc::Split::new(script.clone(), std::num::NonZeroUsize::new(1));
    let client = Client::new(Arc::new(split), config().native());
    let chain = Factory::from(config()).chain(&client);
    let error = block_on(chain.blocks(HEIGHT, HEIGHT)).unwrap_err();
    assert_eq!(error.kind, error::Kind::Aborted);
    script.exhausted();
}

#[test]
fn a_successful_retry_resumes_the_run_with_the_next_block() {
    let to = account(2);
    let tx = |i| transaction(i, 1, &to, 1);
    let reply = |i| Reply::ok("eth_getTransactionReceipt", receipt(i, 1, &to, 1, vec![]));
    let mut next = tx(2);
    next["blockHash"] = json!(hash(0x66));
    next["blockNumber"] = json!("0x6");
    next["transactionIndex"] = json!("0x0");
    let mut reverted = receipt(0, 1, &to, 0, vec![]);
    reverted["blockHash"] = json!(hash(0x66));
    reverted["blockNumber"] = json!("0x6");
    reverted["transactionHash"] = next["hash"].clone();
    let script = Script::new([
        Reply::ok(
            "eth_getBlockByNumber",
            block(5, OWN, 4, vec![tx(0), tx(1)], json!([])),
        ),
        Reply::ok(
            "eth_getBlockByNumber",
            block(6, 0x66, OWN, vec![next], json!([])),
        ),
        Reply::failure("eth_getBlockReceipts", -32_601, "unsupported"),
        Reply::failure("eth_getBlockReceipts", -32_601, "unsupported"),
        Reply::ok("eth_getTransactionReceipt", Value::Null),
        reply(1),
        Reply::ok("eth_getTransactionReceipt", reverted),
        no_logs(),
        reply(0),
        reply(1),
        proof(HEIGHT, OWN),
        Reply::ok("eth_blockNumber", json!("0x10")),
        Reply::ok("eth_getBlockByNumber", Value::Null),
    ]);
    let chain = connect(&script, &config());
    let run = block_on(chain.blocks(5, 6)).unwrap();
    assert_eq!(run.len(), 2);
    assert!(matches!(
        run[1].transactions.0[0].state,
        TransactionState::Reverted(_)
    ));
    script.exhausted();
}

#[test]
fn finality_does_not_pass_the_tip() {
    let script = Script::new([Reply::ok(
        "eth_getBlockByNumber",
        block(20, 0xcc, 0xbb, vec![], json!([])),
    )
    .expecting(json!(["finalized", false]))]);
    let chain = connect(&script, &config());

    assert!(block_on(chain.finality(Tips { position: 16 })).is_err());
    script.exhausted();
}

#[test]
fn a_block_becomes_double_entry_legs() {
    let script = Script::new([]);
    let chain = connect(&script, &config());
    let b = account(0xb);
    let transactions = vec![
        transaction(0, 0xa, &b, 1000),
        transaction(1, 0xc, TOKEN, 0),
        transaction(2, 0xe, &b, 9),
    ];
    let logs = vec![
        log(1, TOKEN, &account(0xc), &account(0xd), 7, 0),
        log(1, TOKEN, &account(0), &account(0xd), 3, 1),
        log(1, OTHER_TOKEN, &account(0xc), &account(0xd), 5, 2),
        log(1, TOKEN, &account(0xc), &account(0), 2, 3),
    ];
    // Token legs come from `eth_getLogs`, not from the receipts.
    let receipts = json!([
        receipt(0, 0xa, &b, 1, vec![]),
        receipt(1, 0xc, TOKEN, 1, vec![]),
        receipt(2, 0xe, &b, 0, vec![]),
    ]);
    let withdrawals = json!([{"index": "0x9", "validatorIndex": "0x1", "address": account(0xf), "amount": "0x3"}]);
    script.push([
        Reply::ok(
            "eth_getBlockByNumber",
            block(HEIGHT, OWN, 0x44, transactions, withdrawals),
        )
        .expecting(json!(["0x5", true])),
        Reply::ok("eth_getBlockReceipts", receipts).expecting(json!([hash(OWN)])),
        Reply::ok("eth_getLogs", json!(logs)).expecting(filter("0x5", "0x5")),
    ]);
    let block = block_on(chain.block(HEIGHT)).unwrap().unwrap();
    script.exhausted();

    let native = Asset::native(network());
    let token = Asset {
        network: network(),
        id: TOKEN.to_owned(),
    };
    let fee = |payer| Leg::Fee {
        address: address(payer),
        asset: native.clone(),
        amount: atomic(42_000),
    };
    assert_eq!(block.header.position, 5);
    assert_eq!(
        block.header.parent.as_ref().unwrap().hash.0,
        hex(&hash(0x44))
    );
    let [ether, tokens, reverted] = block.transactions.0.as_slice() else {
        panic!("three transactions");
    };
    assert_eq!(ether.state, TransactionState::Succeeded);
    assert_eq!(ether.order, Some(0));
    assert_eq!(
        ether.legs,
        vec![
            Leg::Spent {
                address: address(0xa),
                asset: native.clone(),
                amount: atomic(1000),
                coin: None
            },
            Leg::Received {
                address: base::Address::new(network(), b.clone()),
                asset: native.clone(),
                amount: atomic(1000),
                coin: None
            },
            fee(0xa),
        ]
    );
    assert_eq!(
        tokens.legs,
        vec![
            Leg::Spent {
                address: address(0xc),
                asset: token.clone(),
                amount: atomic(7),
                coin: None
            },
            Leg::Received {
                address: address(0xd),
                asset: token.clone(),
                amount: atomic(7),
                coin: None
            },
            Leg::Minted {
                address: address(0xd),
                asset: token.clone(),
                amount: atomic(3)
            },
            // The unlisted token's transfer has no leg.
            Leg::Burned {
                address: address(0xc),
                asset: token,
                amount: atomic(2)
            },
            fee(0xc),
        ]
    );
    assert_eq!(
        reverted.state,
        TransactionState::Reverted(Some(Reason::Reverted))
    );
    assert_eq!(reverted.legs, vec![fee(0xe)]);
    assert_eq!(
        block.rewards,
        vec![Reward {
            index: 9,
            address: address(0xf),
            asset: native,
            amount: atomic(3_000_000_000),
        }]
    );
}

#[test]
fn blocks_are_fetched_in_batches_and_must_link() {
    let script = Script::new([]);
    let chain = connect(&script, &config());
    script.push([
        Reply::ok(
            "eth_getBlockByNumber",
            block(5, 0x55, 0x44, vec![], json!([])),
        ),
        Reply::ok(
            "eth_getBlockByNumber",
            block(6, 0x66, 0x55, vec![], json!([])),
        ),
        no_logs(),
    ]);
    let run = block_on(chain.blocks(5, 6)).unwrap();
    assert_eq!(run.len(), 2);
    let kept = run.last().unwrap().clone();

    // The chain reorganised block 6 away: the refetched run no longer holds it.
    script.push([
        Reply::ok(
            "eth_getBlockByNumber",
            block(6, 0x67, 0x55, vec![], json!([])),
        ),
        no_logs(),
    ]);
    let refetched = block_on(chain.blocks(6, 6)).unwrap();
    assert!(!refetched.contains(&kept));

    // A block that names another parent does not link.
    script.push([
        Reply::ok(
            "eth_getBlockByNumber",
            block(5, 0x55, 0x44, vec![], json!([])),
        ),
        Reply::ok(
            "eth_getBlockByNumber",
            block(6, 0x66, 0x99, vec![], json!([])),
        ),
        no_logs(),
    ]);
    let error = block_on(chain.blocks(5, 6)).unwrap_err();
    assert!(format!("{error:#}").contains("does not link"), "{error:#}");

    // A block the node does not hold yet is an error, never a skipped height.
    script.push([Reply::ok("eth_getBlockByNumber", Value::Null)]);
    assert!(block_on(chain.block(7)).is_err());
    script.exhausted();
}

#[test]
fn a_wrong_receipt_aborts_a_normal_block_fetch() {
    let to = account(2);
    let txs = vec![transaction(0, 1, &to, 1), transaction(1, 1, &to, 1)];
    let wire = block(HEIGHT, OWN, 4, txs, json!([]));
    let mut config = config();
    config.tokens.clear();
    for (field, wrong) in [
        ("blockHash", hash(0xbb)),
        ("blockNumber", "0x6".to_owned()),
        ("transactionHash", hash(0x100)),
        ("transactionIndex", "0x0".to_owned()),
    ] {
        let mut other = receipt(1, 1, &to, 0, vec![]);
        other[field] = json!(wrong);
        let replies = json!([receipt(0, 1, &to, 1, vec![]), other]);
        let script = Script::new([
            Reply::ok("eth_getBlockByNumber", wire.clone()),
            Reply::ok("eth_getBlockReceipts", replies),
        ]);
        let chain = connect(&script, &config);
        let error = block_on(chain.blocks(HEIGHT, HEIGHT)).unwrap_err();
        assert_eq!(error.kind, error::Kind::Aborted, "{field}");
        script.exhausted();
    }
}

#[test]
fn individual_receipts_are_checked_even_after_a_null() {
    let to = account(2);
    let txs = vec![transaction(0, 1, &to, 1), transaction(1, 1, &to, 1)];
    let mut other = receipt(1, 1, &to, 1, vec![]);
    other["blockHash"] = json!(hash(0xbb));
    let script = Script::new([
        Reply::ok(
            "eth_getBlockByNumber",
            block(HEIGHT, OWN, 4, txs, json!([])),
        ),
        Reply::failure("eth_getBlockReceipts", -32_601, "unsupported"),
        Reply::ok("eth_getTransactionReceipt", Value::Null),
        Reply::ok("eth_getTransactionReceipt", other),
    ]);
    let chain = connect(&script, &config());
    let error = block_on(chain.blocks(HEIGHT, HEIGHT)).unwrap_err();
    assert_eq!(error.kind, error::Kind::Aborted);
    script.exhausted();
}

#[test]
fn receipts_fall_back_to_one_call_per_transaction() {
    let script = Script::new([]);
    let chain = connect(&script, &config());
    let b = account(0xb);
    let head = || block(5, 0x55, 0x44, vec![transaction(0, 0xa, &b, 1)], json!([]));
    script.push([
        Reply::ok("eth_getBlockByNumber", head()),
        Reply::failure("eth_getBlockReceipts", -32_601, "the method does not exist"),
        Reply::ok("eth_getTransactionReceipt", receipt(0, 0xa, &b, 1, vec![]))
            .expecting(json!([hash(0x100)])),
        no_logs(),
        // Remembered: the next block asks per transaction at once.
        Reply::ok("eth_getBlockByNumber", head()),
        Reply::ok("eth_getTransactionReceipt", receipt(0, 0xa, &b, 1, vec![])),
        no_logs(),
    ]);
    assert_eq!(
        block_on(chain.block(5))
            .unwrap()
            .unwrap()
            .transactions
            .0
            .len(),
        1
    );
    assert_eq!(
        block_on(chain.block(5))
            .unwrap()
            .unwrap()
            .transactions
            .0
            .len(),
        1
    );
    script.exhausted();
}

#[test]
fn a_refused_log_range_is_halved_and_logs_must_be_of_the_fetched_blocks() {
    let script = Script::new([]);
    let chain = connect(&script, &config());
    let blocks = |sixth: u64| {
        let mut mined = receipt(0, 0xc, TOKEN, 1, vec![]);
        mined["blockNumber"] = json!("0x6");
        mined["blockHash"] = json!(hash(sixth));
        [
            Reply::ok(
                "eth_getBlockByNumber",
                block(5, 0x55, 0x44, vec![], json!([])),
            ),
            Reply::ok(
                "eth_getBlockByNumber",
                block(
                    6,
                    sixth,
                    0x55,
                    vec![transaction(0, 0xc, TOKEN, 0)],
                    json!([]),
                ),
            ),
            Reply::ok("eth_getBlockReceipts", json!([mined])).expecting(json!([hash(sixth)])),
        ]
    };
    let mut moved = log(0, TOKEN, &account(0xc), &account(0xd), 7, 0);
    moved["blockNumber"] = json!("0x6");
    moved["blockHash"] = json!(hash(0x66));

    // Too wide a range for the node (Alchemy's answer): one block at a time.
    script.push(blocks(0x66));
    script.push([
        Reply::failure(
            "eth_getLogs",
            -32_602,
            "Log response size exceeded. You can make eth_getLogs requests with up to a 2K block range and no limit on the response size, or you can request any block range with a cap of 10K logs in the response.",
        )
        .expecting(filter("0x5", "0x6")),
        no_logs().expecting(filter("0x5", "0x5")),
        Reply::ok("eth_getLogs", json!([moved])).expecting(filter("0x6", "0x6")),
    ]);
    let run = block_on(chain.blocks(5, 6)).unwrap();
    let token = Asset {
        network: network(),
        id: TOKEN.to_owned(),
    };
    assert_eq!(
        run[1].transactions.0[0].legs[..2],
        [
            Leg::Spent {
                address: address(0xc),
                asset: token.clone(),
                amount: atomic(7),
                coin: None
            },
            Leg::Received {
                address: address(0xd),
                asset: token,
                amount: atomic(7),
                coin: None
            },
        ]
    );

    // An answer over the response bound is halved the same way.
    script.push(blocks(0x66));
    script.push([
        Reply::result(
            "eth_getLogs",
            Err(::rpc::Error::TooLarge(
                "JSON-RPC response exceeded its configured limit".to_owned(),
            )),
        ),
        no_logs().expecting(filter("0x5", "0x5")),
        no_logs().expecting(filter("0x6", "0x6")),
    ]);
    assert_eq!(block_on(chain.blocks(5, 6)).unwrap().len(), 2);

    // Logs of a block the chain replaced since: retry.
    script.push(blocks(0x67));
    script.push([Reply::ok("eth_getLogs", json!([moved]))]);
    let error = block_on(chain.blocks(5, 6)).unwrap_err();
    assert!(format!("{error:#}").contains("another block"), "{error:#}");

    // One block the node still refuses is an error.
    script.push(blocks(0x66).into_iter().skip(1));
    script.push([Reply::failure("eth_getLogs", -32_602, "too large")]);
    assert!(block_on(chain.blocks(6, 6)).is_err());

    // The logs' node trails the blocks' one (one URL, several nodes): the
    // run ends before the block it has not reached, without an error.
    let ahead = |head: &str| {
        Reply::failure(
            "eth_getLogs",
            -32_602,
            &format!("block range extends beyond current head block: requested 6, head {head}"),
        )
    };
    script.push(blocks(0x66));
    script.push([
        ahead("5").expecting(filter("0x5", "0x6")),
        no_logs().expecting(filter("0x5", "0x5")),
        ahead("5").expecting(filter("0x6", "0x6")),
    ]);
    let run = block_on(chain.blocks(5, 6)).unwrap();
    assert_eq!(run.len(), 1, "block 6 waits for the next step");
    script.exhausted();
}

fn hex(text: &str) -> Vec<u8> {
    alloy_primitives::hex::decode(text).unwrap()
}

#[test]
fn a_chain_over_a_swap_follows_its_replacement() {
    let old = Script::new([]);
    let swap = Arc::new(::rpc::Swap::new(Arc::new(old.clone()), Vec::new()));
    let config = config();
    let chain = Factory::from(config.clone()).chain(&Client::new(swap.clone(), config.native()));
    let tips = |script: &Script, produced: &str| {
        script.push([Reply::ok("eth_blockNumber", json!(produced))]);
        block_on(chain.tips()).unwrap().position
    };
    assert_eq!(tips(&old, "0xa"), 10);

    let next = Script::new([]);
    swap.replace(Arc::new(next.clone()), Vec::new());
    assert_eq!(tips(&next, "0x14"), 20);
    old.exhausted();
    next.exhausted();
}

#[test]
fn a_block_time_is_a_header_read_and_expired_history_says_so() {
    let script = Script::new([Reply::ok(
        "eth_getBlockByNumber",
        json!({"number": "0x5", "timestamp": "0x64"}),
    )
    .expecting(json!(["0x5", false]))]);
    let chain = connect(&script, &config());
    assert_eq!(block_on(chain.time(5)).unwrap(), Some(100));
    script.push([Reply::failure(
        "eth_getBlockByNumber",
        4444,
        "pruned history unavailable",
    )]);
    let error = block_on(chain.time(3)).unwrap_err();
    assert_eq!(
        error.find::<NotServed>().copied(),
        Some(NotServed { position: 3 })
    );
    script.push([Reply::failure(
        "eth_getBlockByNumber",
        4444,
        "pruned history unavailable",
    )]);
    let error = block_on(chain.block(3)).unwrap_err();
    assert_eq!(
        error.find::<NotServed>().copied(),
        Some(NotServed { position: 3 })
    );
    script.exhausted();
}

#[test]
fn the_settings_batch_is_the_indexers_step() {
    let stored = base::NetworkConfig {
        network: network(),
        chain_id: Some("1".to_owned()),
        testnet: false,
        block_time: std::time::Duration::from_secs(12),
        confirmations: 4,
        max_depth: None,
        explorer_address: None,
        explorer_transaction: None,
        settings: json!({"batch": 2}),
        assets: Vec::new(),
    };
    let config = Config::try_from(&stored).unwrap();
    assert_eq!(config.batch, 2);
    let defaults = base::NetworkConfig {
        settings: json!({}),
        ..stored
    };
    assert_eq!(
        Config::try_from(&defaults).unwrap().batch,
        base::DEFAULT_BATCH
    );

    // Nothing kept yet, an index from block 13.
    let memory = Arc::new(Memory::new());
    let script = Script::new([]);
    let service = Factory::from(config)
        .service(
            &memory.storage(Arc::new(base::NoHoldings)),
            Arc::new(script.clone()),
        )
        .unwrap();
    let alice = base::WalletIndex {
        address: address(0xa1),
        asset: Asset::native(network()),
        requested_from: 13,
        birthday: 13,
        progress: base::Progress::default(),
    };
    block_on(base::WalletIndexStore::insert(&*memory, &alice)).unwrap();
    // From block 13 with the tip at 16: two blocks a step, not the default 100.
    script.push([
        Reply::ok("eth_blockNumber", json!("0x10")),
        Reply::ok(
            "eth_getBlockByNumber",
            block(12, 0xcc, 0xbb, vec![], json!([])),
        )
        .expecting(json!(["finalized", false])),
        Reply::ok(
            "eth_getBlockByNumber",
            block(13, 0xdd, 0xcc, vec![], json!([])),
        )
        .expecting(json!(["0xd", true])),
        Reply::ok(
            "eth_getBlockByNumber",
            block(14, 0xee, 0xdd, vec![], json!([])),
        )
        .expecting(json!(["0xe", true])),
    ]);
    let next = block_on(service.indexer.next()).unwrap();
    assert!(matches!(next, base::Next::Indexed(header) if header.position == 14));
    script.exhausted();
}

#[test]
fn a_network_builds_with_its_node_down_and_asks_it_nothing() {
    let script = Script::new([]);
    let node = Faults::new(script.clone());
    let switch = node.switch();
    switch.down(true);
    let storage = Arc::new(Memory::new()).storage(Arc::new(base::NoHoldings));
    let service = Factory::from(config())
        .service(&storage, Arc::new(node))
        .unwrap();
    let chain = service.dated.unwrap();
    script.exhausted();

    switch.down(false);
    script.push([Reply::ok("eth_blockNumber", json!("0x10"))]);
    assert_eq!(block_on(chain.tips()).unwrap(), Tips { position: 16 });
    script.exhausted();
}

/// A tip at 20 with a finalized block at 12, behind the depth estimate of 16.
fn confirmed_at_12() -> [Reply; 2] {
    [
        Reply::ok("eth_blockNumber", json!("0x14")),
        Reply::ok(
            "eth_getBlockByNumber",
            block(12, 0xcc, 0xbb, vec![], json!([])),
        )
        .expecting(json!(["finalized", false])),
    ]
}

#[test]
fn each_balance_and_receipt_shares_one_request_with_its_block_proof() {
    let script = Script::new(confirmed_at_12());
    let node = Faults::new(script.clone());
    let switch = node.switch();
    let config = config();
    let rpc = Client::new(Arc::new(node), config.native());
    let chain = Factory::from(config).chain(&rpc);

    // Even the first read on an unchanged node must reject the wrong hash.
    script.push([Reply::ok("eth_getBalance", json!("0x1")), proof(12, 0xdd)]);
    let balance = block_on(chain.balance(&address(1), &Asset::native(network()), 12));
    assert!(balance.is_err());
    // Tip, finalized tag, then the balance and proof together.
    assert_eq!(switch.requests(), 3);

    script.push(confirmed_at_12());
    script.push([
        proof(12, 0xcc),
        Reply::ok("eth_getTransactionReceipt", Value::Null),
        proof(12, 0xcc),
    ]);
    let id = TransactionId::new(network(), hash(0xab));
    assert!(block_on(chain.confirm(&id, 12)).unwrap().is_some());
    assert_eq!(switch.requests(), 6);
    script.exhausted();
}

#[test]
fn a_balance_is_read_at_the_finalized_block() {
    let owner = account(0xb1);
    let usdc = Asset {
        network: network(),
        id: TOKEN.to_owned(),
    };
    let script = Script::new([]);
    let chain = connect(&script, &config());
    script.push(confirmed_at_12());
    script
        .push([Reply::ok("eth_getBalance", json!("0xde0b6b3a7640000"))
            .expecting(json!([owner, "0xc"]))]);
    script.push([proof(12, 0xcc)]);
    script.push(confirmed_at_12());
    script.push([proof(12, 0xcc)]);
    script.push([Reply::ok(
        "eth_call",
        json!("0x00000000000000000000000000000000000000000000000000000000004c4b40"),
    )
    .expecting(json!([
        { "to": TOKEN, "data": format!("0x70a08231{:0>64}", &owner[2..]) },
        "0xc",
    ]))]);

    script.push([proof(12, 0xcc)]);
    let native = block_on(chain.balance(&address(0xb1), &Asset::native(network()), 5));
    let token = block_on(chain.balance(&address(0xb1), &usdc, 12));

    assert_eq!(
        native.unwrap(),
        Some(Holding {
            position: 12,
            amount: Decimal::from(1_000_000_000_000_000_000_u64)
        })
    );
    assert_eq!(
        token.unwrap(),
        Some(Holding {
            position: 12,
            amount: Decimal::from(5_000_000)
        })
    );
    script.exhausted();
}

#[test]
fn a_balance_at_a_block_not_finalized_yet_is_not_answerable() {
    let script = Script::new(confirmed_at_12());
    let chain = connect(&script, &config());

    let read = block_on(chain.balance(&address(0xb1), &Asset::native(network()), 13));

    assert_eq!(read.unwrap(), None, "finalized 12 is below 13");
    script.exhausted();
}

#[test]
fn a_transaction_is_confirmed_by_its_receipt_at_the_finalized_block() {
    let script = Script::new([]);
    let chain = connect(&script, &config());
    let id = TransactionId::new(network(), hash(0xab));
    let receipt =
        |block: Value| Reply::ok("eth_getTransactionReceipt", block).expecting(json!([hash(0xab)]));
    // Mined at 10, final through 12, succeeded or reverted; at 14 (reverted),
    // not final yet; not mined.
    let mined = |block: &str, status: &str| json!({ "blockNumber": block, "status": status });
    for (index, (mined, found, reverted)) in [
        (mined("0xa", "0x1"), Some(10), false),
        (mined("0xa", "0x0"), Some(10), true),
        (mined("0xe", "0x0"), None, false),
        (Value::Null, None, false),
    ]
    .into_iter()
    .enumerate()
    {
        script.push(confirmed_at_12());
        if index > 0 {
            script.push([proof(12, 0xcc)]);
        }
        script.push([receipt(mined), proof(12, 0xcc)]);
        let confirmed = block_on(chain.confirm(&id, 12)).unwrap();
        assert_eq!(
            confirmed,
            Some(Confirmed {
                position: 12,
                found,
                reverted
            })
        );
    }
    // Not finalized through 13 yet: no receipt asked.
    script.push(confirmed_at_12());
    script.push([proof(12, 0xcc)]);
    assert_eq!(block_on(chain.confirm(&id, 13)).unwrap(), None);
    script.exhausted();
}
