//! Wallets: create one (import a key, watch an address, or generate); tag
//! or untag one; its indexes, one per asset (create from a start,
//! reconcile; the id a route reads or changes one by); and an ordered send
//! from one, a queued job. A wallet is named by its id; its
//! address is taken in its chain's canonical form.

use base::{Address, Birthday, Container, Decimal, WalletIndexTarget};
use dsql::Conn;
use tasks::Worker as _;

use error::{Error, ResultExt as _, bail, ensure};

use super::{
    Transport, network_label,
    tasks::Queue,
    workers::broadcast::{Broadcast, SendIntent},
};
use crate::db::Db;
use crate::models::{
    Id, Wallet, int, leg, transaction,
    wallet::{self, WalletId},
    wallet_index::{self, WalletIndex, WalletIndexId},
};

/// A wallet to create in `network`, without indexes: with `secret`, its key
/// imported and kept; else with `address`, the address watched without a
/// key; with neither, a new key generated and kept.
pub(crate) struct NewWallet {
    pub(crate) network: base::Network,
    /// A raw private key in the chain's import format.
    pub(crate) secret: Option<String>,
    /// Address text in any form the chain accepts; with `secret`, the
    /// address the key must derive.
    pub(crate) address: Option<String>,
    /// The caller's own reference for the wallet.
    pub(crate) external_id: Option<String>,
}

/// The one payment of a send, as written.
pub(crate) struct Transfer {
    /// Recipient address text, as the wallet's chain writes it.
    pub(crate) destination: String,
    /// Exact positive decimal in display units.
    pub(crate) amount: String,
    /// How fast it should land.
    pub(crate) fee: base::FeeLevel,
}

/// Creates `new`, and whether it was created: an address already kept
/// answers its wallet as is, except that importing the key of a watch-only
/// wallet keeps the key, and an external id is kept on a wallet that has
/// none.
///
/// # Errors
///
/// Not found for an unconfigured network; invalid for a malformed address
/// or key, or a key that derives another address; already exists for a kept
/// wallet with another external id (nothing written); unavailable when
/// generation or the store is.
pub(crate) async fn create(
    container: &Container<Transport>,
    conn: &mut Conn,
    new: NewWallet,
) -> Result<(bool, Wallet), Error> {
    let factory = &container.service(&new.network)?.wallets.factory;
    let given = new
        .address
        .map(|text| factory.parse_address(&text))
        .transpose()
        .field("address", "not an address of this network")?;
    let mut row = if let Some(secret) = new.secret {
        let wallet = factory
            .from_pk_text(&secret)
            .await
            .field("secret", "not a key of this chain")?;
        if let Some(given) = given.filter(|given| given != wallet.address()) {
            let derived = &wallet.address().value;
            bail!(
                InvalidArgument,
                field = "address",
                "the key derives {derived}, not {}",
                given.value
            );
        }
        Wallet::try_from(&*wallet)
    } else if let Some(address) = given {
        Wallet::from_address(&address)
    } else {
        let wallet = factory.from_pk(factory.generate().await?).await?;
        Wallet::try_from(&*wallet)
    }?;
    row.external_id = new.external_id;
    let written = dsql::begin(conn, async |tx| {
        dsql::lock(tx, "wallet", row.id.as_ref()).await?;
        let kept = wallet::db::get(tx, &row.id).await.optional()?;
        let other = kept.and_then(|kept| kept.external_id);
        if other.is_some() && row.external_id.is_some() && other != row.external_id {
            return Ok::<_, error::Error>(None);
        }
        let created = wallet::db::insert(tx, &row).await?;
        Ok(Some((
            created,
            wallet::db::get(tx, &row.id).await.optional()?,
        )))
    })
    .await?;
    let Some((created, wallet)) = written else {
        bail!(AlreadyExists, "the wallet is kept with another external_id");
    };
    let wallet = wallet.ok_or_else(|| Error::not_found("wallet is unknown"))?;
    Ok((created, wallet))
}

/// Tags wallet `id` with `tag` (`add`; twice keeps one tag), or untags it.
///
/// # Errors
///
/// Invalid for a malformed address (the tag is the request's to
/// validate); not found for an unconfigured network, an unknown wallet, or
/// untagging a tag it does not carry; the store.
pub(crate) async fn set_tag(
    container: &Container<Transport>,
    conn: &mut Conn,
    id: &WalletId,
    tag: String,
    add: bool,
) -> Result<(), Error> {
    let id = WalletId::of(&container.parse(id)?)?;
    let changed = dsql::begin(conn, async |tx| {
        dsql::lock(tx, "wallet", id.as_ref()).await?;
        wallet::db::update_tag(tx, &id, &tag, add).await
    })
    .await?
    .ok_or_else(|| Error::not_found("wallet is unknown"))?;
    ensure!(add || changed, NotFound, "no such tag");
    Ok(())
}

/// Indexes wallet `id` in `asset` from `start` (`None`: the chain's tip),
/// at once (its target, [`WalletIndexTarget`], kept by the store); and
/// whether it was created: an asset already indexed answers its index as
/// is. A start the node no longer serves moves forward; on a chain that
/// reads balances the index starts below the chain's line instead, its
/// balance read at the final block.
///
/// # Errors
///
/// Invalid for a malformed address or a start below the chain's tip less
/// the network's `max_depth`; not found
/// for an unknown wallet or an unconfigured network or asset; unavailable
/// when the node or the store is. Holds no connection while the node is
/// asked.
pub(crate) async fn create_index(
    container: &Container<Transport>,
    db: &Db,
    id: &WalletId,
    asset: &str,
    start: Option<u64>,
) -> Result<(bool, WalletIndex), Error> {
    let address = container.parse(id)?;
    let asset = asset_info(container, &address.network, asset)?.asset;
    let index = WalletIndexId::of(&address, &asset)?;
    let wallet = dsql::with_conn(db, async |c| {
        wallet::db::get(c, &index.wallet).await.optional()
    });
    let Some(mut wallet) = wallet.await? else {
        bail!(NotFound, "wallet is unknown");
    };
    if let Some(index) = wallet.indexes.remove(&asset.id) {
        return Ok((false, index));
    }
    let service = container.service(&address)?;
    let start = start.map_or(Birthday::Fresh, Birthday::At);
    let target = WalletIndexTarget::new(service.indexer.chain(), address, asset)
        .with_settle(service.balances.is_some());
    service
        .storage
        .indexes
        .insert(&target.with_birthday(start))
        .await?;
    let created = dsql::with_conn(db, async |c| {
        wallet_index::db::get_at_tip(c, &index).await.optional()
    });
    let created = created
        .await?
        .ok_or_else(|| Error::not_found("no such index"))?;
    Ok((true, created))
}

/// Reads wallet `id`'s index of `asset` again from the chain's balance
/// (design 083 §9.1): in one write, its mined legs above the chain's final
/// block `F` (the indexer's last read) are deleted and its progress unset,
/// its birthday below the line, so the indexer settles it at a final block `S` and reads on from `S + 1`;
/// its pending legs stay. The index.
///
/// # Errors
///
/// Invalid for a malformed address or asset; not found for an unconfigured
/// network or no such index; failed precondition on a chain that reads no balance, or
/// for a paused or `no_data` index; unavailable before the indexer read the
/// final block, or when the store is.
pub(crate) async fn reconcile(
    container: &Container<Transport>,
    conn: &mut Conn,
    id: &WalletId,
    asset: &str,
) -> Result<WalletIndex, Error> {
    let (address, index) = index_id(container, id, asset)?;
    let service = container.service(&address)?;
    ensure!(
        service.balances.is_some(),
        FailedPrecondition,
        "this chain reads no balance to reconcile with"
    );
    let stats = service.indexer.stats();
    let (Some(confirmed), Some(line)) = (stats.confirmed, stats.line) else {
        bail!(
            Unavailable,
            "the indexer has not read the chain's final block yet"
        );
    };
    let (confirmed, below) = (int(confirmed)?, int(line.saturating_sub(1))?);
    let (changed, found) = dsql::begin(conn, async |tx| {
        dsql::lock(tx, "network", &network_label(&address.network)).await?;
        let changed = wallet_index::db::reconcile(tx, &index, below).await?;
        if changed > 0 {
            leg::db::delete_above(tx, &index, confirmed).await?;
        }
        Ok::<_, error::Error>((
            changed,
            wallet_index::db::get_at_tip(tx, &index).await.optional()?,
        ))
    })
    .await?;
    let found = found.ok_or_else(|| Error::not_found("no such index"))?;
    ensure!(
        changed != 0,
        FailedPrecondition,
        "a paused or no_data index is not reconciled"
    );
    Ok(found)
}

/// Enqueues one send job of `asset` from keyed wallet `id`: `transfer`, its
/// amount in the asset's atomic units and its destination parsed by the
/// wallet's chain; the job's id.
///
/// # Errors
///
/// Invalid for a malformed address, amount or destination, or a send the
/// queue refuses; not found for an unconfigured network or asset; failed precondition
/// for a wallet that holds no key, or whose index of the asset (and, for a
/// token, of its native currency) is not kept; unavailable when the store
/// or the queue is.
pub(crate) async fn send(
    container: &Container<Transport>,
    conn: &mut Conn,
    queue: &Queue,
    id: &WalletId,
    asset: &str,
    transfer: Transfer,
) -> Result<tasks::Id, Error> {
    let from = container.parse(id)?;
    let info = asset_info(container, &from.network, asset)?;
    let id = WalletId::of(&from)?;
    // It takes from its asset's index and, for a token, the native one (the
    // fee): each must be kept, or there is no balance to check. Paused or
    // without data, it still sends: the key spends, not the index.
    let mut takes = vec![String::from(WalletIndexId::of(&from, &info.asset)?)];
    if !info.asset.is_native() {
        let native = base::Asset::native(from.network.clone());
        takes.push(WalletIndexId::of(&from, &native)?.into());
    }
    let (keyed, missing) = dsql::read(conn, async |tx| {
        let keyed = wallet::db::is_keyed(tx, &id).await?;
        Ok::<_, Error>((keyed, wallet_index::db::find_missing(tx, &takes).await?))
    })
    .await?;
    ensure!(keyed, FailedPrecondition, "the wallet holds no key here");
    if let Some(id) = missing.into_iter().next() {
        bail!(transaction::Refused::NotIndexed(id));
    }
    let service = container.service(&from.network)?;
    let units = Some(&transfer.amount)
        .filter(|amount| !amount.starts_with('+'))
        .and_then(|amount| amount.parse::<Decimal>().ok())
        .filter(|amount| amount > &Decimal::zero())
        .and_then(|amount| info.atomic(&amount).ok())
        .filter(|units| service.wallets.factory.carries(&info.asset, units))
        .ok_or_else(|| {
            Error::invalid_argument(
                "amount must be a positive exact decimal, unsigned, within the asset's decimals \
                 and the chain's range",
            )
            .field(
                "amount",
                "a positive exact decimal within the asset's decimals and the chain's range",
            )
        })?;
    let to = container
        .parse(&Address::new(from.network.clone(), &transfer.destination))
        .field("destination", "not an address of this network")?;
    let intent = SendIntent {
        chain: from.network.chain.to_string(),
        network: from.network.name.clone(),
        address: from.value.clone(),
        asset: info.asset.id.clone(),
        to: to.value,
        amount: units.to_string(),
        fee: transfer.fee,
    };
    let queued = Broadcast::enqueue(queue, &intent).await?;
    // A send is not unique: it is always queued.
    let (tasks::Admission::Queued(id) | tasks::Admission::Duplicate(id)) = queued;
    let network = super::network_label(&from.network);
    let (wallet, asset, amount) = (&intent.address, &intent.asset, &intent.amount);
    tracing::info!(
        target: crate::events::SEND_QUEUED,
        network, job_id = id.0, wallet, asset, amount
    );
    Ok(id)
}

/// Wallet `id`'s address in its chain's canonical form, and the model id of
/// its index of `asset`.
///
/// # Errors
///
/// Invalid for a malformed address or asset; not found for an unconfigured
/// network.
pub(crate) fn index_id(
    container: &Container<Transport>,
    id: &WalletId,
    asset: &str,
) -> Result<(Address, Id), Error> {
    let address = container.parse(id)?;
    let index = Id::child(WalletId::of(&address)?.id(), &[asset])?;
    Ok((address, index))
}

/// The asset `id` of `network` and its description.
///
/// # Errors
///
/// Not found when the network does not configure it.
fn asset_info(
    container: &Container<Transport>,
    network: &base::Network,
    id: &str,
) -> Result<base::AssetInfo, Error> {
    let asset = base::Asset {
        network: network.clone(),
        id: id.to_owned(),
    };
    container
        .service(network)?
        .assets
        .get(&asset)
        .cloned()
        .ok_or_else(|| Error::not_found("asset is not configured"))
}
