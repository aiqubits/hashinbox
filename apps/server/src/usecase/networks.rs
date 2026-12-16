//! Networks and their nodes. [`Networks`]: every stored network with its
//! nodes and routes, read in one go; registered into the container once at
//! start by its chain ([`Chains`]), a created one at once. After every edit
//! a network as stored is loaded into its transport ([`load`]). Then what
//! is asked of them: every network with its live tip; a network's nodes,
//! and changing them or its routes (each new node asked first, the change
//! stored, then in use).

use std::collections::BTreeMap;

use base::{Container, InfoClient, NetworkConfig, NodeInfo, ServiceFactory};
use tasks::Worker;

use error::{Context as _, Error, Kind, ResultExt as _, bail, ensure};

use super::{
    Open, Served as _, Transport, network_label, now,
    tasks::Queue,
    workers::index::{Index, Target},
};
use dsql::Conn;

use crate::{
    db::Db,
    models::{
        EndpointFailure, Endpoints, Network, Route, Routes, RpcEndpoints, endpoint,
        endpoint_failure, endpoint_route, network,
    },
};

/// Every stored network: its config, nodes and routes, as the database holds
/// them.
pub(crate) struct Networks {
    networks: Vec<Network>,
    /// Where they were read, and where the transports [`Self::register`]
    /// builds turn off and count their stored nodes.
    db: Db,
}

impl Networks {
    /// The networks read on `conn` with their assets, nodes, routes and
    /// index: one read; the transports built count their nodes in `db`.
    ///
    /// # Errors
    ///
    /// The read.
    pub(crate) async fn new(conn: &mut Conn, db: Db) -> error::Result<Self> {
        let networks = network::db::find_all(conn).await?;
        Ok(Self { networks, db })
    }

    /// Every indexed network of a chain in `chains`, registered by it
    /// ([`Chains`]); one of another chain is left out. Main only, once.
    pub(crate) fn register(&self, chains: &Chains, container: &Container<Transport>) {
        for network in self.networks.iter().filter(|network| network.enabled) {
            if let Some(mount) = chains.mount(&network.chain) {
                (mount.register)(container, network, self.db.clone(), mount.open);
            }
        }
    }
}

/// `stored`, `network` as stored, its nodes and routes into its transport
/// (`Transport::load`); none: no node. No chain types: the transport kept
/// its reader.
///
/// # Errors
///
/// A network that is not registered, or what the transport refuses.
pub(crate) fn load(
    container: &Container<Transport>,
    network: &base::Network,
    stored: Option<&Network>,
) -> error::Result<()> {
    let transport = container.transport(network)?;
    let Some(stored) = stored else {
        return transport.load(&Endpoints::default(), &[]);
    };
    transport.load(&stored.endpoints, &stored.routes)
}

/// Every chain the server runs, by name: how a network of it is checked and
/// registered, without naming its types (main names them, once).
#[derive(Default)]
pub(crate) struct Chains(Vec<Mount>);

/// One chain of [`Chains`].
struct Mount {
    chain: base::Chain,
    /// Its config read as the chain reads it (`F::new`), asking no node.
    check: fn(&NetworkConfig) -> error::Result<()>,
    /// A transport read by its `I` (`Transport::new::<I>`), its stored
    /// nodes turned off and counted in the database, loaded with its nodes
    /// and routes, registered with its `F`.
    register: fn(&Container<Transport>, &Network, Db, Open),
    /// Each node's transport.
    open: Open,
}

impl Chains {
    /// `F::CHAIN` added: its nodes JSON-RPC over HTTP, read by `I`, its
    /// networks built by `F`.
    #[must_use]
    pub(crate) fn with<I: InfoClient + 'static, F: ServiceFactory>(self) -> Self {
        self.over::<I, F>(super::nodes::http)
    }

    /// [`Self::with`], each node's transport `open`'s.
    #[must_use]
    pub(crate) fn over<I: InfoClient + 'static, F: ServiceFactory>(mut self, open: Open) -> Self {
        self.0.push(Mount {
            chain: F::CHAIN,
            check: check::<F>,
            register: register::<I, F>,
            open,
        });
        self
    }

    /// The chains' names, in the order added.
    pub(crate) fn names(&self) -> Vec<String> {
        self.0.iter().map(|mount| mount.chain.to_string()).collect()
    }

    /// The chain named `chain`; none: not run here.
    fn mount(&self, chain: &str) -> Option<&Mount> {
        self.0.iter().find(|mount| mount.chain.as_str() == chain)
    }
}

/// `config` read by `F`.
fn check<F: ServiceFactory>(config: &NetworkConfig) -> error::Result<()> {
    F::new(config)?;
    Ok(())
}

/// `network` registered into `container`, as [`Mount::register`] says.
fn register<I: InfoClient + 'static, F: ServiceFactory>(
    container: &Container<Transport>,
    network: &Network,
    db: Db,
    open: Open,
) {
    let config = NetworkConfig::from(network);
    let transport = Transport::new::<I>(&config, db, open);
    // Every stored URL was checked when stored; one that no longer
    // builds is left out, and the API shows it without state.
    let _ = transport.load(&network.endpoints, &network.routes);
    container.register::<F>(config, transport);
}

/// Stores `network` (its row and assets, no node yet; validated by the
/// caller, [`Network::validate`]) and registers it as a start does, in use
/// at once, its transport counting its nodes in `db`: its nodes are added by
/// the endpoint routes. Answers it as stored.
///
/// # Errors
///
/// Invalid for a chain not run here or a network its chain refuses (no
/// chain id, wrong decimals, ...); already exists for a stored chain and
/// name; the store.
pub(crate) async fn create(
    container: &Container<Transport>,
    conn: &mut Conn,
    db: &Db,
    chains: &Chains,
    network: Network,
) -> Result<Network, Error> {
    let Some(mount) = chains.mount(&network.chain) else {
        let known = chains.names().join(", ");
        bail!(
            InvalidArgument,
            field = "chain",
            "unknown chain {}; this server runs {known}",
            network.chain
        );
    };
    (mount.check)(&NetworkConfig::from(&network))?;

    let added = dsql::begin(conn, async |tx| network::db::insert(tx, &network).await).await?;
    ensure!(added, AlreadyExists, "the network exists already");
    let key = network.key();
    let stored = stored_network(conn, &key).await?.unwrap_or(network);
    (mount.register)(container, &stored, db.clone(), mount.open);
    Ok(stored)
}

/// What the node at `endpoint` reports (its chain id and tip), asked once
/// through `network`'s reader; nothing is stored.
///
/// # Errors
///
/// Not found for an unconfigured network; invalid for a malformed URL, a
/// node that fails or one serving another chain (its chain id said).
pub(crate) async fn test_endpoint(
    container: &Container<Transport>,
    network: &base::Network,
    endpoint: &rpc::Endpoint,
) -> Result<NodeInfo, Error> {
    let transport = container.transport(network)?;
    transport
        .verify(endpoint)
        .await
        .with_kind(Kind::InvalidArgument)
}

/// A network's nodes as stored, in failover order, each with its state.
pub(crate) struct Nodes {
    pub(crate) network: base::Network,
    pub(crate) endpoints: Endpoints,
}

/// Every stored network, each with the highest tip its nodes last told
/// (kept in memory, `Transport::known_tip`; `None` before the first, or for
/// a network not running). Asks no node.
///
/// # Errors
///
/// The read.
pub(crate) async fn overview(
    container: &Container<Transport>,
    conn: &mut Conn,
) -> Result<Vec<(Network, Option<u64>)>, Error> {
    let networks = network::db::find_all(conn).await?;
    let known = networks.into_iter().map(|network| async move {
        let tip = match container.transport(&network.key()) {
            Ok(transport) => transport.known_tip().await,
            Err(_) => None,
        };
        (network, tip)
    });
    Ok(futures_util::future::join_all(known).await)
}

/// `network`'s stored nodes, each with its state.
///
/// # Errors
///
/// Not found for a network not stored; the read.
pub(crate) async fn endpoints(conn: &mut Conn, network: &base::Network) -> Result<Nodes, Error> {
    Ok(Nodes {
        network: network.clone(),
        endpoints: network::db::get(conn, network).await?.endpoints,
    })
}

/// `network` as stored; none: not stored.
async fn stored_network(
    conn: &mut Conn,
    network: &base::Network,
) -> Result<Option<Network>, Error> {
    network::db::get(conn, network).await.optional()
}

/// `network`'s stored nodes, in failover order; none for a network not
/// stored.
///
/// # Errors
///
/// The read.
pub(crate) async fn stored(conn: &mut Conn, network: &base::Network) -> Result<Endpoints, Error> {
    let network = stored_network(conn, network).await?;
    Ok(network.map(|network| network.endpoints).unwrap_or_default())
}

/// Appends `added` (one or more, validated by the caller) after `network`'s
/// nodes: each asked first, then the list read, merged and stored in one
/// transaction, and in use.
///
/// # Errors
///
/// Invalid for a list above 16 nodes, or a node that fails or serves
/// another chain; the store.
pub(crate) async fn add_endpoints(
    container: &Container<Transport>,
    db: &Db,
    queue: &Queue,
    network: &base::Network,
    added: Vec<rpc::Endpoint>,
) -> Result<Nodes, Error> {
    verify(container, network, &added).await?;
    // Stored before connected: a restart never forgets a change in use.
    dsql::with_conn(db, async |c| {
        dsql::begin(c, async |tx| {
            dsql::lock(tx, "nodes", &network_label(network)).await?;
            let mut nodes = stored(tx, network).await?.urls();
            nodes.extend(added);
            let nodes = RpcEndpoints::new(nodes);
            nodes.validate()?;
            endpoint::db::upsert(tx, network, &nodes).await
        })
        .await
    })
    .await?;
    connected(container, db, queue, network).await
}

/// Makes `nodes` `network`'s list: each asked first, then stored and in use.
/// A URL already stored keeps its id, routes and state; one left out goes
/// with its routes.
///
/// # Errors
///
/// Invalid for a node that fails or serves another chain; the store.
pub(crate) async fn replace_endpoints(
    container: &Container<Transport>,
    db: &Db,
    queue: &Queue,
    network: &base::Network,
    nodes: RpcEndpoints,
) -> Result<Nodes, Error> {
    verify(container, network, nodes.nodes()).await?;
    // Stored before connected: a restart never forgets a change in use.
    dsql::with_conn(db, async |c| {
        dsql::begin(c, async |tx| {
            dsql::lock(tx, "nodes", &network_label(network)).await?;
            endpoint::db::upsert(tx, network, &nodes).await
        })
        .await
    })
    .await?;
    connected(container, db, queue, network).await
}

/// Appends each of `added` after its network's nodes: each asked first,
/// every changed list read, merged and stored in one write (all or none),
/// then in use; the changed networks in order.
///
/// # Errors
///
/// As [`add_endpoints`], for any of the networks.
pub(crate) async fn add_endpoints_each(
    container: &Container<Transport>,
    db: &Db,
    queue: &Queue,
    added: Vec<(base::Network, rpc::Endpoint)>,
) -> Result<Vec<Nodes>, Error> {
    let mut lists: BTreeMap<base::Network, Vec<rpc::Endpoint>> = BTreeMap::new();
    for (network, endpoint) in added {
        verify(container, &network, std::slice::from_ref(&endpoint)).await?;
        lists.entry(network).or_default().push(endpoint);
    }
    // Stored before connected: a restart never forgets a change in use.
    dsql::with_conn(db, async |c| {
        dsql::begin(c, async |tx| {
            for (network, added) in &lists {
                dsql::lock(tx, "nodes", &network_label(network)).await?;
                let mut nodes = stored(tx, network).await?.urls();
                nodes.extend(added.iter().cloned());
                let nodes = RpcEndpoints::new(nodes);
                nodes.validate()?;
                endpoint::db::upsert(tx, network, &nodes).await?;
            }
            Ok::<_, error::Error>(())
        })
        .await
    })
    .await?;
    let mut networks = Vec::new();
    for network in lists.keys() {
        networks.push(connected(container, db, queue, network).await?);
    }
    Ok(networks)
}

/// Removes node `id` of `network` and its routes; the rest stored (read and
/// written in one transaction) and in use.
///
/// # Errors
///
/// Not found for an unconfigured network or no such node; failed
/// precondition for the network's last node; the store.
pub(crate) async fn remove_endpoint(
    container: &Container<Transport>,
    db: &Db,
    queue: &Queue,
    network: &base::Network,
    id: i64,
) -> Result<Nodes, Error> {
    // Before the write: loading it after needs the network running here.
    container.service(network)?;
    // Stored before connected: a restart never forgets a change in use.
    dsql::with_conn(db, async |c| {
        dsql::begin(c, async |tx| {
            dsql::lock(tx, "nodes", &network_label(network)).await?;
            let nodes = stored(tx, network).await?;
            ensure!(
                nodes.iter().any(|node| node.id == id),
                NotFound,
                "no such node"
            );
            ensure!(
                nodes.len() > 1,
                FailedPrecondition,
                "a network keeps at least one node"
            );
            let kept = nodes.iter().filter(|node| node.id != id);
            let nodes = RpcEndpoints::new(kept.map(|node| node.url.clone()).collect());
            nodes.validate()?;
            endpoint::db::upsert(tx, network, &nodes).await
        })
        .await
    })
    .await?;
    connected(container, db, queue, network).await
}

/// Enables (`enabled`) or disables node `id` of `network` by hand
/// (`reason`: why; none: `by hand`): an `enabled` or a `manual` record
/// stored, logged as `endpoint.enabled` or `endpoint.disabled`, then its
/// transport reloaded: a disabled node gets no call and its routes skip it.
///
/// # Errors
///
/// Not found for an unconfigured network or no such node; the store.
pub(crate) async fn set_endpoint_state(
    container: &Container<Transport>,
    db: &Db,
    queue: &Queue,
    network: &base::Network,
    id: i64,
    enabled: bool,
    reason: Option<String>,
) -> Result<Nodes, Error> {
    // Before the write: loading it after needs the network running here.
    container.service(network)?;
    // Stored before connected: a restart never forgets a change in use.
    let reason = reason.unwrap_or_else(|| "by hand".to_owned());
    let record = if enabled {
        EndpointFailure::enabled(id, now(), reason.clone())
    } else {
        EndpointFailure::manual(id, now(), reason.clone())
    };
    dsql::with_conn(db, async |c| {
        let nodes = stored(c, network).await?;
        ensure!(
            nodes.iter().any(|node| node.id == id),
            NotFound,
            "no such node"
        );
        endpoint_failure::db::insert(c, &record).await?;
        Ok::<_, Error>(())
    })
    .await?;
    if enabled {
        tracing::info!(target: crate::events::ENDPOINT_ENABLED, node = id, reason);
    } else {
        tracing::info!(target: crate::events::ENDPOINT_DISABLED, node = id, kind = "manual", reason);
    }
    connected(container, db, queue, network).await
}

/// Asks each of `endpoints` which chain it serves and its tip, once, before
/// anything is stored (`Transport::verify`): a node that fails or serves
/// another chain is refused with why. Holds no connection.
async fn verify(
    container: &Container<Transport>,
    network: &base::Network,
    endpoints: &[rpc::Endpoint],
) -> Result<(), Error> {
    let transport = container.transport(network)?;
    for (index, endpoint) in endpoints.iter().enumerate() {
        transport
            .verify(endpoint)
            .await
            .with_kind(Kind::InvalidArgument)
            .context(format_args!("node {index}"))?;
    }
    Ok(())
}

/// `network`'s stored nodes, each with its state, after loading them and
/// its routes into its transport: one read.
///
/// # Errors
///
/// Not found for a network not stored; the read.
async fn connected(
    container: &Container<Transport>,
    db: &Db,
    queue: &Queue,
    network: &base::Network,
) -> Result<Nodes, Error> {
    let stored = dsql::with_conn(db, async |c| stored_network(c, network).await).await?;
    load(container, network, stored.as_ref())?;
    // A network with a node again indexes again: its index job stopped
    // (`Ack::Idle`) when its last node went. Unique: a running one stays.
    if container.has_node(network) {
        <Index as Worker>::enqueue(queue, &Target::from(network)).await?;
    }
    let stored = stored.ok_or_else(|| Error::not_found("no such network"))?;
    Ok(Nodes {
        network: network.clone(),
        endpoints: stored.endpoints,
    })
}

/// Makes `routes` (each valid) `network`'s routed methods: checked against
/// its nodes and stored in one transaction, then in use. No node is asked.
///
/// # Errors
///
/// Not found for an unconfigured network; invalid for a node of another
/// network; the store.
pub(crate) async fn replace_routes(
    container: &Container<Transport>,
    db: &Db,
    network: &base::Network,
    routes: Routes,
) -> Result<Vec<Route>, Error> {
    // Before the write: loading it after needs the network running here.
    container.service(network)?;
    // Stored before connected: a restart never forgets a change in use.
    let stored = dsql::with_conn(db, async |c| {
        dsql::begin(c, async |tx| {
            dsql::lock(tx, "nodes", &network_label(network)).await?;
            let endpoints = stored(tx, network).await?;
            routes.within(&endpoints)?;
            endpoint_route::db::update(tx, &endpoints.ids(), &routes).await
        })
        .await?;
        stored_network(c, network).await
    })
    .await?;
    load(container, network, stored.as_ref())?;
    Ok(stored.map(|stored| stored.routes).unwrap_or_default())
}
