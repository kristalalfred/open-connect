use std::borrow::{Borrow, Cow};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use connect_core::{
    DesiredEgress, DesiredHop, DestinationEndpoint, EndpointAddr, FecParams, HOP_ID_PREFIX,
    HopConditions, HopEndpointClass, HopRole, HopState, HopStatus, LinkCondition, LocalEnd,
    LocalSocket, NetworkAttachment, NodeDescriptor, NodeStatus, Passphrase, Path, PathStatus,
    PeerAttempt, PeerLinkId, PortRange, RemoteAddr, ResolvedAddr, RistListener, RistSocket,
    RtpParams, RtpSocket, SignallingEndpoint, SignallingTransport, SocketRole, SocketSpec,
    SrtParams, SrtSocket, StreamDefinition, StreamEndpoints, StreamTransport, Track, Transport,
    roll_up_path,
};

use crate::keys::LinkKeys;
use crate::peers::{MissingTurn, PeerFailure, PeerPlanning};

const DEFAULT_SRC_LATENCY: u32 = 200;
const DEFAULT_SINK_LATENCY: u32 = 1000;
const RECV_CONSUMER_LATENCY: u32 = 200;
const LOW_LATENCY_EDGE_MS: u32 = 20;
const LOW_LATENCY_LINK_FLOOR_MS: u32 = 20;

const SRT_PBKEYLEN: u8 = 32;

const TRANSPORT_PREFERENCE: [Transport; 4] = [
    Transport::Srt,
    Transport::Whip,
    Transport::Whep,
    Transport::Rist,
];

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum PlacementError {
    #[error("node {node} has no compatible timed delivery profile")]
    TimedUnsupported { node: String },
    #[error(
        "destination {destination} has {configured_ms} ms of configured internal buffering, which cannot fit its {budget_ms} ms delivery budget"
    )]
    LatencyBudget {
        destination: String,
        configured_ms: u64,
        budget_ms: u32,
    },
    #[error("{detail}")]
    FormatBlocked {
        detail: String,
        compatibility: crate::compatibility::Compatibility,
    },
    #[error("stream has no destinations")]
    NoDestination,
    #[error("node {node} is not registered")]
    NodeNotRegistered { node: String },
    #[error("node {node} has no attachment to network {network}")]
    UnknownNetwork { node: String, network: String },
    #[error("node {node} cannot dial network {network}")]
    CannotDialNetwork { node: String, network: String },
    #[error("node {node} declares no assignable port range")]
    NoPortRange { node: String },
    #[error("node {node} has no free port left in its range")]
    PortRangeExhausted { node: String },
    #[error("path for stream {stream} has no hop {hop}")]
    MissingHop { stream: String, hop: String },
    #[error("hop {hop} has no socket for consumers to dial")]
    NoConsumerSocket { hop: String },
    #[error("hop {hop} carries the {socket} socket where an SRT listener is needed")]
    NotAnSrtListener { hop: String, socket: String },
    #[error("hop {hop} carries the {socket} socket where a WHIP or WHEP listener is needed")]
    NotASignallingListener { hop: String, socket: String },
    #[error("stream source must be a node, not a remote endpoint")]
    RemoteSource,
    #[error("endpoint must set exactly one of node or remote")]
    EndpointPlacement,
    #[error(
        "no route from {upstream} to {downstream}: neither can be dialled and no relay node is available"
    )]
    NoRelayAvailable {
        upstream: String,
        downstream: String,
    },
    #[error(
        "no transport connects {upstream} to {downstream}: they offer none in complementary roles and no relay node bridges them"
    )]
    NoCommonTransport {
        upstream: String,
        downstream: String,
    },
    #[error(
        "no route from {upstream} to {downstream}: the webrtc link {failure}, and {}",
        relay_shortfall(.relay.as_deref())
    )]
    WebrtcFailedNoRelay {
        upstream: String,
        downstream: String,
        failure: PeerFailure,
        relay: Option<Box<PlacementError>>,
    },
    #[error("node {node} hosts a {transport} link but declares no signalling base for it")]
    NoSignalling { node: String, transport: Transport },
    #[error("node {node} has no hop profile for an {end}")]
    NoLocalProfile { node: String, end: LocalEnd },
    #[error("node {node} declares no {end} {id}")]
    LocalMissing {
        node: String,
        end: LocalEnd,
        id: String,
    },
    #[error("node {node} has no hop profile for {ingress} to {egress} with {egresses} egress(es)")]
    NoHopProfile {
        node: String,
        ingress: String,
        egress: String,
        egresses: usize,
    },
    #[error("a source endpoint must not pin via")]
    SourceVia,
    #[error("node {node} has no hop profile that merges a second path")]
    NoMergeProfile { node: String },
    #[error(
        "no second path from {upstream} to {downstream}: their link is webrtc, which picks its own route and cannot be kept apart from the first path"
    )]
    WebrtcSecondPath {
        upstream: String,
        downstream: String,
    },
    #[error("a remote destination has no receiver to merge a second path")]
    NoMergeReceiver,
    #[error("a {kind} endpoint cannot be {end}")]
    WrongEnd {
        kind: &'static str,
        end: &'static str,
    },
    #[error("hop id {hop} is already planned for stream {stream}")]
    HopIdTaken { hop: String, stream: String },
    #[error(
        "the link into node {node} can only go over RIST, which carries no encryption; set allow_cleartext_links to plan it"
    )]
    CleartextLink { node: String },
}

fn relay_shortfall(relay: Option<&PlacementError>) -> String {
    relay.map_or_else(
        || "no relay node is available".to_string(),
        |error| format!("no relay can take it: {error}"),
    )
}

fn socket_end_description(socket: &SocketSpec) -> String {
    match socket {
        SocketSpec::Local(_) => socket.to_string(),
        _ => format!("{socket} {}", socket.end_name()),
    }
}

#[must_use]
pub fn sender_hop_id(stream: &str) -> String {
    format!("{HOP_ID_PREFIX}{stream}-sender")
}

#[must_use]
pub fn receiver_hop_id(stream: &str, destination: &str) -> String {
    format!("{HOP_ID_PREFIX}{stream}-receiver-{destination}")
}

#[must_use]
pub fn bridge_hop_id(stream: &str, destination: &str, position: usize) -> String {
    format!("{}{position}", bridge_hop_id_prefix(stream, destination))
}

fn bridge_hop_id_prefix(stream: &str, destination: &str) -> String {
    format!("{HOP_ID_PREFIX}{stream}-bridge-{destination}-")
}

enum Placement<'a> {
    Node(&'a str),
    Remote(&'a RemoteAddr),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Terminal<'a> {
    Srt,

    Local(LocalEnd, &'a str),

    Signalling(SignallingTransport),
}

struct Endpoint<'a> {
    placement: Placement<'a>,
    network: Option<&'a str>,
    via: &'a [String],
    latency: Option<u32>,
    passphrase: Option<&'a Passphrase>,
    terminal: Terminal<'a>,
}

fn read_endpoint(endpoint: &StreamTransport) -> Result<Endpoint<'_>, PlacementError> {
    match endpoint {
        StreamTransport::Srt(endpoint) => Ok(Endpoint {
            placement: match (&endpoint.node, &endpoint.remote) {
                (Some(node), None) => Placement::Node(node),
                (None, Some(remote)) => Placement::Remote(remote),
                _ => return Err(PlacementError::EndpointPlacement),
            },
            network: endpoint.network.as_deref(),
            via: &endpoint.via,
            latency: endpoint.latency,
            passphrase: endpoint.passphrase.as_ref(),
            terminal: Terminal::Srt,
        }),
        StreamTransport::Input(endpoint) => Ok(local(
            &endpoint.node,
            &endpoint.id,
            endpoint.network.as_deref(),
            None,
            LocalEnd::Input,
        )),
        StreamTransport::Output(endpoint) => Ok(local(
            &endpoint.node,
            &endpoint.id,
            endpoint.network.as_deref(),
            endpoint.latency,
            LocalEnd::Output,
        )),
        StreamTransport::Whip(endpoint) => Ok(signalled(endpoint, SignallingTransport::Whip)),
        StreamTransport::Whep(endpoint) => Ok(signalled(endpoint, SignallingTransport::Whep)),
    }
}

fn local<'a>(
    node: &'a str,
    id: &'a str,
    network: Option<&'a str>,
    latency: Option<u32>,
    end: LocalEnd,
) -> Endpoint<'a> {
    Endpoint {
        placement: Placement::Node(node),
        network,
        via: &[],
        latency,
        passphrase: None,
        terminal: Terminal::Local(end, id),
    }
}

fn signalled(endpoint: &SignallingEndpoint, transport: SignallingTransport) -> Endpoint<'_> {
    Endpoint {
        placement: Placement::Node(&endpoint.node),
        network: endpoint.network.as_deref(),
        via: &[],
        latency: None,
        passphrase: None,
        terminal: Terminal::Signalling(transport),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
enum Slot {
    Ingress,
    MergeIngress,
    Egress(String),
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub(crate) struct SocketAt {
    hop: String,
    slot: Slot,
}

impl SocketAt {
    fn ingress(hop: &str) -> Self {
        Self {
            hop: hop.to_string(),
            slot: Slot::Ingress,
        }
    }

    fn merge_ingress(hop: &str) -> Self {
        Self {
            hop: hop.to_string(),
            slot: Slot::MergeIngress,
        }
    }

    fn egress(hop: &str, branch: &str) -> Self {
        Self {
            hop: hop.to_string(),
            slot: Slot::Egress(branch.to_string()),
        }
    }
}

#[derive(Debug, Default)]
pub struct HopReports {
    running: HashMap<String, Vec<String>>,
    by_socket: BTreeMap<SocketAt, HashMap<String, u16>>,
    held: HashMap<String, HashSet<u16>>,
    peers: HashMap<PeerLinkId, Vec<EndReport>>,
}

#[derive(Debug, Clone)]
struct EndReport {
    generation: u32,
    condition: LinkCondition,
    relayed: bool,
    remote: Option<ResolvedAddr>,
}

impl EndReport {
    fn running(&self) -> bool {
        matches!(
            self.condition,
            LinkCondition::Connected | LinkCondition::Flowing | LinkCondition::Stalled
        )
    }
}

impl HopReports {
    #[must_use]
    pub fn from_reports(reports: &[HopStatus], nodes: &[NodeDescriptor]) -> Self {
        let mut held = Self::default();
        for report in reports
            .iter()
            .filter(|report| report.state != HopState::Failed)
        {
            held.running
                .entry(report.id.clone())
                .or_default()
                .push(report.node_id.clone());
            for status in std::iter::once(&report.ingress)
                .chain(&report.merge_ingress)
                .chain(report.egresses.iter().map(|egress| &egress.status))
            {
                if let Some(peer) = &status.peer {
                    held.peers
                        .entry(peer.link.clone())
                        .or_default()
                        .push(EndReport {
                            generation: peer.generation,
                            condition: status.condition,
                            relayed: peer.relayed,
                            remote: status.resolved.clone(),
                        });
                }
            }
            let Some(node) = find_node(nodes, &report.node_id) else {
                continue;
            };
            let listeners = node.topology.attachments.iter().map(|a| &a.listeners);
            let own_hosts: HashSet<&str> = listeners
                .clone()
                .flat_map(|listeners| {
                    listeners
                        .srt
                        .as_ref()
                        .map(|srt| srt.host.as_str())
                        .into_iter()
                        .chain(listeners.rist.as_ref().map(|rist| rist.host.as_str()))
                        .chain(listeners.rtp.as_ref().map(|rtp| rtp.host.as_str()))
                })
                .chain(["0.0.0.0"])
                .collect();
            let rist: Vec<PortRange> = listeners
                .filter_map(|listeners| listeners.rist.as_ref().map(|rist| rist.port_range))
                .collect();
            let sockets = std::iter::once((Slot::Ingress, &report.ingress))
                .chain(
                    report
                        .merge_ingress
                        .iter()
                        .map(|status| (Slot::MergeIngress, status)),
                )
                .chain(
                    report
                        .egresses
                        .iter()
                        .map(|egress| (Slot::Egress(egress.branch_id.clone()), &egress.status)),
                );
            for (slot, status) in sockets {
                let Some(resolved) = status.resolved.as_ref().filter(|_| status.peer.is_none())
                else {
                    continue;
                };
                if !own_hosts.contains(resolved.host.as_str()) {
                    continue;
                }
                let at = SocketAt {
                    hop: report.id.clone(),
                    slot,
                };
                held.by_socket
                    .entry(at)
                    .or_default()
                    .insert(node.id.clone(), resolved.port);
                let ports = held.held.entry(node.id.clone()).or_default();
                ports.insert(resolved.port);
                if rist
                    .iter()
                    .any(|range| range.start <= resolved.port && resolved.port < range.end)
                {
                    ports.insert(resolved.port.saturating_add(1));
                }
            }
        }
        held
    }

    fn port(&self, node: &str, at: &SocketAt) -> Option<u16> {
        self.by_socket
            .get(at)
            .and_then(|nodes| nodes.get(node))
            .copied()
    }

    fn running(&self, hop_id: &str) -> &[String] {
        self.running.get(hop_id).map_or(&[], Vec::as_slice)
    }

    fn latest_peer(&self, link: &PeerLinkId) -> Option<(u32, Vec<&EndReport>)> {
        let reports = self.peers.get(link)?;
        let latest = reports.iter().map(|report| report.generation).max()?;
        Some((
            latest,
            reports
                .iter()
                .filter(|report| report.generation == latest)
                .collect(),
        ))
    }

    fn peer_generation(&self, link: &PeerLinkId, peers: &PeerPlanning, keys: &LinkKeys) -> u32 {
        let served = peers.served(link);
        let Some((latest, reports)) = self.latest_peer(link) else {
            return served.unwrap_or_else(|| peers.next_generation(None));
        };
        if let Some(served) = served.filter(|served| *served > latest) {
            return served;
        }
        let ended = reports.iter().any(|report| report.condition.is_terminal());
        let renew = reports.iter().any(|report| report.relayed)
            && keys.turn_renewal_due(latest, peers.now_unix());
        if ended || renew {
            peers.next_generation(Some(latest))
        } else {
            latest
        }
    }

    fn peer_media(&self, link: &PeerLinkId) -> Option<PeerMedia> {
        let (_, reports) = self.latest_peer(link)?;
        if reports.iter().any(|report| report.condition.is_terminal()) {
            return None;
        }
        let running: Vec<&EndReport> = reports
            .into_iter()
            .filter(|report| report.running())
            .collect();
        if running.is_empty() {
            return None;
        }
        Some(if running.iter().any(|report| report.relayed) {
            PeerMedia::Relayed
        } else {
            running
                .iter()
                .find_map(|report| report.remote.as_ref())
                .map_or(PeerMedia::Connected, |remote| {
                    PeerMedia::Direct(format!("{}:{}", remote.host, remote.port))
                })
        })
    }

    fn held_on(&self, node: &str) -> Option<&HashSet<u16>> {
        self.held.get(node)
    }

    fn second_path_held(&self, stream: &StreamDefinition) -> HashMap<String, HashSet<u16>> {
        let mut ports: HashMap<String, HashSet<u16>> = HashMap::new();
        for destination in stream
            .destinations
            .iter()
            .filter(|destination| destination.attempted_paths() > 1)
        {
            let branch = second_path_branch_id(&destination.id);
            let bridges = bridge_hop_id_prefix(&stream.name, &branch);
            let bridge_sockets = self
                .by_socket
                .range(SocketAt::ingress(&bridges)..)
                .take_while(|(at, _)| at.hop.starts_with(&bridges))
                .filter(|(at, _)| is_bridge_position(&at.hop[bridges.len()..]));
            let ends = [
                SocketAt::egress(&sender_hop_id(&stream.name), &branch),
                SocketAt::merge_ingress(&receiver_hop_id(&stream.name, &destination.id)),
            ];
            let end_sockets = ends
                .iter()
                .filter_map(|at| self.by_socket.get_key_value(at));
            for (_, held) in bridge_sockets.chain(end_sockets) {
                for (node, port) in held {
                    ports.entry(node.clone()).or_default().insert(*port);
                }
            }
        }
        ports
    }
}

#[derive(Debug, Clone, Default)]
pub struct PortAllocator {
    used: HashMap<String, HashSet<u16>>,
    held: Arc<HopReports>,

    yielding: Arc<HashMap<String, HashSet<u16>>>,
}

impl PortAllocator {
    #[cfg(test)]
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn holding(held: HopReports) -> Self {
        Self {
            used: HashMap::new(),
            held: Arc::new(held),
            yielding: Arc::default(),
        }
    }

    #[cfg(test)]
    fn claim(
        &mut self,
        node: &NodeDescriptor,
        attachment: &NetworkAttachment,
        key: &str,
    ) -> Result<u16, PlacementError> {
        self.claim_at(node, attachment, key, None)
    }

    fn claim_at(
        &mut self,
        node: &NodeDescriptor,
        attachment: &NetworkAttachment,
        key: &str,
        at: Option<&SocketAt>,
    ) -> Result<u16, PlacementError> {
        let range = attachment
            .listeners
            .srt
            .as_ref()
            .map(|listener| listener.port_range)
            .ok_or_else(|| PlacementError::NoPortRange {
                node: node.id.clone(),
            })?;
        self.claim_range_at(node, range, key, at)
    }

    fn claim_range_at(
        &mut self,
        node: &NodeDescriptor,
        range: PortRange,
        key: &str,
        at: Option<&SocketAt>,
    ) -> Result<u16, PlacementError> {
        let count = u32::from(range.span()) + 1;
        let preferred = preferred_offset(range, key);
        let rist: Vec<PortRange> = node
            .topology
            .attachments
            .iter()
            .filter_map(|attachment| attachment.listeners.rist.as_ref())
            .map(|listener| listener.port_range)
            .collect();
        let held = &self.held;
        let occupied = self.used.entry(node.id.clone()).or_default();
        if let Some(port) = at
            .and_then(|at| held.port(&node.id, at))
            .filter(|port| range.start <= *port && *port <= range.end && !occupied.contains(port))
        {
            occupied.insert(port);
            return Ok(port);
        }
        let held = held.held_on(&node.id);
        let yielding = self.yielding.get(&node.id);
        let (mut whole, mut splitting, mut yielded) = (None, None, None);
        for step in 0..count {
            #[allow(clippy::cast_possible_truncation)]
            let port = range
                .start
                .saturating_add(((preferred + step) % count) as u16);
            if occupied.contains(&port) {
                continue;
            }
            if held.is_some_and(|ports| ports.contains(&port)) {
                if yielded.is_none() && yielding.is_some_and(|ports| ports.contains(&port)) {
                    yielded = Some(port);
                }
            } else if splits_rist_pair(port, &rist, occupied) {
                splitting.get_or_insert(port);
            } else {
                whole = Some(port);
                break;
            }
        }
        let port =
            whole
                .or(splitting)
                .or(yielded)
                .ok_or_else(|| PlacementError::PortRangeExhausted {
                    node: node.id.clone(),
                })?;
        occupied.insert(port);
        Ok(port)
    }

    #[cfg(test)]
    fn can_claim(&self, node: &NodeDescriptor, listeners: &[PortListener], yielding: bool) -> bool {
        self.claimable(node, listeners, &[], yielding).is_some()
    }

    fn claimable(
        &self,
        node: &NodeDescriptor,
        listeners: &[PortListener],
        taken: &[u16],
        yielding: bool,
    ) -> Option<Vec<u16>> {
        let mut used = self.used.get(&node.id).cloned().unwrap_or_default();
        used.extend(taken);
        let mut trial = Self {
            used: HashMap::from([(node.id.clone(), used)]),
            held: Arc::clone(&self.held),
            yielding: if yielding {
                Arc::clone(&self.yielding)
            } else {
                Arc::default()
            },
        };
        let mut claimed = Vec::with_capacity(listeners.len());
        for listener in listeners {
            match listener {
                PortListener::Srt(attachment, at) => {
                    claimed.push(trial.claim_at(node, attachment, "", Some(at)).ok()?);
                }
                PortListener::Rist(listener, at) => {
                    let port = trial.claim_rist_at(node, listener, "", Some(at)).ok()?;
                    claimed.extend([port, port + 1]);
                }
                PortListener::Rtp(range, at) => {
                    claimed.push(trial.claim_range_at(node, *range, "", Some(at)).ok()?);
                }
            }
        }
        Some(claimed)
    }

    #[cfg(test)]
    fn claim_rist(
        &mut self,
        node: &NodeDescriptor,
        listener: &RistListener,
        key: &str,
    ) -> Result<u16, PlacementError> {
        self.claim_rist_at(node, listener, key, None)
    }

    fn claim_rist_at(
        &mut self,
        node: &NodeDescriptor,
        listener: &RistListener,
        key: &str,
        at: Option<&SocketAt>,
    ) -> Result<u16, PlacementError> {
        let pairs: Vec<u16> = listener.port_range.rist_pairs().collect();
        let count = pairs.len();
        if count == 0 {
            return Err(PlacementError::NoPortRange {
                node: node.id.clone(),
            });
        }
        #[allow(clippy::cast_possible_truncation)]
        let preferred = (fnv1a(key) % count as u64) as usize;
        let held = &self.held;
        let occupied = self.used.entry(node.id.clone()).or_default();
        let free = |port: u16| !occupied.contains(&port) && !occupied.contains(&(port + 1));
        if let Some(port) = at
            .and_then(|at| held.port(&node.id, at))
            .filter(|port| pairs.contains(port) && free(*port))
        {
            occupied.extend([port, port + 1]);
            return Ok(port);
        }
        let held = held.held_on(&node.id);
        let yielding = self.yielding.get(&node.id);
        let is_held = |port: &u16| held.is_some_and(|ports| ports.contains(port));
        let yields =
            |port: &u16| !is_held(port) || yielding.is_some_and(|ports| ports.contains(port));
        let (mut unheld, mut yielded) = (None, None);
        for port in (0..count).map(|step| pairs[(preferred + step) % count]) {
            if !free(port) {
                continue;
            }
            if !is_held(&port) && !is_held(&(port + 1)) {
                unheld = Some(port);
                break;
            }
            if yielded.is_none() && yields(&port) && yields(&(port + 1)) {
                yielded = Some(port);
            }
        }
        if let Some(port) = unheld.or(yielded) {
            occupied.extend([port, port + 1]);
            return Ok(port);
        }
        Err(PlacementError::PortRangeExhausted {
            node: node.id.clone(),
        })
    }
}

struct ScratchPorts<'p> {
    base: &'p PortAllocator,
    reserved: HashMap<String, Vec<u16>>,
}

impl<'p> ScratchPorts<'p> {
    fn new(base: &'p PortAllocator) -> Self {
        Self {
            base,
            reserved: HashMap::new(),
        }
    }

    fn claimable(
        &self,
        node: &NodeDescriptor,
        listeners: &[PortListener],
        yielding: bool,
    ) -> Option<Vec<u16>> {
        let reserved = self.reserved.get(&node.id).map_or(&[][..], Vec::as_slice);
        self.base.claimable(node, listeners, reserved, yielding)
    }

    fn reserve(&mut self, node: &NodeDescriptor, ports: Vec<u16>) {
        self.reserved
            .entry(node.id.clone())
            .or_default()
            .extend(ports);
    }
}

fn splits_rist_pair(port: u16, rist: &[PortRange], occupied: &HashSet<u16>) -> bool {
    let pair = port - port % 2;
    rist.iter()
        .any(|range| range.start <= pair && pair < range.end)
        && !occupied.contains(&pair)
        && !occupied.contains(&(pair + 1))
}

#[derive(Debug, Default)]
pub struct HopIds {
    held: HashMap<String, String>,
}

impl HopIds {
    pub fn claim(&mut self, path: &Path) -> Result<(), PlacementError> {
        if let Some((hop, stream)) = path
            .hops
            .iter()
            .find_map(|hop| self.held.get(&hop.id).map(|stream| (&hop.id, stream)))
        {
            return Err(PlacementError::HopIdTaken {
                hop: hop.clone(),
                stream: stream.clone(),
            });
        }
        self.held.extend(
            path.hops
                .iter()
                .map(|hop| (hop.id.clone(), path.stream.clone())),
        );
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum HopIdForm {
    Exact(String),
    Bridge(String),
}

impl HopIdForm {
    fn shared_id(&self, other: &Self) -> Option<String> {
        match (self, other) {
            (Self::Exact(left), Self::Exact(right)) => (left == right).then(|| left.clone()),
            (Self::Exact(id), Self::Bridge(prefix)) | (Self::Bridge(prefix), Self::Exact(id)) => id
                .strip_prefix(prefix.as_str())
                .is_some_and(is_bridge_position)
                .then(|| id.clone()),
            (Self::Bridge(left), Self::Bridge(right)) => {
                (left == right).then(|| format!("{left}0"))
            }
        }
    }
}

fn is_bridge_position(text: &str) -> bool {
    text.parse::<usize>()
        .is_ok_and(|position| position.to_string() == text)
}

fn hop_id_forms(stream: &StreamDefinition) -> Vec<HopIdForm> {
    let mut forms = vec![HopIdForm::Exact(sender_hop_id(&stream.name))];
    for destination in &stream.destinations {
        if destination.node().is_some() {
            forms.push(HopIdForm::Exact(receiver_hop_id(
                &stream.name,
                &destination.id,
            )));
        }
        forms.push(HopIdForm::Bridge(bridge_hop_id_prefix(
            &stream.name,
            &destination.id,
        )));
        if destination.attempted_paths() > 1 {
            forms.push(HopIdForm::Bridge(bridge_hop_id_prefix(
                &stream.name,
                &second_path_branch_id(&destination.id),
            )));
        }
    }
    forms
}

#[must_use]
pub fn shared_hop_id(left: &StreamDefinition, right: &StreamDefinition) -> Option<String> {
    let right_forms = hop_id_forms(right);
    hop_id_forms(left)
        .iter()
        .find_map(|form| right_forms.iter().find_map(|other| form.shared_id(other)))
}

pub fn derive_stream(
    stream: &StreamDefinition,
    nodes: &[NodeDescriptor],
    peers: &PeerPlanning,
    committed_ports: &mut PortAllocator,
    keys: &LinkKeys,
) -> Result<PlannedStream, PlacementError> {
    if stream.format_policy == connect_core::FormatPolicy::Strict {
        let mut eligible = nodes.to_vec();
        for node in &mut eligible {
            node.capabilities.hop_profiles.retain(|profile| {
                profile.media_behavior == connect_core::MediaBehavior::Preserve
                    && stream.source.format().is_some_and(|format| {
                        profile
                            .accepts
                            .as_ref()
                            .is_some_and(|accepts| accepts.satisfied_by(format))
                    })
            });
        }
        let mut candidate_ports = committed_ports.clone();
        if let Ok(planned) = derive_transports(stream, &eligible, peers, &mut candidate_ports, keys)
        {
            let compatibility = crate::compatibility::evaluate(stream, Some(&planned.path), nodes);
            if compatibility.aggregate().status == connect_core::StreamConditionStatus::True {
                *committed_ports = candidate_ports;
                return Ok(planned);
            }
            return Err(PlacementError::FormatBlocked {
                detail: compatibility.aggregate().detail,
                compatibility,
            });
        }
        let planned = derive_transports(stream, nodes, peers, &mut committed_ports.clone(), keys)?;
        let compatibility = crate::compatibility::evaluate(stream, Some(&planned.path), nodes);
        return Err(PlacementError::FormatBlocked {
            detail: compatibility.aggregate().detail,
            compatibility,
        });
    }
    derive_transports(stream, nodes, peers, committed_ports, keys)
}

fn derive_transports(
    stream: &StreamDefinition,
    nodes: &[NodeDescriptor],
    peers: &PeerPlanning,
    committed_ports: &mut PortAllocator,
    keys: &LinkKeys,
) -> Result<PlannedStream, PlacementError> {
    let keyed = if stream.allow_cleartext_links || !nodes.iter().any(offers_rist) {
        Cow::Borrowed(nodes)
    } else {
        Cow::Owned(nodes.iter().map(without_rist).collect::<Vec<_>>())
    };
    derive_on(stream, &keyed, peers, committed_ports, keys).map_err(|error| {
        if matches!(keyed, Cow::Borrowed(_)) {
            return error;
        }
        derive_on(stream, nodes, peers, &mut committed_ports.clone(), keys)
            .ok()
            .and_then(|planned| rist_listener_node(&planned.path))
            .map_or(error, |node| PlacementError::CleartextLink { node })
    })
}

fn is_rist(class: &HopEndpointClass) -> bool {
    match class {
        HopEndpointClass::Transport(class) => class.transport == Transport::Rist,
        HopEndpointClass::AnyOf(classes) => classes.iter().any(|class| {
            matches!(class, connect_core::LinkClass::Transport(class) if class.transport == Transport::Rist)
        }),
        HopEndpointClass::Webrtc(_) | HopEndpointClass::Local(_) => false,
    }
}

fn offers_rist(node: &NodeDescriptor) -> bool {
    node.topology
        .attachments
        .iter()
        .any(|attachment| attachment.listeners.rist.is_some())
        || node
            .capabilities
            .hop_profiles
            .iter()
            .any(|profile| is_rist(&profile.ingress) || is_rist(&profile.egress))
}

fn without_rist(node: &NodeDescriptor) -> NodeDescriptor {
    let mut node = node.clone();
    for attachment in &mut node.topology.attachments {
        attachment.listeners.rist = None;
    }
    node.capabilities
        .hop_profiles
        .retain(|profile| !is_rist(&profile.ingress) && !is_rist(&profile.egress));
    node
}

fn rist_listener_node(path: &Path) -> Option<String> {
    path.hops
        .iter()
        .find(|hop| {
            hop.sockets()
                .any(|socket| matches!(socket, SocketSpec::Rist(RistSocket::Listen { .. })))
        })
        .map(|hop| hop.node_id.clone())
}

fn derive_on(
    stream: &StreamDefinition,
    nodes: &[NodeDescriptor],
    peers: &PeerPlanning,
    committed_ports: &mut PortAllocator,
    keys: &LinkKeys,
) -> Result<PlannedStream, PlacementError> {
    let mut ports = committed_ports.clone();
    let source = read_endpoint(&stream.source)?;
    if stream.destinations.is_empty() {
        return Err(PlacementError::NoDestination);
    }
    if !source.via.is_empty() {
        return Err(PlacementError::SourceVia);
    }

    let sender_node = source_node(&source)?;
    let timing = crate::timed::origin(stream, nodes)?;
    let ingress_ms = ingress_latency(stream, &source);
    let sender_id = sender_hop_id(&stream.name);
    let source_station = Station {
        node_id: sender_node.to_string(),
        network: source.network.map(str::to_string),
        avoid: Vec::new(),
    };

    let mut sender_egresses = Vec::with_capacity(stream.destinations.len());
    let mut downstream = Vec::new();
    let mut first_paths = Vec::new();
    let mut single_path = Vec::new();
    let mut peer_routes = Vec::new();
    let mut relays = RelayCache::new(Arc::clone(&ports.held), peers);
    ports.yielding = Arc::new(ports.held.second_path_held(stream));

    let mut destinations: Vec<_> = stream.destinations.iter().collect();
    destinations.sort_by(|left, right| left.id.cmp(&right.id));
    for destination in destinations {
        let eligible_nodes = destination
            .delivery
            .as_ref()
            .and(timing.as_ref())
            .map(|origin| crate::timed::eligible(nodes, sender_node, destination, origin));
        let branch_nodes = eligible_nodes.as_deref().unwrap_or(nodes);
        relays.reachable.clear();
        if destination.delivery.is_some()
            && !branch_nodes.iter().any(|node| {
                Some(node.id.as_str()) == destination.node()
                    && !node.capabilities.hop_profiles.is_empty()
            })
        {
            return Err(PlacementError::TimedUnsupported {
                node: destination.node().unwrap_or_default().to_string(),
            });
        }
        let branch_id = destination.id.clone();
        let dest = read_endpoint(&destination.endpoint)?;
        relays.fec = rtp_fec(destination, &dest);

        let second_path_relays = if destination.attempted_paths() > 1 {
            relays.second_path_relays(&stream.name, &destination.id)
        } else {
            Vec::new()
        };
        let chain = chain_hops(
            &stream.name,
            &destination.id,
            &source_station,
            &dest,
            branch_nodes,
            &ports,
            &mut relays,
            &second_path_relays,
        )?;
        peer_routes.extend(chain.peer_routes.iter().cloned());
        let latency = link_spec(destination, &dest, chain.bridges.len() + 1, ingress_ms)?;

        let mut hops: Vec<DesiredHop> = Vec::with_capacity(chain.bridges.len() + 1);
        let mut upstream = LinkEnd {
            station: &source_station,
            hop_id: &sender_id,
            listen_at: SocketAt::egress(&sender_id, &branch_id),
        };
        let mut sender_attachments = None;

        for bridge in &chain.bridges {
            let (up_socket, hop, attachments) = plan_hop(
                &upstream,
                bridge,
                latency,
                branch_nodes,
                &mut ports,
                (keys, peers),
            )?;
            sender_attachments.get_or_insert(attachments.upstream);
            push_egress(&mut sender_egresses, &mut hops, &branch_id, up_socket);
            hops.push(hop);
            upstream = LinkEnd {
                station: &bridge.station,
                hop_id: &bridge.id,
                listen_at: SocketAt::egress(&bridge.id, &branch_id),
            };
        }

        match &chain.terminal {
            ChainTerminal::Remote(remote) => {
                if !can_dial_network(&upstream.station.node_id, &remote.network, nodes)? {
                    let id = bridge_hop_id(&stream.name, &destination.id, chain.bridges.len());
                    let relay = pick_remote_relay(
                        upstream.station,
                        &remote.network,
                        nodes,
                        &ports,
                        &mut relays,
                        &id,
                    )?;
                    let bridge = ChainHop {
                        station: Station::relay(&relay),
                        id,
                        role: HopRole::Bridge,
                    };
                    let (up_socket, hop, _) = plan_hop(
                        &upstream,
                        &bridge,
                        latency,
                        nodes,
                        &mut ports,
                        (keys, peers),
                    )?;
                    push_egress(&mut sender_egresses, &mut hops, &branch_id, up_socket);
                    hops.push(hop);
                }
                let socket = SocketSpec::Srt(SrtSocket::Connect {
                    host: remote.host.clone(),
                    port: remote.port,
                    network: remote.network.clone(),
                    params: srt_params(latency.latency, dest.passphrase.cloned()),
                });
                push_egress(&mut sender_egresses, &mut hops, &branch_id, socket);
                if destination.attempted_paths() > 1 {
                    single_path.push(SinglePath {
                        destination: destination.id.clone(),
                        reason: PlacementError::NoMergeReceiver,
                    });
                }
            }

            ChainTerminal::Receiver(receiver) => {
                let (up_socket, mut hop, attachments) = plan_hop(
                    &upstream,
                    receiver,
                    latency,
                    branch_nodes,
                    &mut ports,
                    (keys, peers),
                )?;
                push_egress(&mut sender_egresses, &mut hops, &branch_id, up_socket);
                let socket = match dest.terminal {
                    Terminal::Srt => {
                        let key = consumer_key(&receiver.id);
                        let port = claim_port(
                            &hop.node_id,
                            dest.network,
                            &key,
                            &SocketAt::egress(&receiver.id, &branch_id),
                            nodes,
                            &mut ports,
                        )?;
                        SocketSpec::Srt(SrtSocket::Listen {
                            port,
                            params: srt_params(
                                consumer_latency(destination),
                                dest.passphrase.cloned(),
                            ),
                        })
                    }
                    Terminal::Local(LocalEnd::Output, id) => {
                        local_socket(&hop.node_id, LocalEnd::Output, id, nodes)?
                    }
                    Terminal::Local(LocalEnd::Input, _) => {
                        return Err(PlacementError::WrongEnd {
                            kind: "input",
                            end: "a destination",
                        });
                    }
                    Terminal::Signalling(SignallingTransport::Whep) => signalling_listener(
                        &hop.node_id,
                        dest.network,
                        SignallingTransport::Whep,
                        &receiver.id,
                        nodes,
                    )?,
                    Terminal::Signalling(SignallingTransport::Whip) => {
                        return Err(PlacementError::WrongEnd {
                            kind: "whip",
                            end: "a destination",
                        });
                    }
                };
                hop.egresses.push(DesiredEgress {
                    branch_id: branch_id.clone(),
                    socket,
                });
                if destination.attempted_paths() > 1 {
                    first_paths.push(FirstPath {
                        destination,
                        ingress_ms,
                        timing: destination.delivery.as_ref().and(timing.clone()),
                        sender_attachments: sender_attachments.unwrap_or(attachments.upstream),
                        receiver: receiver.station.clone(),
                        receiver_attachments: attachments.downstream,
                        relays: chain
                            .bridges
                            .iter()
                            .map(|bridge| bridge.station.node_id.clone())
                            .collect(),
                    });
                }
                hops.push(hop);
            }
        }

        let ingresses: Vec<&SocketSpec> = hops.iter().map(|hop| &hop.ingress).collect();
        let wait_ms = path_wait(destination, &dest, &ingresses, latency, ingress_ms)?;
        if destination.delivery.is_some()
            && let Some(origin) = &timing
        {
            for hop in &mut hops {
                crate::timed::decorate(hop, origin, Some(destination));
                if hop.role == HopRole::Receiver {
                    raise_wait(hop, wait_ms);
                }
            }
            for egress in sender_egresses
                .iter_mut()
                .filter(|egress| egress.branch_id == branch_id)
            {
                crate::timed::set_payload(
                    &mut egress.socket,
                    connect_core::PayloadKind::ConnectTimedV1,
                );
            }
        }
        downstream.extend(hops);
    }

    let sender = DesiredHop {
        delivery: timing,
        id: sender_id.clone(),
        node_id: sender_node.to_string(),
        profile_id: String::new(),
        role: HopRole::Sender,
        ingress: source_socket(
            &source,
            ingress_ms,
            (sender_node, &sender_id),
            nodes,
            &mut ports,
        )?,
        merge_ingress: None,
        egresses: sender_egresses,
        tracks: None,
    };

    let mut hops = Vec::with_capacity(1 + downstream.len());
    hops.push(sender);
    hops.extend(downstream);

    for hop in &mut hops {
        hop.profile_id = select_profile(hop, nodes)?;
    }

    ports.yielding = Arc::default();
    for first in &first_paths {
        if let Err(reason) = place_second_path(
            &stream.name,
            first,
            &source_station,
            &mut hops,
            nodes,
            &mut ports,
            keys,
            &mut relays,
        ) {
            single_path.push(SinglePath {
                destination: first.destination.id.clone(),
                reason,
            });
        }
    }
    let tracks = source_tracks(&stream.source, &hops[0], nodes);
    for hop in &mut hops {
        hop.tracks.clone_from(&tracks);
    }
    crate::timed::bind(&mut hops, stream, 0);
    single_path.sort_by(|left, right| left.destination.cmp(&right.destination));
    *committed_ports = ports;

    Ok(PlannedStream {
        path: Path {
            stream: stream.name.clone(),
            enabled: stream.enabled,
            hops,
        },
        single_path,
        peer_routes,
    })
}

#[cfg(test)]
pub fn derive_path(
    stream: &StreamDefinition,
    nodes: &[NodeDescriptor],
    _observed: &[HopStatus],
    committed_ports: &mut PortAllocator,
    keys: &LinkKeys,
) -> Result<Path, PlacementError> {
    derive_stream(
        stream,
        nodes,
        &PeerPlanning::default(),
        committed_ports,
        keys,
    )
    .map(|planned| planned.path)
}

#[derive(Debug, PartialEq, Eq)]
pub struct PlannedStream {
    pub path: Path,
    pub single_path: Vec<SinglePath>,
    pub peer_routes: Vec<PeerRoute>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerRoute {
    pub destination: String,
    pub upstream: String,
    pub downstream: String,
    pub choice: PeerChoice,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerChoice {
    Webrtc {
        media: Option<PeerMedia>,
        missing_turn: Vec<MissingTurn>,
    },
    Relayed {
        relay: String,
        because: RelayCause,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerMedia {
    Direct(String),
    Relayed,
    Connected,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelayCause {
    WebrtcFailed(PeerFailure),
    RelayRunning,
}

impl std::fmt::Display for PeerRoute {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let Self {
            destination,
            upstream,
            downstream,
            choice,
        } = self;
        write!(f, "destination {destination}: ")?;
        match choice {
            PeerChoice::Webrtc {
                media,
                missing_turn,
            } => {
                write!(f, "webrtc link {upstream} to {downstream}, ")?;
                match media {
                    None => f.write_str("connecting")?,
                    Some(PeerMedia::Direct(remote)) => write!(f, "media direct from {remote}")?,
                    Some(PeerMedia::Relayed) => f.write_str("media relayed through TURN")?,
                    Some(PeerMedia::Connected) => f.write_str("connected")?,
                }
                if missing_turn.is_empty() {
                    Ok(())
                } else {
                    write!(f, ", {}", crate::peers::joined(missing_turn))
                }
            }
            PeerChoice::Relayed { relay, because } => {
                write!(f, "relayed through {relay}: ")?;
                match because {
                    RelayCause::WebrtcFailed(failure) => {
                        write!(f, "the webrtc link {upstream} to {downstream} {failure}")
                    }
                    RelayCause::RelayRunning => f.write_str("the relay already carries it"),
                }
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct SinglePath {
    pub destination: String,
    pub reason: PlacementError,
}

const SECOND_PATH_SUFFIX: &str = ".2";

fn second_path_branch_id(destination: &str) -> String {
    format!("{destination}{SECOND_PATH_SUFFIX}")
}

#[must_use]
pub fn branch_path(branch_id: &str) -> (&str, u8) {
    match branch_id.strip_suffix(SECOND_PATH_SUFFIX) {
        Some(destination) => (destination, 2),
        None => (branch_id, 1),
    }
}

fn carries_destination(branch_id: &str, destination: &str) -> bool {
    branch_id
        .strip_prefix(destination)
        .is_some_and(|rest| rest.is_empty() || rest == SECOND_PATH_SUFFIX)
}

struct FirstPath<'a> {
    destination: &'a connect_core::StreamDestination,
    ingress_ms: u32,
    timing: Option<connect_core::TimedHop>,
    sender_attachments: Vec<String>,
    receiver: Station,
    receiver_attachments: Vec<String>,
    relays: Vec<String>,
}

fn ingress_latency(stream: &StreamDefinition, source: &Endpoint) -> u32 {
    source.latency.unwrap_or(
        if stream
            .destinations
            .iter()
            .any(connect_core::StreamDestination::is_low_latency)
        {
            LOW_LATENCY_EDGE_MS
        } else {
            DEFAULT_SRC_LATENCY
        },
    )
}

fn consumer_latency(destination: &connect_core::StreamDestination) -> u32 {
    if destination.is_low_latency() {
        LOW_LATENCY_EDGE_MS
    } else {
        RECV_CONSUMER_LATENCY
    }
}

#[derive(Debug, Clone, Copy)]
struct LinkSpec {
    latency: u32,
    fec: Option<FecParams>,
}

impl LinkSpec {
    fn srt(latency: u32) -> Self {
        Self { latency, fec: None }
    }
}

fn rtp_fec(
    destination: &connect_core::StreamDestination,
    endpoint: &Endpoint,
) -> Option<FecParams> {
    matches!(
        destination.delivery,
        Some(connect_core::DeliveryPolicy::LowLatency { .. })
    )
    .then_some(())
    .filter(|()| endpoint.latency.is_none())
    .map(|()| FecParams::default())
}

fn rtp_wait(fec: FecParams, links: usize) -> u32 {
    connect_core::delivery::LOW_LATENCY_MERGE_WAIT_MS
        + u32::try_from(links).unwrap_or(u32::MAX) * u32::from(fec.window_ms)
}

fn link_spec(
    destination: &connect_core::StreamDestination,
    endpoint: &Endpoint,
    links: usize,
    ingress_ms: u32,
) -> Result<LinkSpec, PlacementError> {
    let srt = link_latency(destination, endpoint, links, ingress_ms);
    let edges_ms = ingress_ms + consumer_latency(destination);
    match rtp_fec(destination, endpoint) {
        Some(fec)
            if crate::timed::check_wait_budget(destination, edges_ms, rtp_wait(fec, links))
                .is_ok() =>
        {
            Ok(LinkSpec {
                latency: srt.unwrap_or(LOW_LATENCY_LINK_FLOOR_MS),
                fec: Some(fec),
            })
        }
        _ => srt.map(LinkSpec::srt),
    }
}

fn path_wait(
    destination: &connect_core::StreamDestination,
    endpoint: &Endpoint,
    ingresses: &[&SocketSpec],
    link: LinkSpec,
    ingress_ms: u32,
) -> Result<Option<u32>, PlacementError> {
    let Some(fec) = link.fec else {
        return Ok(None);
    };
    let rtp = ingresses
        .iter()
        .filter(|socket| matches!(socket, SocketSpec::Rtp(_)))
        .count();
    if rtp < ingresses.len() {
        link_latency(destination, endpoint, ingresses.len(), ingress_ms)?;
    }
    Ok((rtp > 0).then(|| rtp_wait(fec, rtp)))
}

fn raise_wait(hop: &mut DesiredHop, wait_ms: Option<u32>) {
    if let (Some(timing), Some(wait_ms)) = (&mut hop.delivery, wait_ms) {
        timing.wait_ms = Some(
            timing
                .wait_ms
                .map_or(wait_ms, |current| current.max(wait_ms)),
        );
    }
}

fn link_latency(
    destination: &connect_core::StreamDestination,
    endpoint: &Endpoint,
    links: usize,
    ingress_ms: u32,
) -> Result<u32, PlacementError> {
    let edges_ms = ingress_ms + consumer_latency(destination);
    let latency = match (endpoint.latency, &destination.delivery) {
        (Some(latency), _) => latency,
        (None, Some(connect_core::DeliveryPolicy::LowLatency { max_latency_ms, .. })) => {
            let reserved_ms = edges_ms + connect_core::delivery::LOW_LATENCY_MERGE_WAIT_MS;
            let latency = max_latency_ms.saturating_sub(reserved_ms) / links as u32;
            if latency < LOW_LATENCY_LINK_FLOOR_MS {
                return Err(PlacementError::LatencyBudget {
                    destination: destination.id.clone(),
                    configured_ms: u64::from(reserved_ms)
                        + links as u64 * u64::from(LOW_LATENCY_LINK_FLOOR_MS),
                    budget_ms: *max_latency_ms,
                });
            }
            latency
        }
        (None, _) => DEFAULT_SINK_LATENCY,
    };
    crate::timed::check_budget(destination, links, latency, edges_ms)?;
    Ok(latency)
}

#[allow(clippy::too_many_arguments)]
fn place_second_path(
    stream: &str,
    first: &FirstPath,
    source: &Station,
    hops: &mut Vec<DesiredHop>,
    nodes: &[NodeDescriptor],
    committed_ports: &mut PortAllocator,
    keys: &LinkKeys,
    relays: &mut RelayCache,
) -> Result<(), PlacementError> {
    let eligible;
    let nodes = if let Some(origin) = &first.timing {
        eligible = crate::timed::eligible(nodes, &source.node_id, first.destination, origin);
        &eligible[..]
    } else {
        nodes
    };
    relays.reachable.clear();
    let endpoint = read_endpoint(&first.destination.endpoint)?;
    relays.fec = rtp_fec(first.destination, &endpoint);
    let receiver_node = find_node(nodes, &first.receiver.node_id).ok_or_else(|| {
        PlacementError::NodeNotRegistered {
            node: first.receiver.node_id.clone(),
        }
    })?;
    if !receiver_node
        .capabilities
        .hop_profiles
        .iter()
        .any(|profile| {
            profile.merge && (first.timing.is_some() || profile.timed_delivery.is_none())
        })
    {
        return Err(PlacementError::NoMergeProfile {
            node: receiver_node.id.clone(),
        });
    }

    let mut ports = committed_ports.clone();
    let peers = relays.peers;
    let branch_id = second_path_branch_id(&first.destination.id);
    let sender = Station {
        avoid: first.sender_attachments.clone(),
        ..source.clone()
    };
    let receiver = Station {
        avoid: first.receiver_attachments.clone(),
        ..first.receiver.clone()
    };
    let mut stations = Vec::new();
    if let Some(PeerRoute {
        upstream,
        downstream,
        choice: PeerChoice::Webrtc { .. },
        ..
    }) = relay_before(
        &mut stations,
        (stream, &branch_id),
        &sender,
        (&receiver, &receiver_hop_id(stream, &branch_id)),
        nodes,
        (&first.relays, &[]),
        &mut ScratchPorts::new(&ports),
        relays,
    )? {
        return Err(PlacementError::WebrtcSecondPath {
            upstream,
            downstream,
        });
    }
    let bridges: Vec<ChainHop> = stations
        .into_iter()
        .enumerate()
        .map(|(position, station)| ChainHop {
            station,
            id: bridge_hop_id(stream, &branch_id, position),
            role: HopRole::Bridge,
        })
        .collect();
    let latency = link_spec(
        first.destination,
        &endpoint,
        bridges.len() + 1,
        first.ingress_ms,
    )?;

    let sender_id = sender_hop_id(stream);
    let mut sender_egresses = Vec::with_capacity(1);
    let mut new_hops: Vec<DesiredHop> = Vec::with_capacity(bridges.len());
    let mut upstream = LinkEnd {
        station: &sender,
        hop_id: &sender_id,
        listen_at: SocketAt::egress(&sender_id, &branch_id),
    };
    for bridge in &bridges {
        let (up_socket, hop, _) =
            plan_hop(&upstream, bridge, latency, nodes, &mut ports, (keys, peers))?;
        push_egress(&mut sender_egresses, &mut new_hops, &branch_id, up_socket);
        new_hops.push(hop);
        upstream = LinkEnd {
            station: &bridge.station,
            hop_id: &bridge.id,
            listen_at: SocketAt::egress(&bridge.id, &branch_id),
        };
    }
    let receiver_id = receiver_hop_id(stream, &first.destination.id);
    let merge_id = receiver_hop_id(stream, &branch_id);
    let merge_end = LinkEnd {
        station: &receiver,
        hop_id: &merge_id,
        listen_at: SocketAt::merge_ingress(&receiver_id),
    };
    let link = plan_link(
        &upstream,
        &merge_end,
        latency,
        nodes,
        &mut ports,
        (keys, peers),
    )?;
    push_egress(
        &mut sender_egresses,
        &mut new_hops,
        &branch_id,
        link.upstream,
    );

    let receiver_index = hops
        .iter()
        .position(|hop| hop.id == receiver_id)
        .ok_or_else(|| PlacementError::MissingHop {
            stream: stream.to_string(),
            hop: receiver_id.clone(),
        })?;
    let mut sender_hop = hops[0].clone();
    if first.timing.is_some() {
        for egress in &mut sender_egresses {
            crate::timed::set_payload(
                &mut egress.socket,
                connect_core::PayloadKind::ConnectTimedV1,
            );
        }
    }
    sender_hop.egresses.extend(sender_egresses);
    let ingresses: Vec<&SocketSpec> = new_hops
        .iter()
        .map(|hop| &hop.ingress)
        .chain([&link.downstream])
        .collect();
    let wait_ms = path_wait(
        first.destination,
        &endpoint,
        &ingresses,
        latency,
        first.ingress_ms,
    )?;
    let mut receiver_hop = hops[receiver_index].clone();
    receiver_hop.merge_ingress = Some(link.downstream);
    raise_wait(&mut receiver_hop, wait_ms);
    if let Some(timing) = &first.timing {
        if let Some(socket) = &mut receiver_hop.merge_ingress {
            crate::timed::set_payload(socket, connect_core::PayloadKind::ConnectTimedV1);
        }
        for hop in &mut new_hops {
            crate::timed::decorate(hop, timing, None);
        }
    }
    for hop in [&mut sender_hop, &mut receiver_hop]
        .into_iter()
        .chain(new_hops.iter_mut())
    {
        hop.profile_id = select_profile(hop, nodes)?;
    }

    hops[0] = sender_hop;
    hops[receiver_index] = receiver_hop;
    hops.extend(new_hops);
    *committed_ports = ports;
    Ok(())
}

fn can_dial_network(
    node_id: &str,
    network: &str,
    nodes: &[NodeDescriptor],
) -> Result<bool, PlacementError> {
    let node = find_node(nodes, node_id).ok_or_else(|| PlacementError::NodeNotRegistered {
        node: node_id.to_string(),
    })?;
    Ok(node
        .topology
        .attachments
        .iter()
        .any(|attachment| attachment.network == network && attachment.dial))
}

fn pick_remote_relay(
    upstream: &Station,
    network: &str,
    nodes: &[NodeDescriptor],
    ports: &PortAllocator,
    relays: &mut RelayCache,
    bridge: &str,
) -> Result<String, PlacementError> {
    let keep = relays.running(bridge).to_vec();
    let candidates = relays
        .reachable_from(upstream, nodes)
        .iter()
        .filter_map(|(id, link)| find_node(nodes, id).map(|node| (node, link)))
        .filter(|(node, _)| {
            node.topology
                .attachments
                .iter()
                .any(|attachment| attachment.network == network && attachment.dial)
        })
        .filter(|(node, link)| {
            node.capabilities.hop_profiles.iter().any(|profile| {
                link.fits(&profile.ingress, Listener::Downstream)
                    && profile
                        .egress
                        .offers_transport(Transport::Srt, SocketRole::Connect)
                    && profile.max_egresses.is_none_or(|maximum| maximum >= 1)
            })
        })
        .map(|(node, link)| {
            let listeners = link
                .port_listener(Listener::Downstream, SocketAt::ingress(bridge))
                .into_iter()
                .collect();
            (node, listeners)
        });
    match relay_with_ports(candidates, &ScratchPorts::new(ports), &keep, &[]) {
        Some(relay) => relay.map(|(node, _)| node.id.clone()),
        None => Err(PlacementError::CannotDialNetwork {
            node: upstream.node_id.clone(),
            network: network.to_string(),
        }),
    }
}

fn source_tracks(
    source: &StreamTransport,
    sender: &DesiredHop,
    nodes: &[NodeDescriptor],
) -> Option<Vec<Track>> {
    if let StreamTransport::Whip(endpoint) = source {
        let format = endpoint.format.as_ref()?;
        let tracks: Vec<Track> = [
            (format.audio.is_some(), Track::Audio),
            (format.video.is_some(), Track::Video),
        ]
        .into_iter()
        .filter_map(|(present, track)| present.then_some(track))
        .collect();
        return (!tracks.is_empty()).then_some(tracks);
    }
    match &sender.ingress {
        SocketSpec::Local(LocalSocket {
            end: LocalEnd::Input,
            id,
        }) => Some(find_node(nodes, &sender.node_id)?.input(id)?.tracks.clone()),
        _ => None,
    }
}

fn select_profile(hop: &DesiredHop, nodes: &[NodeDescriptor]) -> Result<String, PlacementError> {
    let node = find_node(nodes, &hop.node_id).ok_or_else(|| PlacementError::NodeNotRegistered {
        node: hop.node_id.clone(),
    })?;
    let mut profiles: Vec<_> = node.capabilities.hop_profiles.iter().collect();
    profiles.sort_by(|left, right| left.id.cmp(&right.id));
    if let Some(profile) = profiles.into_iter().find(|profile| {
        crate::timed::profile_matches(hop, profile)
            && profile.ingress.matches_socket(&hop.ingress)
            && hop
                .merge_ingress
                .as_ref()
                .is_none_or(|socket| profile.merge && profile.ingress.matches_socket(socket))
            && hop
                .egresses
                .iter()
                .all(|egress| profile.egress.matches_socket(&egress.socket))
            && profile
                .max_egresses
                .is_none_or(|maximum| hop.egresses.len() <= maximum)
    }) {
        return Ok(profile.id.clone());
    }
    Err(PlacementError::NoHopProfile {
        node: node.id.clone(),
        ingress: hop.ingress.to_string(),
        egress: hop
            .egresses
            .first()
            .map_or_else(|| "none".to_string(), |egress| egress.socket.to_string()),
        egresses: hop.egresses.len(),
    })
}

fn plan_hop(
    upstream: &LinkEnd,
    hop: &ChainHop,
    latency: LinkSpec,
    nodes: &[NodeDescriptor],
    ports: &mut PortAllocator,
    keys: (&LinkKeys, &PeerPlanning),
) -> Result<(SocketSpec, DesiredHop, LinkAttachments), PlacementError> {
    let downstream = LinkEnd {
        station: &hop.station,
        hop_id: &hop.id,
        listen_at: SocketAt::ingress(&hop.id),
    };
    let link = plan_link(upstream, &downstream, latency, nodes, ports, keys)?;
    Ok((
        link.upstream,
        DesiredHop {
            delivery: None,
            id: hop.id.clone(),
            node_id: hop.station.node_id.clone(),
            profile_id: String::new(),
            role: hop.role,
            ingress: link.downstream,
            merge_ingress: None,
            egresses: Vec::new(),
            tracks: None,
        },
        link.attachments,
    ))
}

fn push_egress(
    sender_egresses: &mut Vec<DesiredEgress>,
    chain: &mut [DesiredHop],
    branch_id: &str,
    socket: SocketSpec,
) {
    let egress = DesiredEgress {
        branch_id: branch_id.to_string(),
        socket,
    };
    match chain.last_mut() {
        Some(hop) => hop.egresses.push(egress),
        None => sender_egresses.push(egress),
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Station {
    node_id: String,
    network: Option<String>,
    avoid: Vec<String>,
}

impl Station {
    fn relay(node_id: &str) -> Self {
        Self {
            node_id: node_id.to_string(),
            network: None,
            avoid: Vec::new(),
        }
    }
}

struct ChainHop {
    station: Station,
    id: String,
    role: HopRole,
}

struct Chain<'a> {
    bridges: Vec<ChainHop>,
    terminal: ChainTerminal<'a>,
    peer_routes: Vec<PeerRoute>,
}

enum ChainTerminal<'a> {
    Receiver(ChainHop),

    Remote(&'a RemoteAddr),
}

struct LinkEnd<'a> {
    station: &'a Station,
    hop_id: &'a str,

    listen_at: SocketAt,
}

#[allow(clippy::too_many_arguments)]
fn chain_hops<'a>(
    stream: &str,
    destination_id: &str,
    source: &Station,
    dest: &Endpoint<'a>,
    nodes: &[NodeDescriptor],
    ports: &PortAllocator,
    relays: &mut RelayCache,
    shun: &[String],
) -> Result<Chain<'a>, PlacementError> {
    let mut ports = ScratchPorts::new(ports);
    let mut stations: Vec<Station> = Vec::with_capacity(dest.via.len());
    let mut peer_routes = Vec::new();
    for station in dest.via.iter().map(|id| Station::relay(id)) {
        let via_hop = bridge_hop_id(stream, destination_id, stations.len());
        peer_routes.extend(relay_before(
            &mut stations,
            (stream, destination_id),
            source,
            (&station, &via_hop),
            nodes,
            (&[], shun),
            &mut ports,
            relays,
        )?);
        stations.push(station);
    }

    let terminal = match dest.placement {
        Placement::Remote(remote) => ChainTerminal::Remote(remote),
        Placement::Node(node_id) => {
            let station = Station {
                node_id: node_id.to_string(),
                network: dest.network.map(str::to_string),
                avoid: Vec::new(),
            };
            peer_routes.extend(relay_before(
                &mut stations,
                (stream, destination_id),
                source,
                (&station, &receiver_hop_id(stream, destination_id)),
                nodes,
                (&[], shun),
                &mut ports,
                relays,
            )?);
            ChainTerminal::Receiver(ChainHop {
                station,
                id: receiver_hop_id(stream, destination_id),
                role: HopRole::Receiver,
            })
        }
    };

    let bridges = stations
        .into_iter()
        .enumerate()
        .map(|(position, station)| ChainHop {
            station,
            id: bridge_hop_id(stream, destination_id, position),
            role: HopRole::Bridge,
        })
        .collect();

    Ok(Chain {
        bridges,
        terminal,
        peer_routes,
    })
}

struct RelayCache<'p> {
    reachable: HashMap<Station, Vec<(String, Listened)>>,
    reports: Arc<HopReports>,
    peers: &'p PeerPlanning,
    fec: Option<FecParams>,
}

impl<'p> RelayCache<'p> {
    fn new(reports: Arc<HopReports>, peers: &'p PeerPlanning) -> Self {
        Self {
            reachable: HashMap::new(),
            reports,
            peers,
            fec: None,
        }
    }

    fn peer_failure(
        &self,
        upstream: &Station,
        downstream: &Station,
        nodes: &[NodeDescriptor],
    ) -> Result<Option<PeerFailure>, PlacementError> {
        let node = |station: &Station| {
            find_node(nodes, &station.node_id).ok_or_else(|| PlacementError::NodeNotRegistered {
                node: station.node_id.clone(),
            })
        };
        Ok(self
            .peers
            .failure(node(upstream)?, node(downstream)?)
            .cloned())
    }

    fn running(&self, hop_id: &str) -> &[String] {
        self.reports.running(hop_id)
    }

    fn second_path_relays(&self, stream: &str, destination: &str) -> Vec<String> {
        let branch = second_path_branch_id(destination);
        (0..)
            .map(|position| self.running(&bridge_hop_id(stream, &branch, position)))
            .take_while(|nodes| !nodes.is_empty())
            .flatten()
            .cloned()
            .collect()
    }

    fn reachable_from(
        &mut self,
        upstream: &Station,
        nodes: &[NodeDescriptor],
    ) -> &[(String, Listened)] {
        self.reachable.entry(upstream.clone()).or_insert_with(|| {
            nodes
                .iter()
                .filter(|node| node.status != NodeStatus::Offline && node.id != upstream.node_id)
                .filter_map(|node| {
                    listened_link(
                        upstream,
                        &Station::relay(&node.id),
                        nodes,
                        self.fec.is_some(),
                    )
                    .map(|link| (node.id.clone(), link))
                })
                .collect()
        })
    }
}

#[allow(clippy::too_many_arguments)]
fn relay_before(
    chain: &mut Vec<Station>,
    (stream, branch): (&str, &str),
    source: &Station,
    (next, next_hop): (&Station, &str),
    nodes: &[NodeDescriptor],
    (avoid_relays, shun): (&[String], &[String]),
    ports: &mut ScratchPorts,
    relays: &mut RelayCache,
) -> Result<Option<PeerRoute>, PlacementError> {
    let upstream = chain.last().unwrap_or(source).clone();
    let failure = match station_link(&upstream, next, nodes, relays.fec.is_some()) {
        Ok(LinkChoice::Listened(_)) => return Ok(None),
        Ok(LinkChoice::Webrtc) => None,
        Err(failure) => Some(failure),
    };
    let bridge = bridge_hop_id(stream, branch, chain.len());
    let Some(failure) = failure else {
        let link = PeerLinkId::new(next_hop);
        let peers = relays.peers;
        let route = |choice| PeerRoute {
            destination: branch.to_string(),
            upstream: upstream.node_id.clone(),
            downstream: next.node_id.clone(),
            choice,
        };
        let webrtc = |media| {
            route(PeerChoice::Webrtc {
                media,
                missing_turn: peers.missing_turn(&link).to_vec(),
            })
        };
        if let Some(media) = relays.reports.peer_media(&link) {
            return Ok(Some(webrtc(Some(media))));
        }
        let failed = relays.peer_failure(&upstream, next, nodes)?;
        let relay = pick_relay(
            nodes,
            &upstream,
            next,
            (avoid_relays, shun),
            ports,
            relays,
            (&bridge, branch),
        );
        let (relay, because) = match (failed, relay) {
            (None, Some(Ok(relay))) if relay.kept => (relay, RelayCause::RelayRunning),
            (None, _) => return Ok(Some(webrtc(None))),
            (Some(failure), Some(Ok(relay))) => (relay, RelayCause::WebrtcFailed(failure)),
            (Some(failure), shortfall) => {
                return Err(PlacementError::WebrtcFailedNoRelay {
                    upstream: upstream.node_id.clone(),
                    downstream: next.node_id.clone(),
                    failure,
                    relay: shortfall.and_then(Result::err).map(Box::new),
                });
            }
        };
        ports.reserve(relay.node, relay.claimed);
        chain.push(Station::relay(&relay.node.id));
        return Ok(Some(route(PeerChoice::Relayed {
            relay: relay.node.id.clone(),
            because,
        })));
    };
    let relay = pick_relay(
        nodes,
        &upstream,
        next,
        (avoid_relays, shun),
        ports,
        relays,
        (&bridge, branch),
    )
    .unwrap_or_else(|| Err(failure.into_error(&upstream.node_id, &next.node_id)))?;
    ports.reserve(relay.node, relay.claimed);
    chain.push(Station::relay(&relay.node.id));
    Ok(None)
}

struct RelayPick<'n> {
    node: &'n NodeDescriptor,
    claimed: Vec<u16>,
    kept: bool,
}

#[allow(clippy::too_many_arguments)]
fn pick_relay<'n>(
    nodes: &'n [NodeDescriptor],
    upstream: &Station,
    downstream: &Station,
    (avoid, shun): (&[String], &[String]),
    ports: &ScratchPorts,
    relays: &mut RelayCache,
    (bridge, branch): (&str, &str),
) -> Option<Result<RelayPick<'n>, PlacementError>> {
    let keep = relays.running(bridge).to_vec();
    let rtp = relays.fec.is_some();
    let candidates = relays
        .reachable_from(upstream, nodes)
        .iter()
        .filter(|(id, _)| id != &downstream.node_id && !avoid.contains(id))
        .filter_map(|(id, ingress)| {
            let node = find_node(nodes, id)?;
            let egress = listened_link(&Station::relay(&node.id), downstream, nodes, rtp)?;
            node.capabilities
                .hop_profiles
                .iter()
                .any(|profile| {
                    ingress.fits(&profile.ingress, Listener::Downstream)
                        && egress.fits(&profile.egress, Listener::Upstream)
                        && profile.max_egresses.is_none_or(|max| max >= 1)
                })
                .then(|| {
                    let listeners =
                        ingress
                            .port_listener(Listener::Downstream, SocketAt::ingress(bridge))
                            .into_iter()
                            .chain(egress.port_listener(
                                Listener::Upstream,
                                SocketAt::egress(bridge, branch),
                            ))
                            .collect();
                    (node, listeners)
                })
        });
    relay_with_ports(candidates, ports, &keep, shun).map(|relay| {
        relay.map(|(node, claimed)| RelayPick {
            kept: keep.contains(&node.id),
            node,
            claimed,
        })
    })
}

enum PortListener {
    Srt(NetworkAttachment, SocketAt),
    Rist(RistListener, SocketAt),
    Rtp(PortRange, SocketAt),
}

fn relay_with_ports<'a>(
    candidates: impl Iterator<Item = (&'a NodeDescriptor, Vec<PortListener>)>,
    ports: &ScratchPorts,
    keep: &[String],
    shun: &[String],
) -> Option<Result<(&'a NodeDescriptor, Vec<u16>), PlacementError>> {
    let mut candidates: Vec<_> = candidates.collect();
    candidates.sort_by(|(left, _), (right, _)| left.id.cmp(&right.id));
    let (lowest, _) = candidates.first()?;
    let with_room = |yielding| {
        move |(node, listeners): &(&'a NodeDescriptor, Vec<PortListener>)| {
            ports
                .claimable(node, listeners, yielding)
                .map(|claimed| (*node, claimed))
        }
    };
    Some(
        candidates
            .iter()
            .filter(|(node, _)| keep.contains(&node.id))
            .chain(
                candidates
                    .iter()
                    .filter(|(node, _)| !shun.contains(&node.id)),
            )
            .find_map(with_room(false))
            .or_else(|| candidates.iter().find_map(with_room(false)))
            .or_else(|| candidates.iter().find_map(with_room(true)))
            .ok_or_else(|| PlacementError::PortRangeExhausted {
                node: lowest.id.clone(),
            }),
    )
}

fn role_for_end(listener: Listener, end: Listener) -> SocketRole {
    if listener == end {
        SocketRole::Listen
    } else {
        SocketRole::Connect
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Listener {
    Upstream,
    Downstream,
}

#[derive(Debug, PartialEq, Eq)]
enum LinkFailure {
    Undialable,

    NoCommonTransport,

    Placement(PlacementError),
}

impl LinkFailure {
    fn into_error(self, upstream: &str, downstream: &str) -> PlacementError {
        match self {
            Self::Undialable => PlacementError::NoRelayAvailable {
                upstream: upstream.to_string(),
                downstream: downstream.to_string(),
            },
            Self::NoCommonTransport => PlacementError::NoCommonTransport {
                upstream: upstream.to_string(),
                downstream: downstream.to_string(),
            },
            Self::Placement(error) => error,
        }
    }
}

impl From<PlacementError> for LinkFailure {
    fn from(error: PlacementError) -> Self {
        Self::Placement(error)
    }
}

struct ResolvedEnd<'a> {
    node: &'a NodeDescriptor,
    station: &'a Station,
}

impl ResolvedEnd<'_> {
    fn offers_ingress(&self, transport: Transport, role: SocketRole) -> bool {
        self.node.capabilities.offers_ingress(transport, role)
    }

    fn offers_egress(&self, transport: Transport, role: SocketRole) -> bool {
        self.node.capabilities.offers_egress(transport, role)
    }

    fn attachments(&self) -> Vec<&NetworkAttachment> {
        let mut attachments: Vec<_> = self
            .node
            .topology
            .attachments
            .iter()
            .filter(|attachment| {
                self.station
                    .network
                    .as_deref()
                    .is_none_or(|network| attachment.network == network)
            })
            .filter(|attachment| !self.station.avoid.contains(&attachment.id))
            .collect();
        attachments
            .sort_by(|left, right| (&left.network, &left.id).cmp(&(&right.network, &right.id)));
        attachments
    }

    fn dialing_attachments(&self, network: &str) -> Option<Vec<String>> {
        let dialing: Vec<_> = self
            .node
            .topology
            .attachments
            .iter()
            .filter(|attachment| attachment.network == network && attachment.dial)
            .filter(|attachment| {
                self.station
                    .network
                    .as_deref()
                    .is_none_or(|constraint| attachment.network == constraint)
            })
            .collect();
        if dialing.is_empty()
            || dialing
                .iter()
                .any(|attachment| self.station.avoid.contains(&attachment.id))
        {
            return None;
        }
        Some(
            dialing
                .into_iter()
                .map(|attachment| attachment.id.clone())
                .collect(),
        )
    }
}

enum LinkChoice {
    Listened(Box<Listened>),
    Webrtc,
}

#[derive(Clone)]
struct Listened {
    transport: Transport,
    listener: Listener,
    attachment: NetworkAttachment,
    dialer_attachments: Vec<String>,
}

impl Listened {
    fn fits(&self, class: &HopEndpointClass, end: Listener) -> bool {
        class.offers_transport(self.transport, role_for_end(self.listener, end))
    }

    fn port_listener(&self, end: Listener, at: SocketAt) -> Option<PortListener> {
        if self.listener != end {
            return None;
        }
        match self.transport {
            Transport::Srt => Some(PortListener::Srt(self.attachment.clone(), at)),
            Transport::Rist => self
                .attachment
                .listeners
                .rist
                .clone()
                .map(|listener| PortListener::Rist(listener, at)),
            Transport::Rtp => self
                .attachment
                .listeners
                .rtp
                .as_ref()
                .map(|listener| PortListener::Rtp(listener.port_range, at)),
            Transport::Whip | Transport::Whep => None,
        }
    }
}

struct LinkAttachments {
    upstream: Vec<String>,
    downstream: Vec<String>,
}

struct PlannedLink {
    upstream: SocketSpec,
    downstream: SocketSpec,
    attachments: LinkAttachments,
}

fn link_transport(
    upstream: &ResolvedEnd<'_>,
    downstream: &ResolvedEnd<'_>,
    rtp: bool,
) -> Result<LinkChoice, LinkFailure> {
    let mut complementary = false;
    let preference = rtp
        .then_some(Transport::Rtp)
        .into_iter()
        .chain(TRANSPORT_PREFERENCE);
    for transport in preference {
        let listeners: &[Listener] = match transport {
            Transport::Srt | Transport::Rtp => &[Listener::Downstream, Listener::Upstream],
            Transport::Whip | Transport::Rist => &[Listener::Downstream],
            Transport::Whep => &[Listener::Upstream],
        };
        for &listener in listeners {
            let (host, dialer) = match listener {
                Listener::Downstream => (downstream, upstream),
                Listener::Upstream => (upstream, downstream),
            };
            let complementary_roles = match listener {
                Listener::Downstream => {
                    downstream.offers_ingress(transport, SocketRole::Listen)
                        && upstream.offers_egress(transport, SocketRole::Connect)
                }
                Listener::Upstream => {
                    upstream.offers_egress(transport, SocketRole::Listen)
                        && downstream.offers_ingress(transport, SocketRole::Connect)
                }
            };
            if !complementary_roles {
                continue;
            }
            complementary = true;
            for attachment in host.attachments() {
                if !has_listener(attachment, transport) {
                    continue;
                }
                if let Some(dialer_attachments) = dialer.dialing_attachments(&attachment.network) {
                    return Ok(LinkChoice::Listened(Box::new(Listened {
                        transport,
                        listener,
                        attachment: attachment.clone(),
                        dialer_attachments,
                    })));
                }
            }
        }
    }
    if upstream.node.id != downstream.node.id
        && upstream.node.capabilities.offers_webrtc_egress()
        && downstream.node.capabilities.offers_webrtc_ingress()
    {
        return Ok(LinkChoice::Webrtc);
    }
    Err(if complementary {
        LinkFailure::Undialable
    } else {
        LinkFailure::NoCommonTransport
    })
}

fn station_link(
    upstream: &Station,
    downstream: &Station,
    nodes: &[NodeDescriptor],
    rtp: bool,
) -> Result<LinkChoice, LinkFailure> {
    let up = resolve_station(upstream, nodes)?;
    let down = resolve_station(downstream, nodes)?;
    link_transport(&up, &down, rtp)
}

fn listened_link(
    upstream: &Station,
    downstream: &Station,
    nodes: &[NodeDescriptor],
    rtp: bool,
) -> Option<Listened> {
    match station_link(upstream, downstream, nodes, rtp) {
        Ok(LinkChoice::Listened(link)) => Some(*link),
        Ok(LinkChoice::Webrtc) | Err(_) => None,
    }
}

fn has_listener(attachment: &NetworkAttachment, transport: Transport) -> bool {
    match transport {
        Transport::Srt => attachment.listeners.srt.is_some(),
        Transport::Whip => attachment.listeners.whip.is_some(),
        Transport::Whep => attachment.listeners.whep.is_some(),
        Transport::Rist => attachment.listeners.rist.is_some(),
        Transport::Rtp => attachment.listeners.rtp.is_some(),
    }
}

fn plan_link(
    upstream: &LinkEnd,
    downstream: &LinkEnd,
    link: LinkSpec,
    nodes: &[NodeDescriptor],
    ports: &mut PortAllocator,
    (keys, peers): (&LinkKeys, &PeerPlanning),
) -> Result<PlannedLink, PlacementError> {
    let up = resolve_station(upstream.station, nodes)?;
    let down = resolve_station(downstream.station, nodes)?;
    let choice = match link_transport(&up, &down, link.fec.is_some()).map_err(|failure| {
        failure.into_error(&upstream.station.node_id, &downstream.station.node_id)
    })? {
        LinkChoice::Listened(choice) => *choice,
        LinkChoice::Webrtc => {
            let link = PeerLinkId::new(downstream.hop_id);
            let socket = SocketSpec::Webrtc(keys.peer_socket(PeerAttempt {
                generation: ports.held.peer_generation(&link, peers, keys),
                link,
            }));
            return Ok(PlannedLink {
                upstream: socket.clone(),
                downstream: socket,
                attachments: LinkAttachments {
                    upstream: Vec::new(),
                    downstream: Vec::new(),
                },
            });
        }
    };

    let (host, listen_at) = match choice.listener {
        Listener::Downstream => (&down, &downstream.listen_at),
        Listener::Upstream => (&up, &upstream.listen_at),
    };
    let (listen, connect) = match choice.transport.signalling() {
        None if choice.transport == Transport::Rist => rist_sockets(
            host.node,
            &choice.attachment,
            downstream.hop_id,
            listen_at,
            ports,
        )?,
        None if choice.transport == Transport::Rtp => {
            let listener = choice
                .attachment
                .listeners
                .rtp
                .as_ref()
                .expect("RTP link choice has an RTP listener");
            let port = ports.claim_range_at(
                host.node,
                listener.port_range,
                downstream.hop_id,
                Some(listen_at),
            )?;
            let ends = [
                upstream.station.node_id.as_str(),
                downstream.station.node_id.as_str(),
            ];
            let params = RtpParams {
                payload: connect_core::PayloadKind::Raw,
                passphrase: Some(keys.link(downstream.hop_id, ends)),
                fec: link.fec.unwrap_or_default(),
            };
            (
                SocketSpec::Rtp(RtpSocket::Listen {
                    port,
                    params: params.clone(),
                }),
                SocketSpec::Rtp(RtpSocket::Connect {
                    host: listener.host.clone(),
                    port,
                    network: choice.attachment.network.clone(),
                    params,
                }),
            )
        }
        None => {
            let listener = choice
                .attachment
                .listeners
                .srt
                .as_ref()
                .expect("SRT link choice has an SRT listener");
            let port = ports.claim_at(
                host.node,
                &choice.attachment,
                downstream.hop_id,
                Some(listen_at),
            )?;
            let ends = [
                upstream.station.node_id.as_str(),
                downstream.station.node_id.as_str(),
            ];
            let params = srt_params(link.latency, Some(keys.link(downstream.hop_id, ends)));
            (
                SocketSpec::Srt(SrtSocket::Listen {
                    port,
                    params: params.clone(),
                }),
                SocketSpec::Srt(SrtSocket::Connect {
                    host: listener.host.clone(),
                    port,
                    network: choice.attachment.network.clone(),
                    params,
                }),
            )
        }
        Some(signalling) => {
            let base = choice
                .attachment
                .listeners
                .signalling(signalling)
                .ok_or_else(|| PlacementError::NoSignalling {
                    node: host.node.id.clone(),
                    transport: choice.transport,
                })?;
            (
                SocketSpec::signalling(signalling, SocketRole::Listen, base, downstream.hop_id),
                SocketSpec::signalling(signalling, SocketRole::Connect, base, downstream.hop_id),
            )
        }
    };
    let listened = vec![choice.attachment.id.clone()];
    Ok(match choice.listener {
        Listener::Downstream => PlannedLink {
            upstream: connect,
            downstream: listen,
            attachments: LinkAttachments {
                upstream: choice.dialer_attachments,
                downstream: listened,
            },
        },
        Listener::Upstream => PlannedLink {
            upstream: listen,
            downstream: connect,
            attachments: LinkAttachments {
                upstream: listened,
                downstream: choice.dialer_attachments,
            },
        },
    })
}

fn rist_sockets(
    node: &NodeDescriptor,
    attachment: &NetworkAttachment,
    hop_id: &str,
    listen_at: &SocketAt,
    ports: &mut PortAllocator,
) -> Result<(SocketSpec, SocketSpec), PlacementError> {
    let listener = attachment
        .listeners
        .rist
        .as_ref()
        .expect("RIST link choice has a RIST listener");
    let port = ports.claim_rist_at(node, listener, hop_id, Some(listen_at))?;
    Ok((
        SocketSpec::Rist(RistSocket::Listen { port }),
        SocketSpec::Rist(RistSocket::Connect {
            host: listener.host.clone(),
            port,
            network: attachment.network.clone(),
        }),
    ))
}

fn srt_params(latency: u32, passphrase: Option<Passphrase>) -> SrtParams {
    SrtParams {
        payload: connect_core::PayloadKind::Raw,
        latency: Some(latency),
        pbkeylen: passphrase.is_some().then_some(SRT_PBKEYLEN),
        passphrase,
    }
}

fn resolve_station<'a>(
    station: &'a Station,
    nodes: &'a [NodeDescriptor],
) -> Result<ResolvedEnd<'a>, PlacementError> {
    let node =
        find_node(nodes, &station.node_id).ok_or_else(|| PlacementError::NodeNotRegistered {
            node: station.node_id.clone(),
        })?;
    if let Some(network) = &station.network
        && !node
            .topology
            .attachments
            .iter()
            .any(|attachment| attachment.network == *network)
    {
        return Err(PlacementError::UnknownNetwork {
            node: node.id.clone(),
            network: network.clone(),
        });
    }
    Ok(ResolvedEnd { node, station })
}

#[must_use]
pub fn reports_by_hop<'a>(
    reports: impl IntoIterator<Item = &'a HopStatus>,
) -> HashMap<(&'a str, &'a str), &'a HopStatus> {
    let mut by_hop = HashMap::new();
    for report in reports {
        by_hop
            .entry((report.id.as_str(), report.node_id.as_str()))
            .or_insert(report);
    }
    by_hop
}

#[must_use]
pub fn path_reports<'a>(
    path: &Path,
    by_hop: &HashMap<(&str, &str), &'a HopStatus>,
) -> Vec<&'a HopStatus> {
    path.hops
        .iter()
        .filter_map(|hop| by_hop.get(&(hop.id.as_str(), hop.node_id.as_str())))
        .copied()
        .collect()
}

#[must_use]
pub fn path_status(path: &Path, observed: &[impl Borrow<HopStatus>]) -> PathStatus {
    let conditions: Vec<Option<HopConditions>> = path
        .hops
        .iter()
        .map(|hop| {
            observed
                .iter()
                .map(Borrow::<HopStatus>::borrow)
                .find(|status| status.id == hop.id && status.node_id == hop.node_id)
                .and_then(|status| status.conditions(hop))
        })
        .collect();
    roll_up_path(path.enabled, &conditions)
}

#[must_use]
pub fn destination_path_status(
    path: &Path,
    destination_id: &str,
    observed: &[impl Borrow<HopStatus>],
) -> PathStatus {
    let hops: Vec<Option<HopConditions>> = path
        .hops
        .iter()
        .filter_map(|hop| {
            if !hop
                .egresses
                .iter()
                .any(|egress| carries_destination(&egress.branch_id, destination_id))
            {
                return None;
            }
            Some(
                observed
                    .iter()
                    .map(Borrow::<HopStatus>::borrow)
                    .find(|status| status.id == hop.id && status.node_id == hop.node_id)
                    .and_then(|status| status.conditions(hop))
                    .map(|mut conditions| {
                        conditions.egresses = hop
                            .egresses
                            .iter()
                            .zip(conditions.egresses)
                            .filter_map(|(egress, condition)| {
                                carries_destination(&egress.branch_id, destination_id)
                                    .then_some(condition)
                            })
                            .collect();
                        conditions
                    }),
            )
        })
        .collect();
    roll_up_path(path.enabled, &hops)
}

#[must_use]
pub fn destination_nodes(path: &Path, destination_id: &str) -> Vec<String> {
    let mut nodes = Vec::new();
    for hop in &path.hops {
        if hop
            .egresses
            .iter()
            .any(|egress| carries_destination(&egress.branch_id, destination_id))
            && !nodes.contains(&hop.node_id)
        {
            nodes.push(hop.node_id.clone());
        }
    }
    nodes
}

fn source_node<'a>(source: &Endpoint<'a>) -> Result<&'a str, PlacementError> {
    match source.placement {
        Placement::Node(node) => Ok(node),
        Placement::Remote(_) => Err(PlacementError::RemoteSource),
    }
}

fn source_socket(
    source: &Endpoint,
    latency: u32,
    (node_id, hop_id): (&str, &str),
    nodes: &[NodeDescriptor],
    ports: &mut PortAllocator,
) -> Result<SocketSpec, PlacementError> {
    match source.terminal {
        Terminal::Srt => {
            let port = claim_port(
                node_id,
                source.network,
                hop_id,
                &SocketAt::ingress(hop_id),
                nodes,
                ports,
            )?;
            Ok(SocketSpec::Srt(SrtSocket::Listen {
                port,
                params: srt_params(latency, source.passphrase.cloned()),
            }))
        }
        Terminal::Local(LocalEnd::Input, id) => local_socket(node_id, LocalEnd::Input, id, nodes),
        Terminal::Local(LocalEnd::Output, _) => Err(PlacementError::WrongEnd {
            kind: "output",
            end: "the source",
        }),
        Terminal::Signalling(SignallingTransport::Whip) => signalling_listener(
            node_id,
            source.network,
            SignallingTransport::Whip,
            hop_id,
            nodes,
        ),
        Terminal::Signalling(SignallingTransport::Whep) => Err(PlacementError::WrongEnd {
            kind: "whep",
            end: "the source",
        }),
    }
}

fn signalling_listener(
    node_id: &str,
    network: Option<&str>,
    transport: SignallingTransport,
    endpoint_id: &str,
    nodes: &[NodeDescriptor],
) -> Result<SocketSpec, PlacementError> {
    let node = find_node(nodes, node_id).ok_or_else(|| PlacementError::NodeNotRegistered {
        node: node_id.to_string(),
    })?;
    if let Some(network) = network
        && !node
            .topology
            .attachments
            .iter()
            .any(|attachment| attachment.network == network)
    {
        return Err(PlacementError::UnknownNetwork {
            node: node.id.clone(),
            network: network.to_string(),
        });
    }
    let mut candidates: Vec<_> = node
        .topology
        .attachments
        .iter()
        .filter(|attachment| network.is_none_or(|network| attachment.network == network))
        .filter_map(|attachment| {
            attachment
                .listeners
                .signalling(transport)
                .map(|base| (attachment, base))
        })
        .collect();
    candidates.sort_by(|(left, _), (right, _)| {
        (&left.network, &left.id).cmp(&(&right.network, &right.id))
    });
    let (_, base) = candidates
        .first()
        .ok_or_else(|| PlacementError::NoSignalling {
            node: node.id.clone(),
            transport: transport.transport(),
        })?;
    Ok(SocketSpec::signalling(
        transport,
        SocketRole::Listen,
        base,
        endpoint_id,
    ))
}

fn local_socket(
    node_id: &str,
    end: LocalEnd,
    id: &str,
    nodes: &[NodeDescriptor],
) -> Result<SocketSpec, PlacementError> {
    let node = find_node(nodes, node_id).ok_or_else(|| PlacementError::NodeNotRegistered {
        node: node_id.to_string(),
    })?;
    if !node.capabilities.offers_local(end) {
        return Err(PlacementError::NoLocalProfile {
            node: node_id.to_string(),
            end,
        });
    }
    if !node.local_ids(end).contains(&id) {
        return Err(PlacementError::LocalMissing {
            node: node_id.to_string(),
            end,
            id: id.to_string(),
        });
    }
    Ok(SocketSpec::Local(LocalSocket {
        end,
        id: id.to_string(),
    }))
}

fn claim_port(
    node_id: &str,
    network: Option<&str>,
    key: &str,
    listen_at: &SocketAt,
    nodes: &[NodeDescriptor],
    ports: &mut PortAllocator,
) -> Result<u16, PlacementError> {
    let node = find_node(nodes, node_id).ok_or_else(|| PlacementError::NodeNotRegistered {
        node: node_id.to_string(),
    })?;
    let attachment = srt_listener_attachment(node, network)?;
    ports.claim_at(node, attachment, key, Some(listen_at))
}

fn consumer_key(receiver_id: &str) -> String {
    format!("{receiver_id}-consumer")
}

fn srt_listener_attachment<'a>(
    node: &'a NodeDescriptor,
    network: Option<&str>,
) -> Result<&'a NetworkAttachment, PlacementError> {
    let mut candidates: Vec<_> = node
        .topology
        .attachments
        .iter()
        .filter(|attachment| network.is_none_or(|network| attachment.network == network))
        .filter(|attachment| attachment.listeners.srt.is_some())
        .collect();
    candidates.sort_by(|left, right| (&left.network, &left.id).cmp(&(&right.network, &right.id)));
    candidates.into_iter().next().ok_or_else(|| {
        network.map_or_else(
            || PlacementError::NoPortRange {
                node: node.id.clone(),
            },
            |network| PlacementError::UnknownNetwork {
                node: node.id.clone(),
                network: network.to_string(),
            },
        )
    })
}

fn preferred_offset(range: PortRange, key: &str) -> u32 {
    let span = u64::from(range.span()) + 1;
    #[allow(clippy::cast_possible_truncation)]
    {
        (fnv1a(key) % span) as u32
    }
}

fn fnv1a(key: &str) -> u64 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in key.bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn find_node<'a>(nodes: &'a [NodeDescriptor], id: &str) -> Option<&'a NodeDescriptor> {
    nodes.iter().find(|node| node.id == id)
}

pub fn stream_endpoints(
    stream: &StreamDefinition,
    path: &Path,
    nodes: &[NodeDescriptor],
) -> Result<StreamEndpoints, PlacementError> {
    let source = read_endpoint(&stream.source)?;
    let source_node = source_node(&source)?;
    let sender = path
        .hops
        .first()
        .ok_or_else(|| PlacementError::MissingHop {
            stream: path.stream.clone(),
            hop: sender_hop_id(&path.stream),
        })?;
    let ingress = match source.terminal {
        Terminal::Local(..) => None,
        Terminal::Srt => {
            let port = listener_port(&sender.ingress, &sender.id)?;
            Some(endpoint_addr(source_node, source.network, port, nodes)?)
        }
        Terminal::Signalling(_) => Some(signalling_addr(source_node, &sender.ingress, &sender.id)?),
    };

    let mut destinations = Vec::with_capacity(stream.destinations.len());
    for destination in &stream.destinations {
        let dest = read_endpoint(&destination.endpoint)?;
        let endpoint = match (&dest.placement, dest.terminal) {
            (Placement::Remote(remote), _) => Some(remote_endpoint_addr(remote)),
            (Placement::Node(_), Terminal::Local(..)) => None,
            (Placement::Node(node_id), Terminal::Srt) => {
                let (receiver, consumer) = consumer_socket(path, &destination.id)?;
                let consumer_port = listener_port(consumer, &receiver.id)?;
                Some(endpoint_addr(node_id, dest.network, consumer_port, nodes)?)
            }
            (Placement::Node(node_id), Terminal::Signalling(_)) => {
                let (receiver, consumer) = consumer_socket(path, &destination.id)?;
                Some(signalling_addr(node_id, consumer, &receiver.id)?)
            }
        };
        destinations.push(DestinationEndpoint {
            id: destination.id.clone(),
            endpoint,
        });
    }
    destinations.sort_by(|left, right| left.id.cmp(&right.id));

    Ok(StreamEndpoints {
        ingress,
        destinations,
    })
}

fn consumer_socket<'a>(
    path: &'a Path,
    destination: &str,
) -> Result<(&'a DesiredHop, &'a SocketSpec), PlacementError> {
    let receiver_id = receiver_hop_id(&path.stream, destination);
    let receiver = path
        .hops
        .iter()
        .find(|hop| hop.id == receiver_id)
        .ok_or_else(|| PlacementError::MissingHop {
            stream: path.stream.clone(),
            hop: receiver_id.clone(),
        })?;
    let consumer = receiver
        .egresses
        .first()
        .ok_or_else(|| PlacementError::NoConsumerSocket {
            hop: receiver.id.clone(),
        })?;
    Ok((receiver, &consumer.socket))
}

fn signalling_addr(
    node_id: &str,
    socket: &SocketSpec,
    hop_id: &str,
) -> Result<EndpointAddr, PlacementError> {
    match socket {
        SocketSpec::Whip(listener) | SocketSpec::Whep(listener)
            if listener.role == SocketRole::Listen =>
        {
            Ok(EndpointAddr {
                node: node_id.to_string(),
                host: None,
                port: None,
                url: listener.url.clone(),
            })
        }
        other => Err(PlacementError::NotASignallingListener {
            hop: hop_id.to_string(),
            socket: socket_end_description(other),
        }),
    }
}

fn endpoint_addr(
    node_id: &str,
    network: Option<&str>,
    port: u16,
    nodes: &[NodeDescriptor],
) -> Result<EndpointAddr, PlacementError> {
    let node = find_node(nodes, node_id).ok_or_else(|| PlacementError::NodeNotRegistered {
        node: node_id.to_string(),
    })?;
    let host = srt_listener_attachment(node, network)?
        .listeners
        .srt
        .as_ref()
        .expect("selected SRT listener attachment has listener data")
        .host
        .clone();
    let url = format!("srt://{host}:{port}");
    Ok(EndpointAddr {
        node: node_id.to_string(),
        host: Some(host),
        port: Some(port),
        url,
    })
}

fn remote_endpoint_addr(remote: &RemoteAddr) -> EndpointAddr {
    EndpointAddr {
        node: String::new(),
        host: Some(remote.host.clone()),
        port: Some(remote.port),
        url: format!("srt://{}:{}", remote.host, remote.port),
    }
}

fn listener_port(spec: &SocketSpec, hop_id: &str) -> Result<u16, PlacementError> {
    match spec {
        SocketSpec::Srt(SrtSocket::Listen { port, .. }) => Ok(*port),
        other => Err(PlacementError::NotAnSrtListener {
            hop: hop_id.to_string(),
            socket: socket_end_description(other),
        }),
    }
}

#[cfg(test)]
mod contract_tests {
    use super::*;
    use connect_core::{
        EgressStatus, HopEndpointClass, HopProfile, HopState, LinkCondition, NetworkListeners,
        NodeCapabilities, NodeInput, NodeTopology, SignallingListener, SocketStatus, SrtEndpoint,
        SrtListener, StreamDestination, TransportClass,
    };
    use connect_core::{LocalEndpoint, OutputEndpoint};

    fn keys() -> LinkKeys {
        LinkKeys::for_tests()
    }

    fn class(transport: Transport, roles: connect_core::RoleSet) -> HopEndpointClass {
        HopEndpointClass::Transport(TransportClass { transport, roles })
    }

    fn srt_profile(id: &str) -> HopProfile {
        HopProfile {
            timed_delivery: None,
            id: id.to_string(),
            ingress: class(Transport::Srt, connect_core::RoleSet::both()),
            egress: class(Transport::Srt, connect_core::RoleSet::both()),
            max_egresses: None,
            media_behavior: connect_core::MediaBehavior::Unknown,
            merge: false,
            accepts: None,
        }
    }

    fn attachment(id: &str, network: &str, dial: bool, host: Option<&str>) -> NetworkAttachment {
        NetworkAttachment {
            id: id.to_string(),
            network: network.to_string(),
            dial,
            listeners: NetworkListeners {
                srt: host.map(|host| SrtListener {
                    host: host.to_string(),
                    port_range: PortRange {
                        start: 20_000,
                        end: 20_100,
                    },
                }),
                whip: None,
                whep: None,
                rtp: None,
                rist: None,
            },
        }
    }

    fn node(id: &str, attachments: Vec<NetworkAttachment>) -> NodeDescriptor {
        NodeDescriptor {
            inputs: Vec::new(),
            outputs: Vec::new(),
            id: id.to_string(),
            endpoint: format!("http://{id}"),
            status: NodeStatus::Ready,
            capabilities: NodeCapabilities {
                hop_profiles: vec![srt_profile("srt-forward")],
            },
            topology: NodeTopology { attachments },
        }
    }

    fn srt_endpoint(node: &str) -> StreamTransport {
        StreamTransport::Srt(SrtEndpoint {
            node: Some(node.to_string()),
            remote: None,
            via: Vec::new(),
            network: None,
            latency: None,
            passphrase: None,
            format: None,
            accepts: None,
        })
    }

    fn destination(id: &str, node: &str) -> StreamDestination {
        StreamDestination {
            delivery: None,
            id: id.to_string(),
            paths: 1,
            endpoint: srt_endpoint(node),
        }
    }

    fn stream(destinations: Vec<StreamDestination>) -> StreamDefinition {
        StreamDefinition {
            name: "feed".to_string(),
            enabled: true,
            format_policy: connect_core::FormatPolicy::Report,
            allow_cleartext_links: false,
            source: srt_endpoint("source"),
            destinations,
        }
    }

    fn shared_nodes() -> Vec<NodeDescriptor> {
        vec![
            node(
                "source",
                vec![attachment("wan", "internet", true, Some("192.0.2.1"))],
            ),
            node(
                "studio-node",
                vec![attachment("wan", "internet", true, Some("192.0.2.2"))],
            ),
            node(
                "preview-node",
                vec![attachment("wan", "internet", true, Some("192.0.2.3"))],
            ),
        ]
    }

    fn local_profile(id: &str, ingress: HopEndpointClass, egress: HopEndpointClass) -> HopProfile {
        HopProfile {
            timed_delivery: None,
            id: id.to_string(),
            ingress,
            egress,
            max_egresses: Some(1),
            media_behavior: connect_core::MediaBehavior::Preserve,
            merge: false,
            accepts: None,
        }
    }

    fn output_link_latencies(latency: Option<u32>) -> Vec<Option<u32>> {
        let mut sender = node(
            "field-kit",
            vec![attachment("cell", "internet", true, None)],
        );
        sender.inputs = vec![NodeInput {
            id: "mic".to_string(),
            label: "Mic".to_string(),
            tracks: vec![Track::Audio],
        }];
        sender.capabilities.hop_profiles.push(local_profile(
            "rtp-to-srt",
            HopEndpointClass::Local(LocalEnd::Input),
            class(Transport::Srt, connect_core::RoleSet::both()),
        ));
        let mut receiver = node("desk", vec![attachment("cell", "internet", true, None)]);
        receiver.outputs = vec![connect_core::NodeOutput {
            id: "speakers".to_string(),
            label: "Speakers".to_string(),
        }];
        receiver.capabilities.hop_profiles.push(local_profile(
            "srt-to-rtp",
            class(Transport::Srt, connect_core::RoleSet::both()),
            HopEndpointClass::Local(LocalEnd::Output),
        ));
        let relay = node(
            "relay",
            vec![attachment("wan", "internet", true, Some("192.0.2.9"))],
        );
        let stream = StreamDefinition {
            name: "return".to_string(),
            enabled: true,
            format_policy: connect_core::FormatPolicy::Report,
            allow_cleartext_links: false,
            source: StreamTransport::Input(LocalEndpoint {
                node: "field-kit".to_string(),
                id: "mic".to_string(),
                network: None,
            }),
            destinations: vec![StreamDestination {
                delivery: None,
                id: "desk".to_string(),
                paths: 1,
                endpoint: StreamTransport::Output(OutputEndpoint {
                    node: "desk".to_string(),
                    id: "speakers".to_string(),
                    network: None,
                    latency,
                }),
            }],
        };
        let path = derive_path(
            &stream,
            &[sender, receiver, relay],
            &[],
            &mut PortAllocator::new(),
            &keys(),
        )
        .unwrap();
        assert_eq!(path.hops.len(), 3, "sender, relay, receiver");
        path.hops
            .iter()
            .flat_map(|hop| {
                std::iter::once(&hop.ingress)
                    .chain(hop.egresses.iter().map(|egress| &egress.socket))
            })
            .filter_map(|socket| match socket {
                SocketSpec::Srt(socket) => Some(socket.params().latency),
                _ => None,
            })
            .collect()
    }

    #[test]
    fn an_outputs_latency_sets_every_link_on_the_way_to_it() {
        assert_eq!(output_link_latencies(Some(40)), vec![Some(40); 4]);
        assert_eq!(
            output_link_latencies(None),
            vec![Some(DEFAULT_SINK_LATENCY); 4]
        );
    }

    #[test]
    fn destination_reorder_keeps_hops_and_ports_stable() {
        let nodes = shared_nodes();
        let first = stream(vec![
            destination("studio", "studio-node"),
            destination("preview", "preview-node"),
        ]);
        let second = stream(vec![
            destination("preview", "preview-node"),
            destination("studio", "studio-node"),
        ]);
        let left = derive_path(&first, &nodes, &[], &mut PortAllocator::new(), &keys()).unwrap();
        let right = derive_path(&second, &nodes, &[], &mut PortAllocator::new(), &keys()).unwrap();
        assert_eq!(left, right);
        assert!(
            left.hops
                .iter()
                .any(|hop| hop.id == "connect-feed-receiver-studio")
        );
        assert!(
            left.hops
                .iter()
                .any(|hop| hop.id == "connect-feed-receiver-preview")
        );
    }

    #[test]
    fn shared_network_is_required_and_attachment_choice_is_deterministic() {
        let mut nodes = shared_nodes();
        nodes[1].topology.attachments = vec![
            attachment("z", "internet", true, Some("192.0.2.99")),
            attachment("a", "internet", true, Some("192.0.2.10")),
        ];
        let path = derive_path(
            &stream(vec![destination("studio", "studio-node")]),
            &nodes,
            &[],
            &mut PortAllocator::new(),
            &keys(),
        )
        .unwrap();
        let SocketSpec::Srt(SrtSocket::Connect { host, .. }) = &path.hops[0].egresses[0].socket
        else {
            panic!("expected SRT connect");
        };
        assert_eq!(host, "192.0.2.10");

        nodes[1].topology.attachments[0].network = "studio-lan".to_string();
        nodes[1].topology.attachments[1].network = "studio-lan".to_string();
        assert!(
            derive_path(
                &stream(vec![destination("studio", "studio-node")]),
                &nodes,
                &[],
                &mut PortAllocator::new(),
                &keys(),
            )
            .is_err()
        );
    }

    fn camera_to_studio(tracks: Vec<Track>) -> Path {
        let browser = NodeDescriptor {
            inputs: vec![NodeInput {
                id: "camera".to_string(),
                label: "Camera".to_string(),
                tracks,
            }],
            outputs: Vec::new(),
            id: "browser".to_string(),
            endpoint: "browser://browser".to_string(),
            status: NodeStatus::Ready,
            capabilities: NodeCapabilities {
                hop_profiles: vec![HopProfile {
                    timed_delivery: None,
                    id: "camera-to-whip".to_string(),
                    ingress: HopEndpointClass::Local(LocalEnd::Input),
                    egress: class(
                        Transport::Whip,
                        connect_core::RoleSet::only(SocketRole::Connect),
                    ),
                    max_egresses: Some(1),
                    media_behavior: connect_core::MediaBehavior::Unknown,
                    merge: false,
                    accepts: None,
                }],
            },
            topology: NodeTopology {
                attachments: vec![attachment("client", "internet", true, None)],
            },
        };
        let mut strom = node(
            "studio-node",
            vec![attachment("wan", "internet", true, Some("192.0.2.2"))],
        );
        strom.topology.attachments[0].listeners.whip = Some(SignallingListener {
            base_url: "https://media.example/whip".to_string(),
        });
        strom.capabilities.hop_profiles.push(HopProfile {
            timed_delivery: None,
            id: "whip-to-srt".to_string(),
            ingress: class(
                Transport::Whip,
                connect_core::RoleSet::only(SocketRole::Listen),
            ),
            egress: class(Transport::Srt, connect_core::RoleSet::both()),
            max_egresses: None,
            media_behavior: connect_core::MediaBehavior::Unknown,
            merge: false,
            accepts: None,
        });
        let stream = StreamDefinition {
            name: "camera".to_string(),
            enabled: true,
            format_policy: connect_core::FormatPolicy::Report,
            allow_cleartext_links: false,
            source: StreamTransport::Input(LocalEndpoint {
                node: "browser".to_string(),
                id: "camera".to_string(),
                network: Some("internet".to_string()),
            }),
            destinations: vec![destination("studio", "studio-node")],
        };
        derive_path(
            &stream,
            &[browser, strom],
            &[],
            &mut PortAllocator::new(),
            &keys(),
        )
        .unwrap()
    }

    #[test]
    fn dial_only_browser_attachment_reaches_a_listener() {
        assert_eq!(
            camera_to_studio(vec![Track::Audio, Track::Video]).hops[0].profile_id,
            "camera-to-whip"
        );
    }

    #[test]
    fn the_inputs_tracks_travel_on_every_hop() {
        for tracks in [vec![Track::Video], vec![Track::Audio, Track::Video]] {
            let path = camera_to_studio(tracks.clone());
            assert_eq!(path.hops.len(), 2);
            for hop in &path.hops {
                assert_eq!(hop.tracks.as_ref(), Some(&tracks), "{}", hop.id);
            }
        }
    }

    #[test]
    fn profile_limit_rejects_browser_capture_fanout() {
        let mut nodes = shared_nodes();
        let mut browser = nodes.remove(0);
        browser.id = "browser".to_string();
        browser.inputs = vec![NodeInput {
            id: "camera".to_string(),
            label: "Camera".to_string(),
            tracks: vec![Track::Video],
        }];
        browser.capabilities.hop_profiles = vec![HopProfile {
            timed_delivery: None,
            id: "capture-to-srt".to_string(),
            ingress: HopEndpointClass::Local(LocalEnd::Input),
            egress: class(Transport::Srt, connect_core::RoleSet::both()),
            max_egresses: Some(1),
            media_behavior: connect_core::MediaBehavior::Unknown,
            merge: false,
            accepts: None,
        }];
        let definition = StreamDefinition {
            name: "fanout".to_string(),
            enabled: true,
            format_policy: connect_core::FormatPolicy::Report,
            allow_cleartext_links: false,
            source: StreamTransport::Input(LocalEndpoint {
                node: "browser".to_string(),
                id: "camera".to_string(),
                network: None,
            }),
            destinations: vec![
                destination("preview", "preview-node"),
                destination("studio", "studio-node"),
            ],
        };
        nodes.push(browser);
        assert!(matches!(
            derive_path(&definition, &nodes, &[], &mut PortAllocator::new(), &keys()),
            Err(PlacementError::NoHopProfile { egresses: 2, .. })
        ));
    }

    #[test]
    fn profile_mismatch_fails_before_desired_state() {
        let mut nodes = shared_nodes();
        nodes[0].capabilities.hop_profiles = vec![HopProfile {
            timed_delivery: None,
            id: "srt-to-whep".to_string(),
            ingress: class(Transport::Srt, connect_core::RoleSet::both()),
            egress: class(
                Transport::Whep,
                connect_core::RoleSet::only(SocketRole::Listen),
            ),
            max_egresses: Some(1),
            media_behavior: connect_core::MediaBehavior::Unknown,
            merge: false,
            accepts: None,
        }];
        let error = derive_path(
            &stream(vec![destination("studio", "studio-node")]),
            &nodes,
            &[],
            &mut PortAllocator::new(),
            &keys(),
        )
        .unwrap_err();
        let reason = error.to_string();
        assert!(
            reason.contains("profile") || reason.contains("transport") || reason.contains("route"),
            "placement names the unsupported shape: {reason}"
        );
    }

    #[test]
    fn transit_eligibility_comes_from_a_matching_profile() {
        let source = node(
            "source",
            vec![attachment("a", "net-a", true, Some("10.0.0.1"))],
        );
        let destination_node = node(
            "studio-node",
            vec![attachment("b", "net-b", true, Some("10.1.0.1"))],
        );
        let relay = node(
            "relay",
            vec![
                attachment("a", "net-a", true, Some("10.0.0.2")),
                attachment("b", "net-b", true, Some("10.1.0.2")),
            ],
        );
        let definition = stream(vec![destination("studio", "studio-node")]);
        let path = derive_path(
            &definition,
            &[source.clone(), destination_node.clone(), relay.clone()],
            &[],
            &mut PortAllocator::new(),
            &keys(),
        )
        .unwrap();
        assert!(path.hops.iter().any(|hop| hop.node_id == "relay"));

        let mut ineligible = relay;
        ineligible.capabilities.hop_profiles.clear();
        assert!(
            derive_path(
                &definition,
                &[source, destination_node, ineligible],
                &[],
                &mut PortAllocator::new(),
                &keys(),
            )
            .is_err()
        );
    }

    #[test]
    fn each_destination_has_an_independent_media_status() {
        let definition = stream(vec![
            destination("preview", "preview-node"),
            destination("studio", "studio-node"),
        ]);
        let path = derive_path(
            &definition,
            &shared_nodes(),
            &[],
            &mut PortAllocator::new(),
            &keys(),
        )
        .unwrap();
        let observed: Vec<_> = path
            .hops
            .iter()
            .map(|hop| HopStatus {
                delivery: None,
                id: hop.id.clone(),
                node_id: hop.node_id.clone(),
                revision: hop.revision(),
                state: HopState::Provisioned,
                ingress: SocketStatus {
                    peer: None,
                    condition: LinkCondition::Flowing,
                    resolved: None,
                    stats: None,
                },
                merge_ingress: None,
                egresses: hop
                    .egresses
                    .iter()
                    .map(|egress| EgressStatus {
                        branch_id: egress.branch_id.clone(),
                        status: SocketStatus {
                            peer: None,
                            condition: if egress.branch_id == "preview" {
                                LinkCondition::Connecting
                            } else {
                                LinkCondition::Flowing
                            },
                            resolved: None,
                            stats: None,
                        },
                    })
                    .collect(),
            })
            .collect();
        assert_eq!(
            destination_path_status(&path, "studio", &observed),
            PathStatus::Flowing
        );
        assert_eq!(
            destination_path_status(&path, "preview", &observed),
            PathStatus::Degraded
        );
    }

    fn srt_params(socket: &SocketSpec) -> &SrtParams {
        match socket {
            SocketSpec::Srt(socket) => socket.params(),
            other => panic!("expected an SRT socket, got {other}"),
        }
    }

    fn link_key(socket: &SocketSpec) -> Option<&str> {
        srt_params(socket)
            .passphrase
            .as_ref()
            .map(Passphrase::expose)
    }

    fn hop<'a>(path: &'a Path, id: &str) -> &'a DesiredHop {
        path.hops
            .iter()
            .find(|hop| hop.id == id)
            .unwrap_or_else(|| panic!("no hop {id}"))
    }

    fn egress<'a>(hop: &'a DesiredHop, branch_id: &str) -> &'a SocketSpec {
        &hop.egresses
            .iter()
            .find(|egress| egress.branch_id == branch_id)
            .unwrap_or_else(|| panic!("no egress {branch_id} on {}", hop.id))
            .socket
    }

    fn plan(definition: &StreamDefinition, nodes: &[NodeDescriptor]) -> Path {
        derive_path(definition, nodes, &[], &mut PortAllocator::new(), &keys()).unwrap()
    }

    #[test]
    fn both_ends_of_a_link_share_a_key_no_other_link_has() {
        let definition = stream(vec![
            destination("preview", "preview-node"),
            destination("studio", "studio-node"),
        ]);
        let path = plan(&definition, &shared_nodes());
        let sender = hop(&path, "connect-feed-sender");
        let mut link_keys = Vec::new();
        for branch in ["preview", "studio"] {
            let receiver = hop(&path, &format!("connect-feed-receiver-{branch}"));
            let key = link_key(egress(sender, branch)).expect("link is keyed");
            assert_eq!(link_key(&receiver.ingress), Some(key));
            assert_eq!(
                key,
                keys()
                    .link(&receiver.id, [&receiver.node_id, "source"])
                    .expose()
            );
            assert_eq!(srt_params(&receiver.ingress).pbkeylen, Some(32));
            assert_eq!(srt_params(egress(sender, branch)).pbkeylen, Some(32));
            link_keys.push(key.to_string());
        }
        assert_ne!(link_keys[0], link_keys[1]);
        assert_eq!(
            path,
            plan(&definition, &shared_nodes()),
            "a replan is identical"
        );
    }

    #[test]
    fn adding_a_destination_leaves_existing_link_keys_alone() {
        let one = plan(
            &stream(vec![destination("studio", "studio-node")]),
            &shared_nodes(),
        );
        let two = plan(
            &stream(vec![
                destination("preview", "preview-node"),
                destination("studio", "studio-node"),
            ]),
            &shared_nodes(),
        );
        let receiver = "connect-feed-receiver-studio";
        assert_eq!(
            link_key(&hop(&one, receiver).ingress),
            link_key(&hop(&two, receiver).ingress)
        );
    }

    #[test]
    fn a_reversed_link_keeps_its_key() {
        let definition = stream(vec![destination("studio", "studio-node")]);
        let forward = plan(&definition, &shared_nodes());
        let mut nodes = shared_nodes();
        nodes[1].topology.attachments = vec![
            attachment("wan", "internet", true, None),
            attachment("lan", "studio-lan", false, Some("10.0.0.5")),
        ];
        let reversed = plan(&definition, &nodes);

        let receiver = "connect-feed-receiver-studio";
        assert!(matches!(
            hop(&reversed, receiver).ingress,
            SocketSpec::Srt(SrtSocket::Connect { .. })
        ));
        assert_eq!(
            link_key(&hop(&reversed, receiver).ingress),
            link_key(&hop(&forward, receiver).ingress)
        );
        assert_eq!(
            link_key(egress(hop(&reversed, "connect-feed-sender"), "studio")),
            link_key(&hop(&forward, receiver).ingress)
        );
    }

    #[test]
    fn a_link_rekeys_when_either_end_moves_to_another_node() {
        let mut nodes = shared_nodes();
        for (id, host) in [("relay-a", "192.0.2.4"), ("relay-b", "192.0.2.5")] {
            nodes.push(node(
                id,
                vec![attachment("wan", "internet", true, Some(host))],
            ));
        }
        let via = |relay: &str| {
            let mut definition = stream(vec![destination("studio", "studio-node")]);
            let StreamTransport::Srt(endpoint) = &mut definition.destinations[0].endpoint else {
                unreachable!()
            };
            endpoint.via = vec![relay.to_string()];
            plan(&definition, &nodes)
        };
        let (a, b) = (via("relay-a"), via("relay-b"));
        let bridge = "connect-feed-bridge-studio-0";
        let receiver = "connect-feed-receiver-studio";
        assert_eq!(hop(&a, bridge).node_id, "relay-a");
        assert_eq!(hop(&b, bridge).node_id, "relay-b");
        assert_ne!(
            link_key(&hop(&a, bridge).ingress),
            link_key(&hop(&b, bridge).ingress),
            "the link into the relay"
        );
        assert_ne!(
            link_key(&hop(&a, receiver).ingress),
            link_key(&hop(&b, receiver).ingress),
            "the link out of the relay"
        );
        assert_eq!(
            link_key(egress(hop(&b, "connect-feed-sender"), "studio")),
            link_key(&hop(&b, bridge).ingress)
        );
        assert_eq!(
            link_key(egress(hop(&b, bridge), "studio")),
            link_key(&hop(&b, receiver).ingress)
        );

        let direct = plan(&stream(vec![destination("studio", "studio-node")]), &nodes);
        let moved = plan(&stream(vec![destination("studio", "preview-node")]), &nodes);
        assert_eq!(hop(&moved, receiver).node_id, "preview-node");
        assert_ne!(
            link_key(&hop(&moved, receiver).ingress),
            link_key(&hop(&direct, receiver).ingress)
        );
    }

    #[test]
    fn terminal_sockets_carry_the_manifest_passphrase_or_none() {
        let keyed = |endpoint: &mut StreamTransport, passphrase: &str| {
            let StreamTransport::Srt(endpoint) = endpoint else {
                unreachable!()
            };
            endpoint.passphrase = Some(Passphrase::new(passphrase));
        };
        let mut definition = stream(vec![destination("studio", "studio-node")]);
        let path = plan(&definition, &shared_nodes());
        assert_eq!(link_key(&path.hops[0].ingress), None);
        assert_eq!(srt_params(&path.hops[0].ingress).pbkeylen, None);
        let receiver = hop(&path, "connect-feed-receiver-studio");
        assert_eq!(link_key(egress(receiver, "studio")), None);

        keyed(&mut definition.source, "producer-passphrase");
        keyed(
            &mut definition.destinations[0].endpoint,
            "consumer-passphrase",
        );
        definition.destinations.push(StreamDestination {
            delivery: None,
            id: "uplink".to_string(),
            paths: 1,
            endpoint: StreamTransport::Srt(SrtEndpoint {
                node: None,
                remote: Some(RemoteAddr {
                    host: "198.51.100.5".to_string(),
                    port: 9000,
                    network: "internet".to_string(),
                }),
                via: Vec::new(),
                network: None,
                latency: None,
                passphrase: Some(Passphrase::new("remote-passphrase")),
                format: None,
                accepts: None,
            }),
        });
        let path = plan(&definition, &shared_nodes());
        let sender = hop(&path, "connect-feed-sender");
        assert_eq!(link_key(&sender.ingress), Some("producer-passphrase"));
        assert_eq!(srt_params(&sender.ingress).pbkeylen, Some(32));
        assert_eq!(
            link_key(egress(sender, "uplink")),
            Some("remote-passphrase")
        );
        let receiver = hop(&path, "connect-feed-receiver-studio");
        assert_eq!(
            link_key(egress(receiver, "studio")),
            Some("consumer-passphrase")
        );
        assert_eq!(
            link_key(&receiver.ingress),
            Some(
                keys()
                    .link(&receiver.id, ["source", "studio-node"])
                    .expose()
            ),
            "the manifest passphrase does not replace the link key"
        );
    }

    #[test]
    fn a_relay_is_checked_for_a_free_rist_pair() {
        let relay = node("relay", Vec::new());
        let listener = RistListener {
            host: "192.0.2.9".to_string(),
            port_range: PortRange {
                start: 21_000,
                end: 21_001,
            },
        };
        let listeners = [PortListener::Rist(
            listener.clone(),
            SocketAt::ingress("hop"),
        )];
        let mut ports = PortAllocator::new();
        assert!(ports.can_claim(&relay, &listeners, false));
        assert_eq!(ports.claim_rist(&relay, &listener, "hop"), Ok(21_000));
        assert!(!ports.can_claim(&relay, &listeners, false));
    }

    #[test]
    fn srt_ports_leave_rist_pairs_whole_while_other_ports_are_free() {
        let srt = PortRange {
            start: 20_000,
            end: 20_004,
        };
        let rist = RistListener {
            host: "192.0.2.9".to_string(),
            port_range: PortRange {
                start: 20_000,
                end: 20_003,
            },
        };
        let mut studio = node("studio", vec![attachment("wan", "internet", true, None)]);
        studio.topology.attachments[0].listeners = NetworkListeners {
            srt: Some(SrtListener {
                host: "192.0.2.9".to_string(),
                port_range: srt,
            }),
            whip: None,
            whep: None,
            rtp: None,
            rist: Some(rist.clone()),
        };
        let wan = studio.topology.attachments[0].clone();
        let preferring = |port: u16| {
            (0..)
                .map(|i| format!("hop-{i}"))
                .find(|key| srt.start + preferred_offset(srt, key) as u16 == port)
                .unwrap()
        };

        let mut ports = PortAllocator::new();
        assert_eq!(ports.claim(&studio, &wan, &preferring(20_004)), Ok(20_004));
        let mut ports = PortAllocator::new();
        for (preferred, claimed) in [(20_001, 20_004), (20_003, 20_003), (20_001, 20_002)] {
            assert_eq!(
                ports.claim(&studio, &wan, &preferring(preferred)),
                Ok(claimed),
                "preferring {preferred}"
            );
        }
        assert_eq!(ports.claim_rist(&studio, &rist, "hop"), Ok(20_000));
        assert_eq!(
            ports.claim(&studio, &wan, "hop"),
            Err(PlacementError::PortRangeExhausted {
                node: "studio".to_string()
            })
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_core::{
        EgressStatus, HopEndpointClass, HopProfile, HopState, LinkCondition, NetworkListeners,
        NodeCapabilities, NodeInput, NodeOutput, NodeTopology, ResolvedAddr, RoleSet,
        SignallingListener, SignallingTransport, SocketStatus, SrtEndpoint, SrtListener,
        StreamDestination, TransportClass,
    };
    use connect_core::{LocalEndpoint, OutputEndpoint};

    const SHARED: &str = "internet";

    fn srt(spec: &SocketSpec) -> &SrtSocket {
        match spec {
            SocketSpec::Srt(socket) => socket,
            other => panic!("planned a {other} socket"),
        }
    }

    fn host(spec: &SocketSpec) -> Option<&str> {
        match srt(spec) {
            SrtSocket::Connect { host, .. } => Some(host),
            SrtSocket::Listen { .. } => None,
        }
    }

    fn addr(end: &Option<EndpointAddr>) -> &EndpointAddr {
        end.as_ref().expect("a dialable endpoint")
    }

    fn class(transport: Transport, roles: RoleSet) -> HopEndpointClass {
        HopEndpointClass::Transport(TransportClass { transport, roles })
    }

    fn profile(
        id: &str,
        ingress: HopEndpointClass,
        egress: HopEndpointClass,
        max_egresses: Option<usize>,
    ) -> HopProfile {
        HopProfile {
            timed_delivery: None,
            id: id.to_string(),
            ingress,
            egress,
            max_egresses,
            media_behavior: connect_core::MediaBehavior::Unknown,
            merge: false,
            accepts: None,
        }
    }

    fn srt_forward() -> HopProfile {
        profile(
            "srt-forward",
            class(Transport::Srt, RoleSet::both()),
            class(Transport::Srt, RoleSet::both()),
            None,
        )
    }

    fn srt_listener(host: &str, start: u16, end: u16) -> NetworkListeners {
        NetworkListeners {
            srt: Some(SrtListener {
                host: host.to_string(),
                port_range: PortRange { start, end },
            }),
            whip: None,
            whep: None,
            rtp: None,
            rist: None,
        }
    }

    fn attachment(
        id: &str,
        network: &str,
        dial: bool,
        listeners: NetworkListeners,
    ) -> NetworkAttachment {
        NetworkAttachment {
            id: id.to_string(),
            network: network.to_string(),
            dial,
            listeners,
        }
    }

    fn node_with(id: &str, attachments: Vec<NetworkAttachment>) -> NodeDescriptor {
        NodeDescriptor {
            inputs: Vec::new(),
            outputs: Vec::new(),
            id: id.to_string(),
            endpoint: format!("http://{id}:8080"),
            status: NodeStatus::Ready,
            capabilities: NodeCapabilities {
                hop_profiles: vec![srt_forward()],
            },
            topology: NodeTopology { attachments },
        }
    }

    fn node(id: &str, host: &str) -> NodeDescriptor {
        node_with(
            id,
            vec![attachment(
                "wan",
                SHARED,
                true,
                srt_listener(host, 7000, 7999),
            )],
        )
    }

    fn nat_node(id: &str, host: &str) -> NodeDescriptor {
        node_with(
            id,
            vec![
                attachment("outbound", SHARED, true, NetworkListeners::default()),
                attachment(
                    "site",
                    &format!("{id}-site"),
                    true,
                    srt_listener(host, 7000, 7999),
                ),
            ],
        )
    }

    fn node_with_range(id: &str, start: u16, end: u16) -> NodeDescriptor {
        node_with(
            id,
            vec![attachment(
                "wan",
                SHARED,
                true,
                srt_listener("10.0.0.1", start, end),
            )],
        )
    }

    fn node_ref(id: &str, latency: u32) -> SrtEndpoint {
        SrtEndpoint {
            node: Some(id.to_string()),
            remote: None,
            via: Vec::new(),
            format: None,
            accepts: None,
            network: None,
            latency: Some(latency),
            passphrase: None,
        }
    }

    fn remote_dest() -> SrtEndpoint {
        SrtEndpoint {
            node: None,
            remote: Some(RemoteAddr {
                host: "198.51.100.5".to_string(),
                port: 9000,
                network: SHARED.to_string(),
            }),
            via: Vec::new(),
            format: None,
            accepts: None,
            network: None,
            latency: Some(800),
            passphrase: None,
        }
    }

    fn dest(id: &str, endpoint: SrtEndpoint) -> StreamDestination {
        StreamDestination {
            delivery: None,
            id: id.to_string(),
            paths: 1,
            endpoint: StreamTransport::Srt(endpoint),
        }
    }

    fn contribution() -> StreamDefinition {
        StreamDefinition {
            name: "contribution".to_string(),
            enabled: true,
            format_policy: connect_core::FormatPolicy::Report,
            allow_cleartext_links: false,
            source: StreamTransport::Srt(node_ref("strom-node-1", 200)),
            destinations: vec![dest("studio", node_ref("strom-node-2", 1000))],
        }
    }

    fn srt_dest(stream: &mut StreamDefinition, index: usize) -> &mut SrtEndpoint {
        match &mut stream.destinations[index].endpoint {
            StreamTransport::Srt(endpoint) => endpoint,
            _ => unreachable!("fixture endpoint is srt"),
        }
    }

    fn srt_source(stream: &mut StreamDefinition) -> &mut SrtEndpoint {
        match &mut stream.source {
            StreamTransport::Srt(endpoint) => endpoint,
            _ => unreachable!("fixture endpoint is srt"),
        }
    }

    fn nodes() -> Vec<NodeDescriptor> {
        vec![
            node("strom-node-1", "172.26.0.10"),
            node("strom-node-2", "172.27.0.10"),
        ]
    }

    fn nodes_with_a_public_network() -> Vec<NodeDescriptor> {
        let mut nodes = nodes();
        nodes[0].topology.attachments.push(attachment(
            "public",
            "public",
            true,
            NetworkListeners::default(),
        ));
        nodes[1].topology.attachments.push(attachment(
            "public",
            "public",
            true,
            srt_listener("203.0.113.7", 7000, 7999),
        ));
        nodes
    }

    fn derive(stream: &StreamDefinition, nodes: &[NodeDescriptor]) -> Result<Path, PlacementError> {
        derive_path(
            stream,
            nodes,
            &[],
            &mut PortAllocator::new(),
            &LinkKeys::for_tests(),
        )
    }

    #[test]
    fn places_sender_and_receiver_by_node() {
        let path = derive(&contribution(), &nodes()).expect("derive");
        assert_eq!(path.hops.len(), 2);

        let sender = &path.hops[0];
        assert_eq!(sender.role, HopRole::Sender);
        assert_eq!(sender.node_id, "strom-node-1");
        assert_eq!(srt(&sender.ingress).role(), SocketRole::Listen);
        let ingress_port = srt(&sender.ingress).port();
        assert!((7000..=7999).contains(&ingress_port));
        assert_eq!(sender.egresses.len(), 1);
        assert_eq!(srt(&sender.egresses[0]).role(), SocketRole::Connect);
        assert_eq!(host(&sender.egresses[0]), Some("172.27.0.10"));

        let receiver = &path.hops[1];
        assert_eq!(receiver.role, HopRole::Receiver);
        assert_eq!(receiver.node_id, "strom-node-2");
        let dest_port = srt(&receiver.ingress).port();
        assert_eq!(srt(&sender.egresses[0]).port(), dest_port);
        assert!((7000..=7999).contains(&srt(&receiver.egresses[0]).port()));
    }

    #[test]
    fn receiver_is_placed_on_its_declared_node() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).node = Some("strom-node-1".to_string());

        let path = derive(&stream, &nodes()).expect("derive");
        assert_eq!(path.hops[1].node_id, "strom-node-1");
    }

    #[test]
    fn source_on_unregistered_node_is_not_registered() {
        let mut stream = contribution();
        srt_source(&mut stream).node = Some("ghost".to_string());

        assert_eq!(
            derive(&stream, &nodes()),
            Err(PlacementError::NodeNotRegistered {
                node: "ghost".to_string()
            })
        );
    }

    #[test]
    fn node_ref_destination_resolves_host_and_assigns_port_in_range() {
        let stream = contribution();

        let path = derive(&stream, &nodes()).expect("derive");
        let egress = &path.hops[0].egresses[0];
        assert_eq!(host(egress), Some("172.27.0.10"));
        let port = srt(egress).port();
        assert!((7000..=7999).contains(&port), "port {port} within range");
        assert_eq!(
            srt(&path.hops[1].ingress).port(),
            port,
            "receiver listens on it"
        );
    }

    #[test]
    fn node_ref_destination_resolves_named_network() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).network = Some("public".to_string());

        let path = derive(&stream, &nodes_with_a_public_network()).expect("derive");
        assert_eq!(host(&path.hops[0].egresses[0]), Some("203.0.113.7"));
    }

    #[test]
    fn node_ref_destination_with_unknown_network_is_rejected() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).network = Some("mgmt".to_string());

        assert_eq!(
            derive(&stream, &nodes()),
            Err(PlacementError::UnknownNetwork {
                node: "strom-node-2".to_string(),
                network: "mgmt".to_string(),
            })
        );
    }

    #[test]
    fn node_ref_destination_on_unregistered_node_is_not_registered() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).node = Some("strom-node-404".to_string());

        assert_eq!(
            derive(&stream, &nodes()),
            Err(PlacementError::NodeNotRegistered {
                node: "strom-node-404".to_string()
            })
        );
    }

    #[test]
    fn node_ref_destination_without_an_srt_listener_is_rejected() {
        let stream = contribution();

        let node2 = node_with(
            "strom-node-2",
            vec![attachment("wan", SHARED, true, NetworkListeners::default())],
        );
        let nodes = vec![node("strom-node-1", "172.26.0.10"), node2];

        assert_eq!(
            derive(&stream, &nodes),
            Err(PlacementError::NoPortRange {
                node: "strom-node-2".to_string(),
            })
        );
    }

    #[test]
    fn assigned_ports_are_deterministic() {
        let node = node("n", "10.0.0.1");
        let wan = &node.topology.attachments[0];
        let a = PortAllocator::new()
            .claim(&node, wan, "connect-x")
            .expect("claim");
        let b = PortAllocator::new()
            .claim(&node, wan, "connect-x")
            .expect("claim");
        assert_eq!(a, b, "same key alone maps to the same port");
        assert!((7000..=7999).contains(&a));

        let mut ports = PortAllocator::new();
        let x = ports
            .claim(&node, wan, "connect-contribution-receiver-0")
            .unwrap();
        let y = ports
            .claim(&node, wan, "connect-contribution-receiver-1")
            .unwrap();
        assert_ne!(x, y, "distinct keys claim distinct ports");

        let stream = contribution();
        let first = derive(&stream, &nodes()).expect("derive");
        let second = derive(&stream, &nodes()).expect("derive");
        assert_eq!(
            srt(&first.hops[0].egresses[0]).port(),
            srt(&second.hops[0].egresses[0]).port()
        );
    }

    #[test]
    fn allocator_probes_past_a_collision_to_a_distinct_port() {
        let range = PortRange {
            start: 7000,
            end: 7001,
        };

        let mut seen: HashMap<u32, String> = HashMap::new();
        let mut collision = None;
        for i in 0..1000 {
            let key = format!("connect-collide-{i}");
            let offset = preferred_offset(range, &key);
            if let Some(prev) = seen.get(&offset) {
                collision = Some((prev.clone(), key));
                break;
            }
            seen.insert(offset, key);
        }
        let (first, second) = collision.expect("two colliding keys within a 2-port range");

        let node = node_with_range("n", 7000, 7001);
        let wan = &node.topology.attachments[0];
        let mut ports = PortAllocator::new();
        let a = ports.claim(&node, wan, &first).expect("claim first");
        let b = ports.claim(&node, wan, &second).expect("claim second");
        assert_ne!(a, b, "linear probe yields a distinct port on collision");
        assert!((7000..=7001).contains(&a) && (7000..=7001).contains(&b));
    }

    #[test]
    fn allocator_errors_when_range_is_exhausted() {
        let node = node_with_range("n", 7000, 7000);
        let wan = &node.topology.attachments[0];
        let mut ports = PortAllocator::new();
        assert_eq!(ports.claim(&node, wan, "a").expect("first claim"), 7000);
        assert_eq!(
            ports.claim(&node, wan, "b"),
            Err(PlacementError::PortRangeExhausted {
                node: "n".to_string()
            })
        );
    }

    #[test]
    fn port_range_exhaustion_surfaces_as_a_placement_error() {
        let nodes = vec![
            node("strom-node-1", "172.26.0.10"),
            node_with_range("strom-node-2", 7000, 7000),
        ];

        assert_eq!(
            derive(&contribution(), &nodes),
            Err(PlacementError::PortRangeExhausted {
                node: "strom-node-2".to_string()
            })
        );
    }

    #[test]
    fn consumer_port_is_within_range_and_distinct_from_ingress() {
        let path = derive(&contribution(), &nodes()).expect("derive");
        let receiver = &path.hops[1];
        let ingress = srt(&receiver.ingress).port();
        let consumer = srt(&receiver.egresses[0]).port();
        assert!((7000..=7999).contains(&consumer));
        assert_ne!(ingress, consumer, "consumer never collides with ingress");
    }

    #[test]
    fn listener_host_change_on_reregistration_reconverges() {
        let stream = contribution();

        let before = vec![
            node("strom-node-1", "172.26.0.10"),
            node("strom-node-2", "172.27.0.10"),
        ];
        let path = derive(&stream, &before).expect("derive");
        assert_eq!(host(&path.hops[0].egresses[0]), Some("172.27.0.10"));

        let after = vec![
            node("strom-node-1", "172.26.0.10"),
            node("strom-node-2", "172.27.0.55"),
        ];
        let path = derive(&stream, &after).expect("derive");
        assert_eq!(host(&path.hops[0].egresses[0]), Some("172.27.0.55"));
    }

    #[test]
    fn sender_egress_uses_planned_delivery_without_a_reported_ingress_address() {
        let path = derive(&contribution(), &nodes()).expect("derive");
        assert_eq!(host(&path.hops[0].egresses[0]), Some("172.27.0.10"));
        assert_eq!(
            srt(&path.hops[0].egresses[0]).port(),
            srt(&path.hops[1].ingress).port()
        );
    }

    #[test]
    fn sender_egress_ignores_a_reported_ingress_address_even_for_a_named_network() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).network = Some("public".to_string());
        let nodes = nodes_with_a_public_network();

        let observed = vec![HopStatus {
            delivery: None,
            id: receiver_hop_id("contribution", "studio"),
            node_id: "strom-node-2".to_string(),
            revision: String::new(),
            state: HopState::Provisioned,
            ingress: SocketStatus {
                peer: None,
                condition: LinkCondition::Idle,
                resolved: Some(ResolvedAddr {
                    host: "172.27.0.10".to_string(),
                    port: 9002,
                }),
                stats: None,
            },
            merge_ingress: None,
            egresses: vec![EgressStatus {
                branch_id: "studio".to_string(),
                status: SocketStatus {
                    peer: None,
                    condition: LinkCondition::Idle,
                    resolved: None,
                    stats: None,
                },
            }],
        }];

        let path = derive_path(
            &stream,
            &nodes,
            &observed,
            &mut PortAllocator::new(),
            &LinkKeys::for_tests(),
        )
        .expect("derive");
        assert_eq!(
            host(&path.hops[0].egresses[0]),
            Some("203.0.113.7"),
            "keeps the named network's host"
        );
        assert_eq!(
            srt(&path.hops[0].egresses[0]).port(),
            srt(&path.hops[1].ingress).port(),
            "keeps the planned port"
        );
    }

    #[test]
    fn hop_ids_are_deterministic_and_managed() {
        let a = derive(&contribution(), &nodes()).expect("derive");
        let b = derive(&contribution(), &nodes()).expect("derive");
        assert_eq!(a.hops[0].id, b.hops[0].id);
        assert_eq!(a.hops[0].id, "connect-contribution-sender");
        assert_eq!(a.hops[1].id, "connect-contribution-receiver-studio");
        assert!(connect_core::is_managed_hop_id(&a.hops[0].id));
        assert!(connect_core::is_managed_hop_id(&a.hops[1].id));
    }

    #[test]
    fn missing_destination_is_an_error() {
        let mut stream = contribution();
        stream.destinations.clear();
        assert_eq!(
            derive(&stream, &nodes()),
            Err(PlacementError::NoDestination)
        );
    }

    #[test]
    fn remote_destination_adds_egress_without_a_receiver_hop() {
        let mut stream = contribution();
        stream.destinations = vec![dest("uplink", remote_dest())];

        let path = derive(&stream, &nodes()).expect("derive");
        assert_eq!(path.hops.len(), 1, "only the sender hop is placed");
        let sender = &path.hops[0];
        assert_eq!(sender.egresses.len(), 1);
        assert_eq!(srt(&sender.egresses[0]).role(), SocketRole::Connect);
        assert_eq!(host(&sender.egresses[0]), Some("198.51.100.5"));
        assert_eq!(srt(&sender.egresses[0]).port(), 9000);
        assert_eq!(sender.egresses[0].dial_network(), Some(SHARED));

        let endpoints = stream_endpoints(&stream, &path, &nodes()).expect("endpoints");
        assert_eq!(endpoints.destinations.len(), 1);
        let output = addr(&endpoints.destinations[0].endpoint);
        assert_eq!(output.url, "srt://198.51.100.5:9000");
        assert!(output.node.is_empty());
    }

    #[test]
    fn mixed_node_and_remote_destinations() {
        let mut stream = contribution();
        stream.destinations = vec![
            dest("studio", node_ref("strom-node-2", 1000)),
            dest("uplink", remote_dest()),
        ];

        let path = derive(&stream, &nodes()).expect("derive");
        assert_eq!(
            path.hops.len(),
            2,
            "sender plus one receiver for the node dest"
        );
        let sender = &path.hops[0];
        assert_eq!(sender.egresses.len(), 2, "one egress per destination");
        assert_eq!(sender.egresses[1].branch_id, "uplink");
        assert_eq!(host(&sender.egresses[1]), Some("198.51.100.5"));
        assert_eq!(path.hops[1].id, receiver_hop_id("contribution", "studio"));

        let endpoints = stream_endpoints(&stream, &path, &nodes()).expect("endpoints");
        assert_eq!(endpoints.destinations.len(), 2);
        assert_eq!(
            addr(&endpoints.destinations[0].endpoint).node,
            "strom-node-2"
        );
        assert_eq!(
            addr(&endpoints.destinations[1].endpoint).url,
            "srt://198.51.100.5:9000"
        );
    }

    #[test]
    fn remote_source_is_rejected() {
        let mut stream = contribution();
        stream.source = StreamTransport::Srt(remote_dest());
        assert_eq!(derive(&stream, &nodes()), Err(PlacementError::RemoteSource));
    }

    #[test]
    fn endpoint_with_neither_node_nor_remote_is_rejected() {
        let mut stream = contribution();
        stream.destinations = vec![dest(
            "studio",
            SrtEndpoint {
                node: None,
                remote: None,
                via: Vec::new(),
                format: None,
                accepts: None,
                network: None,
                latency: None,
                passphrase: None,
            },
        )];
        assert_eq!(
            derive(&stream, &nodes()),
            Err(PlacementError::EndpointPlacement)
        );
    }

    fn fanout() -> StreamDefinition {
        let mut stream = contribution();
        stream.name = "fanout".to_string();
        stream.destinations = vec![
            dest("studio", node_ref("strom-node-2", 1000)),
            dest("venue", node_ref("strom-node-1", 1000)),
        ];
        stream
    }

    #[test]
    fn fanout_builds_a_sender_teeing_to_one_receiver_per_destination() {
        let path = derive(&fanout(), &nodes()).expect("derive");
        assert_eq!(path.hops.len(), 3);

        let sender = &path.hops[0];
        assert_eq!(sender.id, "connect-fanout-sender");
        assert_eq!(sender.role, HopRole::Sender);
        assert_eq!(sender.node_id, "strom-node-1");
        assert_eq!(sender.egresses.len(), 2, "one egress per destination");
        assert_eq!(sender.egresses[0].branch_id, "studio");
        assert_eq!(sender.egresses[1].branch_id, "venue");
        assert_eq!(host(&sender.egresses[0]), Some("172.27.0.10"));
        assert_eq!(host(&sender.egresses[1]), Some("172.26.0.10"));

        let studio = &path.hops[1];
        assert_eq!(studio.id, "connect-fanout-receiver-studio");
        assert_eq!(studio.role, HopRole::Receiver);
        assert_eq!(studio.node_id, "strom-node-2");
        assert_eq!(studio.egresses[0].branch_id, "studio");

        let venue = &path.hops[2];
        assert_eq!(venue.id, "connect-fanout-receiver-venue");
        assert_eq!(venue.role, HopRole::Receiver);
        assert_eq!(
            venue.node_id, "strom-node-1",
            "second destination is co-located with the source node"
        );
        assert_eq!(venue.egresses[0].branch_id, "venue");
    }

    #[test]
    fn fanout_status_checks_every_branch_and_the_reporting_node() {
        let path = derive(&fanout(), &nodes()).expect("derive");
        let mut observed: Vec<HopStatus> = path
            .hops
            .iter()
            .map(|hop| HopStatus {
                delivery: None,
                id: hop.id.clone(),
                node_id: hop.node_id.clone(),
                revision: hop.revision(),
                state: HopState::Provisioned,
                ingress: SocketStatus {
                    peer: None,
                    condition: LinkCondition::Flowing,
                    resolved: None,
                    stats: None,
                },
                merge_ingress: None,
                egresses: hop
                    .egresses
                    .iter()
                    .map(|egress| EgressStatus {
                        branch_id: egress.branch_id.clone(),
                        status: SocketStatus {
                            peer: None,
                            condition: LinkCondition::Flowing,
                            resolved: None,
                            stats: None,
                        },
                    })
                    .collect(),
            })
            .collect();

        assert_eq!(path_status(&path, &observed), PathStatus::Flowing);
        observed[0].egresses[1].status.condition = LinkCondition::Connecting;
        assert_eq!(path_status(&path, &observed), PathStatus::Degraded);

        observed[0].egresses[1].status.condition = LinkCondition::Flowing;
        observed[0].node_id = "wrong-node".to_string();
        assert_eq!(path_status(&path, &observed), PathStatus::Pending);
    }

    #[test]
    fn fanout_is_all_or_nothing_when_a_destination_is_unplaceable() {
        let mut stream = fanout();
        srt_dest(&mut stream, 1).node = Some("ghost".to_string());
        assert_eq!(
            derive(&stream, &nodes()),
            Err(PlacementError::NodeNotRegistered {
                node: "ghost".to_string()
            })
        );
    }

    #[test]
    fn dialable_destination_keeps_the_sender_calling() {
        let path = derive(&contribution(), &nodes()).expect("derive");
        assert_eq!(srt(&path.hops[0].egresses[0]).role(), SocketRole::Connect);
        assert_eq!(srt(&path.hops[1].ingress).role(), SocketRole::Listen);
    }

    #[test]
    fn outbound_only_destination_reverses_the_link() {
        let nodes = vec![
            node("strom-node-1", "172.26.0.10"),
            nat_node("strom-node-2", "172.27.0.10"),
        ];

        let path = derive(&contribution(), &nodes).expect("derive");
        assert_eq!(path.hops.len(), 2, "no relay is needed; the link reverses");

        let sender_egress = &path.hops[0].egresses[0];
        let receiver = &path.hops[1];
        assert_eq!(
            srt(sender_egress).role(),
            SocketRole::Listen,
            "the dialable end listens"
        );
        assert_eq!(
            srt(&receiver.ingress).role(),
            SocketRole::Connect,
            "the NAT'd end dials out"
        );
        assert_eq!(
            host(&receiver.ingress),
            Some("172.26.0.10"),
            "it dials the source node's listener"
        );
        assert_eq!(srt(&receiver.ingress).port(), srt(sender_egress).port());
    }

    #[test]
    fn reversed_link_claims_its_port_on_the_listening_node() {
        let mut nat = nat_node("strom-node-2", "172.27.0.10");
        nat.topology.attachments[1].listeners = srt_listener("172.27.0.10", 8000, 8999);
        let nodes = vec![node("strom-node-1", "172.26.0.10"), nat];

        let path = derive(&contribution(), &nodes).expect("derive");
        let sender = &path.hops[0];
        let receiver = &path.hops[1];

        let egress_port = srt(&sender.egresses[0]).port();
        assert!(
            (7000..=7999).contains(&egress_port),
            "the reversed link listens on node-1, so its port comes from node-1's range"
        );
        assert_ne!(srt(&sender.ingress).port(), srt(&sender.egresses[0]).port());
        assert!(
            (8000..=8999).contains(&srt(&receiver.egresses[0]).port()),
            "the consumer socket still belongs to the destination node"
        );
    }

    #[test]
    fn outbound_only_pair_relays_through_a_node_both_dial() {
        let nodes = vec![
            nat_node("strom-node-1", "172.26.0.10"),
            nat_node("strom-node-2", "172.27.0.10"),
            node("edge-relay", "198.51.100.9"),
        ];

        let path = derive(&contribution(), &nodes).expect("derive");
        assert_eq!(path.hops.len(), 3, "sender, bridge, receiver");

        let sender = &path.hops[0];
        let bridge = &path.hops[1];
        let receiver = &path.hops[2];

        assert_eq!(bridge.role, HopRole::Bridge);
        assert_eq!(bridge.node_id, "edge-relay");
        assert_eq!(bridge.id, "connect-contribution-bridge-studio-0");

        assert_eq!(
            srt(&sender.egresses[0]).role(),
            SocketRole::Connect,
            "the NAT'd source calls out"
        );
        assert_eq!(host(&sender.egresses[0]), Some("198.51.100.9"));
        assert_eq!(
            srt(&receiver.ingress).role(),
            SocketRole::Connect,
            "the NAT'd destination calls out too"
        );
        assert_eq!(host(&receiver.ingress), Some("198.51.100.9"));

        assert_eq!(
            srt(&bridge.ingress).role(),
            SocketRole::Listen,
            "the relay listens on both sides"
        );
        assert_eq!(srt(&bridge.egresses[0]).role(), SocketRole::Listen);
        assert_eq!(srt(&bridge.ingress).port(), srt(&sender.egresses[0]).port());
        assert_eq!(
            srt(&bridge.egresses[0]).port(),
            srt(&receiver.ingress).port()
        );
        assert_ne!(
            srt(&bridge.ingress).port(),
            srt(&bridge.egresses[0]).port(),
            "the relay's two sockets are distinct"
        );
    }

    #[test]
    fn outbound_only_pair_without_a_relay_is_unplaceable() {
        let mut bystander = node("bystander", "198.51.100.9");
        bystander.capabilities.hop_profiles.clear();
        let nodes = vec![
            nat_node("strom-node-1", "172.26.0.10"),
            nat_node("strom-node-2", "172.27.0.10"),
            bystander,
        ];

        assert_eq!(
            derive(&contribution(), &nodes),
            Err(PlacementError::NoRelayAvailable {
                upstream: "strom-node-1".to_string(),
                downstream: "strom-node-2".to_string(),
            })
        );
    }

    #[test]
    fn an_outbound_only_relay_is_never_chosen() {
        let nodes = vec![
            nat_node("strom-node-1", "172.26.0.10"),
            nat_node("strom-node-2", "172.27.0.10"),
            nat_node("edge-relay", "198.51.100.9"),
        ];

        assert!(
            matches!(
                derive(&contribution(), &nodes),
                Err(PlacementError::NoRelayAvailable { .. })
            ),
            "a relay nobody can dial cannot bridge anything"
        );
    }

    #[test]
    fn relay_choice_is_the_lowest_id_and_stable_across_ticks() {
        let nodes = vec![
            nat_node("strom-node-1", "172.26.0.10"),
            nat_node("strom-node-2", "172.27.0.10"),
            node("relay-b", "198.51.100.20"),
            node("relay-a", "198.51.100.10"),
        ];

        let first = derive(&contribution(), &nodes).expect("derive");
        let second = derive(&contribution(), &nodes).expect("derive");
        assert_eq!(first.hops[1].node_id, "relay-a");
        assert_eq!(first, second, "re-derivation is stable");
    }

    #[test]
    fn an_offline_relay_is_passed_over_for_a_healthy_one() {
        let mut lost = node("relay-a", "198.51.100.10");
        lost.status = NodeStatus::Offline;
        let nodes = vec![
            nat_node("strom-node-1", "172.26.0.10"),
            nat_node("strom-node-2", "172.27.0.10"),
            lost,
            node("relay-b", "198.51.100.20"),
        ];

        let path = derive(&contribution(), &nodes).expect("derive");
        assert_eq!(path.hops.len(), 3, "sender, bridge, receiver");
        assert_eq!(path.hops[1].node_id, "relay-b");
        assert_eq!(
            host(&path.hops[0].egresses[0]),
            Some("198.51.100.20"),
            "the source calls the relay that is up"
        );
    }

    #[test]
    fn relay_choice_is_the_lowest_online_id_and_stable_across_ticks() {
        let mut lost = node("relay-a", "198.51.100.10");
        lost.status = NodeStatus::Offline;
        let nodes = vec![
            nat_node("strom-node-1", "172.26.0.10"),
            nat_node("strom-node-2", "172.27.0.10"),
            node("relay-c", "198.51.100.30"),
            lost,
            node("relay-b", "198.51.100.20"),
        ];

        let first = derive(&contribution(), &nodes).expect("derive");
        let second = derive(&contribution(), &nodes).expect("derive");
        assert_eq!(first.hops[1].node_id, "relay-b");
        assert_eq!(first, second, "re-derivation is stable");
    }

    fn relayed_fan_out(relays: &[&str]) -> (StreamDefinition, Vec<NodeDescriptor>) {
        let mut nodes = vec![nat_node("strom-node-1", "172.26.0.10")];
        let mut stream = contribution();
        stream.destinations.clear();
        for receiver in ["a", "b", "c"] {
            let node_id = format!("rx-{receiver}");
            nodes.push(nat_node(&node_id, "192.168.0.10"));
            stream
                .destinations
                .push(dest(receiver, node_ref(&node_id, 1000)));
        }
        for (index, relay) in relays.iter().enumerate() {
            nodes.push(node_with(
                relay,
                vec![attachment(
                    "wan",
                    SHARED,
                    true,
                    srt_listener(&format!("198.51.100.{}", 10 + index), 7000, 7003),
                )],
            ));
        }
        (stream, nodes)
    }

    #[test]
    fn a_relayed_fan_out_moves_on_to_the_next_relay_when_one_is_out_of_ports() {
        let (stream, nodes) = relayed_fan_out(&["relay-a", "relay-b"]);
        let path = derive(&stream, &nodes).expect("derive");
        let bridges: Vec<_> = path
            .hops
            .iter()
            .filter(|hop| hop.role == HopRole::Bridge)
            .map(|hop| (hop.id.as_str(), hop.node_id.as_str()))
            .collect();
        assert_eq!(
            bridges,
            [
                ("connect-contribution-bridge-a-0", "relay-a"),
                ("connect-contribution-bridge-b-0", "relay-a"),
                ("connect-contribution-bridge-c-0", "relay-b"),
            ]
        );
        assert_eq!(derive(&stream, &nodes), Ok(path), "stable across ticks");
    }

    #[test]
    fn a_relayed_fan_out_no_relay_has_ports_for_names_the_full_relay() {
        let (stream, nodes) = relayed_fan_out(&["relay-a"]);
        assert_eq!(
            derive(&stream, &nodes),
            Err(PlacementError::PortRangeExhausted {
                node: "relay-a".to_string(),
            })
        );
    }

    #[test]
    fn an_offline_relay_alone_leaves_the_pair_unplaceable() {
        let mut lost = node("edge-relay", "198.51.100.9");
        lost.status = NodeStatus::Offline;
        let nodes = vec![
            nat_node("strom-node-1", "172.26.0.10"),
            nat_node("strom-node-2", "172.27.0.10"),
            lost,
        ];

        assert_eq!(
            derive(&contribution(), &nodes),
            Err(PlacementError::NoRelayAvailable {
                upstream: "strom-node-1".to_string(),
                downstream: "strom-node-2".to_string(),
            })
        );
    }

    fn bench_nodes() -> Vec<NodeDescriptor> {
        let routed = |host| srt_listener(host, 20_000, 20_999);
        vec![
            node_with(
                "strom-node-1",
                vec![
                    attachment("a-routed", SHARED, true, routed("10.97.26.10")),
                    attachment("z-docker-host", "docker-host", true, routed("10.97.26.10")),
                ],
            ),
            node_with(
                "strom-node-2",
                vec![attachment("routed", SHARED, true, routed("10.97.27.10"))],
            ),
            node_with(
                "strom-node-3",
                vec![
                    attachment("outbound", SHARED, true, NetworkListeners::default()),
                    attachment("site", "node-3-local", true, routed("10.97.29.10")),
                ],
            ),
            node_with(
                "strom-node-4",
                vec![
                    attachment("outbound", SHARED, true, NetworkListeners::default()),
                    attachment("site", "node-4-local", true, routed("10.97.30.10")),
                ],
            ),
        ]
    }

    fn assert_bridged_through(path: &Path, relay: &str, relay_host: &str) {
        let [sender, bridge, receiver] = path.hops.as_slice() else {
            panic!("expected sender, bridge and receiver, got {:?}", path.hops);
        };
        assert_eq!(
            (sender.role, sender.node_id.as_str()),
            (HopRole::Sender, "strom-node-3")
        );
        assert_eq!(
            (bridge.role, bridge.node_id.as_str()),
            (HopRole::Bridge, relay)
        );
        assert_eq!(
            (receiver.role, receiver.node_id.as_str()),
            (HopRole::Receiver, "strom-node-4")
        );

        assert_eq!(srt(&sender.ingress).role(), SocketRole::Listen);
        assert_eq!(host(&sender.egresses[0]), Some(relay_host));
        assert_eq!(srt(&bridge.ingress).role(), SocketRole::Listen);
        assert_eq!(srt(&bridge.ingress).port(), srt(&sender.egresses[0]).port());
        assert_eq!(srt(&bridge.egresses[0]).role(), SocketRole::Listen);
        assert_eq!(host(&receiver.ingress), Some(relay_host));
        assert_eq!(
            srt(&receiver.ingress).port(),
            srt(&bridge.egresses[0]).port()
        );
        assert_eq!(srt(&receiver.egresses[0]).role(), SocketRole::Listen);
    }

    #[test]
    fn bench_nat_sites_bridge_through_the_lowest_online_node_both_dial() {
        let stream = StreamDefinition {
            name: "nat-transit".to_string(),
            enabled: true,
            format_policy: connect_core::FormatPolicy::Report,
            allow_cleartext_links: false,
            source: StreamTransport::Srt(node_ref("strom-node-3", 200)),
            destinations: vec![dest("output", node_ref("strom-node-4", 1000))],
        };
        let mut nodes = bench_nodes();
        let path = derive(&stream, &nodes).expect("derive");
        assert_bridged_through(&path, "strom-node-1", "10.97.26.10");

        nodes[0].status = NodeStatus::Offline;
        let path = derive(&stream, &nodes).expect("derive");
        assert_bridged_through(&path, "strom-node-2", "10.97.27.10");
    }

    #[test]
    fn via_pins_a_bridge_on_an_otherwise_direct_link() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).via = vec!["edge-relay".to_string()];

        let mut nodes = nodes();
        nodes.push(node("edge-relay", "198.51.100.9"));

        let path = derive(&stream, &nodes).expect("derive");
        assert_eq!(
            path.hops.len(),
            3,
            "the pin is honoured, not optimised away"
        );
        assert_eq!(path.hops[1].node_id, "edge-relay");
        assert_eq!(path.hops[1].role, HopRole::Bridge);
        assert_eq!(
            srt(&path.hops[2].ingress).role(),
            SocketRole::Listen,
            "both ends are dialable, so the relay calls the receiver"
        );
        assert_eq!(srt(&path.hops[1].egresses[0]).role(), SocketRole::Connect);
    }

    #[test]
    fn via_chains_multiple_relays_in_order() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).via = vec!["relay-first".to_string(), "relay-second".to_string()];

        let mut nodes = nodes();
        nodes.push(node("relay-first", "198.51.100.10"));
        nodes.push(node("relay-second", "198.51.100.20"));

        let path = derive(&stream, &nodes).expect("derive");
        assert_eq!(path.hops.len(), 4);
        assert_eq!(path.hops[1].node_id, "relay-first");
        assert_eq!(path.hops[2].node_id, "relay-second");
        assert_eq!(path.hops[3].node_id, "strom-node-2");
        assert_eq!(path.hops[1].id, "connect-contribution-bridge-studio-0");
        assert_eq!(path.hops[2].id, "connect-contribution-bridge-studio-1");
        assert_eq!(
            host(&path.hops[1].egresses[0]),
            Some("198.51.100.20"),
            "each bridge dials the next"
        );
    }

    #[test]
    fn via_relays_out_to_a_remote_destination() {
        let mut stream = contribution();
        let mut uplink = remote_dest();
        uplink.via = vec!["edge-relay".to_string()];
        stream.destinations = vec![dest("uplink", uplink)];

        let mut nodes = nodes();
        nodes.push(node("edge-relay", "198.51.100.9"));

        let path = derive(&stream, &nodes).expect("derive");
        assert_eq!(path.hops.len(), 2, "sender and bridge; no receiver hop");
        let bridge = &path.hops[1];
        assert_eq!(bridge.role, HopRole::Bridge);
        assert_eq!(
            host(&bridge.egresses[0]),
            Some("198.51.100.5"),
            "the bridge dials the external listener"
        );
        assert_eq!(srt(&bridge.egresses[0]).port(), 9000);

        let endpoints = stream_endpoints(&stream, &path, &nodes).expect("endpoints");
        assert_eq!(
            addr(&endpoints.destinations[0].endpoint).url,
            "srt://198.51.100.5:9000"
        );
    }

    #[test]
    fn a_pinned_via_still_gets_a_relay_when_its_own_link_is_undialable() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).via = vec!["transit".to_string()];

        let nodes = vec![
            nat_node("strom-node-1", "172.26.0.10"),
            node("strom-node-2", "172.27.0.10"),
            nat_node("transit", "172.28.0.10"),
            node("edge-relay", "198.51.100.9"),
        ];

        let path = derive(&stream, &nodes).expect("derive");
        let via_nodes: Vec<&str> = path.hops[1..].iter().map(|h| h.node_id.as_str()).collect();
        assert_eq!(via_nodes, vec!["edge-relay", "transit", "strom-node-2"]);
    }

    #[test]
    fn fanout_relays_only_the_destination_that_needs_it() {
        let mut stream = fanout();
        stream.destinations = vec![
            dest("studio", node_ref("strom-node-2", 1000)),
            dest("truck", node_ref("nat-node", 1000)),
        ];

        let nodes = vec![
            nat_node("strom-node-1", "172.26.0.10"),
            node("strom-node-2", "172.27.0.10"),
            nat_node("nat-node", "172.28.0.10"),
            node("edge-relay", "198.51.100.9"),
        ];

        let path = derive(&stream, &nodes).expect("derive");
        let placed: Vec<(&str, &str)> = path
            .hops
            .iter()
            .map(|h| (h.id.as_str(), h.node_id.as_str()))
            .collect();
        assert_eq!(
            placed,
            vec![
                ("connect-fanout-sender", "strom-node-1"),
                ("connect-fanout-receiver-studio", "strom-node-2"),
                ("connect-fanout-bridge-truck-0", "edge-relay"),
                ("connect-fanout-receiver-truck", "nat-node"),
            ]
        );
        assert_eq!(
            path.hops[0].egresses.len(),
            2,
            "the sender still tees once per destination"
        );
    }

    #[test]
    fn source_via_is_rejected() {
        let mut stream = contribution();
        srt_source(&mut stream).via = vec!["edge-relay".to_string()];
        assert_eq!(derive(&stream, &nodes()), Err(PlacementError::SourceVia));
    }

    #[test]
    fn via_to_an_unregistered_node_is_not_registered() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).via = vec!["ghost".to_string()];

        assert_eq!(
            derive(&stream, &nodes()),
            Err(PlacementError::NodeNotRegistered {
                node: "ghost".to_string()
            })
        );
    }

    #[test]
    fn bridge_hops_are_managed_and_deterministic() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).via = vec!["edge-relay".to_string()];

        let mut nodes = nodes();
        nodes.push(node("edge-relay", "198.51.100.9"));

        let a = derive(&stream, &nodes).expect("derive");
        let b = derive(&stream, &nodes).expect("derive");
        assert_eq!(a, b);
        assert!(connect_core::is_managed_hop_id(&a.hops[1].id));
    }

    #[test]
    fn stream_endpoints_are_unchanged_by_an_intervening_bridge() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).via = vec!["edge-relay".to_string()];

        let mut nodes = nodes();
        nodes.push(node("edge-relay", "198.51.100.9"));

        let path = derive(&stream, &nodes).expect("derive");
        let endpoints = stream_endpoints(&stream, &path, &nodes).expect("endpoints");

        assert_eq!(addr(&endpoints.ingress).node, "strom-node-1");
        assert_eq!(
            addr(&endpoints.ingress).port,
            Some(srt(&path.hops[0].ingress).port())
        );
        assert_eq!(endpoints.destinations.len(), 1);
        assert_eq!(
            addr(&endpoints.destinations[0].endpoint).node,
            "strom-node-2",
            "the consumer still attaches at the destination, not the relay"
        );
        let consumer_port = srt(&path.hops[2].egresses[0]).port();
        assert_eq!(
            addr(&endpoints.destinations[0].endpoint).port,
            Some(consumer_port)
        );
    }

    #[test]
    fn stream_endpoints_resolve_ingress_and_outputs() {
        let stream = contribution();
        let nodes = nodes();
        let path = derive(&stream, &nodes).expect("derive");
        let endpoints = stream_endpoints(&stream, &path, &nodes).expect("endpoints");

        let ingress_port = srt(&path.hops[0].ingress).port();
        let ingress = addr(&endpoints.ingress);
        assert_eq!(ingress.node, "strom-node-1");
        assert_eq!(ingress.host.as_deref(), Some("172.26.0.10"));
        assert_eq!(ingress.port, Some(ingress_port));
        assert_eq!(ingress.url, format!("srt://172.26.0.10:{ingress_port}"));

        assert_eq!(endpoints.destinations.len(), 1);
        assert_eq!(endpoints.destinations[0].id, "studio");
        let output = addr(&endpoints.destinations[0].endpoint);
        let consumer_port = srt(&path.hops[1].egresses[0]).port();
        assert_eq!(output.node, "strom-node-2");
        assert_eq!(output.host.as_deref(), Some("172.27.0.10"));
        assert_eq!(output.port, Some(consumer_port));
        assert_eq!(output.url, format!("srt://172.27.0.10:{consumer_port}"));
    }

    #[test]
    fn stream_endpoints_follow_named_network() {
        let mut stream = contribution();
        srt_dest(&mut stream, 0).network = Some("public".to_string());
        let nodes = nodes_with_a_public_network();

        let path = derive(&stream, &nodes).expect("derive");
        let endpoints = stream_endpoints(&stream, &path, &nodes).expect("endpoints");
        assert_eq!(
            addr(&endpoints.destinations[0].endpoint).host.as_deref(),
            Some("203.0.113.7")
        );
    }

    fn plan(stream: &StreamDefinition, nodes: &[NodeDescriptor]) -> Path {
        derive_stream(
            stream,
            nodes,
            &PeerPlanning::default(),
            &mut PortAllocator::new(),
            &LinkKeys::for_tests(),
        )
        .expect("derive")
        .path
    }

    #[test]
    fn every_planned_hop_id_has_a_form_its_stream_declares() {
        let nat_pair = vec![
            nat_node("strom-node-1", "172.26.0.10"),
            nat_node("strom-node-2", "172.27.0.10"),
            node("edge-relay", "198.51.100.9"),
        ];

        let mut pinned = contribution();
        srt_dest(&mut pinned, 0).via = vec!["relay-first".to_string(), "relay-second".to_string()];
        let mut pinned_nodes = nodes();
        pinned_nodes.push(node("relay-first", "198.51.100.10"));
        pinned_nodes.push(node("relay-second", "198.51.100.20"));

        let mut uplink = contribution();
        let mut remote = remote_dest();
        remote.via = vec!["edge-relay".to_string()];
        uplink.destinations = vec![dest("uplink", remote)];
        let mut uplink_nodes = nodes();
        uplink_nodes.push(node("edge-relay", "198.51.100.9"));

        let mut redundant = contribution();
        redundant.destinations[0].paths = 2;
        let two_uplinks = |id: &str, host: &str| {
            node_with(
                id,
                vec![
                    attachment("out-a", "internet-a", true, NetworkListeners::default()),
                    attachment("out-b", "internet-b", true, NetworkListeners::default()),
                    attachment(
                        "site",
                        &format!("{id}-site"),
                        true,
                        srt_listener(host, 7000, 7999),
                    ),
                ],
            )
        };
        let mut merging = two_uplinks("strom-node-2", "172.27.0.10");
        let mut merge = srt_forward();
        merge.id = "srt-merge".to_string();
        merge.merge = true;
        merging.capabilities.hop_profiles.push(merge);
        let redundant_nodes = vec![
            two_uplinks("strom-node-1", "172.26.0.10"),
            merging,
            node_with(
                "relay-a",
                vec![attachment(
                    "wan",
                    "internet-a",
                    true,
                    srt_listener("10.0.0.2", 7000, 7999),
                )],
            ),
            node_with(
                "relay-b",
                vec![attachment(
                    "wan",
                    "internet-b",
                    true,
                    srt_listener("10.1.0.2", 7000, 7999),
                )],
            ),
        ];

        let mut planned = Vec::new();
        for (stream, nodes) in [
            (contribution(), nodes()),
            (contribution(), nat_pair),
            (pinned, pinned_nodes),
            (uplink, uplink_nodes),
            (redundant, redundant_nodes),
        ] {
            let path = plan(&stream, &nodes);
            planned.extend(path.hops.iter().map(|hop| (stream.clone(), hop.id.clone())));
        }
        assert!(
            planned.iter().any(|(_, id)| id.contains(".2-")),
            "a second path's bridge is among the planned ids"
        );

        for (stream, id) in planned {
            assert!(
                hop_id_forms(&stream)
                    .iter()
                    .any(|form| form.shared_id(&HopIdForm::Exact(id.clone())).is_some()),
                "{} planned {id}, which none of its forms spells",
                stream.name
            );
        }
    }

    #[test]
    fn a_bridge_form_matches_only_positions_as_bridge_hop_id_writes_them() {
        let form = HopIdForm::Bridge(bridge_hop_id_prefix("x", "a"));
        for position in [0, 1, 10] {
            let id = bridge_hop_id("x", "a", position);
            assert_eq!(form.shared_id(&HopIdForm::Exact(id.clone())), Some(id));
        }
        for id in [
            "connect-x-bridge-a-",
            "connect-x-bridge-a-01",
            "connect-x-bridge-a-+1",
            "connect-x-bridge-a-1-0",
        ] {
            assert_eq!(
                form.shared_id(&HopIdForm::Exact(id.to_string())),
                None,
                "{id}"
            );
        }
        assert_eq!(
            form.shared_id(&HopIdForm::Bridge(bridge_hop_id_prefix("x", "a-1"))),
            None
        );
    }

    fn nodes_with_two_srt_listeners() -> Vec<NodeDescriptor> {
        let mut nodes = nodes();
        nodes[0].topology.attachments = vec![
            attachment("lan", "alpha", true, NetworkListeners::default()),
            attachment("wan", "zeta", true, srt_listener("172.26.0.10", 7000, 7999)),
        ];
        nodes[1].topology.attachments = vec![
            attachment("a-site", "zeta", true, srt_listener("10.9.0.2", 7000, 7099)),
            attachment("z-lan", "alpha", true, srt_listener("10.1.0.2", 8000, 8099)),
        ];
        nodes
    }

    fn listens_at(node: &NodeDescriptor, host: &str, port: u16) -> bool {
        node.topology.attachments.iter().any(|attachment| {
            attachment.listeners.srt.as_ref().is_some_and(|srt| {
                srt.host == host && (srt.port_range.start..=srt.port_range.end).contains(&port)
            })
        })
    }

    #[test]
    fn every_srt_address_handed_out_pairs_a_listener_host_with_its_own_range() {
        let nodes = nodes_with_two_srt_listeners();
        let stream = contribution();
        let path = derive(&stream, &nodes).expect("derive");
        let endpoints = stream_endpoints(&stream, &path, &nodes).expect("endpoints");
        let (source, studio) = (&nodes[0], &nodes[1]);

        let SocketSpec::Srt(SrtSocket::Connect { host, port, .. }) =
            &path.hops[0].egresses[0].socket
        else {
            panic!("the sender dials the receiver");
        };
        assert_eq!(srt(&path.hops[1].ingress).port(), *port);
        assert!(
            listens_at(studio, host, *port),
            "the link dials {host}:{port}"
        );

        let consumer = addr(&endpoints.destinations[0].endpoint);
        let (consumer_host, consumer_port) =
            (consumer.host.as_deref().unwrap(), consumer.port.unwrap());
        assert_eq!(srt(&path.hops[1].egresses[0]).port(), consumer_port);
        assert!(listens_at(studio, consumer_host, consumer_port));

        let producer = addr(&endpoints.ingress);
        let (producer_host, producer_port) =
            (producer.host.as_deref().unwrap(), producer.port.unwrap());
        assert_eq!(srt(&path.hops[0].ingress).port(), producer_port);
        assert!(listens_at(source, producer_host, producer_port));
    }

    #[test]
    fn link_and_consumer_endpoint_pick_the_same_attachment() {
        let nodes = nodes_with_two_srt_listeners();
        let stream = contribution();
        let path = derive(&stream, &nodes).expect("derive");
        let endpoints = stream_endpoints(&stream, &path, &nodes).expect("endpoints");

        let link_host = host(&path.hops[0].egresses[0]).expect("sender dials the receiver");
        assert_eq!(link_host, "10.1.0.2", "the link takes the lowest network");
        let consumer = addr(&endpoints.destinations[0].endpoint);
        assert_eq!(
            consumer.host.as_deref(),
            Some(link_host),
            "the consumer endpoint sits on the attachment the link chose"
        );
        assert!(
            consumer
                .port
                .is_some_and(|port| (8000..=8099).contains(&port))
        );
    }

    #[test]
    fn stream_endpoints_on_unregistered_node_error() {
        let stream = contribution();
        let path = derive(&stream, &nodes()).expect("derive");
        assert_eq!(
            stream_endpoints(&stream, &path, &[]),
            Err(PlacementError::NodeNotRegistered {
                node: "strom-node-1".to_string()
            })
        );
    }

    fn browser_node(id: &str) -> NodeDescriptor {
        NodeDescriptor {
            inputs: vec![NodeInput {
                id: "camera".to_string(),
                label: "Camera".to_string(),
                tracks: vec![Track::Audio, Track::Video],
            }],
            outputs: vec![NodeOutput {
                id: "player".to_string(),
                label: "Player".to_string(),
            }],
            id: id.to_string(),
            endpoint: format!("browser://{id}"),
            status: NodeStatus::Ready,
            capabilities: NodeCapabilities {
                hop_profiles: vec![
                    profile(
                        "camera-to-whip",
                        HopEndpointClass::Local(LocalEnd::Input),
                        class(Transport::Whip, RoleSet::only(SocketRole::Connect)),
                        Some(1),
                    ),
                    profile(
                        "whep-to-display",
                        class(Transport::Whep, RoleSet::only(SocketRole::Connect)),
                        HopEndpointClass::Local(LocalEnd::Output),
                        Some(1),
                    ),
                ],
            },
            topology: NodeTopology {
                attachments: vec![attachment(
                    "client",
                    SHARED,
                    true,
                    NetworkListeners::default(),
                )],
            },
        }
    }

    fn webrtc_node(id: &str, host: &str) -> NodeDescriptor {
        let mut node = node(id, host);
        node.capabilities.hop_profiles.extend([
            profile(
                "whip-to-srt",
                class(Transport::Whip, RoleSet::only(SocketRole::Listen)),
                class(Transport::Srt, RoleSet::both()),
                None,
            ),
            profile(
                "srt-to-whep",
                class(Transport::Srt, RoleSet::both()),
                class(Transport::Whep, RoleSet::only(SocketRole::Listen)),
                None,
            ),
        ]);
        let listeners = listeners_of(&mut node);
        listeners.whip = Some(SignallingListener {
            base_url: format!("http://{host}:8080/ingest"),
        });
        listeners.whep = Some(SignallingListener {
            base_url: format!("http://{host}:8080/playback"),
        });
        node
    }

    fn listeners_of(node: &mut NodeDescriptor) -> &mut NetworkListeners {
        &mut node.topology.attachments[0].listeners
    }

    fn input_ref(node: &str, id: &str) -> StreamTransport {
        StreamTransport::Input(LocalEndpoint {
            node: node.to_string(),
            id: id.to_string(),
            network: None,
        })
    }

    fn output_dest(id: &str, node: &str, output: &str) -> StreamDestination {
        StreamDestination {
            delivery: None,
            id: id.to_string(),
            paths: 1,
            endpoint: StreamTransport::Output(OutputEndpoint {
                node: node.to_string(),
                id: output.to_string(),
                network: None,
                latency: None,
            }),
        }
    }

    fn alice_cam() -> StreamDefinition {
        StreamDefinition {
            name: "alice-cam".to_string(),
            enabled: true,
            format_policy: connect_core::FormatPolicy::Report,
            allow_cleartext_links: false,
            source: input_ref("browser-a1b2", "camera"),
            destinations: vec![dest("studio", node_ref("strom-node-2", 1000))],
        }
    }

    fn alice_return() -> StreamDefinition {
        StreamDefinition {
            name: "alice-return".to_string(),
            enabled: true,
            format_policy: connect_core::FormatPolicy::Report,
            allow_cleartext_links: false,
            source: StreamTransport::Srt(node_ref("strom-node-2", 200)),
            destinations: vec![output_dest("guest", "browser-a1b2", "player")],
        }
    }

    fn webrtc_nodes() -> Vec<NodeDescriptor> {
        vec![
            browser_node("browser-a1b2"),
            webrtc_node("strom-node-2", "172.27.0.10"),
        ]
    }

    #[test]
    fn input_sender_to_strom_is_whip_hosted_on_strom() {
        let path = derive(&alice_cam(), &webrtc_nodes()).expect("derive");
        assert_eq!(path.hops.len(), 2);
        let signalled = SocketSpec::signalling(
            SignallingTransport::Whip,
            SocketRole::Listen,
            "http://172.27.0.10:8080/ingest",
            "connect-alice-cam-receiver-studio",
        );

        let sender = &path.hops[0];
        assert_eq!(sender.node_id, "browser-a1b2");
        assert_eq!(
            sender.ingress,
            SocketSpec::input("camera"),
            "the media starts at the camera"
        );
        assert_eq!(sender.egresses.len(), 1);
        assert_eq!(sender.egresses[0].branch_id, "studio");
        assert_eq!(
            sender.egresses[0].socket,
            SocketSpec::signalling(
                SignallingTransport::Whip,
                SocketRole::Connect,
                "http://172.27.0.10:8080/ingest",
                "connect-alice-cam-receiver-studio",
            )
        );

        let receiver = &path.hops[1];
        assert_eq!(receiver.node_id, "strom-node-2");
        assert_eq!(receiver.ingress, signalled, "Strom hosts the ingest");
        assert_eq!(srt(&receiver.egresses[0]).role(), SocketRole::Listen);
        assert!((7000..=7999).contains(&srt(&receiver.egresses[0]).port()));

        let endpoints = stream_endpoints(&alice_cam(), &path, &webrtc_nodes()).expect("endpoints");
        assert_eq!(endpoints.ingress, None, "a camera has nothing to dial");
        assert_eq!(endpoints.destinations.len(), 1);
        assert_eq!(
            addr(&endpoints.destinations[0].endpoint).node,
            "strom-node-2"
        );
    }

    #[test]
    fn strom_to_output_receiver_is_whep_hosted_on_strom() {
        let path = derive(&alice_return(), &webrtc_nodes()).expect("derive");
        assert_eq!(path.hops.len(), 2);
        let signalled = SocketSpec::signalling(
            SignallingTransport::Whep,
            SocketRole::Listen,
            "http://172.27.0.10:8080/playback",
            "connect-alice-return-receiver-guest",
        );

        let sender = &path.hops[0];
        assert_eq!(sender.node_id, "strom-node-2");
        assert_eq!(srt(&sender.ingress).role(), SocketRole::Listen);
        assert_eq!(sender.egresses.len(), 1);
        assert_eq!(
            sender.egresses[0].socket, signalled,
            "Strom hosts the playback the browser pulls"
        );

        let receiver = &path.hops[1];
        assert_eq!(receiver.node_id, "browser-a1b2");
        assert_eq!(
            receiver.ingress,
            SocketSpec::signalling(
                SignallingTransport::Whep,
                SocketRole::Connect,
                "http://172.27.0.10:8080/playback",
                "connect-alice-return-receiver-guest",
            )
        );
        assert_eq!(receiver.egresses.len(), 1);
        assert_eq!(
            receiver.egresses[0].socket,
            SocketSpec::output("player"),
            "the media ends on the screen"
        );

        let endpoints =
            stream_endpoints(&alice_return(), &path, &webrtc_nodes()).expect("endpoints");
        assert_eq!(addr(&endpoints.ingress).node, "strom-node-2");
        assert_eq!(
            endpoints.destinations,
            vec![DestinationEndpoint {
                id: "guest".to_string(),
                endpoint: None,
            }],
            "a screen has nothing to dial"
        );
    }

    #[test]
    fn browser_to_browser_relays_through_strom_whip_to_whep() {
        let b2b = StreamDefinition {
            name: "b2b".to_string(),
            enabled: true,
            format_policy: connect_core::FormatPolicy::Report,
            allow_cleartext_links: false,
            source: input_ref("browser-a1b2", "camera"),
            destinations: vec![output_dest("display", "browser-c3d4", "player")],
        };
        let mut strom = webrtc_node("strom-node-2", "172.27.0.10");
        let without_profile = vec![
            browser_node("browser-a1b2"),
            browser_node("browser-c3d4"),
            strom.clone(),
        ];
        assert!(
            derive(&b2b, &without_profile).is_err(),
            "a relay needs a profile taking WHIP in and WHEP out"
        );

        strom.capabilities.hop_profiles.push(profile(
            "whip-to-whep",
            class(Transport::Whip, RoleSet::only(SocketRole::Listen)),
            class(Transport::Whep, RoleSet::only(SocketRole::Listen)),
            None,
        ));
        let nodes = vec![
            browser_node("browser-a1b2"),
            browser_node("browser-c3d4"),
            strom,
        ];
        let path = derive(&b2b, &nodes).expect("derive");
        let placed: Vec<(&str, &str)> = path
            .hops
            .iter()
            .map(|hop| (hop.node_id.as_str(), hop.profile_id.as_str()))
            .collect();
        assert_eq!(
            placed,
            [
                ("browser-a1b2", "camera-to-whip"),
                ("strom-node-2", "whip-to-whep"),
                ("browser-c3d4", "whep-to-display"),
            ]
        );
        let relay = &path.hops[1];
        assert_eq!(
            relay.ingress,
            SocketSpec::signalling(
                SignallingTransport::Whip,
                SocketRole::Listen,
                "http://172.27.0.10:8080/ingest",
                &relay.id,
            )
        );
        assert_eq!(
            relay.egresses[0].socket,
            SocketSpec::signalling(
                SignallingTransport::Whep,
                SocketRole::Listen,
                "http://172.27.0.10:8080/playback",
                "connect-b2b-receiver-display",
            )
        );
    }

    #[test]
    fn a_hosting_nodes_declared_base_takes_the_hop_id_and_nothing_else() {
        let mut strom = webrtc_node("strom-node-2", "172.27.0.10");
        listeners_of(&mut strom).whip = Some(SignallingListener {
            base_url: "https://edge.example/sessions/".to_string(),
        });
        let nodes = vec![browser_node("browser-a1b2"), strom];

        let path = derive(&alice_cam(), &nodes).expect("derive");
        assert_eq!(
            path.hops[1].ingress,
            SocketSpec::signalling(
                SignallingTransport::Whip,
                SocketRole::Listen,
                "https://edge.example/sessions",
                "connect-alice-cam-receiver-studio",
            )
        );
    }

    #[test]
    fn hosting_webrtc_without_a_signalling_listener_is_unplaceable() {
        let mut strom = webrtc_node("strom-node-2", "172.27.0.10");
        let listeners = listeners_of(&mut strom);
        listeners.whip = None;
        listeners.whep = None;
        let nodes = vec![browser_node("browser-a1b2"), strom];
        assert_eq!(
            derive(&alice_cam(), &nodes),
            Err(PlacementError::NoRelayAvailable {
                upstream: "browser-a1b2".to_string(),
                downstream: "strom-node-2".to_string(),
            })
        );
    }

    #[test]
    fn a_listener_for_one_webrtc_transport_does_not_serve_the_other() {
        let mut strom = webrtc_node("strom-node-2", "172.27.0.10");
        listeners_of(&mut strom).whep = None;
        let nodes = vec![browser_node("browser-a1b2"), strom];

        derive(&alice_cam(), &nodes).expect("the whip listener still hosts the camera's link");
        assert_eq!(
            derive(&alice_return(), &nodes),
            Err(PlacementError::NoRelayAvailable {
                upstream: "strom-node-2".to_string(),
                downstream: "browser-a1b2".to_string(),
            })
        );
    }

    #[test]
    fn endpoints_serialize_input_and_output_ends_as_null() {
        let nodes = webrtc_nodes();
        let cam = derive(&alice_cam(), &nodes).expect("derive");
        let value =
            serde_json::to_value(stream_endpoints(&alice_cam(), &cam, &nodes).unwrap()).unwrap();
        assert!(value["ingress"].is_null());
        assert_eq!(value["destinations"][0]["endpoint"]["node"], "strom-node-2");
        assert!(
            value["destinations"][0]["endpoint"]["url"]
                .as_str()
                .unwrap()
                .starts_with("srt://172.27.0.10:")
        );

        let ret = derive(&alice_return(), &nodes).expect("derive");
        let value =
            serde_json::to_value(stream_endpoints(&alice_return(), &ret, &nodes).unwrap()).unwrap();
        assert_eq!(value["ingress"]["node"], "strom-node-2");
        assert_eq!(
            value["destinations"],
            serde_json::json!([{ "id": "guest", "endpoint": null }])
        );
    }

    #[test]
    fn srt_only_endpoints_serialize_ingress_and_destination_addresses() {
        let path = derive(&contribution(), &nodes()).expect("derive");
        let value =
            serde_json::to_value(stream_endpoints(&contribution(), &path, &nodes()).unwrap())
                .unwrap();
        let ingress = value["ingress"].as_object().unwrap();
        let mut keys: Vec<&str> = ingress.keys().map(String::as_str).collect();
        keys.sort_unstable();
        assert_eq!(keys, vec!["host", "node", "port", "url"]);
        assert_eq!(value["destinations"].as_array().unwrap().len(), 1);
        assert_eq!(value["destinations"][0]["id"], "studio");
        assert!(value["destinations"][0]["endpoint"].is_object());
    }

    #[test]
    fn srt_is_preferred_when_both_ends_offer_it() {
        let pair = vec![
            webrtc_node("strom-node-1", "172.26.0.10"),
            webrtc_node("strom-node-2", "172.27.0.10"),
        ];
        let path = derive(&contribution(), &pair).expect("derive");
        assert!(matches!(
            path.hops[0].egresses[0].socket,
            SocketSpec::Srt(_)
        ));
        assert!(matches!(path.hops[1].ingress, SocketSpec::Srt(_)));
        assert_eq!(
            path,
            derive(&contribution(), &nodes()).expect("derive"),
            "offering WebRTC as well plans the same as offering SRT alone"
        );
    }

    #[test]
    fn two_browsers_without_a_relay_share_no_transport() {
        let mut stream = alice_cam();
        stream.destinations = vec![output_dest("guest", "browser-c3d4", "player")];
        let nodes = vec![browser_node("browser-a1b2"), browser_node("browser-c3d4")];

        assert_eq!(
            derive(&stream, &nodes),
            Err(PlacementError::NoCommonTransport {
                upstream: "browser-a1b2".to_string(),
                downstream: "browser-c3d4".to_string(),
            })
        );
    }

    #[test]
    fn two_browsers_bridge_only_through_a_relay_with_a_whip_to_whep_profile() {
        let mut stream = alice_cam();
        stream.destinations = vec![output_dest("guest", "browser-c3d4", "player")];
        let mut relay = webrtc_node("strom-node-1", "172.26.0.10");
        let mut nodes = vec![
            browser_node("browser-a1b2"),
            browser_node("browser-c3d4"),
            relay.clone(),
        ];
        assert_eq!(
            derive(&stream, &nodes),
            Err(PlacementError::NoCommonTransport {
                upstream: "browser-a1b2".to_string(),
                downstream: "browser-c3d4".to_string(),
            }),
            "Strom's own profiles carry no WHIP to WHEP hop"
        );

        relay.capabilities.hop_profiles.push(profile(
            "whip-to-whep",
            class(Transport::Whip, RoleSet::only(SocketRole::Listen)),
            class(Transport::Whep, RoleSet::only(SocketRole::Listen)),
            None,
        ));
        nodes[2] = relay;

        let path = derive(&stream, &nodes).expect("derive");
        let placed: Vec<(&str, &str)> = path
            .hops
            .iter()
            .map(|h| (h.id.as_str(), h.node_id.as_str()))
            .collect();
        assert_eq!(
            placed,
            vec![
                ("connect-alice-cam-sender", "browser-a1b2"),
                ("connect-alice-cam-bridge-guest-0", "strom-node-1"),
                ("connect-alice-cam-receiver-guest", "browser-c3d4"),
            ]
        );
        let bridge = &path.hops[1];
        assert_eq!(bridge.profile_id, "whip-to-whep");
        assert_eq!(
            bridge.ingress,
            SocketSpec::signalling(
                SignallingTransport::Whip,
                SocketRole::Listen,
                "http://172.26.0.10:8080/ingest",
                "connect-alice-cam-bridge-guest-0",
            )
        );
        assert_eq!(bridge.egresses.len(), 1);
        assert_eq!(
            bridge.egresses[0].socket,
            SocketSpec::signalling(
                SignallingTransport::Whep,
                SocketRole::Listen,
                "http://172.26.0.10:8080/playback",
                "connect-alice-cam-receiver-guest",
            )
        );
        assert_eq!(path.hops[0].egresses.len(), 1);
        assert_eq!(
            path.hops[0].egresses[0].socket,
            SocketSpec::signalling(
                SignallingTransport::Whip,
                SocketRole::Connect,
                "http://172.26.0.10:8080/ingest",
                "connect-alice-cam-bridge-guest-0",
            ),
            "the camera pushes into the relay's ingest"
        );
        assert_eq!(
            path.hops[2].ingress,
            SocketSpec::signalling(
                SignallingTransport::Whep,
                SocketRole::Connect,
                "http://172.26.0.10:8080/playback",
                "connect-alice-cam-receiver-guest",
            ),
            "the far browser pulls it back out"
        );
        assert_eq!(path.hops[2].egresses.len(), 1);
        assert_eq!(
            path.hops[2].egresses[0].socket,
            SocketSpec::output("player")
        );
    }

    #[test]
    fn a_relay_that_cannot_carry_both_halves_is_passed_over() {
        let mut stream = alice_cam();
        stream.destinations = vec![output_dest("guest", "browser-c3d4", "player")];

        let nodes = vec![
            browser_node("browser-a1b2"),
            browser_node("browser-c3d4"),
            node("srt-relay", "198.51.100.9"),
        ];
        assert!(matches!(
            derive(&stream, &nodes),
            Err(PlacementError::NoCommonTransport { .. })
        ));
    }

    #[test]
    fn a_local_endpoint_needs_a_node_with_a_profile_for_it() {
        let mut stream = alice_cam();
        stream.source = input_ref("strom-node-2", "camera");
        assert_eq!(
            derive(&stream, &webrtc_nodes()),
            Err(PlacementError::NoLocalProfile {
                node: "strom-node-2".to_string(),
                end: LocalEnd::Input,
            })
        );

        let mut stream = alice_return();
        stream.destinations = vec![output_dest("guest", "strom-node-2", "player")];
        assert_eq!(
            derive(&stream, &webrtc_nodes()),
            Err(PlacementError::NoLocalProfile {
                node: "strom-node-2".to_string(),
                end: LocalEnd::Output,
            })
        );
    }

    fn with_inputs(ids: &[&str]) -> Vec<NodeDescriptor> {
        let mut nodes = webrtc_nodes();
        nodes[0].inputs = ids
            .iter()
            .map(|id| NodeInput {
                id: (*id).to_string(),
                label: id.to_uppercase(),
                tracks: vec![Track::Audio],
            })
            .collect();
        nodes
    }

    #[test]
    fn a_named_input_is_planned_into_the_sender_ingress() {
        let mut stream = alice_cam();
        stream.source = input_ref("browser-a1b2", "music");
        let path = derive(&stream, &with_inputs(&["camera", "music"])).expect("derive");
        assert_eq!(path.hops[0].ingress, SocketSpec::input("music"));
        assert!(
            path.hops
                .iter()
                .all(|hop| hop.tracks == Some(vec![Track::Audio]))
        );
    }

    #[test]
    fn an_input_the_node_does_not_declare_cannot_be_placed() {
        let mut stream = alice_cam();
        stream.source = input_ref("browser-a1b2", "music");
        assert_eq!(
            derive(&stream, &with_inputs(&["camera"])),
            Err(PlacementError::LocalMissing {
                node: "browser-a1b2".to_string(),
                end: LocalEnd::Input,
                id: "music".to_string(),
            })
        );
        assert_eq!(
            derive(&alice_cam(), &with_inputs(&[])),
            Err(PlacementError::LocalMissing {
                node: "browser-a1b2".to_string(),
                end: LocalEnd::Input,
                id: "camera".to_string(),
            })
        );
    }

    #[test]
    fn a_named_output_is_planned_into_the_receiver_egress() {
        let mut nodes = webrtc_nodes();
        nodes[0].outputs.push(NodeOutput {
            id: "speakers".to_string(),
            label: "Speakers".to_string(),
        });
        let mut stream = alice_return();
        stream.destinations = vec![output_dest("guest", "browser-a1b2", "speakers")];
        let path = derive(&stream, &nodes).expect("derive");
        assert_eq!(
            path.hops[1].egresses[0].socket,
            SocketSpec::output("speakers")
        );

        stream.destinations = vec![output_dest("guest", "browser-a1b2", "headphones")];
        assert_eq!(
            derive(&stream, &nodes),
            Err(PlacementError::LocalMissing {
                node: "browser-a1b2".to_string(),
                end: LocalEnd::Output,
                id: "headphones".to_string(),
            })
        );
    }

    #[test]
    fn an_input_and_an_output_cannot_swap_ends() {
        let mut stream = alice_cam();
        stream.source = StreamTransport::Output(OutputEndpoint {
            node: "browser-a1b2".to_string(),
            id: "player".to_string(),
            network: None,
            latency: None,
        });
        assert_eq!(
            derive(&stream, &webrtc_nodes()),
            Err(PlacementError::WrongEnd {
                kind: "output",
                end: "the source",
            })
        );
    }

    #[test]
    fn a_strom_node_that_only_speaks_srt_is_never_handed_a_webrtc_socket() {
        let nodes = vec![
            browser_node("browser-a1b2"),
            node("strom-node-2", "172.27.0.10"),
        ];
        assert!(matches!(
            derive(&alice_cam(), &nodes),
            Err(PlacementError::NoCommonTransport { .. })
        ));
    }

    #[test]
    fn webrtc_plans_are_deterministic() {
        let a = derive(&alice_cam(), &webrtc_nodes()).expect("derive");
        let b = derive(&alice_cam(), &webrtc_nodes()).expect("derive");
        assert_eq!(a, b);
    }

    #[test]
    fn endpoints_name_a_hop_the_path_is_missing() {
        let stream = contribution();
        let mut path = derive(&stream, &nodes()).expect("derive");
        path.hops.retain(|hop| hop.role != HopRole::Receiver);
        assert_eq!(
            stream_endpoints(&stream, &path, &nodes()),
            Err(PlacementError::MissingHop {
                stream: "contribution".to_string(),
                hop: "connect-contribution-receiver-studio".to_string(),
            })
        );
    }

    #[test]
    fn endpoints_name_a_receiver_with_no_consumer_socket() {
        let stream = contribution();
        let mut path = derive(&stream, &nodes()).expect("derive");
        path.hops[1].egresses.clear();
        assert_eq!(
            stream_endpoints(&stream, &path, &nodes()),
            Err(PlacementError::NoConsumerSocket {
                hop: "connect-contribution-receiver-studio".to_string(),
            })
        );
    }

    #[test]
    fn endpoints_name_a_consumer_socket_that_is_not_an_srt_listener() {
        let stream = contribution();
        let mut path = derive(&stream, &nodes()).expect("derive");
        path.hops[1].egresses[0].socket = SocketSpec::output("player");
        let error = stream_endpoints(&stream, &path, &nodes()).unwrap_err();
        assert_eq!(
            error,
            PlacementError::NotAnSrtListener {
                hop: "connect-contribution-receiver-studio".to_string(),
                socket: "output player".to_string(),
            }
        );
        assert_eq!(
            error.to_string(),
            "hop connect-contribution-receiver-studio carries the output player socket where an SRT listener is needed"
        );

        path.hops[1].egresses[0].socket =
            SocketSpec::srt_connect("198.51.100.5", 9000, "internet", 200);
        let error = stream_endpoints(&stream, &path, &nodes()).unwrap_err();
        assert_eq!(
            error.to_string(),
            "hop connect-contribution-receiver-studio carries the srt connect socket where an SRT listener is needed",
            "names the caller, not just the transport"
        );
    }
}
