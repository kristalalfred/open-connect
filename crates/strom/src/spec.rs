use connect_core::{
    DesiredHop, Passphrase, RistSocket, SignallingSocket, SocketSpec, SrtSocket, Track,
};
use percent_encoding::{NON_ALPHANUMERIC, percent_decode_str, utf8_percent_encode};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

const PLACEHOLDER_ID: &str = "00000000-0000-0000-0000-000000000000";
const DEFAULT_SRC_LATENCY: u32 = 200;
const DEFAULT_SINK_LATENCY: u32 = 1000;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FlowSpec {
    pub id: String,
    pub name: String,
    pub elements: Vec<Element>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocks: Vec<Block>,
    pub links: Vec<Link>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Block {
    pub id: String,
    pub block_definition_id: String,
    pub name: String,
    pub properties: Map<String, Value>,
    pub position: [f64; 2],
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Element {
    pub id: String,
    pub element_type: String,
    pub properties: Map<String, Value>,
    pub position: [f64; 2],
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Link {
    pub from: String,
    pub to: String,
}

#[derive(Debug, thiserror::Error)]
pub enum MappingError {
    #[error("Strom does not implement timed delivery")]
    TimedDelivery,
    #[error("unknown Strom hop profile {0}")]
    UnknownProfile(String),
    #[error("hop profile {profile} does not match {ingress} to {egress}")]
    ProfileMismatch {
        profile: String,
        ingress: String,
        egress: String,
    },
    #[error("hop has no egress socket")]
    NoEgress,
    #[error("no Strom flow shape merges a second ingress")]
    MergeIngress,
    #[error("no Strom flow shape carries the {0} socket")]
    UnsupportedSocket(String),
    #[error(
        "no Strom flow shape fans one {ingress} ingress out over both {first} and {second} egresses"
    )]
    MixedEgress {
        ingress: String,
        first: String,
        second: String,
    },
}

pub fn flow_spec_from_hop(hop: &DesiredHop) -> Result<FlowSpec, MappingError> {
    if hop.delivery.is_some() || hop.sockets().any(|socket| matches!(socket, SocketSpec::Srt(socket) if socket.params().payload != connect_core::PayloadKind::Raw)) {
        return Err(MappingError::TimedDelivery);
    }
    if hop.merge_ingress.is_some() {
        return Err(MappingError::MergeIngress);
    }
    let egress = sole_egress(hop)?;
    let shapes = (shape(&hop.ingress), shape(egress));
    match hop.profile_id.as_str() {
        "srt-forward" if shapes == (Shape::Srt, Shape::Srt) => srt_relay_flow(hop),
        "whip-to-srt" if shapes == (Shape::Whip, Shape::Srt) => whip_to_srt_flow(hop),
        "srt-to-whep" if shapes == (Shape::Srt, Shape::Whep) => srt_to_whep_flow(hop),
        "srt-to-rist" if shapes == (Shape::Srt, Shape::Rist) => srt_to_rist_flow(hop),
        "rist-to-srt" if shapes == (Shape::Rist, Shape::Srt) => rist_to_srt_flow(hop),
        "whip-to-whep" if shapes == (Shape::Whip, Shape::Whep) => whip_to_whep_flow(hop),
        "srt-forward" | "whip-to-srt" | "srt-to-whep" | "whip-to-whep" | "srt-to-rist"
        | "rist-to-srt" => Err(MappingError::ProfileMismatch {
            profile: hop.profile_id.clone(),
            ingress: hop.ingress.to_string(),
            egress: egress.to_string(),
        }),
        _ => Err(MappingError::UnknownProfile(hop.profile_id.clone())),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Shape {
    Srt,
    Whip,
    Whep,
    Rist,
    Rtp,
    Webrtc,
    Local,
}

fn shape(spec: &SocketSpec) -> Shape {
    match spec {
        SocketSpec::Srt(_) => Shape::Srt,
        SocketSpec::Whip(_) => Shape::Whip,
        SocketSpec::Whep(_) => Shape::Whep,
        SocketSpec::Rist(_) => Shape::Rist,
        SocketSpec::Rtp(_) => Shape::Rtp,
        SocketSpec::Webrtc(_) => Shape::Webrtc,
        SocketSpec::Local(_) => Shape::Local,
    }
}

fn sole_egress(hop: &DesiredHop) -> Result<&SocketSpec, MappingError> {
    let first = hop.egresses.first().ok_or(MappingError::NoEgress)?;
    match hop
        .egresses
        .iter()
        .find(|egress| shape(&egress.socket) != shape(&first.socket))
    {
        Some(other) => Err(MappingError::MixedEgress {
            ingress: hop.ingress.to_string(),
            first: first.socket.to_string(),
            second: other.socket.to_string(),
        }),
        None => Ok(&first.socket),
    }
}

fn srt_relay_flow(hop: &DesiredHop) -> Result<FlowSpec, MappingError> {
    let src_props = src_props(srt_socket(&hop.ingress)?);

    let mut sinks = hop
        .egresses
        .iter()
        .map(|egress| srt_socket(&egress.socket).map(sink_props))
        .collect::<Result<Vec<_>, _>>()?;

    Ok(if sinks.len() == 1 {
        linear_srt_flow(hop.id.clone(), src_props, sinks.remove(0))
    } else {
        tee_srt_flow(hop.id.clone(), src_props, sinks)
    })
}

fn srt_socket(spec: &SocketSpec) -> Result<&SrtSocket, MappingError> {
    match spec {
        SocketSpec::Srt(socket) => Ok(socket),
        other => Err(MappingError::UnsupportedSocket(other.to_string())),
    }
}

fn rist_socket(spec: &SocketSpec) -> Result<&RistSocket, MappingError> {
    match spec {
        SocketSpec::Rist(socket) => Ok(socket),
        other => Err(MappingError::UnsupportedSocket(other.to_string())),
    }
}

fn signalling_socket(spec: &SocketSpec) -> Result<&SignallingSocket, MappingError> {
    match spec {
        SocketSpec::Whip(socket) | SocketSpec::Whep(socket) => Ok(socket),
        other => Err(MappingError::UnsupportedSocket(other.to_string())),
    }
}

fn whip_input_block(id: &str, socket: &SignallingSocket, carried: Carried) -> Block {
    let mut props = Map::new();
    props.insert(
        "endpoint_id".to_string(),
        Value::String(socket.endpoint_id.clone()),
    );
    props.insert(
        "mode".to_string(),
        Value::String(carried.whip_mode().to_string()),
    );
    props.insert("decode".to_string(), Value::Bool(true));
    props.insert("max_sessions".to_string(), Value::from(1));
    block(
        id,
        "builtin.whip_input",
        "WHIP ingest",
        props,
        [100.0, 200.0],
    )
}

fn whep_output_block(id: &str, socket: &SignallingSocket, position: [f64; 2]) -> Block {
    let mut props = Map::new();
    props.insert(
        "endpoint_id".to_string(),
        Value::String(socket.endpoint_id.clone()),
    );
    block(id, "builtin.whep_output", "WHEP playback", props, position)
}

fn videoenc_block(id: &str, position: [f64; 2]) -> Block {
    let mut props = Map::new();
    props.insert("codec".to_string(), Value::String("h264".to_string()));
    block(id, "builtin.videoenc", "H.264 encoder", props, position)
}

fn mpegtssrt_output_block(id: &str, socket: &SrtSocket, position: [f64; 2]) -> Block {
    let uri = SrtUri::new(socket, DEFAULT_SINK_LATENCY);
    let mut props = Map::new();
    props.insert("latency".to_string(), Value::from(uri.latency));
    props.insert("srt_uri".to_string(), Value::String(uri.to_uri()));
    props.insert("wait_for_connection".to_string(), Value::Bool(false));
    block(
        id,
        "builtin.mpegtssrt_output",
        "SRT output",
        props,
        position,
    )
}

fn mpegtssrt_input_block(id: &str, socket: &SrtSocket) -> Block {
    let uri = SrtUri::new(socket, DEFAULT_SRC_LATENCY);
    let mut props = Map::new();
    props.insert("latency".to_string(), Value::from(uri.latency));
    props.insert("srt_uri".to_string(), Value::String(uri.to_uri()));
    props.insert("decode".to_string(), Value::Bool(true));
    if matches!(socket, SrtSocket::Listen { .. }) {
        props.insert("keep_listening".to_string(), Value::Bool(true));
    }
    block(
        id,
        "builtin.mpegtssrt_input",
        "SRT input",
        props,
        [100.0, 200.0],
    )
}

fn block(
    id: &str,
    definition: &str,
    name: &str,
    properties: Map<String, Value>,
    position: [f64; 2],
) -> Block {
    Block {
        id: id.to_string(),
        block_definition_id: definition.to_string(),
        name: name.to_string(),
        properties,
        position,
    }
}

fn element(id: &str, element_type: &str, position: [f64; 2]) -> Element {
    Element {
        id: id.to_string(),
        element_type: element_type.to_string(),
        properties: Map::new(),
        position,
    }
}

fn link(from: &str, to: &str) -> Link {
    Link {
        from: from.to_string(),
        to: to.to_string(),
    }
}

fn element_with(
    id: &str,
    element_type: &str,
    properties: Map<String, Value>,
    position: [f64; 2],
) -> Element {
    Element {
        properties,
        ..element(id, element_type, position)
    }
}

fn chain_flow(name: &str, head: Vec<Element>, branches: Vec<Vec<Element>>) -> FlowSpec {
    let mut spec = empty_flow(name);
    let mut x = 100.0;
    let mut previous: Option<String> = None;
    for mut element in head {
        element.position = [x, 200.0];
        x += 150.0;
        if let Some(from) = &previous {
            spec.links.push(link(
                &format!("{from}:src"),
                &format!("{}:sink", element.id),
            ));
        }
        previous = Some(element.id.clone());
        spec.elements.push(element);
    }
    let head = previous.expect("a chain flow has a head");
    let fork = if branches.len() > 1 {
        spec.elements.push(element("tee_0", "tee", [x, 200.0]));
        spec.links.push(link(&format!("{head}:src"), "tee_0:sink"));
        x += 150.0;
        None
    } else {
        Some(format!("{head}:src"))
    };
    for (i, branch) in branches.into_iter().enumerate() {
        let y = 200.0 + (i as f64) * 150.0;
        let queue = format!("queue_{i}");
        spec.elements.push(element(&queue, "queue", [x, y]));
        let from = fork.clone().unwrap_or_else(|| format!("tee_0:src_{i}"));
        spec.links.push(link(&from, &format!("{queue}:sink")));
        let mut previous = queue;
        let mut bx = x + 150.0;
        for mut element in branch {
            element.position = [bx, y];
            bx += 150.0;
            spec.links.push(link(
                &format!("{previous}:src"),
                &format!("{}:sink", element.id),
            ));
            previous = element.id.clone();
            spec.elements.push(element);
        }
    }
    spec
}

fn srt_to_rist_flow(hop: &DesiredHop) -> Result<FlowSpec, MappingError> {
    let mut caps = Map::new();
    caps.insert(
        "caps".to_string(),
        Value::String("video/mpegts,systemstream=true,packetsize=188".to_string()),
    );
    let head = vec![
        element_with(
            "srtsrc_0",
            "srtsrc",
            src_props(srt_socket(&hop.ingress)?),
            [0.0; 2],
        ),
        element_with("capsfilter_0", "capsfilter", caps, [0.0; 2]),
    ];
    let branches = hop
        .egresses
        .iter()
        .enumerate()
        .map(|(i, egress)| {
            let RistSocket::Connect { host, port, .. } = rist_socket(&egress.socket)? else {
                return Err(MappingError::UnsupportedSocket(egress.socket.to_string()));
            };
            let mut props = Map::new();
            props.insert("address".to_string(), Value::String(host.clone()));
            props.insert("port".to_string(), Value::from(*port));
            Ok(vec![
                element(&format!("rtpmp2tpay_{i}"), "rtpmp2tpay", [0.0; 2]),
                element_with(&format!("ristsink_{i}"), "ristsink", props, [0.0; 2]),
            ])
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(chain_flow(&hop.id, head, branches))
}

fn rist_to_srt_flow(hop: &DesiredHop) -> Result<FlowSpec, MappingError> {
    let RistSocket::Listen { port } = rist_socket(&hop.ingress)? else {
        return Err(MappingError::UnsupportedSocket(hop.ingress.to_string()));
    };
    let mut props = Map::new();
    props.insert("port".to_string(), Value::from(*port));
    props.insert(
        "encoding-name".to_string(),
        Value::String("MP2T".to_string()),
    );
    let head = vec![
        element_with("ristsrc_0", "ristsrc", props, [0.0; 2]),
        element("rtpmp2tdepay_0", "rtpmp2tdepay", [0.0; 2]),
    ];
    let branches = hop
        .egresses
        .iter()
        .enumerate()
        .map(|(i, egress)| {
            let socket = srt_socket(&egress.socket)?;
            Ok(vec![element_with(
                &format!("srtsink_{i}"),
                "srtsink",
                sink_props(socket),
                [0.0; 2],
            )])
        })
        .collect::<Result<Vec<_>, MappingError>>()?;
    Ok(chain_flow(&hop.id, head, branches))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Carried {
    video: bool,
    audio: bool,
}

impl Carried {
    fn of(hop: &DesiredHop) -> Self {
        match hop.tracks.as_deref() {
            Some(tracks) if !tracks.is_empty() => Self {
                video: tracks.contains(&Track::Video),
                audio: tracks.contains(&Track::Audio),
            },
            _ => Self {
                video: true,
                audio: true,
            },
        }
    }

    fn whip_mode(self) -> &'static str {
        match (self.video, self.audio) {
            (true, false) => "video",
            (false, true) => "audio",
            _ => "audio_video",
        }
    }

    fn limit(self, mut block: Block) -> Block {
        for (carried, key) in [
            (self.video, "num_video_tracks"),
            (self.audio, "num_audio_tracks"),
        ] {
            if !carried {
                block.properties.insert(key.to_string(), Value::from(0));
            }
        }
        block
    }
}

#[derive(Debug, Clone)]
struct MediaPads {
    video: Option<String>,
    audio: Option<String>,
}

impl MediaPads {
    fn new(carried: Carried, video: &str, audio: &str) -> Self {
        Self {
            video: carried.video.then(|| video.to_string()),
            audio: carried.audio.then(|| audio.to_string()),
        }
    }

    fn link_into(&self, spec: &mut FlowSpec, block: &str, video_in: &str, audio_in: &str) {
        for (pad, input) in [(&self.video, video_in), (&self.audio, audio_in)] {
            if let Some(pad) = pad {
                spec.links.push(link(pad, &format!("{block}:{input}")));
            }
        }
    }
}

fn fan_out(spec: &mut FlowSpec, source: MediaPads, count: usize) -> Vec<MediaPads> {
    if count <= 1 {
        return vec![source];
    }
    let tracks = [
        ("v", source.video.as_deref(), 200.0),
        ("a", source.audio.as_deref(), 350.0),
    ];
    for (kind, pad, y) in tracks {
        if let Some(pad) = pad {
            let tee = format!("tee_{kind}");
            spec.elements.push(element(&tee, "tee", [450.0, y]));
            spec.links.push(link(pad, &format!("{tee}:sink")));
        }
    }
    (0..count)
        .map(|i| {
            let y = 200.0 + (i as f64) * 150.0;
            let mut branch = |kind: &str, pad: Option<&str>, offset: f64| {
                pad.map(|_| {
                    let queue = format!("queue_{kind}{i}");
                    spec.elements
                        .push(element(&queue, "queue", [600.0, y + offset]));
                    spec.links.push(link(
                        &format!("tee_{kind}:src_{i}"),
                        &format!("{queue}:sink"),
                    ));
                    format!("{queue}:src")
                })
            };
            MediaPads {
                video: branch("v", source.video.as_deref(), 0.0),
                audio: branch("a", source.audio.as_deref(), 50.0),
            }
        })
        .collect()
}

fn empty_flow(name: &str) -> FlowSpec {
    FlowSpec {
        id: PLACEHOLDER_ID.to_string(),
        name: name.to_string(),
        elements: Vec::new(),
        blocks: Vec::new(),
        links: Vec::new(),
    }
}

fn whip_to_srt_flow(hop: &DesiredHop) -> Result<FlowSpec, MappingError> {
    let carried = Carried::of(hop);
    let mut spec = empty_flow(&hop.id);
    spec.blocks.push(whip_input_block(
        "whip_in",
        signalling_socket(&hop.ingress)?,
        carried,
    ));
    if carried.video {
        spec.blocks.push(videoenc_block("venc", [300.0, 200.0]));
        spec.links.push(link("whip_in:video_out", "venc:video_in"));
    }

    let source = MediaPads::new(carried, "venc:encoded_out", "whip_in:audio_out");
    let branches = fan_out(&mut spec, source, hop.egresses.len());
    for (i, (egress, pads)) in hop.egresses.iter().zip(branches).enumerate() {
        let id = format!("srt_out_{i}");
        let y = 200.0 + (i as f64) * 150.0;
        spec.blocks.push(carried.limit(mpegtssrt_output_block(
            &id,
            srt_socket(&egress.socket)?,
            [800.0, y],
        )));
        pads.link_into(&mut spec, &id, "video_in", "audio_in_0");
    }
    Ok(spec)
}

fn srt_to_whep_flow(hop: &DesiredHop) -> Result<FlowSpec, MappingError> {
    let carried = Carried::of(hop);
    let mut spec = empty_flow(&hop.id);
    spec.blocks
        .push(carried.limit(mpegtssrt_input_block("srt_in", srt_socket(&hop.ingress)?)));
    let source = MediaPads::new(carried, "srt_in:video_out", "srt_in:audio_out_0");
    let branches = fan_out(&mut spec, source, hop.egresses.len());
    push_whep_outputs(&mut spec, hop, carried, branches)?;
    Ok(spec)
}

fn push_whep_outputs(
    spec: &mut FlowSpec,
    hop: &DesiredHop,
    carried: Carried,
    branches: Vec<MediaPads>,
) -> Result<(), MappingError> {
    for (i, (egress, pads)) in hop.egresses.iter().zip(branches).enumerate() {
        let id = format!("whep_out_{i}");
        let y = 200.0 + (i as f64) * 150.0;
        spec.blocks.push(carried.limit(whep_output_block(
            &id,
            signalling_socket(&egress.socket)?,
            [800.0, y],
        )));
        pads.link_into(spec, &id, "video_in", "audio_in");
    }
    Ok(())
}

fn whip_to_whep_flow(hop: &DesiredHop) -> Result<FlowSpec, MappingError> {
    let carried = Carried::of(hop);
    let mut spec = empty_flow(&hop.id);
    spec.blocks.push(whip_input_block(
        "whip_in",
        signalling_socket(&hop.ingress)?,
        carried,
    ));
    let source = MediaPads::new(carried, "whip_in:video_out", "whip_in:audio_out");
    let branches = fan_out(&mut spec, source, hop.egresses.len());
    push_whep_outputs(&mut spec, hop, carried, branches)?;
    Ok(spec)
}

fn src_props(socket: &SrtSocket) -> Map<String, Value> {
    let mut props = Map::new();
    props.insert(
        "uri".to_string(),
        Value::String(SrtUri::new(socket, DEFAULT_SRC_LATENCY).to_uri()),
    );

    if matches!(socket, SrtSocket::Listen { .. }) {
        props.insert("keep-listening".to_string(), Value::Bool(true));
    }
    props
}

fn sink_props(socket: &SrtSocket) -> Map<String, Value> {
    let mut props = Map::new();
    props.insert(
        "uri".to_string(),
        Value::String(SrtUri::new(socket, DEFAULT_SINK_LATENCY).to_uri()),
    );
    props.insert("wait-for-connection".to_string(), Value::Bool(false));
    props
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SrtUri {
    pub host: String,
    pub port: u16,

    pub mode: Option<String>,
    pub latency: Option<u32>,
    pub passphrase: Option<Passphrase>,
    pub pbkeylen: Option<u8>,
}

impl SrtUri {
    #[must_use]
    pub fn new(socket: &SrtSocket, default_latency: u32) -> Self {
        let params = socket.params();
        let (host, mode) = match socket {
            SrtSocket::Listen { .. } => (String::new(), "listener"),
            SrtSocket::Connect { host, .. } => (host.clone(), "caller"),
        };
        Self {
            host,
            port: socket.port(),
            mode: Some(mode.to_string()),
            latency: Some(params.latency.unwrap_or(default_latency)),
            pbkeylen: params.passphrase.as_ref().and(params.pbkeylen),
            passphrase: params.passphrase.clone(),
        }
    }

    #[must_use]
    pub fn parse(uri: &str) -> Option<Self> {
        let rest = uri.strip_prefix("srt://")?;
        let (authority, query) = rest.split_once('?').unwrap_or((rest, ""));
        let (host, port) = authority.split('/').next()?.rsplit_once(':')?;
        let mut parsed = Self {
            host: host.to_string(),
            port: port.parse().ok()?,
            mode: None,
            latency: None,
            passphrase: None,
            pbkeylen: None,
        };
        for pair in query.split('&') {
            let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
            let value = percent_decode_str(value).decode_utf8_lossy();
            match key {
                "mode" => parsed.mode = Some(value.into_owned()),
                "latency" => parsed.latency = value.parse().ok(),
                "passphrase" => parsed.passphrase = Some(Passphrase::new(value)),
                "pbkeylen" => parsed.pbkeylen = value.parse().ok(),
                _ => {}
            }
        }
        Some(parsed)
    }

    #[must_use]
    pub fn to_uri(&self) -> String {
        let mut query = Vec::new();
        if let Some(mode) = &self.mode {
            query.push(format!(
                "mode={}",
                utf8_percent_encode(mode, NON_ALPHANUMERIC)
            ));
        }
        if let Some(latency) = self.latency {
            query.push(format!("latency={latency}"));
        }
        if let Some(passphrase) = &self.passphrase {
            query.push(format!(
                "passphrase={}",
                utf8_percent_encode(passphrase.expose(), NON_ALPHANUMERIC)
            ));
            if let Some(pbkeylen) = self.pbkeylen {
                query.push(format!("pbkeylen={pbkeylen}"));
            }
        }
        format!("srt://{}:{}?{}", self.host, self.port, query.join("&"))
    }
}

#[must_use]
pub fn hop_srt_uris(hop: &DesiredHop) -> Vec<SrtUri> {
    let ingress = srt_socket(&hop.ingress)
        .ok()
        .map(|socket| SrtUri::new(socket, DEFAULT_SRC_LATENCY));
    let egresses = hop
        .egresses
        .iter()
        .filter_map(|egress| srt_socket(&egress.socket).ok())
        .map(|socket| SrtUri::new(socket, DEFAULT_SINK_LATENCY));
    ingress.into_iter().chain(egresses).collect()
}

fn linear_srt_flow(
    name: String,
    src_props: Map<String, Value>,
    sink_props: Map<String, Value>,
) -> FlowSpec {
    FlowSpec {
        id: PLACEHOLDER_ID.to_string(),
        name,
        blocks: Vec::new(),
        elements: vec![
            Element {
                id: "srtsrc_0".to_string(),
                element_type: "srtsrc".to_string(),
                properties: src_props,
                position: [100.0, 200.0],
            },
            Element {
                id: "queue_0".to_string(),
                element_type: "queue".to_string(),
                properties: Map::new(),
                position: [300.0, 200.0],
            },
            Element {
                id: "srtsink_0".to_string(),
                element_type: "srtsink".to_string(),
                properties: sink_props,
                position: [500.0, 200.0],
            },
        ],
        links: vec![
            Link {
                from: "srtsrc_0:src".to_string(),
                to: "queue_0:sink".to_string(),
            },
            Link {
                from: "queue_0:src".to_string(),
                to: "srtsink_0:sink".to_string(),
            },
        ],
    }
}

fn tee_srt_flow(
    name: String,
    src_props: Map<String, Value>,
    sinks: Vec<Map<String, Value>>,
) -> FlowSpec {
    let mut elements = vec![
        Element {
            id: "srtsrc_0".to_string(),
            element_type: "srtsrc".to_string(),
            properties: src_props,
            position: [100.0, 200.0],
        },
        Element {
            id: "tee_0".to_string(),
            element_type: "tee".to_string(),
            properties: Map::new(),
            position: [300.0, 200.0],
        },
    ];
    let mut links = vec![Link {
        from: "srtsrc_0:src".to_string(),
        to: "tee_0:sink".to_string(),
    }];

    for (i, sink_props) in sinks.into_iter().enumerate() {
        let queue = format!("queue_{i}");
        let sink = format!("srtsink_{i}");
        let y = 200.0 + (i as f64) * 150.0;
        elements.push(Element {
            id: queue.clone(),
            element_type: "queue".to_string(),
            properties: Map::new(),
            position: [500.0, y],
        });
        elements.push(Element {
            id: sink.clone(),
            element_type: "srtsink".to_string(),
            properties: sink_props,
            position: [700.0, y],
        });
        links.push(Link {
            from: format!("tee_0:src_{i}"),
            to: format!("{queue}:sink"),
        });
        links.push(Link {
            from: format!("{queue}:src"),
            to: format!("{sink}:sink"),
        });
    }

    FlowSpec {
        id: PLACEHOLDER_ID.to_string(),
        name,
        elements,
        blocks: Vec::new(),
        links,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use connect_core::{
        DesiredEgress, HopRole, RistSocket, SignallingSocket, SignallingTransport, SocketRole,
        SrtParams,
    };

    fn egress(branch_id: &str, socket: SocketSpec) -> DesiredEgress {
        DesiredEgress {
            branch_id: branch_id.to_string(),
            socket,
        }
    }

    fn demo_ingress_hop(id: &str) -> DesiredHop {
        DesiredHop {
            delivery: None,
            id: id.to_string(),
            node_id: "strom-node-1".to_string(),
            profile_id: "srt-forward".to_string(),
            role: HopRole::Sender,
            ingress: SocketSpec::srt_listen(7001, 200),
            merge_ingress: None,
            egresses: vec![egress(
                "studio",
                SocketSpec::srt_connect("172.31.0.10", 7002, "internet", 1000),
            )],
            tracks: None,
        }
    }

    fn demo_recv_hop(id: &str) -> DesiredHop {
        DesiredHop {
            delivery: None,
            id: id.to_string(),
            node_id: "strom-node-2".to_string(),
            profile_id: "srt-forward".to_string(),
            role: HopRole::Receiver,
            ingress: SocketSpec::srt_listen(7002, 1000),
            merge_ingress: None,
            egresses: vec![egress("studio", SocketSpec::srt_listen(7003, 200))],
            tracks: None,
        }
    }

    #[test]
    fn maps_ingress_hop_to_known_good_payload() {
        let spec = flow_spec_from_hop(&demo_ingress_hop("bench-ingress")).expect("map");
        let produced = serde_json::to_value(&spec).expect("serialize");

        let golden: Value = serde_json::from_str(include_str!("testdata/ingress.json"))
            .expect("parse ingress.json");

        assert_eq!(produced, golden);
    }

    #[test]
    fn maps_receiver_hop_to_known_good_payload() {
        let spec = flow_spec_from_hop(&demo_recv_hop("bench-recv")).expect("map");
        let produced = serde_json::to_value(&spec).expect("serialize");

        let golden: Value = serde_json::from_str(include_str!("testdata/receiver.json"))
            .expect("parse receiver.json");

        assert_eq!(produced, golden);
    }

    fn demo_tee_hop(id: &str) -> DesiredHop {
        let mut hop = demo_ingress_hop(id);
        hop.egresses.push(egress(
            "preview",
            SocketSpec::srt_connect("172.31.0.20", 7002, "internet", 1000),
        ));
        hop
    }

    #[test]
    fn maps_fanout_hop_to_tee_graph() {
        let spec = flow_spec_from_hop(&demo_tee_hop("bench-tee")).expect("map");
        let produced = serde_json::to_value(&spec).expect("serialize");

        let golden: Value =
            serde_json::from_str(include_str!("testdata/tee.json")).expect("parse tee.json");

        assert_eq!(produced, golden);
    }

    #[test]
    fn a_merge_ingress_is_an_error() {
        let mut hop = demo_recv_hop("bench-recv");
        hop.merge_ingress = Some(SocketSpec::srt_listen(7004, 1000));
        assert!(matches!(
            flow_spec_from_hop(&hop),
            Err(MappingError::MergeIngress)
        ));
    }

    #[test]
    fn no_egress_hop_is_an_error() {
        let mut hop = demo_ingress_hop("x");
        hop.egresses.clear();
        assert!(matches!(
            flow_spec_from_hop(&hop),
            Err(MappingError::NoEgress)
        ));
    }

    #[test]
    fn a_socket_no_flow_shape_carries_is_an_error() {
        let mut pulled = demo_ingress_hop("x");
        pulled.ingress = SocketSpec::signalling(
            SignallingTransport::Whep,
            SocketRole::Connect,
            "http://172.26.0.10:8080/whep",
            "x",
        );
        assert!(matches!(
            flow_spec_from_hop(&pulled),
            Err(MappingError::ProfileMismatch { .. })
        ));

        let mut pushed = demo_ingress_hop("x");
        pushed.egresses = vec![egress(
            "studio",
            SocketSpec::signalling(
                SignallingTransport::Whip,
                SocketRole::Connect,
                "http://172.26.0.10:8080/whip",
                "x",
            ),
        )];
        assert!(matches!(
            flow_spec_from_hop(&pushed),
            Err(MappingError::ProfileMismatch { .. })
        ));

        let mut local = demo_ingress_hop("x");
        local.ingress = SocketSpec::input("camera");
        assert!(matches!(
            flow_spec_from_hop(&local),
            Err(MappingError::ProfileMismatch { .. })
        ));
    }

    #[test]
    fn listener_ingress_keeps_listening_but_caller_ingress_does_not() {
        let listen = flow_spec_from_hop(&demo_ingress_hop("x")).expect("map");
        assert_eq!(
            listen.elements[0].properties["keep-listening"],
            Value::Bool(true)
        );

        let mut caller = demo_ingress_hop("x");
        caller.ingress = SocketSpec::srt_connect("172.31.0.99", 7001, "internet", 200);
        let caller = flow_spec_from_hop(&caller).expect("map");
        assert!(!caller.elements[0].properties.contains_key("keep-listening"));
    }

    #[test]
    fn srt_uri_parse_reads_address_and_parameters() {
        let listener = SrtUri::parse("srt://:7001?mode=listener").unwrap();
        assert_eq!((listener.host.as_str(), listener.port), ("", 7001));
        assert_eq!(listener.mode.as_deref(), Some("listener"));
        assert_eq!(listener.latency, None);
        assert_eq!(listener.passphrase, None);

        let caller = SrtUri::parse(
            "srt://10.0.0.2:7002?mode=caller&latency=300&passphrase=a%26b%20c%25d-e&pbkeylen=32",
        )
        .unwrap();
        assert_eq!((caller.host.as_str(), caller.port), ("10.0.0.2", 7002));
        assert_eq!(caller.latency, Some(300));
        assert_eq!(caller.passphrase, Some(Passphrase::new("a&b c%d-e")));
        assert_eq!(caller.pbkeylen, Some(32));

        assert_eq!(SrtUri::parse("http://x:1"), None);
        assert_eq!(SrtUri::parse("srt://nohost"), None);
    }

    fn keyed(socket: SocketSpec, passphrase: &str) -> SocketSpec {
        let SocketSpec::Srt(mut socket) = socket else {
            panic!("expected an SRT socket");
        };
        let params = socket.params_mut();
        params.passphrase = Some(Passphrase::new(passphrase));
        params.pbkeylen = Some(32);
        SocketSpec::Srt(socket)
    }

    #[test]
    fn the_key_is_percent_encoded_into_the_uri_and_parses_back() {
        let passphrase = "a&b c%d=e#f+g?h";
        let SocketSpec::Srt(socket) = keyed(
            SocketSpec::srt_connect("10.0.0.2", 7002, "internet", 300),
            passphrase,
        ) else {
            unreachable!()
        };
        let uri = SrtUri::new(&socket, DEFAULT_SINK_LATENCY);
        let text = uri.to_uri();
        assert_eq!(
            text,
            "srt://10.0.0.2:7002?mode=caller&latency=300&passphrase=a%26b%20c%25d%3De%23f%2Bg%3Fh&pbkeylen=32"
        );
        assert_eq!(SrtUri::parse(&text), Some(uri));
    }

    #[test]
    fn every_flow_shape_puts_the_key_in_its_srt_uris() {
        let mut relay = demo_ingress_hop("x");
        relay.ingress = keyed(relay.ingress, "producer-passphrase");
        relay.egresses[0].socket = keyed(relay.egresses[0].socket.clone(), "link-passphrase");
        let spec = flow_spec_from_hop(&relay).expect("map");
        assert_eq!(
            spec.elements[0].properties["uri"],
            Value::from(
                "srt://:7001?mode=listener&latency=200&passphrase=producer%2Dpassphrase&pbkeylen=32"
            )
        );
        assert_eq!(
            spec.elements[2].properties["uri"],
            Value::from(
                "srt://172.31.0.10:7002?mode=caller&latency=1000&passphrase=link%2Dpassphrase&pbkeylen=32"
            )
        );
        assert!(
            spec.elements
                .iter()
                .all(|element| !element.properties.contains_key("passphrase")),
            "a passphrase property is wiped whenever Strom sets uri after it"
        );

        let mut whip = whip_gateway_hop();
        whip.egresses[0].socket = keyed(whip.egresses[0].socket.clone(), "0123456789");
        let spec = flow_spec_from_hop(&whip).expect("map");
        assert_eq!(
            spec.blocks[2].properties["srt_uri"],
            Value::from("srt://:7003?mode=listener&latency=200&passphrase=0123456789&pbkeylen=32")
        );

        let mut whep = whep_gateway_hop();
        whep.ingress = keyed(whep.ingress, "0123456789");
        let spec = flow_spec_from_hop(&whep).expect("map");
        assert_eq!(
            spec.blocks[0].properties["srt_uri"],
            Value::from("srt://:7001?mode=listener&latency=200&passphrase=0123456789&pbkeylen=32")
        );
    }

    #[test]
    fn hop_srt_uris_are_the_uris_the_flow_carries() {
        let hop = demo_tee_hop("x");
        let spec = flow_spec_from_hop(&hop).expect("map");
        let mut built: Vec<_> = spec
            .elements
            .iter()
            .filter_map(|element| element.properties.get("uri"))
            .filter_map(Value::as_str)
            .filter_map(SrtUri::parse)
            .collect();
        let mut expected = hop_srt_uris(&hop);
        built.sort();
        expected.sort();
        assert_eq!(built, expected);
    }

    fn whip_socket(role: SocketRole, endpoint: &str) -> SocketSpec {
        SocketSpec::signalling(
            SignallingTransport::Whip,
            role,
            "http://172.27.0.10:8080/whip",
            endpoint,
        )
    }

    fn whep_socket(role: SocketRole, endpoint: &str) -> SocketSpec {
        SocketSpec::signalling(
            SignallingTransport::Whep,
            role,
            "http://172.27.0.10:8080/whep",
            endpoint,
        )
    }

    fn whip_gateway_hop() -> DesiredHop {
        DesiredHop {
            delivery: None,
            id: "connect-alice-cam-receiver-studio".to_string(),
            node_id: "strom-node-2".to_string(),
            profile_id: "whip-to-srt".to_string(),
            role: HopRole::Receiver,
            ingress: whip_socket(SocketRole::Listen, "connect-alice-cam-receiver-studio"),
            merge_ingress: None,
            egresses: vec![egress("studio", SocketSpec::srt_listen(7003, 200))],
            tracks: None,
        }
    }

    fn whep_gateway_hop() -> DesiredHop {
        DesiredHop {
            delivery: None,
            id: "connect-alice-return-sender".to_string(),
            node_id: "strom-node-2".to_string(),
            profile_id: "srt-to-whep".to_string(),
            role: HopRole::Sender,
            ingress: SocketSpec::srt_listen(7001, 200),
            merge_ingress: None,
            egresses: vec![egress(
                "studio",
                whep_socket(SocketRole::Listen, "connect-alice-return-receiver-studio"),
            )],
            tracks: None,
        }
    }

    #[test]
    fn maps_whip_ingress_to_srt_gateway_payload() {
        let spec = flow_spec_from_hop(&whip_gateway_hop()).expect("map");
        let produced = serde_json::to_value(&spec).expect("serialize");
        let golden: Value = serde_json::from_str(include_str!("testdata/whip-srt.json"))
            .expect("parse whip-srt.json");
        assert_eq!(
            produced,
            golden,
            "{}",
            serde_json::to_string_pretty(&produced).unwrap()
        );
    }

    #[test]
    fn maps_srt_ingress_to_whep_gateway_payload() {
        let spec = flow_spec_from_hop(&whep_gateway_hop()).expect("map");
        let produced = serde_json::to_value(&spec).expect("serialize");
        let golden: Value = serde_json::from_str(include_str!("testdata/srt-whep.json"))
            .expect("parse srt-whep.json");
        assert_eq!(
            produced,
            golden,
            "{}",
            serde_json::to_string_pretty(&produced).unwrap()
        );
    }

    #[test]
    fn a_video_only_whip_gateway_builds_no_audio_track() {
        let mut hop = whip_gateway_hop();
        hop.tracks = Some(vec![Track::Video]);
        let spec = flow_spec_from_hop(&hop).expect("map");
        let produced = serde_json::to_value(&spec).expect("serialize");
        let golden: Value = serde_json::from_str(include_str!("testdata/whip-srt-video.json"))
            .expect("parse whip-srt-video.json");
        assert_eq!(
            produced,
            golden,
            "{}",
            serde_json::to_string_pretty(&produced).unwrap()
        );
    }

    #[test]
    fn an_audio_only_whip_gateway_encodes_no_video() {
        let mut hop = whip_gateway_hop();
        hop.tracks = Some(vec![Track::Audio]);
        let spec = flow_spec_from_hop(&hop).expect("map");
        let blocks: Vec<&str> = spec.blocks.iter().map(|b| b.id.as_str()).collect();
        assert_eq!(blocks, ["whip_in", "srt_out_0"]);
        assert_eq!(spec.blocks[0].properties["mode"], Value::from("audio"));
        assert_eq!(
            spec.blocks[1].properties["num_video_tracks"],
            Value::from(0)
        );
        let links: Vec<(&str, &str)> = spec
            .links
            .iter()
            .map(|l| (l.from.as_str(), l.to.as_str()))
            .collect();
        assert_eq!(links, [("whip_in:audio_out", "srt_out_0:audio_in_0")]);
    }

    #[test]
    fn a_hop_naming_both_tracks_or_none_builds_both() {
        let unnamed = flow_spec_from_hop(&whip_gateway_hop()).expect("map");
        let mut both = whip_gateway_hop();
        both.tracks = Some(vec![Track::Video, Track::Audio]);
        assert_eq!(flow_spec_from_hop(&both).expect("map"), unnamed);
    }

    #[test]
    fn a_video_only_whep_fanout_tees_video_alone() {
        let mut hop = whep_gateway_hop();
        hop.tracks = Some(vec![Track::Video]);
        hop.egresses.push(egress(
            "preview",
            whep_socket(SocketRole::Listen, "connect-alice-return-receiver-preview"),
        ));
        let spec = flow_spec_from_hop(&hop).expect("map");

        let elements: Vec<&str> = spec.elements.iter().map(|e| e.id.as_str()).collect();
        assert_eq!(elements, ["tee_v", "queue_v0", "queue_v1"]);
        for block in &spec.blocks {
            assert_eq!(
                block.properties["num_audio_tracks"],
                Value::from(0),
                "{}",
                block.id
            );
        }
        assert!(
            spec.links
                .iter()
                .all(|l| !l.from.contains("audio") && !l.to.contains("audio")),
            "{:?}",
            spec.links
        );
    }

    #[test]
    fn whip_block_endpoint_id_comes_from_the_carried_field_not_the_url() {
        let mut hop = whip_gateway_hop();
        hop.ingress = SocketSpec::Whip(SignallingSocket {
            role: SocketRole::Listen,
            url: "http://172.27.0.10:8080/whip/not-the-endpoint-id".to_string(),
            endpoint_id: "connect-alice-cam-receiver-studio".to_string(),
        });
        let spec = flow_spec_from_hop(&hop).expect("map");
        assert_eq!(
            spec.blocks[0].properties["endpoint_id"],
            Value::from("connect-alice-cam-receiver-studio")
        );
    }

    fn whip_to_whep_hop() -> DesiredHop {
        let mut hop = whip_gateway_hop();
        hop.id = "connect-b2b-bridge-display-0".to_string();
        hop.profile_id = "whip-to-whep".to_string();
        hop.role = HopRole::Bridge;
        hop.ingress = whip_socket(SocketRole::Listen, "connect-b2b-bridge-display-0");
        hop.egresses = vec![egress(
            "display",
            whep_socket(SocketRole::Listen, "connect-b2b-receiver-display"),
        )];
        hop
    }

    #[test]
    fn maps_whip_ingress_to_whep_payload() {
        let spec = flow_spec_from_hop(&whip_to_whep_hop()).expect("map");
        let produced = serde_json::to_value(&spec).expect("serialize");
        let golden: Value = serde_json::from_str(include_str!("testdata/whip-whep.json"))
            .expect("parse whip-whep.json");
        assert_eq!(
            produced,
            golden,
            "{}",
            serde_json::to_string_pretty(&produced).unwrap()
        );
    }

    #[test]
    fn a_webrtc_hop_under_another_profile_is_refused() {
        let mut hop = whip_to_whep_hop();
        hop.profile_id = "whip-to-srt".to_string();
        assert!(matches!(
            flow_spec_from_hop(&hop),
            Err(MappingError::ProfileMismatch { .. })
        ));
    }

    #[test]
    fn whep_fanout_tees_decoded_video_and_audio_through_queues() {
        let mut hop = whep_gateway_hop();
        hop.egresses.push(egress(
            "preview",
            whep_socket(SocketRole::Listen, "connect-alice-return-receiver-preview"),
        ));
        let spec = flow_spec_from_hop(&hop).expect("map");

        let elements: Vec<(&str, &str)> = spec
            .elements
            .iter()
            .map(|e| (e.id.as_str(), e.element_type.as_str()))
            .collect();
        assert_eq!(
            elements,
            vec![
                ("tee_v", "tee"),
                ("tee_a", "tee"),
                ("queue_v0", "queue"),
                ("queue_a0", "queue"),
                ("queue_v1", "queue"),
                ("queue_a1", "queue"),
            ]
        );
        assert_eq!(spec.blocks.len(), 3, "one input, two outputs");
        let has = |from: &str, to: &str| spec.links.iter().any(|l| l.from == from && l.to == to);
        assert!(has("srt_in:video_out", "tee_v:sink"));
        assert!(has("tee_v:src_1", "queue_v1:sink"));
        assert!(has("queue_v1:src", "whep_out_1:video_in"));
        assert!(has("queue_a1:src", "whep_out_1:audio_in"));
        assert!(
            !has("srt_in:video_out", "whep_out_0:video_in"),
            "a src pad links once; every branch goes through the tee"
        );
    }

    #[test]
    fn mixed_egress_transports_are_an_error() {
        let mut hop = whep_gateway_hop();
        hop.egresses.push(egress(
            "preview",
            SocketSpec::srt_connect("172.26.0.10", 7002, "internet", 1000),
        ));
        let error = flow_spec_from_hop(&hop).expect_err("one flow carries one egress shape");
        assert_eq!(
            error.to_string(),
            "no Strom flow shape fans one srt ingress out over both whep and srt egresses"
        );
    }

    fn rist_sender_hop() -> DesiredHop {
        DesiredHop {
            delivery: None,
            id: "connect-feed-sender".to_string(),
            node_id: "strom-node-1".to_string(),
            profile_id: "srt-to-rist".to_string(),
            role: HopRole::Sender,
            ingress: SocketSpec::srt_listen(7001, 200),
            merge_ingress: None,
            egresses: vec![egress(
                "studio",
                SocketSpec::Rist(RistSocket::Connect {
                    host: "172.31.0.10".to_string(),
                    port: 7100,
                    network: "internet".to_string(),
                }),
            )],
            tracks: None,
        }
    }

    fn rist_receiver_hop() -> DesiredHop {
        DesiredHop {
            delivery: None,
            id: "connect-feed-receiver-studio".to_string(),
            node_id: "strom-node-2".to_string(),
            profile_id: "rist-to-srt".to_string(),
            role: HopRole::Receiver,
            ingress: SocketSpec::Rist(RistSocket::Listen { port: 7100 }),
            merge_ingress: None,
            egresses: vec![egress("studio", SocketSpec::srt_listen(7003, 200))],
            tracks: None,
        }
    }

    #[test]
    fn maps_rist_hops_to_known_good_payloads() {
        for (hop, golden) in [
            (rist_sender_hop(), include_str!("testdata/srt-rist.json")),
            (rist_receiver_hop(), include_str!("testdata/rist-srt.json")),
        ] {
            let produced = serde_json::to_value(flow_spec_from_hop(&hop).expect("map")).unwrap();
            let golden: Value = serde_json::from_str(golden).expect("parse golden");
            assert_eq!(
                produced,
                golden,
                "{}",
                serde_json::to_string_pretty(&produced).unwrap()
            );
        }
    }

    #[test]
    fn rist_fanout_tees_into_one_queue_per_branch() {
        let mut hop = rist_sender_hop();
        hop.egresses.push(egress(
            "preview",
            SocketSpec::Rist(RistSocket::Connect {
                host: "172.31.0.20".to_string(),
                port: 7100,
                network: "internet".to_string(),
            }),
        ));
        let spec = flow_spec_from_hop(&hop).expect("map");
        let has = |from: &str, to: &str| spec.links.iter().any(|l| l.from == from && l.to == to);
        assert!(has("capsfilter_0:src", "tee_0:sink"));
        assert!(has("tee_0:src_1", "queue_1:sink"));
        assert!(has("queue_1:src", "rtpmp2tpay_1:sink"));
        assert!(has("rtpmp2tpay_1:src", "ristsink_1:sink"));
        let sink = spec
            .elements
            .iter()
            .find(|element| element.id == "ristsink_1")
            .expect("second sink");
        assert_eq!(sink.properties["address"], Value::from("172.31.0.20"));

        let mut receiver = rist_receiver_hop();
        receiver
            .egresses
            .push(egress("preview", SocketSpec::srt_listen(7005, 200)));
        let spec = flow_spec_from_hop(&receiver).expect("map");
        let has = |from: &str, to: &str| spec.links.iter().any(|l| l.from == from && l.to == to);
        assert!(has("rtpmp2tdepay_0:src", "tee_0:sink"));
        assert!(has("queue_1:src", "srtsink_1:sink"));
    }

    #[test]
    fn a_rist_socket_outside_a_rist_profile_is_refused() {
        let mut hop = rist_sender_hop();
        hop.profile_id = "srt-forward".to_string();
        assert!(matches!(
            flow_spec_from_hop(&hop),
            Err(MappingError::ProfileMismatch { .. })
        ));
    }

    #[test]
    fn element_flows_serialize_without_a_blocks_field() {
        let spec = flow_spec_from_hop(&demo_ingress_hop("x")).expect("map");
        let value = serde_json::to_value(&spec).unwrap();
        assert!(
            value.get("blocks").is_none(),
            "unchanged wire shape for SRT relays"
        );
    }

    #[test]
    fn default_latencies_applied_when_hop_latency_absent() {
        let mut hop = demo_ingress_hop("x");
        hop.ingress = SocketSpec::Srt(SrtSocket::Listen {
            port: 7001,
            params: SrtParams::default(),
        });
        hop.egresses[0].socket = SocketSpec::Srt(SrtSocket::Connect {
            host: "172.31.0.10".to_string(),
            port: 7002,
            network: "internet".to_string(),
            params: SrtParams::default(),
        });
        let spec = flow_spec_from_hop(&hop).expect("map");
        assert_eq!(
            spec.elements[0].properties["uri"],
            Value::from("srt://:7001?mode=listener&latency=200")
        );
        assert_eq!(
            spec.elements[2].properties["uri"],
            Value::from("srt://172.31.0.10:7002?mode=caller&latency=1000")
        );
    }
}
