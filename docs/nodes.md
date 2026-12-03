# Nodes

A node registers through the southbound API and declares the hop shapes its adapter can
build (capabilities), where it can dial and be reached (topology), and the
inputs and outputs it offers. The controller plans links from those
declarations and from the hops each node reports running.

The Strom adapter's capabilities are built in, the Strom profiles under
[Shipped profiles](#shipped-profiles). Its topology comes from `node.topology`
in its config; see [`examples/node.yaml`](../examples/node.yaml).
The config takes no `capabilities` key, and the adapter refuses to start on a
config that has one.

## Hop profiles

A registration carries capabilities in this shape:

```yaml
capabilities:
  hop_profiles:
    - id: srt-forward
      ingress: { transport: srt, roles: [listen, connect] }
      egress: { transport: srt, roles: [listen, connect] }
      media_behavior: preserve
      accepts: {}
    - id: camera-to-whip
      ingress: input
      egress: { transport: whip, roles: [connect] }
      max_egresses: 1
```

| Field | Meaning |
|---|---|
| `ingress` | One transport (`srt`, `rist`, `rtp`, `whip`, `whep`) with the socket `roles` it supports, `{ transport: webrtc }` with no roles, or `input`: one of the node's [inputs](#inputs-and-outputs). |
| `egress` | One transport, or a list of two or more that the hop's egresses may mix, or `output`: one of the node's [outputs](#inputs-and-outputs). |
| `max_egresses` | Optional limit on egresses per hop. |
| `accepts` | Optional. The media the ingress takes, in the shape of a destination's [`accepts`](streams.md#formats). |
| `media_behavior` | `preserve` or `unknown` (default). Never inferred from transport or profile id. |
| `timed_delivery` | Optional protocol, roles, the delivery `modes` a receiver releases, latency limit, scheduling bound, clock domain and origin epoch. See [Timed delivery](timed-delivery.md). |
| `merge` | Optional. The hop takes a second ingress of the `ingress` class, `merge_ingress`, and merges two [paths](streams.md#redundant-paths). |

`preserve` declares that the complete application media payload, including
container, tracks and embedded metadata, passes unchanged. Network packet
boundaries and transport encryption may change. It does not promise lossless or
uninterrupted delivery. Remuxing, transcoding, track filtering and payload
rebuilding do not qualify. Strict routing also requires explicit input `accepts`;
`{}` imposes no modeled restrictions. Missing `accepts` remains unknown.

The controller writes the chosen `profile_id` into every desired hop, and the
adapter dispatches on it.

The controller copies the source's tracks onto every hop of the stream, and the
Strom adapter builds only those: a video-only sender gets a flow with no audio
pads. An input source's tracks are the ones its [input](#inputs-and-outputs)
declares. An outside WHIP sender's tracks are the ones its declared `format`
carries. Absent means unknown, and the hops carry both.

### Shipped profiles

| Node | Profiles |
|---|---|
| Native | `srt-forward`, `rtp-to-srt`, `srt-to-rtp`, `srt-timed-origin`, `srt-timed-forward`, `rtp-timed-forward`, `srt-timed-receiver`, `rtp-timed-receiver` |
| Strom | `srt-forward`, `whip-to-srt`, `srt-to-whep`, `whip-to-whep`, `srt-to-rist`, `rist-to-srt` |
| Browser | `camera-to-whip`, `whep-to-display`, each with one egress |

All native profiles and Strom's `srt-forward` advertise `preserve`, with
`accepts: {}`. The native timed receiver and `srt-to-rtp` advertise merge
support. All other
Strom profiles and both browser profiles advertise `unknown`. RIST packetization
and WebRTC gateways do not establish output compatibility. Stored profiles
without this metadata remain unknown until registration supplies it.

A stream from one page to another is relayed through a Strom node's
`whip-to-whep`. Strom's `whip-to-srt` and `whip-to-whep` accept H264 video and
Opus audio. Strom has no profile that fans out over mixed transports, and none
with RIST on both sides.

## Inputs and outputs

An input is media that exists on the node independently of any stream, such as
a camera or an application's audio. An output presents media on the node, such
as a video element or a set of speakers. A stream names an input as its
[source](streams.md#endpoints) and outputs as destinations.

```yaml
inputs:
  - { id: music, label: Music, tracks: [audio] }
outputs:
  - { id: macbook-pro-speakers, label: MacBook Pro Speakers }
```

| Field | Meaning |
|---|---|
| `id` | Follows the [identifier rule](api.md#identifiers). Unique among the node's inputs, and among its outputs. |
| `label` | Display text. Must not be blank. |
| `tracks` | Inputs only. The tracks the input sends, `audio` and `video`, each at most once. |

A registration declares `node.inputs` and `node.outputs`. Each heartbeat
carries the full current `inputs` and `outputs`, which replace the declared
ones, so a node can add and remove them while it runs. A heartbeat whose inputs
or outputs fail these rules gets `400` and changes nothing.

A stream endpoint names an input or output by `id`. The controller plans the
endpoint only when the node also has a hop profile whose `ingress` is `input` or
whose `egress` is `output`.

| Case | Placement |
|---|---|
| The named `id` is not declared | `placement_ready` is `false` with reason `input_missing` or `output_missing`. |
| No hop profile takes an input or feeds an output | `placement_failed`. |

When an input or output disappears from a heartbeat, the next reconcile tick
removes the stream's hops from desired state. When it returns, the stream is
placed again.

The browser node declares the input `camera` and the output `player`. The
native node declares the [RTP inputs and outputs](#rtp-inputs-and-outputs) in
its config. The Strom adapter declares none.

### RTP inputs and outputs

The native node carries RTP from its inputs over SRT and sends it to its
outputs. Each RTP packet travels as one SRT message, unchanged, so RTP
timestamps, such as PTP-derived ST 2110-30 and AES67 timestamps, arrive as the
sender wrote them.

```yaml
rtp:
  inputs:
    - id: mic-bus
      label: Mic bus
      tracks: [audio]
      address: 239.69.0.1
      port: 5004
      interface: 10.0.0.5
  outputs:
    - id: studio-return
      label: Studio return
      address: 239.69.0.2
      port: 5004
      interface: 10.0.0.5
      ttl: 16
```

| Field | Meaning |
|---|---|
| `address`, `port` | IPv4 multicast group, or a local unicast address for an input and a destination for an output. |
| `source` | Inputs only. Optional. Accepts packets only from this sender; on a multicast group, joins source-specific. |
| `interface` | Optional. The local interface address for a multicast group. |
| `ttl` | Outputs only. Optional multicast TTL, 1 to 255. |

Streams that use one input share its socket. An input drops datagrams that
are not RTP version 2. `srt-to-rtp` takes a second path and forwards the first
copy of each packet, identified by SSRC, sequence number and timestamp among the
last 65,536 packets, and drops the other. It does not buffer or retime packets;
the receiving device plays them by their timestamps, so its buffer must cover
the slower path. Redundant RTP merging is covered by unit tests over real SRT
sockets and a local multicast run, not by the bench.

## Topology

```yaml
topology:
  attachments:
    - id: wan
      network: internet
      dial: true
      listeners:
        srt:
          host: 203.0.113.10
          port_range: { start: 20000, end: 20100 }
        whip: { base_url: https://media.example/whip }
    - id: production
      network: studio-lan
      dial: true
      listeners:
        srt:
          host: 10.20.0.10
          port_range: { start: 21000, end: 21100 }
```

Attachment ids are local to the node. Network ids name routing domains shared
between nodes. `dial: true` means the node can dial out from that attachment.
`listeners` are what peers can reach: `srt`, `rist` and `rtp` take a `host` and
a `port_range`, and `whip` and `whep` a `base_url`. An attachment that dials and
has no listeners is a node behind NAT. `rtp` is the native nodes' link for
[low-latency delivery](timed-delivery.md#rtp-links); it is unrelated to the RTP
[inputs and outputs](#rtp-inputs-and-outputs) a node offers locally.

RIST is the simple profile: the receiver binds an even port for RTP and the next
one for RTCP, and the sender pushes to both. SRT and RIST can share a port
range. An SRT socket takes half of a free RIST pair only when no other port in
the range is free.

Network ids starting with `site-` are reserved for [sites](#sites). A
registration that declares one gets `400` with code `reserved`, and the shipped
adapters and the native node refuse to start on a config that declares one.

### Dialing interfaces

The controller writes the network a link was planned over into the calling
socket, as `network`. A native node can bind the sockets that dial a network to
one local interface, so that a node with two uplinks sends each path out of
its own:

```yaml
node:
  topology:
    attachments:
      - { id: wifi, network: uplink-a, dial: true }
      - { id: tether, network: uplink-b, dial: true }
media:
  interfaces:
    wifi: en0
    tether: en7
```

`media.interfaces` maps an attachment id to an interface name. The node binds
with `IP_BOUND_IF` on macOS and `SO_BINDTODEVICE` on Linux, and leaves the
local address to the interface. It refuses to start when an entry names an
attachment that is not declared or does not dial, an interface the host does
not have, or an attachment that shares its network with another dialing
attachment. When the interface disappears while the node runs, a socket that
has to bind again stays unbound, and its hop reports `pending`, until the
interface returns. It never falls back to another route. A socket on a network with no
entry is bound as before. The Strom adapter cannot bind interfaces and ignores
`network`. Interface binding is covered by unit tests over the loopback
interface, not by the bench.

### Sites

A node can declare one site in place of a network it would have to name:

```yaml
topology:
  site:
    id: lan
    listeners:
      srt:
        port_range: { start: 23000, end: 23099 }
```

`site.id` shares the id space of the node's attachments. `listeners.srt` is
optional and takes only a `port_range`. A site takes no `network`, `host` or
`dial`. The controller derives them from what the node observes.

A node that declares a site sends an `observation` with its registration and
every heartbeat:

| Field | Meaning |
|---|---|
| `uplink.interface` | The interface the node reaches the internet through. |
| `uplink.address`, `uplink.prefix_len` | That interface's IPv4 address and prefix length. |
| `uplink.gateway` | Optional. The default gateway's hardware address. |
| `uplink.reflexive` | Up to eight `{ server, mapped }` pairs: a STUN server and the address and port it saw. |

[`connect-reach`](../crates/reach) builds the observation. It reads the uplink
every 2 s and asks `stun.cloudflare.com:3478` and `stun.l.google.com:19302` when
the uplink changes, every 60 s, and on every read while it holds no answer,
allowing each server 1.5 s including its DNS lookup:

- A server that does not answer keeps its last answer while the uplink holds.
  When another server answers in the same round, a kept answer older than
  5 minutes is dropped; when no server answers, every kept answer stays.
- A read that finds the same interface, address and prefix but no gateway
  hardware address keeps the last known one.
- When the uplink cannot be read, `connect-reach` reports the previous observation
  for ten more reads (about 20 s), then an observation without `uplink`. It
  then reads the uplink every 250 ms, and when the same uplink returns it
  reports the previous observation again on that read.
- An answer with an unspecified mapped address, mapped port 0 or a non-unicast
  server address is discarded.

The Strom adapter and the native node do not observe the network their media
uses, and refuse to start on a config with `topology.site`.

The controller resolves the site from the observation in the latest registration
or heartbeat:

| Observation | `state` |
|---|---|
| Absent | `not_observed` |
| Without `uplink` | `no_uplink` |
| Without `reflexive` entries | `no_public_address` |
| Otherwise | `resolved` |

A resolved site becomes an attachment with the site's `id`, `dial: true`, a
derived network and, when the site declares `listeners.srt`, an SRT listener at
`uplink.address` with the declared port range. Planning treats it like a
declared attachment. An unresolved site adds no attachment.

The derived network is `site-` followed by the first 12 hex digits of the
SHA-256 of a key made of:

- the uplink subnet, such as `192.168.3.0/24`;
- the distinct mapped addresses in ascending order, unless they are exactly the
  uplink address;
- the gateway hardware address, when reported.

Nodes on one subnet behind the same public addresses and gateway get the same
network, and the controller links them directly. Mapped ports are not part of
the key. Only IPv4 is observed.

Each heartbeat replaces the observation, and a heartbeat without one clears the
site. The controller stores the observation with the registration and serves
only the resolved site, as `site` on [`GET /nodes`](api.md#nodes).

## Planning

A link is possible when one end offers `connect` and has a dialing attachment,
and the other offers `listen` with a listener on the same network. Which
transports a node supports comes only from its hop profiles. Of the possible
links, the controller takes the lowest transport, network, attachment, address,
URL and port. For a `low_latency` destination without an explicit `srt.latency`,
RTP links come first. RIST comes after SRT, WHIP and WHEP, and only for a stream that
[allows cleartext links](streams.md#cleartext-links). Only the downstream end of
a RIST link can listen, so a receiver behind NAT cannot take RIST.

When none of those links is possible between two different nodes and the
upstream offers a `webrtc` egress and the downstream a `webrtc` ingress, the
controller plans a WebRTC link, whose ICE uses a direct path or TURN, before it
considers a relay.

Streams are planned in name order, and a stream's destinations in id order.

### Relays

When no direct link works, or a WebRTC link between the same two nodes on the
same sites failed in the last 120 s, the controller tries one online transit
node whose profile supports the needed ingress-to-egress shape and whose
attachments carry both halves with listener links. Of those, it takes the lowest id that has a free port for each SRT
listener the bridge would host, so a fan-out that fills one relay's port range
moves on to the next. When every candidate is out of ports, the stream stays
unplaced and the reason names the lowest-id one. Any node with a fitting
profile can relay. There is no `relay` flag.

A bridge stays on the relay that reports running it while that relay is online,
still qualifies, has the ports, and does not report the bridge `failed`. An
earlier relay coming back does not move a working stream.

### Ports

A listening socket keeps the SRT or RIST port its node reports it running on,
as long as the report is not `failed` and the port is still in range. No other
socket is given that port. A new stream or destination takes other ports, or the
next relay when the held ones were a relay's last, and a hop that starts or
fails moves no other hop's port.

A node reports a listener at its own listener host or at `0.0.0.0`. A socket
reported at another host is taken as a caller and holds no port.

## Lifecycle

[Operations](operations.md#configuration) lists the heartbeat TTL and forget interval.

A node that a stored stream names as its source, a destination or a `via` relay
is never removed and stays listed as `offline`. A removed node's next heartbeat
gets `404 node_not_found`, and shipped nodes then register again. For a
node loaded from the store, both intervals count from the controller's start, or
from the moment it took the lease.

A placed stream stays placed when a node it names goes offline. Its hops stay
desired, and the stream reads `degraded` until the node heartbeats again.

The controller never dials a node's registered endpoint. A browser node
registers `browser://<id>` as a placeholder. See
[`nodes/browser/README.md`](../nodes/browser/README.md) for the browser node and
[Strom adapter](strom.md) for Strom.

The native runtime starts with `just run-node --config examples/native-node.yaml`.
It uses `node` topology and control settings, plus an explicit clock provider.
The example uses a shared host clock for local testing. Separate hosts need
externally supplied synchronization evidence as described in
[Timed delivery](timed-delivery.md#clock-configuration).
