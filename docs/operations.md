# Operations

## Configuration

Secrets and tokens are listed in [Security](security.md), and webhook settings
in [Webhooks](webhooks.md).

| Variable | Used by | Default | Meaning |
|---|---|---|---|
| `CONNECT_CONTROLLER_ADDR` | controller | `127.0.0.1:8082` | API listen address, or `--listen`. |
| `CONNECT_DASHBOARD_ADDR` | controller | `127.0.0.1:8090` | Dashboard listen address, or `--dashboard-listen`. The dashboard requires no authentication. |
| `CONNECT_ADVERTISE_URL` | controller | unset | URL other controllers forward API requests to while this one leads, or `--advertise-url`. Needs `DATABASE_URL`. |
| `CONNECT_CORS_ORIGIN` | controller | unset | Origin a browser-hosted node may call the API from, or `*` for any origin, or `--cors-origin`. Unset sends no CORS headers. |
| `DATABASE_URL` | controller | unset | Postgres URL. Unset keeps state in memory, and a restart loses it. |
| `CONNECT_RECONCILE_INTERVAL_SECS` | controller | `5` | Seconds between reconcile ticks. |
| `CONNECT_NODE_TTL_SECS` | controller | `15` | Seconds without a heartbeat before a node reads `offline`. |
| `CONNECT_NODE_FORGET_SECS` | controller | `300` | Seconds without a heartbeat before an offline node is removed. |
| `CONNECT_LEASE_TTL_SECS` | controller | `10` | Seconds the lease lasts without a renewal. |
| `CONNECT_STUN_SERVERS` | controller | `stun.cloudflare.com:3478,stun.l.google.com:19302` | Comma-separated `host:port` STUN servers put in every WebRTC link. |
| `CONNECT_TURN_SERVERS` | controller | unset | Comma-separated `host:port` UDP TURN servers put in every WebRTC link. Needs `CONNECT_TURN_SECRET`, or `CONNECT_TURN_USERNAME` and `CONNECT_TURN_CREDENTIAL`, and not both. |
| `CONNECT_TURN_SECRET` | controller | unset | The TURN server's shared secret. Each link gets its own time-limited login. |
| `CONNECT_TURN_CREDENTIAL_TTL_SECS` | controller | `86400` | Lifetime of a login minted from `CONNECT_TURN_SECRET`, above 600. |
| `CONNECT_TURN_USERNAME`, `CONNECT_TURN_CREDENTIAL` | controller | unset | One static TURN login given to every link. It never expires. |
| `CONNECT_NODE_CONFIG` | Strom adapter | none | Node config path, or `--config`. The adapter does not start without one. |
| `CONNECT_NODE_CONFIG` | native SRT node | none | Native node config path, or `--config`. |
| `CONNECT_NORTHBOUND_URL` | `connect` | `http://127.0.0.1:8082` | Northbound API base URL, or `--url`. |
| `SSL_CERT_FILE` | `connect`, controller, Strom adapter, native SRT node | unset | PEM file that replaces the platform certificate store for every outbound HTTPS request. |
| `RUST_LOG` | controller, Strom adapter, native SRT node | `info` | Log level. |
| `CONNECT_LOG_FORMAT` | controller, Strom adapter, native SRT node | text | `json` writes one JSON object per line. |

## Logging

The controller, the adapter and the native SRT node log to standard output. The `connect` CLI logs
nothing. It prints its result to standard output, in the format `-o` selects,
and errors to standard error.

## Controller failover

With `DATABASE_URL` set, a controller serves only while it holds a lease, a row
in Postgres. Any number of controllers can share one database: one leads and the
others stand by. Without `DATABASE_URL` there is no lease and one controller.

- A standby forwards API requests to the leader, as described in
  [Forwarding](#forwarding). It runs no reconcile tick and generates no new
  webhook events. `/health` answers `200` on both. The dashboard's `/status`
  tells them apart: a standby answers it with `503 not_leader`.
- The leader renews the lease every third of the TTL. When no renewal has
  succeeded for two thirds of the TTL, it stops serving and writing. The lease
  runs out on the Postgres clock a third of the TTL later, so no standby takes
  over while the old leader still serves.
- A standby tries for the lease every second, or every third of the TTL if that
  is shorter. On getting it, it loads the stored state, runs one reconcile tick,
  then serves. It plans from the streams, registrations and node reports in
  Postgres, so it serves the hops the old leader served and adapters keep their
  flows.
- Every write checks the lease in its own transaction and fails with
  `503 not_leader` unless the writer holds it. A takeover waits for a write
  already past that check, and the new leader loads it.
- On SIGTERM or SIGINT the leader gives up the lease, and a standby takes over
  on its next try. A leader that crashes holds the lease until it runs out, so a
  lone controller restarting after a crash answers `503 not_leader` until then.
- Every controller needs the same `CONNECT_SRT_KEY_SECRET`, `CONNECT_SOUTHBOUND_KEY`,
  `CONNECT_SOUTHBOUND_MIN_EPOCHS`, `CONNECT_CORS_ORIGIN` and STUN and TURN settings. With another SRT key
  secret, a new leader rekeys every link and adapters recreate their flows. With
  another southbound key, it refuses every node's token. With other minimum
  epochs, it accepts tokens the old leader refused, or the reverse. With other
  STUN or TURN settings, adapters rebuild every WebRTC link.
- Postgres is one instance. While no controller can reach it, none leads.

### What survives a takeover

Streams, stream sets, node registrations, generations, revisions and ETags live
in Postgres, as do the hops nodes report and the conditions the last tick
computed. A heartbeat writes the node's registration when its status, a hop's
state, a socket's condition or timed-delivery readiness changes. Rates,
addresses and delivery counters alone write nothing.
A tick writes each node it marks `offline` and each stream whose conditions
changed. A failed write is tried again on the next tick.

The new leader's first tick reads all of it, so a bridge stays on its relay, a
flowing stream keeps reading `flowing`, and each condition keeps its transition
time. Heartbeat times are not stored, so the new leader counts every stored node
as heard at the takeover. A restart with Postgres works the same way.

### Schema version

The `schema_version` table records version `5`. Empty and unversioned databases
are initialized at that version. Older versions migrate in one transaction:

| From | Change |
|---|---|
| `1` | Adds `streams.source_revision`, seeded from each stream's current revision. |
| `2` | Rewrites a stored `device` source as an `input` with id `camera`, and a `device` destination as an `output` with id `player`. |
| `3` | Adds `controller_lease.address`. |
| `4` | Removes `network` from stored `input` and `output` endpoints. |

Existing stream definitions, generations and ETags are preserved. Other versions
are refused without changing the database. Back up the database before
upgrading, and stop every older controller before starting a newer one: an older
controller checks the version only when it starts, and one still running keeps
taking and renewing the lease without recording its URL.

### Forwarding

Every controller serves the northbound and southbound APIs on its API listener.
A load balancer or DNS name in front of all controllers can send any request to
any of them.

- A leader serves the request.
- The leader records its `CONNECT_ADVERTISE_URL` in the lease. A standby reads it
  each time it tries for the lease and forwards each API request to that URL,
  with its method, path, query, body and end-to-end headers. It passes back the
  leader's status, end-to-end headers and body.
- A controller answers a forwarded request itself and never forwards it again.
  A forwarded request that reaches a controller that does not lead gets
  `503 not_leader`.
- A standby answers `503 not_leader` when the lease names no other controller's
  URL: no controller holds the lease, the leader runs without
  `CONNECT_ADVERTISE_URL`, or the lease still names this controller after it
  stopped leading. A controller that is taking over answers `503 not_leader`
  until it has loaded its state.
- A forward that cannot connect within two seconds returns
  `502 controller_unreachable`. Each forward has a ten-second timeout, which
  returns `504 controller_timeout`; the leader may have applied the request.
  Other connection or response failures return `502 controller_unreachable`. A
  standby sends each request once.

While no controller leads, the shipped nodes get `503` or `502`, keep every hop
they run, and register again once a leader answers. Each registration sends
`node.registered`.

## Releases

Each `v*` tag publishes the image `ghcr.io/kristalalfred/open-connect` for
linux/amd64 and linux/arm64, and a GitHub release with the four binaries for
x86_64 and aarch64 Linux and aarch64 macOS. The tag must be `v` followed by the
workspace version. A tag with a pre-release part, such as `v0.1.0-rc.1`, makes a
pre-release and moves neither `latest` nor `0.1`. The image and binary builds also run, without publishing, on every push to
`main` and every pull request.

[`deploy/README.md`](../deploy/README.md) covers running the image.
