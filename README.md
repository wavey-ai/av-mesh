# av-mesh

[![CI](https://github.com/wavey-ai/av-mesh/actions/workflows/ci.yml/badge.svg)](https://github.com/wavey-ai/av-mesh/actions/workflows/ci.yml)

`av-mesh` is the local prototype for a demand-driven audio/video mesh. A
contributor can publish media into one region. The service stores all media in
playlist and cache streams. Cache slots replicate to other regions through the
shared Wavey RaptorQ-FEC datagram protocol. Users can read replicated LL-HLS
artifacts or other stream-addressed slots from any region.

RaptorQ-FEC is the mesh transport. Cache synchronization inside the mesh moves
opaque stream bytes over the Wavey RaptorQ datagram protocol.
Contributor-facing RIST, SRT, and RTMP input belongs in `../av-contrib`. That
service terminates the protocols and packages sender-agnostic media as fMP4/CMAF
LL-HLS artifacts. It publishes only stream-addressed artifact bytes into the
mesh FEC socket.

Transport reliability stance: RaptorQ-FEC is the right live mesh hot path for
bounded packet loss because it can repair without waiting for RTT. It is not a
general replacement for RIST/SRT ARQ on arbitrary bad WAN paths. If loss exceeds
the configured repair budget, FEC fails closed. RIST/SRT can still recover later
by retransmitting from history if the latency budget allows. The mesh should
therefore stay slot and artifact native for live RaptorQ propagation. It needs
an explicit missing-slot repair and backfill path before it can provide
RIST-class eventual reliability.

This path can use TCP, QUIC, or a RIST-like ARQ
channel.

The first implementation keeps the mesh transport intentionally small:

- `playlists::mesh` provides UDP-FEC cache discovery and slot replication using
  the reusable `raptorq-datagram-fec` crate. The mesh takes datagrams only from
  authorized peers: those listed with `--peer` and those that private-subnet
  broadcast discovery adds. Mesh `HELLO` frames gossip peer addresses, but a
  gossiped or unknown sender joins only if it is authorized, so a distributor
  lists its edges and an edge lists its distributors. Refused datagrams count
  in `rx_unauthorized_datagrams`.
- Cache nodes use `--cache-mesh-role edge|distributor|peer`. An edge is a leaf.
  It receives from same-region distributors and never forwards cache data.
  Production cache nodes enable same-region validation for the mesh protocol.
  Use `--cache-mesh-region` when the cache region differs from telemetry region.
  `--cache-mesh-max-parents` defaults to 2 and bounds the parents of each
  playlist. A distributor sends objects to at most 8 children in one tick by
  default with `--cache-mesh-max-children`.
- Replication follows each stream's contiguous watermark. A canonical object the
  relay never recovers holds that watermark for `--canonical-gap-hold-ms`
  (default 1000, converted to parts of the stream, in microseconds). The watermark then skips
  the lost parts and replication continues. Keep the hold at or above the
  contributor relay media deadline. A value of 0 disables skipping.
- Optional `private-subnet-discovery` support can add mesh peers discovered on a
  10.x private subnet by the existing `discovery` crate's VLAN broadcast path.
  `linode-private-discovery` is an alias for the same generic feature. Use this
  alias for Linode VLAN deployments. The `linode` crate provides the required API.
- Playlist reads and warm-stream controls send mesh replica requests, so a node
  with local demand can ask peers for a stream immediately.
- Replica requests begin at the earliest missing retained slot for the requested
  stream. This behavior gives live playlist, tail, and media requests a
  retained-window backfill path. It does not change the FEC datagram wire format.
- LL-HLS playlist rendering is cached by stream and `ChunkCache` content
  version. Slot writes and stream reuse invalidate the derived manifest.
  Unchanged requests do not repeatedly take each retained-slot read lock.
- `web-service` serves the operator/UI edge over HTTPS/TCP: HLS playlists,
  parts, segments, health checks, JSON mesh snapshots, server-sent mesh events,
  and HTTP `POST /api/control/*` commands. This is not the mesh transport.
- Mesh control commands are sent node-to-node over TCP changes as `AVMC` frames.
  A local HTTP/API command records the intent. It can apply the command locally.
  It publishes an `AVMC` envelope to telemetry peers for region or node targeting.
- Optional raw TCP accepts the same snapshot/control and serialized media
  access-unit bytes in length-prefixed frames. Completed access units are cached
  as stream slots.
- HTTP/3, WebSocket, and WebTransport remain explicit edge options.
  Use `--edge-http3` for HLS over HTTP/3.
  Use `--edge-websocket` or `--edge-webtransport` for those protocols.
- `message-packetizer` remains available for bounded UDP-style announcements
  operator commands use `AVMC` over TCP changes.
- Contributor ingest through `../av-contrib` supports arbitrary byte
  streams via `POST`/`PUT /ingest?stream_id=...`, pure-Rust RIST MPEG-TS, SRT
  MPEG-TS, RTMP/FLV, and HTTP `POST`/`PUT /media/access-unit` non-TS media
  access units. The service boxes protocol inputs into fMP4/CMAF before they
  enter the mesh. Raw RIST, SRT, RTMP, and MPEG-TS payloads stay outside the mesh
  boundary.
- The sibling `../av-contrib` project is the contributor-facing repo boundary.
  It owns non-TS media access-unit query parsing. It uses
  `raptorq-datagram-fec` to decode serialized access units. These edge formats
  are no longer defined inside the mesh binary.
- `/mesh` serves the Needletail operations dashboard supplied by the product
  supervisor. The dashboard presents service and feed health, compiled delivery
  programs, and independent source and repair lanes. It also presents RaptorQ
  recovery, deadline health, publication continuity, and realtime latency.
- `/<stream-id>` serves the Needletail player bundle supplied through
  `NEEDLETAIL_PLAYER_DIST`. Player assets and LL-HLS media remain same-origin.
  The player selects native HLS when available. It also includes HLS.js for
  conformance and fallback tests.
- Optional `--telemetry-bind` publishes JSON mesh snapshots to a TCP changes feed
  with the `AVMT` tag for central aggregation without scraping stdout. Snapshots
  include the node's mesh socket address so `/api/mesh` can resolve peer
  addresses back to node ids for the topology graph when both sides report.
  The service removes remote snapshots older than `--telemetry-stale-ms`. These
  snapshots do not affect capacity, topology, replica plans, or regional controls.
- Optional `--telemetry-peer` connects a central node to other nodes' TCP changes
  feeds and merges their `AVMT` snapshots into `/api/mesh` and `/mesh`. The same
  feed also carries `AVMC` control commands. Region-scoped commands include a
  target node ID when telemetry identifies one. Subscribers then run matching
  warm or close requests on specific nodes instead of using only region filters.

- Optional `--telemetry-fec-target` sends the node snapshot to a central
  `--telemetry-fec-bind` UDP collector through the shared
  `raptorq-datagram-fec` codec. The collector inserts decoded snapshots into the
  same bounded aggregator used by `/api/mesh`. Browsers never connect to nodes
  individually. This lane is intended for controlled private networking. Keep
  the TLS/TCP changes path for authenticated control commands.
- FEC telemetry defaults to one snapshot every 5 seconds and a total 32 Kbit/s
  send budget. Payloads use named MessagePack inside a versioned 32 KiB envelope
  with a CRC, boot ID, and monotonic sequence. The sender retains at most two
  snapshots or 64 KiB. Under load, it replaces the oldest snapshot and sends
  source symbols before repair symbols. It skips remaining repair symbols when
  a newer snapshot waits. It does not emit per-datagram logs or write telemetry
  to a database.
- `/api/mesh` and `/metrics` expose bounded FEC queue, send, receive, decode,
  duplicate, and error counters under `orchestration.telemetry_fec` and
  `av_mesh_telemetry_fec_*`.
- Optional `--provision-command` lets the UI/API `provision_node` control hand
  off to an operator-provided shell command. The command receives
  `AV_MESH_PROVISION_NODE_ID`, `AV_MESH_PROVISION_REGION`,
  `AV_MESH_LOCAL_NODE_ID`, `AV_MESH_LOCAL_REGION`, and `AV_MESH_CONTROL_ID`.
  `AV_MESH_PROVISION_ACTION` is `provision` or `close`.
- `--edge-lifecycle` enables demand-based edge provisioning and idle edge
  draining. The planner samples with the replication interval, defaults to
  five seconds, keeps one edge per region, and limits a region to four edges.
  It provisions after sustained reader or egress pressure and closes an idle
  edge after fifteen minutes.
- With `--features linode-provisioner`, `--linode-provision` uses the `linode`
  crate to create a node. It attaches the node to the region VLAN with a
  `10.0.0.x/24` private address, reboot it, and update DNS. Use
  `--linode-region-map mesh-region=linode-region` for mesh names such as
  `uk=gb-lon`. `linode-private-discovery` enables this provisioner together
  with private-subnet discovery.
- `av_mesh::replication` contains the tested replica planner for baseline
  continent/region staging, demand-triggered local replicas, node storage
  capacity, and anti-affinity for nearby nodes. Telemetry includes all active
  cache stream IDs. Baseline staging can pull non-default media and access-unit
  streams and the default playlist stream. `/api/mesh` exposes planned replicas
  for these stream IDs to the control API.
- `/api/mesh` exposes stream ids as browser-safe decimal strings in
  `stream_id_text` fields wherever a numeric `stream_id` appears, including the
  local stream stats, active stream telemetry, planned replicas, and recent
  control commands. HTTP control requests accept `stream_id` as either a JSON
  number or a decimal string. Browser clients should send strings for Snowflake
  ids.
- `/api/mesh` also exposes `edge_services` with each node's advertised
  `playback_base_url`, active readers, served requests and bytes, and LL-HLS tail
  polls. It includes cumulative LL-HLS handler latency histograms and p95
  latency. Operators can compare origin freshness with edge response time.
  Player-facing services such as `av-llhls` should use seed nodes only to
  discover candidates. They should score candidates locally and avoid routing
  all playback through a central service.
- `/api/mesh` exposes the active cache-mesh transport policy: replication scan
  interval, FEC symbol size, minimum repair symbols, proportional repair ratio,
  and maximum repair symbols. The default policy has a one-symbol floor and 3%
  proportional repair. It avoids a fixed high redundancy cost for small parts.
  It also protects larger parts from loss of multiple packets.
- Playback requests can supply a CMCD `sid` value.
  An overloaded edge continues admitted sessions and rejects new sessions with HTTP 429.
  The response identifies healthy same-region edges with `Link` and `X-Needletail-Alternate-Edges`.
  The Multivariant Playlist names the caches that can serve the reader. See
  [Regional LL-HLS caches](#regional-ll-hls-caches).
- `/api/mesh` also exposes `mesh_fec` runtime outcomes. These outcomes include
  source and repair datagrams, protected and wire bytes, and decoded objects.
  They also include repair recovery, late sources, incomplete or expired
  objects, and codec errors. RelaySession ingress reports repair-assisted
  decodes and exact FEC-recovered objects separately. It also reports the number
  of missing source symbols that RaptorQ reconstructed. Warm relays retain at
  most four objects, 2,048 datagrams, and 4 MiB for each child. Promotion replays
  only source datagrams with valid object deadlines.
- `/metrics` exposes Prometheus metrics for topology, telemetry freshness, node
  capacity, edge traffic, errors, stream lag, alerts, and transport settings. It
  also exposes cache-mesh FEC outcomes and per-node LL-HLS latency histograms.
  Scrapes use the same bounded telemetry snapshot as `/api/mesh`.

## Regional LL-HLS caches

A region has distributors, which receive media from the relay DAG, and edges,
which serve readers. The unit that the region replicates, advertises and
assigns is the LL-HLS playlist of a stream with its parts.

### Replication on demand

An edge holds a playlist only while it has readers for it.

- The first request for a playlist subscribes the edge at its distributors.
  The request waits up to 1.5 s for the first parts and is then answered.
- A distributor pushes a playlist to an edge only while the edge holds a
  subscription lease (`--cache-mesh-lease-ms`, default 5,000). The edge renews
  three times in each lease while requests keep arriving.
- A new copy receives a warm-up window, newest part first, after the live
  parts of each tick. `--cache-mesh-warm-parts` sets its length (default: the
  playlist window). `--cache-mesh-warm-kbps` limits its rate for each edge
  (default 20,000). Only the first parent sends it.
- `--cache-mesh-demand-idle-ms` (default 30,000) after the last request the
  edge releases the playlist. The distributors stop pushing it, and the edge
  frees the parts.
- A node has `--playlist-slots` slots (default 16). A relay and a distributor
  hold every stream that passes through them, so this is the number of
  streams of a region. A node whose slots all hold a live stream refuses the
  parts of a new stream and names it in a warning; a stream that has had no
  part for 10 s gives up its slot. An edge holds one playlist less than the
  slots for its readers. It does not subscribe to one more: it answers that
  reader 429 with the other caches, as it does for a reader that it cannot
  admit.
- A playlist that has readers is held by `--playlist-copies` edges (default
  2). The edge that ranks first for the playlist, by a hash of the stream and
  the edge names, takes the standby copy. A reader whose cache fails finds
  the playlist warm at its first alternate.
- A stream that is a rendition of a ladder (`--hls-rendition`) brings the
  other renditions with it: an edge holds the whole ladder while it has a
  reader of one rendition.
- An edge chooses two parents for each playlist with a rendezvous hash of its
  node id, the stream id and the distributor address. Playlists and edges
  spread over the distributors of a region, and a distributor that has been
  silent for two seconds is not chosen.
- `--cache-mesh-replication all` restores the earlier behavior: every
  distributor pushes every playlist to every edge. The `peer` role always
  uses it.

A part carries its own playlist entry: its duration, whether it starts with a
key frame, and when the contributor published it. An edge reads the entry from
each part that arrives, so its playlist has the same parts, independent-part
flags, segment boundaries and program date and time as the playlist of its
distributor.

A part also carries its place in the playlist, when the contributor stamps
it: Media Sequence Number, part index, declared part target and declared
target duration. A stamped stream has the same playlist on every cache of
every region, with the same `EXT-X-MEDIA-SEQUENCE`, `PART-TARGET` and
`EXT-X-TARGETDURATION`. A cache holds a playlist request until its copy is
playable, lists at least seven target durations of segments, keeps a part or
a segment for three target durations after it leaves the playlist, and never
lets the Media Sequence Number go down. A blocking reload (`_HLS_msn`,
`_HLS_part`) is answered 400 when it asks too far ahead and 503 after three
target durations. A stream or a part that does not exist is answered 404 at
once. Each rendition of a ladder reports the others with
`EXT-X-RENDITION-REPORT`, and carries the date of its Media Sequence Number
times the segment duration as `EXT-X-PROGRAM-DATE-TIME`, so that a segment
has one date in every rendition and on every cache.

A node measures the loss of each cache-network peer and reports it. A sender
protects each object by the measured loss of the path. An edge asks one
parent for a missing part, and for that part only.

A 4K part travels over the cache network in symbols of up to 16 kB, which IP
fragments. A node needs `net.ipv4.ipfrag_time=1`,
`net.ipv4.ipfrag_high_thresh=67108864` and `net.ipv4.ipfrag_max_dist=0`, or
2% loss or a few milliseconds of jitter on that network stops 4K. Run a
service with `MALLOC_MMAP_THRESHOLD_=65536`, `MALLOC_TRIM_THRESHOLD_=1048576`
and `MALLOC_ARENA_MAX=2`, or glibc keeps the memory of freed 4K parts.

### Part, segment and window: time, in microseconds

The node's timeline is held in microseconds, so that the smallest parts are
exact: a 2.5 ms Opus part (120 samples at 48 kHz) is 2500 µs, a 48-sample PCM
part 1000 µs, a 12-sample part 250 µs.

- `--part-us` (env `AV_LL_HLS_PART_US`, default 2500) is the nominal part of
  the node. `--part-ms` (env `AV_LL_HLS_PART_MS`) is kept as an alias in whole
  milliseconds; `--part-us` wins when both are given.
- `--segment-ms` (default 1000) and `--window-ms` (default 12000) are the
  nominal segment and the playlist window as lengths of time. The old counts
  `--parts-per-segment` and `--window-parts` still work and win when given.
- `--part-hold-back-ms` (default 0) is a floor for PART-HOLD-BACK, which is
  otherwise three part targets.

A contributor declares each part's duration with the metadata key
`duration-us` (or `duration-samples` and `sample-rate`) and its playlist stamp
with `hls-part-target-us` and `hls-target-duration-us`. A node prefers those
and falls back to the old whole-millisecond keys (`duration-ms`,
`hls-part-target-ms`, `hls-target-duration-ms`). Playlists render PART-TARGET,
PART-HOLD-BACK, EXT-X-PART DURATION and EXTINF as exact decimal seconds with up
to six decimals (`0.0025`, `0.001`, `0.00025`, `1.000`), and the parts of a
segment add up to its EXTINF exactly. Tail responses carry
`x-part-duration-us` and `x-response-duration-us` beside the millisecond
headers.

The windows that were counted in parts are lengths of time: the canonical gap
hold, the edge hole repair grace (three parts, 3 to 15 ms), minimum interval
(ten parts, 5 to 50 ms) and window (500 ms), the exact-part wait ahead limit
(3 s), the stale threshold, the replica lag alarm (more than 30 ms and more than six parts behind, so
that one video frame of difference between two snapshots is not an alarm), the
admission charge
of a reader (one request a part plus two reloads a second), the hop journal
(`--hop-journal-seconds`, default 30, unless `--hop-journal-capacity` is
given) and the per-flow windows of the UDP FEC ingest (250 ms decoding, 1 s
remembered, sized for parts down to 0.25 ms).

The window of a playlist is a length of time. A stream whose parts are longer
covers the same time with fewer parts, and the node keeps only four of those
windows in memory. One node that is sized for 2.5 ms audio parts can therefore
hold 4K video. A stream whose parts are shorter than the nominal part covers
it with more parts. `--min-part-us` (default 250, `AV_LL_HLS_MIN_PART_US`)
sizes the ring of each playlist slot for the shortest part that a node
accepts: the window (at least seven segments) and three target durations after
it, in parts that short, and never less than four windows of nominal parts. At
the defaults that is 60,000 entries per slot (about 7 MB of index per slot,
before media), where four nominal windows were 19,200. A stream of 0.5 ms PCM
then keeps a 12 s playlist and one of 0.25 ms PCM 11 s, where both were cut to
4,800 parts (2.4 s and 1.2 s, under the 3 s HOLD-BACK). `--min-part-us 0`
keeps the old ring; a stream of shorter parts then keeps three target
durations, or what the ring holds. Give a node with sub-millisecond nominal
parts fewer `--playlist-slots` or a shorter `--window-ms`.

`--mesh-max-symbol-size` lets a large part use a multiple of
`--mesh-symbol-size`, so that it is at most about 64 datagrams. A 5 ms audio
part keeps the small symbol. On a 1 vCPU edge that served four 4K readers,
symbols scaled up to 16,000 bytes halved the processor use and reduced reader
latency p99 from 33 ms to 5 ms against fixed 900-byte symbols.

### Limits and admission

Each node declares its limits, and enforces them:

| Flag | Limit |
| --- | --- |
| `--egress-capacity-bps`, `--egress-admission-percent` | Egress. New sessions are admitted up to the admission share (default 85%). |
| `--edge-session-limit` | Playback sessions served at one time. Zero sets no limit. |
| `--egress-request-capacity` | Playback requests a second that the node serves. Default 8,000 for each worker thread. |

A session is admitted against the bit rate of the playlist that it asks for:
the highest rate that the node has measured for that playlist. The rate is
measured over at least four seconds of parts. Until a new copy has that much,
the node uses the highest rate that the caches of its region advertise for the
playlist. The node rejects a new session when the sessions already admitted
leave less than that.
A session is charged the larger of that bit rate and its share of the request
capacity: the egress capacity times its requests a second over the request
capacity. A reader of 5 ms audio parts sends 200 requests a second, and a
node on one vCPU serves about 60 such readers whatever their bit rate.
The HTTP server runs on its own runtime at lower priority
(`--http-worker-threads`), so that requests do not hold back the cache
network of the node.

This acts on the first request and does not wait for the measured egress to
rise. Measured egress above the admission share for three seconds also stops
admission, as before. A rejected request receives HTTP 429 with the other
caches of the region that can take it.

### Entry point

Every distributor and edge of a region is an entry point for its readers.
The answer is a pure function of what the caches of the region advertise and
of the session identifier, so entry points agree without shared state. They
agree once they have seen the same advertisements, which takes one telemetry
interval.

Each cache advertises, in its telemetry snapshot, the playlists that it holds
with the newest part and the reader count of each, its load in thousandths of
its admission limit, and whether it drains.

| Request | Answer |
| --- | --- |
| `GET /live/<stream>/master.m3u8?sid=<session>` | Multivariant Playlist. The assigned cache is the first variant. The next caches are the failover order: caches that hold the playlist, then the edges in the order in which they take its standby copy. Each cache is one Content Steering pathway. With `--failover-entry NAME=URL` the last pathway is the entry point of a neighbouring region, which redirects the reader to the cache that it assigns (`assign=1`). With `--hls-rendition`, every rendition of the ladder is listed for every pathway. |
| `GET /live/<stream>/steering.json?sid=<session>` | Content Steering manifest. The player sends `_HLS_pathway`, and the list starts with that cache while it is healthy. |
| `GET /api/assignment?stream=<stream>&sid=<session>` | The assignment with the reason for each cache, and the state of every cache of the region. |

The session comes from the CMCD `sid`, or from the `sid` query parameter.

The rules, in order:

1. `cache=<node id>` pins the reader to that cache. The answer names only that
   cache, whatever its load. A cache of another region is not found.
2. A reader that already uses a cache keeps it while the cache is healthy and
   does not drain. The entry point also remembers the cache that it assigned
   to a session for two minutes.
3. A new reader goes to a cache that holds the playlist and is below the
   spread target (`--assignment-spread-percent`, default 60).
4. When every holder is above the spread target, the reader goes to a cache
   without the playlist. That cache subscribes: a copy is added when demand
   arrives.
5. When every cache is above the spread target, the reader goes to any cache
   that still admits sessions.

Within a rule the choice is a rendezvous hash of the session, weighted by free
capacity. A cache with a stale advertisement, a draining cache and a full
cache are not assigned. The age of an advertisement is the time since this
node received a new one: the clocks of two nodes are not compared, and a node
whose clock is seconds wrong assigns and is assigned like any other.

The relay lanes are different. A relay object carries its deadline as a time
of day, `--relay-deadline-ms` after its publication on the clock of the
contributor, and each relay and distributor compares it with its own clock.
A node whose clock is more than the deadline ahead of the contributor drops
every object. Keep the clocks of contributors, relays and distributors within
a fraction of a second of each other. A new reader is also not assigned to a cache that has
less room than the bit rate of the playlist: a cache can have room for an
audio reader and not for a 4K reader. `--assignment-alternates` (default 2)
sets the number of caches after the first.

### Drain and failure

The nodes of the cache network say hello every 100 ms. An edge that has heard
no parent for 400 ms has lost its source. It answers playlist and part
requests with 503 and the other caches, and does not hold a request until the
reader gives up. It still serves the parts that it holds.

`POST /api/control/drain-node` with `{"node_id": "<node>"}` drains a cache, and
`/api/control/resume-node` ends the drain. A draining cache:

- advertises that it drains, so entry points stop assigning it and steer its
  readers to other caches;
- answers each playlist reload of an admitted session with HTTP 307 to the
  same request at another cache, and still serves the parts that the reader
  was told about;
- rejects a new session with HTTP 429 and the other caches.

When a cache fails, a reader uses the next cache of its playlist. Caches of a
region name parts alike, so the reader continues at the next part.

`needletail-reader` is a reader that follows these rules. It reads through an
entry point, records which cache served each part and every move, and reports
parts that arrived later than a player buffer allows:

```sh
cargo run --release --bin needletail-reader -- \
  --entry https://10.77.1.11:19444 --stream 1 --session viewer-1 \
  --tls-ca ca.crt --server-name mesh.needletail.test \
  --duration-seconds 30 --steering
```

Add `--cache <node id>` to pin the reader, and `--readers N` for N sessions.

### Known limits

- Caches number the segments of a video playlist alike only when the
  key-frame interval is `--parts-per-segment` parts. With another interval a
  cache that joined later uses other segment numbers. Part names, segment
  boundaries and the program date and time still agree. The contributor
  should stamp the segment number on each key-frame part.
- A Content Steering manifest can only order the pathways that the
  Multivariant Playlist named. A cache that starts later is used by sessions
  that start later.
- Warming a 4K copy takes processor time from a 1 vCPU edge. At 50 Mbit/s the
  edge stopped serving its other readers for about a second. The default
  warm-up rate is 20 Mbit/s for that reason.

## Local two-region prototype

Run the UK node:

```bash
cargo run -- \
  --region uk \
  --node-id uk-1 \
  --mesh-bind 127.0.0.1:9101 \
  --peer 127.0.0.1:9201 \
  --http-port 9444 \
  --playback-base-url https://127.0.0.1:9444/live \
  --fec-bind 127.0.0.1:12001 \
  --media-fec-bind 127.0.0.1:12101 \
  --telemetry-bind 127.0.0.1:7300 \
  --provision-command 'echo provision node=$AV_MESH_PROVISION_NODE_ID region=$AV_MESH_PROVISION_REGION'
```

For private-subnet discovery on Linode VLANs or any 10.x subnet, enable the
feature. Bind mesh UDP to an address that the subnet can reach:

```bash
cargo run --features private-subnet-discovery -- \
  --mesh-bind 0.0.0.0:9101 \
  --private-subnet-discovery \
  --private-discovery-broadcast-port 12345 \
  --private-discovery-mesh-port 9101
```

`--peer` lists and authorizes peers; a node that no peer lists is refused by
it. Private discovery adds and authorizes peers at runtime from UDP broadcast
announcements, and mesh `HELLO` frames gossip the addresses of authorized
peers. Telemetry fills in the observable node topology for the operator UI.

For Linode-backed provisioning and private-subnet discovery together:

```bash
cargo run --features linode-private-discovery -- \
  --region uk \
  --mesh-bind 0.0.0.0:9101 \
  --private-subnet-discovery \
  --linode-provision \
  --linode-image-id linode/arch \
  --linode-instance-type g6-dedicated-2 \
  --linode-domain-id "$LINODE_DOMAIN_ID" \
  --linode-vlan-tag av-mesh \
  --linode-region-map uk=gb-lon \
  --linode-region-map us=us-east \
  --provision-command "$(pwd)/scripts/bootstrap-linode-node.sh"
```

The Linode provisioner reads API credentials from `LINODE_API_TOKEN` and
`LINODE_PUB_KEY` by default. If a `--provision-command` is also configured, it
runs after a successful Linode API provision and receives
`AV_MESH_LINODE_INSTANCE_ID`, `AV_MESH_LINODE_PUBLIC_IPV4`,
`AV_MESH_LINODE_PRIVATE_IPAM`, `AV_MESH_LINODE_DNS_NAME`, and
`AV_MESH_LINODE_VLAN_LABEL`.

`scripts/bootstrap-linode-node.sh` waits for SSH and syncs the local Wavey
workspace required by the path dependencies. It builds `av-mesh` on the node
with private-subnet discovery and installs a systemd service. It reuses or
generates shared local TLS material for TCP changes telemetry. Run it with
`AV_MESH_BOOTSTRAP_DRY_RUN=1` to inspect the remote actions without connecting.

Run the US node:

```bash
cargo run -- \
  --region us \
  --node-id us-1 \
  --mesh-bind 127.0.0.1:9201 \
  --peer 127.0.0.1:9101 \
  --http-port 9445 \
  --fec-bind 127.0.0.1:12002 \
  --media-fec-bind 127.0.0.1:12102 \
  --telemetry-bind 127.0.0.1:7301 \
  --telemetry-peer 127.0.0.1:7300
```

To qualify the FEC snapshot lane locally, make the UK process the collector by
adding `--telemetry-fec-bind 127.0.0.1:7350`, then add this to the US process:

```bash
--telemetry-fec-target 127.0.0.1:7350
```

The FEC lane and TCP changes lane can run together during rollout. Snapshot
collection and serialization remain on one 5-second producer. A full TCP queue
or UDP socket drops telemetry work instead of applying backpressure. Add
`--telemetry-snapshots-fec-only` on a sending node after comparison. This stops
TCP snapshot publication but leaves the TLS/TCP channel available for `AVMC`
control commands.

Publish MPEG-TS bytes over UDP-FEC into the UK mesh byte socket:

```bash
ffmpeg -re -f lavfi -i testsrc=size=1280x720:rate=30 \
  -f lavfi -i sine=frequency=1000:sample_rate=48000 \
  -c:v libx264 -preset veryfast -tune zerolatency \
  -c:a aac -f mpegts - | \
  cargo run --manifest-path ../av-contrib/Cargo.toml --bin udp-fec-send -- 127.0.0.1:12001
```

Or run a contributor frontend for HTTP/RIST uploads and point it at the UK mesh
FEC sockets:

```bash
cargo run --manifest-path ../av-contrib/Cargo.toml --bin av-contrib -- \
  --http-port 9443 \
  --mesh-fec-target 127.0.0.1:12001 \
  --mesh-media-fec-target 127.0.0.1:12101 \
  --rist-bind 127.0.0.1:7000
```

Then publish over RIST with a RIST-capable sender such as OBS:

- URL: `rist://127.0.0.1:7000`
- Profile: `main`
- Flow ID: `0x72737401`

Or with the included stdin RIST sender:

```bash
ffmpeg -re -f lavfi -i testsrc=size=1280x720:rate=30 \
  -f lavfi -i sine=frequency=1000:sample_rate=48000 \
  -c:v libx264 -preset veryfast -tune zerolatency \
  -c:a aac -f mpegts - | \
  cargo run --manifest-path ../av-contrib/Cargo.toml --bin rist-send -- 127.0.0.1:7000
```

Or publish MPEG-TS bytes over HTTP to the contributor frontend:

```bash
ffmpeg -re -f lavfi -i testsrc=size=1280x720:rate=30 \
  -f lavfi -i sine=frequency=1000:sample_rate=48000 \
  -c:v libx264 -preset veryfast -tune zerolatency \
  -c:a aac -f mpegts - | \
  curl -k -X POST --data-binary @- https://127.0.0.1:9443/ingest
```

Or publish a non-TS media access unit through the contributor frontend. The
contributor wraps the access unit for the media UDP-FEC socket. The mesh stores
the `raptorq-datagram-fec` media header followed by the access-unit payload, so
the same stream can replicate over cache mesh on demand:

```bash
printf 'h264-access-unit-bytes' | \
  curl -k -X POST --data-binary @- \
  'https://127.0.0.1:9443/media/access-unit?stream_id=55&sequence=0&codec=h264&pts_ms=0&duration_ms=33&keyframe=true'

curl -k https://127.0.0.1:9444/media/55/unit/0 --output unit.avmau
```

Or publish the same kind of non-TS access unit over the RaptorQ media/FEC
datagram path:

```bash
printf 'h264-access-unit-bytes' | \
  cargo run --manifest-path ../av-contrib/Cargo.toml --bin media-fec-send -- \
    --stream-id 55 \
    --sequence 1 \
    --codec h264 \
    --pts-ms 33 \
    --duration-ms 33 \
    --keyframe \
    127.0.0.1:12101
```

Then read either region:

- UK default master playlist: `https://127.0.0.1:9444/live/master.m3u8`
- UK stream-specific master playlist for playlist/stream id 1:
  `https://127.0.0.1:9444/live/1/master.m3u8`
- UK media playlist for playlist/stream id 1:
  `https://127.0.0.1:9444/live/1/stream.m3u8`
- UK LLHLS tail for playlist/stream id 1:
  `https://127.0.0.1:9444/live/1/tail?mode=part`
- UK mesh UI: `https://127.0.0.1:9444/mesh`
- UK player: `https://127.0.0.1:9444/1`
- US default master playlist: `https://127.0.0.1:9445/live/master.m3u8`
- US stream-specific master playlist for playlist/stream id 1:
  `https://127.0.0.1:9445/live/1/master.m3u8`
- Health: `https://127.0.0.1:9444/up`
- Stats: `https://127.0.0.1:9444/api/stats`
- Mesh snapshot: `https://127.0.0.1:9444/api/mesh`
- Mesh event stream: `https://127.0.0.1:9444/api/mesh/events`
- Edge WebSocket: opt in with `--edge-websocket`, then use
  `wss://127.0.0.1:9444/ws/mesh`.
- Edge WebTransport: opt in with `--edge-webtransport`. Media datagrams can be
  raw RQD2 or `raptorq-fec-transport` stream-prefixed RQD2.
- Edge HTTP/3: opt in with `--edge-http3` for HLS and other HTTP routes.
- Mesh/control raw TCP: opt in with `--raw-tcp-port <port>`. Each request and
  response is framed as `[u32_be length][payload]`. Payloads can be JSON mesh
  protocol requests or serialized media access units. Add `--raw-tcp-tls` to
  wrap the raw TCP listener with the same TLS material.
- Control messages: `POST /api/control/provision-node`,
  `POST /api/control/close-node`, and `POST /api/control/warm-stream` originate
  commands locally. Nodes with a telemetry publisher forward those commands as
  `AVMC` frames over TCP changes. Telemetry peers ingest matching `AVMC` frames
  and execute them by region or node id.

For `av-llhls`, pass the selected node's `playback_base_url` as `baseUrl` and
the decimal-string playlist/stream id as `streamId`. The blocking tail route is
`/live/<stream_id>/tail?after=<sequence>`. It waits on the exact next cache
commit without a polling sleep. A bounded wait can return `204` when the stream
has not arrived. That request also creates mesh demand.

The cache and replication unit remains the part (`--part-us`, or
`--part-ms`). Set `--response-ms` or `AV_LL_HLS_RESPONSE_MS` to make
the tail combine consecutive units by default. For example, 5 ms cache units
and `AV_LL_HLS_RESPONSE_MS=200` return 40 ordered units per blocking response.
Controlled clients can override the service default with `parts=<count>` for
an A/B test. Counts are bounded to 200 and to the configured retained cache
capacity. Startup rejects a service default that cannot fit.

The response includes
`x-sequence-start`, `x-sequence-end`, `x-part-count`,
`x-part-duration-ms`, and `x-response-duration-ms`. `x-sequence` is the final
sequence and is the cursor for the next request. The body is the byte-exact
concatenation of the cached units, so the selected bytestream must be
self-delimiting when more than one unit is returned.

Synchronized clients can instead request
`/live/tail-bundle?streams=1,2,3,4,5,6,7,8&from=<sequence>&parts=1`.
The bounded `NTB1` response carries the exact requested sequence range for
every stream or returns no partial bundle. The implementation resolves one
cache generation for each range and uses exact stream and sequence waiters. It
serves prevalidated `Bytes` slices from an indexed canonical slot. It retains
the complete canonical envelope for conflict and replication checks.

Per-track
waits run sequentially under one shared absolute deadline. Every registration
rechecks the cache, so arbitrary track arrival order cannot create a lost
wakeup or extend the request budget.

RelaySession recovery now carries the exact FEC-reconstructed envelope beside
the already bounded, payload-hash-verified `MediaObject`. The cache can commit
that pair directly instead of encoding it twice and decoding/hashing it again.
This does not bypass canonical parsing, announcement-key rebinding, payload
integrity, replay checks, or immutable cache conflict checks. A playback leaf
with no downstream relay or audio subscriber also discards AEP1 traffic after
the magic check. Forwarding relays and active subscribers retain full
validation.

The matched private-GCP profile and its strict non-pass are recorded in
[`Needletail's 19 July tail-bundle report`](../needletail/docs/real-world-tests/2026-07-19-opus-h3-tail-bundle.md).
The latest retained run delivered 2,304,000/2,304,000 parts and reduced edge
host CPU to 34.765%. However, 9 of 288,000 bundles exceeded 20 ms. Treat this
result as an optimization result, not an endurance or production-sizing claim.

The server uses the local TLS material from `av-service`. Clients will need to
trust that cert or use an insecure local test client.

## Realtime performance gate

With a local or deployed contributor-plus-mesh stack already running, collect
repeatable client and service latency measurements with:

```sh
make realtime-benchmark
```

The benchmark sends raw contributor payloads and reads each configured mesh
playlist at configurable concurrency. It prefers persistent HTTP/2 sessions
through `h2load`. It uses parallel curl processes as a fallback. It reports
client p50, p95, p99, mean, maximum, and effective request rate. Duration mode
(`DURATION_SECONDS`) sustains load instead of stopping at a request count.

`PROPAGATION_PROBES` posts unique canaries. It measures when each edge can fetch
the exact bytes. Before-and-after Prometheus snapshots give service histogram
count and p95 changes. Contributor results attribute interval p95 to bounded
`encode_wait`, `encode`, `send`, and `telemetry` stages. The terminal and
`RESULT_JSON` show these results, which identify the hot path of a forwarding
regression. `RESULT_JSON` stores machine-readable evidence.

Override topology and load through `CONTRIB_URL`, comma-separated `MESH_URLS`,
`CONCURRENCY`, `H2_STREAMS_PER_CLIENT`, `PAYLOAD_BYTES`, and `LOAD_CLIENT`. Set
`PARALLEL_ENDPOINTS=1` to load the contributor and each edge at the same time.
`CONTRIB_METRICS_URL` and `MESH_METRICS_URLS` can select private monitoring
endpoints for service histogram scrapes. Client load can continue to use public
origins.

Budgets are explicit and opt-in so a laptop result is not presented as a global
SLO. For example:

```sh
INGEST_P95_BUDGET_MS=15 PLAYLIST_P95_BUDGET_MS=10 \
  SAMPLES=1000 CONCURRENCY=32 make realtime-benchmark
```

Any unexpected HTTP status, missing metrics surface, or p95 budget violation
fails the command.

For the repeatable two-region qualification, including real packet impairment:

```sh
make realtime-qualification
```

This runs baseline and impaired phases against the same release stack. The mesh
profile applies 35±5 ms one-way delay with 1% loss. The contributor-FEC profile
applies 10±2 ms delay with 1% loss. Both profiles use the unprivileged
`udp-netem` binary.

The test verifies that both links carried and dropped packets. It rejects
emulator overflow and send errors. It checks client and service p95 budgets. The
impaired phase must recover source symbols without FEC decode errors. The test
writes qualification artifacts under `target/realtime-qualification/`.

Default gates are 15 ms contributor ingest p95 and 5 ms playlist p95. They also
include 1 ms edge-handler p95 and 200 ms propagation p95. The impaired-to-baseline
p95 ratio must not exceed 3. You can override all profile and latency budgets
with environment variables.

For an authorized deployed canary, run repeated simultaneous windows and
preserve round-level plus whole-soak evidence with:

```sh
CONTRIB_URL=https://contrib-canary.example \
MESH_URLS=https://uk-canary.example,https://us-canary.example \
SOAK_SECONDS=3600 ROUND_SECONDS=60 \
  make realtime-soak
```

The soak defaults to verified TLS, 8 HTTP/2 connections × 4 streams per
endpoint, exact-byte propagation probes, and the provisional local latency
gates. It fails on any bad round or counter reset. It also fails on new pipeline
errors, MPEG-TS continuity errors, or expired FEC objects. An explicit limit can
override the corresponding failure.

Each run writes raw metric snapshots, per-round
logs/JSON, counter deltas, cross-round percentiles, and `soak.json` under
`target/realtime-soak/`. Use a dedicated canary stream and explicitly scoped
hosts. The script never deploys or changes servers.

## Persistent observability

`observability/` contains a runnable Prometheus, Alertmanager, and Grafana
bundle. It stores the metrics that `av-contrib` and `av-mesh` expose. It records
forwarding-stage and mesh-handler p95 values. It charts FEC recovery and wire
overhead. It evaluates bounded-label alerts and gives diagnosis guidance.

```sh
make observability-check
docker compose -f observability/compose.yml up -d
```

Grafana is served at `http://127.0.0.1:3000/d/wavey-realtime`, Prometheus at
`http://127.0.0.1:9090`, and Alertmanager at `http://127.0.0.1:9093`. The local
scrape configuration trusts the development certificates insecurely. Deployed
scrapers must use the deployment CA. Alert thresholds are labeled
`slo: provisional` until a hardware-, geography-, bitrate-, and load-qualified
regional soak establishes production SLOs. See `observability/README.md` for
deployment and notification-routing notes.

## Needletail Operations

The product UI lives in `../needletail/mission-control`. Its Leptos/WASM app
consumes `av-mesh` `/api/mesh` and `av-contrib` `/api/status` using bounded,
Serde-default snapshot models.

```bash
make mission-control-check
make mission-control-build
make mission-control-serve
```

By default it points at the local stack endpoints:
`https://local.infidelity.io:19444/api/mesh` and
`https://local.infidelity.io:19443/api/status`.

For local live-ingest testing with both playback edges and the contributor ingress under
one Rust supervisor, use Needletail:

```bash
make local-stack
```

The supervisor builds release `av-mesh`, release `../av-contrib`, and
Needletail Operations. It passes the product assets to each playback edge with
`NEEDLETAIL_MISSION_CONTROL_DIST`. It uses the Infidelity wildcard TLS material from
`../tls/local.infidelity.io`. It starts UK and US mesh nodes and one `av-contrib`
ingress. It prefixes each child process output line with its source.

By default, it uses stream ID `1`, UK egress
`https://local.infidelity.io:19444/live/1/master.m3u8`, US egress
`https://local.infidelity.io:19445/live/1/master.m3u8`, and Operations at
`/mesh` on both ports. Any compatible sender can publish SRT to
`srt://local.infidelity.io:27001?mode=caller` or RIST to
`local.infidelity.io:27000` with main profile and flow id `0x11223344`. RTMP
compatibility remains available at `rtmp://local.infidelity.io:19350/live` with
stream key `live-local`. The
supervisor defaults the LL-HLS part target to 50 ms, accepts
`AV_LL_HLS_PART_MS` or `--part-ms` overrides, and shells out to `curl` for local
health checks.

Useful overrides:

```bash
PART_MS=67 \
RUST_LOG=av_mesh=trace,av_contrib=trace,rtmp_ingress=debug \
  STACK_ARGS="--rtmp-bind 127.0.0.1:19351 --srt-bind 127.0.0.1:27011" \
  make local-stack STREAM_ID=4294967351 HOST=local.infidelity.io
```

Use `--cert` and `--key` to point at alternate PEM files. The default hostname
must resolve to loopback. On this machine `local.infidelity.io` resolves to
`127.0.0.1` and `::1`.

Use `--mission-control-dist /path/to/dist` to reuse specific product assets.
Use `--no-mission-control-build` with an existing build. `/mesh` returns concise
setup guidance while the asset path is being prepared. `--no-build` reuses the
component release binaries. Run `make help` for direct playback-edge and Mission
Control tasks.

## Local k3d deployment

Use k3d for the local orchestration smoke path. It runs k3s nodes in Docker,
which keeps the test close to edge Kubernetes while still being disposable on a
developer machine.

Prerequisites:

```bash
brew install k3d kubectl
# Docker Desktop, Colima, or another Docker-compatible runtime must be running.
```

Build the local image, create a two-node k3d cluster, deploy UK/US mesh nodes,
and start port-forwards:

```bash
make k3d-up
```

The smoke script builds `deploy/k3d/Dockerfile` and imports `av-mesh:local` into
the cluster. It generates a short-lived TLS secret and applies
`deploy/k3d/av-mesh.yaml`. It waits for both deployments. It then checks `/up`
and `/api/mesh` through local port-forwards.

Useful follow-up commands:

```bash
make k3d-check
kubectl -n av-mesh get pods,svc
make k3d-down
```

The services already use `tracing_subscriber` with `RUST_LOG` env filters. The
current detailed logs are mostly `info!` and `debug!`. Setting `trace` is
accepted, but only code paths with `trace!` calls will emit extra trace-level
events. The next refactor should provide a same-process Tokio harness. Expose
library `run(config, shutdown)` entry points from `av-mesh` and `av-contrib`.
Then, make this supervisor call those tasks directly instead of supervising
child binaries.

For a quick automated check, run:

```bash
scripts/two-region-smoke.sh
```

The smoke script builds the binaries and generates short-lived local TLS
material for `tcp-changes`. It starts UK and US nodes and a UK `av-contrib`
frontend on local high ports. It configures the RaptorQ cache mesh. It sends
distinct HTTP, UDP-FEC, and RIST contributor payloads into the UK node. Several
concurrent clients then read the exact HLS parts from both nodes. Finally, the
script sends a UK warm-stream command to the US node through the `AVMT`/`AVMC`
TCP changes path.

## Current scope

This is not the final multi-protocol edge deployment yet. The current milestone
proves the shared-cache behavior needed by the requested mesh:

1. A node can discover configured peers with UDP-FEC `HELLO` frames, gossip
   those peer addresses through the mesh (a gossiped peer joins only if it is
   authorized), and with the optional private-subnet discovery feature it can
   add and authorize 10.x subnet peers discovered by UDP broadcast.
2. A node can ingest opaque stream bytes from UDP-FEC or a contributor frontend
   such as `av-contrib`, then write media parts to a `playlists::ChunkCache`.
3. Peers replicate those slots over the shared Wavey RaptorQ-FEC datagram
   protocol, then serve them as HLS parts.
4. Region and continent identity are explicit, starting with `uk` and `us`.
5. The first replication planner tests local global distributions, demand
   signals, storage capacity, and anti-affinity so close nodes are not selected
   as redundant mirrors when better placements exist.
6. Playlist demand and warm-stream controls broadcast replica requests over the
   mesh transport, and peers with the requested stream send cached slots back to
   the requester.
7. The telemetry/UI path exposes local snapshots through HTTPS and can publish
   them through either the compatibility TCP changes feed or the bounded
   RaptorQ UDP lane. Both feed one central aggregate
   node/connection/capacity/edge-service view.
8. The runtime planner exposes planned replicas through `/api/mesh` and asks for
   the stream when the local node is selected as a baseline replica.
9. UI/API/raw TCP controls publish `AVMC` command frames over TCP changes when a
   telemetry feed is available. Nodes apply warm-stream commands for their
   region/node id and mark themselves draining on matching close-node commands.

Next, harden the bootstrap image path. Remove the remaining contributor-ingest
smoke paths from `av-mesh` after `av-contrib` owns those fixtures end to end.

## License

av-mesh is licensed under the [Business Source License 1.1](LICENSE) (free for non-production, evaluation, testing, benchmarking, and security auditing; production use requires a Wavey AI Commercial License or Needletail Cloud; converts to Apache-2.0 on 2030-12-07).
