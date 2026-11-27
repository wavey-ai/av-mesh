//! rm/latepromote bench, in process: the four-region lab's two chains
//! (cmpd9) at 247 Mbit/s of 4K-like parts, with a way to slow one first-hop
//! forwarder's egress.
//!
//! ```text
//!            ┌─ F1a ─(egress A: full)──▶ Ra ─(lease primary: full)───┐
//! source ────┤      ╲(egress A: repair)                              ├─▶ edge ─▶ viewer
//!            └─ F1b ─(egress B: full)──▶ Rb ─(lease secondary: repair)┘
//!                   ╲(egress B: repair)──▶ Ra
//! ```
//!
//! The source sends each part (sources, and repair of 5 % of K) to both
//! first-hop forwarders. F1a sends Ra the stream's sources and Rb its
//! repair; F1b the other way round (the deploy's `source` and `repair`
//! lanes, part repair off; LP_FULL_LANE=all for a full lane with repair). Each first-hop forwarder's egress (both its
//! lanes) goes through one shaper: unlimited, or for a dip a token bucket
//! at a share of the egress's own offered rate (the last 2 s), with a 200 ms
//! keep (send-defer's) past which a queued datagram is dropped, as the
//! London NIC dips did (10-60 % less, then expiry). Ra and Rb feed the edge
//! as lease parents (Ra its primary, Rb repair only, warm), each with its
//! lease failover listener; the edge runs the failover controller as the
//! deploy renders it (silence 100 ms, recovery 500 ms, heartbeat 25 ms,
//! lease 300 ms) and forwards to a viewer node. The edge's and the regional
//! forwarders' lease sockets are at addresses of their own (127.0.0.2,
//! 127.0.0.1, 127.0.0.3), as on a VLAN.
//!
//! Scored as the lab scores a viewer: each part's time from the source's
//! first datagram to the viewer's decode, against the viewer's median: none
//! more than 250 ms late, no gap over 500 ms, none missing.
//!
//! `LP_CASES=dip50,alt,stop3,both,pause LP_MODES=off,on LP_OUT=dir cargo
//! test --release late_primary_chain_bench -- --ignored --nocapture
//! --test-threads 1`. LP_MODE off is the build before (no late rule, the
//! lease children's 3 MB warm ring).

use super::fast_lease::{bind_edge_class_ports, edge_dispatch, loopback};
use super::part_repair_chain::{chain_node, frame_sizes, Link};
use super::*;
use fast_plane::lease::{LeaseChildConfig, LeaseChildren};
use fast_plane::part_repair::PartRepairConfig;
use media_object::{ClockConfidence, ClockTimestamp, StageTimestamp};
use playlists::mesh::ServedSubscription;
use socket2::SockRef;
use std::os::fd::AsRawFd;

const OFFSET: u16 = 1_000;
const SYMBOL: u16 = 1_264;
const FPS: u64 = 24;
const STREAM: u64 = 1;
/// The audio stream beside, and its part interval.
const AUDIO_STREAM: u64 = 4_001;
const AUDIO_PART_US: u64 = 20_000;
const PART_US: u64 = 1_000_000 / FPS;
/// The source sends each part in one burst at this speed, to each parent.
const SOURCE_BITS_PER_SECOND: u64 = 550_000_000;
/// A datagram queued at a slowed egress longer than this is dropped.
const KEEP: Duration = Duration::from_millis(200);
/// A part's deadline: its publication plus this (the contributor's budget).
const BUDGET_US: u64 = 3_000_000;

// ------------------------------------------------------------------ egress

/// When an egress is slowed: from `from_ms` to `to_ms` of the run, to
/// `share` of its offered rate (0: stopped).
#[derive(Debug, Clone, Copy)]
pub(super) struct Dip {
    pub(super) from_ms: u64,
    pub(super) to_ms: u64,
    pub(super) share: f64,
}

#[derive(Debug, Default)]
pub(super) struct EgressStats {
    pub(super) offered: AtomicU64,
    pub(super) offered_bytes: AtomicU64,
    pub(super) expired: AtomicU64,
    pub(super) max_queue_us: AtomicU64,
}

/// One first-hop forwarder's egress: a lane per child (its compiled
/// forward's target), all through one shaper.
pub(super) struct Egress {
    ups: Vec<(std::net::UdpSocket, std::net::UdpSocket)>,
    downs: Vec<std::net::UdpSocket>,
    pub(super) stats: Arc<EgressStats>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

fn class_pair(ip: Ipv4Addr) -> (std::net::UdpSocket, std::net::UdpSocket) {
    for _ in 0..64 {
        let audio = std::net::UdpSocket::bind((ip, 0)).unwrap();
        let Some(port) = audio.local_addr().unwrap().port().checked_add(OFFSET) else {
            continue;
        };
        if let Ok(video) = std::net::UdpSocket::bind((ip, port)) {
            return (audio, video);
        }
    }
    panic!("no free port pair");
}

impl Egress {
    pub(super) fn bind(lanes: usize) -> Self {
        let ups: Vec<_> = (0..lanes).map(|_| class_pair(Ipv4Addr::LOCALHOST)).collect();
        let downs: Vec<_> = (0..lanes)
            .map(|_| std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap())
            .collect();
        for socket in ups.iter().flat_map(|(audio, video)| [audio, video]).chain(&downs) {
            socket.set_nonblocking(true).unwrap();
            let _ = SockRef::from(socket).set_recv_buffer_size(64 << 20);
            let _ = SockRef::from(socket).set_send_buffer_size(64 << 20);
        }
        Self {
            ups,
            downs,
            stats: Arc::new(EgressStats::default()),
            stop: Arc::new(AtomicBool::new(false)),
            thread: None,
        }
    }

    /// Where the forwarder sends lane `lane` (its child target).
    pub(super) fn target(&self, lane: usize) -> SocketAddr {
        self.ups[lane].0.local_addr().unwrap()
    }

    /// The child's parent on lane `lane`.
    pub(super) fn parent(&self, lane: usize) -> SocketAddr {
        self.downs[lane].local_addr().unwrap()
    }

    /// Carry each lane to its child's (audio, video) sockets.
    pub(super) fn start(&mut self, children: Vec<(SocketAddr, SocketAddr)>, dips: Vec<Dip>, start: Instant) {
        let ups: Vec<_> = self
            .ups
            .iter()
            .map(|(audio, video)| (audio.try_clone().unwrap(), video.try_clone().unwrap()))
            .collect();
        let downs: Vec<_> = self.downs.iter().map(|down| down.try_clone().unwrap()).collect();
        let stats = Arc::clone(&self.stats);
        let stop = Arc::clone(&self.stop);
        self.thread = Some(
            std::thread::Builder::new()
                .name("lp-egress".into())
                .spawn(move || run_egress(&ups, &downs, &children, &dips, start, &stats, &stop))
                .unwrap(),
        );
    }

    pub(super) fn stop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            thread.join().unwrap();
        }
    }
}

/// How a dip shapes an egress: `netem` (the lab's `tc netem rate`, with
/// its queue of a quarter second at the rate: arrivals past it are
/// dropped), or `keep` (send-defer's 200 ms keep: the oldest is dropped).
/// LP_EGRESS (netem by default).
fn egress_netem() -> bool {
    std::env::var("LP_EGRESS").as_deref() != Ok("keep")
}

/// The one-way delay of a first-hop (long-haul) link, LP_DELAY_MS (the
/// lab's London-New York 34 ms by default).
fn first_hop_delay() -> Duration {
    Duration::from_millis(std::env::var("LP_DELAY_MS").ok().and_then(|v| v.parse().ok()).unwrap_or(34))
}

#[allow(clippy::too_many_arguments)]
fn run_egress(
    ups: &[(std::net::UdpSocket, std::net::UdpSocket)],
    downs: &[std::net::UdpSocket],
    children: &[(SocketAddr, SocketAddr)],
    dips: &[Dip],
    start: Instant,
    stats: &EgressStats,
    stop: &AtomicBool,
) {
    let netem = egress_netem();
    let delay = first_hop_delay();
    // (queued at, lane, audio, bytes): the shaper's queue, then the link.
    let mut queue: VecDeque<(Instant, usize, bool, Vec<u8>)> = VecDeque::new();
    let mut queued_bytes = 0_usize;
    let mut link: VecDeque<(Instant, usize, bool, Vec<u8>)> = VecDeque::new();
    let mut spare: Vec<Vec<u8>> = Vec::new();
    let mut buf = vec![0_u8; 65_536];
    // Offered bytes per 100 ms over the last 2 s: the rate a dip shares.
    let mut offered: VecDeque<u64> = VecDeque::from(vec![0; 20]);
    let mut slot_at = Instant::now();
    let mut tokens = 0.0_f64;
    let mut last = Instant::now();
    let mut dip_rate: Option<f64> = None;
    let fds: Vec<i32> = ups
        .iter()
        .flat_map(|(audio, video)| [audio.as_raw_fd(), video.as_raw_fd()])
        .collect();
    while !stop.load(Ordering::Relaxed) {
        let now = Instant::now();
        let at_ms = now.saturating_duration_since(start).as_millis() as u64;
        let dip = dips
            .iter()
            .find(|dip| (dip.from_ms..dip.to_ms).contains(&at_ms));
        // The share of the rate offered before the dip, fixed at its start.
        let rate = match dip {
            Some(dip) => Some(*dip_rate.get_or_insert_with(|| {
                let bytes: u64 = offered.iter().take(19).sum();
                bytes as f64 / 1.9 * dip.share
            })),
            None => {
                dip_rate = None;
                None
            }
        };
        let limit_bytes = rate.map_or(usize::MAX, |rate| ((rate * 0.25) as usize).max(30_000));
        for (lane, (audio, video)) in ups.iter().enumerate() {
            for (socket, is_audio) in [(audio, true), (video, false)] {
                for _ in 0..1_024 {
                    let Ok((len, _)) = socket.recv_from(&mut buf) else {
                        break;
                    };
                    stats.offered.fetch_add(1, Ordering::Relaxed);
                    stats.offered_bytes.fetch_add(len as u64, Ordering::Relaxed);
                    *offered.back_mut().unwrap() += len as u64;
                    if netem && queued_bytes + len > limit_bytes {
                        // netem's queue is full: the arrival is dropped.
                        stats.expired.fetch_add(1, Ordering::Relaxed);
                        continue;
                    }
                    let mut datagram = spare.pop().unwrap_or_default();
                    datagram.clear();
                    datagram.extend_from_slice(&buf[..len]);
                    queued_bytes += len;
                    queue.push_back((now, lane, is_audio, datagram));
                }
            }
        }
        while now.duration_since(slot_at) >= Duration::from_millis(100) {
            slot_at += Duration::from_millis(100);
            offered.pop_front();
            offered.push_back(0);
        }
        let elapsed = now.duration_since(last).as_secs_f64();
        last = now;
        match rate {
            None => tokens = f64::INFINITY,
            Some(rate) => {
                if tokens.is_infinite() {
                    tokens = 0.0;
                }
                // A bucket of 64 kB: the shaped egress sends smoothly.
                tokens = (tokens + rate * elapsed).min(65_536.0);
            }
        }
        while let Some((queued, _, _, datagram)) = queue.front() {
            let waited = now.saturating_duration_since(*queued);
            if !netem && waited > KEEP {
                stats.expired.fetch_add(1, Ordering::Relaxed);
                let (_, _, _, datagram) = queue.pop_front().unwrap();
                queued_bytes -= datagram.len();
                spare.push(datagram);
                continue;
            }
            if tokens < datagram.len() as f64 {
                break;
            }
            tokens -= datagram.len() as f64;
            stats
                .max_queue_us
                .fetch_max(waited.as_micros() as u64, Ordering::Relaxed);
            let (_, lane, is_audio, datagram) = queue.pop_front().unwrap();
            queued_bytes -= datagram.len();
            link.push_back((now + delay, lane, is_audio, datagram));
        }
        while link.front().is_some_and(|(due, ..)| *due <= now) {
            let (_, lane, is_audio, datagram) = link.pop_front().unwrap();
            let target = if is_audio { children[lane].0 } else { children[lane].1 };
            let _ = downs[lane].send_to(&datagram, target);
            spare.push(datagram);
        }
        if queue.is_empty() && link.is_empty() {
            let _ = fast_plane::sys::wait_readable(&fds, 1);
        } else if link.front().is_some_and(|(due, ..)| due.saturating_duration_since(now) > Duration::from_micros(300)) && queue.is_empty() {
            std::thread::sleep(Duration::from_micros(200));
        } else {
            std::thread::sleep(Duration::from_micros(100));
        }
    }
}

// ------------------------------------------------------------------ nodes

pub(super) struct Node {
    cache: Arc<LiveTsCache>,
    shutdown_tx: watch::Sender<()>,
    task: tokio::task::JoinHandle<Result<()>>,
    readers: Vec<tokio::task::JoinHandle<()>>,
    /// Its parents' video sockets (primary, secondary), and audio ones.
    video_in: Vec<SocketAddr>,
    audio_in: Vec<SocketAddr>,
}

impl Node {
    async fn stop(self) {
        let _ = self.shutdown_tx.send(());
        let _ = self.task.await;
        for reader in self.readers {
            reader.abort();
        }
    }
}

fn dispatch_of(name: &str, parents: &[SocketAddr]) -> RelayUdpDispatch {
    let mut dispatch = empty_relay_udp_dispatch();
    for (index, parent) in parents.iter().enumerate() {
        dispatch
            .bind_controlled_peer(
                *parent,
                ControlledRelayParentSession::new(
                    index as u64 + 1,
                    CarrierIdentity {
                        local: NodeId::new(name).unwrap(),
                        peer: NodeId::new(format!("parent-{index}")).unwrap(),
                        kind: CarrierKind::PrivateUdp,
                        trust_mode: TrustMode::ControlledPrivateNetwork,
                    },
                    TopologyGeneration::new(FAST_GENERATION).unwrap(),
                    SubscriptionId::new(FAST_SUBSCRIPTION).unwrap(),
                    ParentPath::PromotedSecondary,
                )
                .unwrap(),
            )
            .unwrap();
    }
    dispatch
}

#[allow(clippy::too_many_arguments)]
async fn start_node(
    name: &str,
    dispatch: RelayUdpDispatch,
    sockets: Vec<fast_plane::relay::ClassSocket>,
    forwards: Vec<(SocketAddr, RelayForwardRole)>,
    lease: Option<Arc<LeaseChildren>>,
    controller: Option<RelayFailoverController>,
) -> Node {
    start_node_with_lane(name, dispatch, sockets, forwards, lease, controller, None).await
}

#[allow(clippy::too_many_arguments)]
async fn start_node_with_lane(
    name: &str,
    dispatch: RelayUdpDispatch,
    sockets: Vec<fast_plane::relay::ClassSocket>,
    forwards: Vec<(SocketAddr, RelayForwardRole)>,
    lease: Option<Arc<LeaseChildren>>,
    controller: Option<RelayFailoverController>,
    edge_clients: Option<Arc<fast_plane::edge_clients::EdgeFastLane>>,
) -> Node {
    let endpoints: Vec<RelayForwardEndpoint> = forwards
        .into_iter()
        .map(|(target, role)| RelayForwardEndpoint {
            bind: SocketAddr::from((Ipv4Addr::LOCALHOST, 0)),
            target,
            role,
        })
        .collect();
    let forwarder = RelayDownstreamForwarder::bind_split(&endpoints, Some(OFFSET))
        .await
        .unwrap();
    if let Some(forwarder) = &forwarder {
        forwarder.configure_buffers(64 << 20);
    }
    let mut video_in = Vec::new();
    let mut audio_in = Vec::new();
    for path in [RelayIngressParentPath::Primary, RelayIngressParentPath::Secondary] {
        for (class, list) in [
            (fast_plane::TrafficClass::Video, &mut video_in),
            (fast_plane::TrafficClass::Audio, &mut audio_in),
        ] {
            if let Some(socket) = sockets
                .iter()
                .find(|socket| socket.class == class && socket.path == path)
            {
                list.push(socket.socket.local_addr().unwrap());
            }
        }
    }
    for socket in &sockets {
        let _ = SockRef::from(&socket.socket).set_recv_buffer_size(64 << 20);
    }
    let cache = LiveTsCache::new(STREAM, Duration::from_micros(PART_US), 2, 48, 8_192).await;
    cache.set_hop_journal(Arc::new(HopJournal::new(name, 65_536)));
    let (shutdown_tx, shutdown_rx) = watch::channel(());
    let task = tokio::spawn(fast_plane::relay::run_relay_class_ingest(
        sockets,
        Arc::clone(&cache),
        shutdown_rx,
        RelayIngestRuntime {
            dispatch,
            secondary_socket: None,
            class_twins: Vec::new(),
            forwarder: forwarder.clone(),
            audio_epochs: None,
            failover_controller: controller,
            failover_heartbeat: Duration::from_millis(25),
            link_telemetry: None,
        },
        fast_plane::relay::RelayClassConfig {
            port_offset: OFFSET,
            cpus: [None, None],
            realtime: false,
            video_socket_buffer_ms: 0,
            trim_forwarded_repair: false,
            lease,
            edge_clients,
            ..Default::default()
        },
    ));
    let readers = forwarder
        .as_ref()
        .map(|forwarder| forwarder.spawn_demand_readers())
        .unwrap_or_default();
    tokio::time::timeout(Duration::from_secs(3), async {
        while cache.relay_ingress_snapshot().fast_plane.threads < 2 {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the fast-plane threads start");
    Node {
        cache,
        shutdown_tx,
        task,
        readers,
        video_in,
        audio_in,
    }
}

fn bind_two_paths(ip: Ipv4Addr) -> Vec<fast_plane::relay::ClassSocket> {
    for _ in 0..64 {
        if let Ok(sockets) = fast_plane::relay::bind_class_sockets(
            SocketAddr::from((ip, 0)),
            Some(SocketAddr::from((ip, 0))),
            OFFSET,
            64 << 20,
        ) {
            return sockets;
        }
    }
    panic!("no free ports");
}

fn bind_one_path(ip: Ipv4Addr) -> Vec<fast_plane::relay::ClassSocket> {
    for _ in 0..64 {
        if let Ok(sockets) = fast_plane::relay::bind_class_sockets(
            SocketAddr::from((ip, 0)),
            None,
            OFFSET,
            64 << 20,
        ) {
            return sockets;
        }
    }
    panic!("no free ports");
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name).ok().and_then(|value| value.parse().ok()).unwrap_or(default)
}

// ------------------------------------------------------------------ clients

/// An edge's UDP client service on its fast lane (as `fast_lane::LaneEdge`
/// runs one): returns where clients subscribe, and its task.
async fn client_service(
    cache: &Arc<LiveTsCache>,
    lane: &Arc<fast_plane::edge_clients::EdgeFastLane>,
    ip: Ipv4Addr,
    shutdown_rx: watch::Receiver<()>,
) -> (SocketAddr, tokio::task::JoinHandle<anyhow::Result<()>>) {
    let mesh = Arc::new(
        playlists::mesh::CacheMesh::new(
            Arc::clone(&cache.chunk_cache),
            playlists::mesh::CacheMeshConfig::new("lp-edge-lane", "us", unused_loopback_addr())
                .with_role(playlists::mesh::CacheMeshRole::Edge),
        )
        .start()
        .await
        .unwrap(),
    );
    let router = app_router_for_tests(Arc::clone(cache), mesh);
    let sockets = bind_edge_class_sockets_with(SocketAddr::from((ip, 0)), 8 << 20, cache.stream_classes(), true)
        .unwrap()
        .with_fast_lane(Some(Arc::clone(lane)));
    let addr = sockets
        .class_socket(fast_plane::TrafficClass::Audio)
        .local_addr()
        .unwrap();
    let stats = Arc::clone(&router.edge_udp_stats);
    let mut config = edge_udp::EdgeUdpConfig::with_defaults(1_200, 8);
    config.playout = Duration::from_millis(500);
    let task = tokio::spawn(edge_udp::run_edge_udp(sockets, router, config, stats, Vec::new(), shutdown_rx));
    (addr, task)
}

/// A UDP 4K viewer on an edge's fast lane (send_stall's client): when each
/// part became whole at it.
fn udp_viewer(edge: SocketAddr, stream_id: u64, stop: Arc<AtomicBool>) -> HashMap<u64, u64> {
    use av_mesh::client_udp::{Control, ObjectKind as UdpObjectKind, ObjectReceiver, RepairPolicy};
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let _ = SockRef::from(&socket).set_recv_buffer_size(64 << 20);
    socket.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
    let subscribe = |token| {
        Control::Subscribe {
            stream_id,
            from_part: None,
            repair: RepairPolicy::default(),
            token,
            fast_lane: true,
            compact: None,
            others: Vec::new(),
            resume: false,
        }
        .encode()
    };
    let mut buf = vec![0_u8; 65_536];
    let mut complete = HashMap::new();
    let token = loop {
        let _ = socket.send_to(&subscribe(None), edge);
        match socket.recv_from(&mut buf) {
            Ok((len, _)) => {
                if let Some(Control::Token { token, .. }) = Control::decode(&buf[..len]) {
                    break token;
                }
            }
            Err(_) if stop.load(Ordering::Relaxed) => return complete,
            Err(_) => {}
        }
    };
    let _ = socket.send_to(&subscribe(Some(token)), edge);
    socket.set_nonblocking(true).unwrap();
    let mut receiver = ObjectReceiver::new();
    let mut batch = fast_plane::sys::RecvBatch::new();
    let fd = socket.as_raw_fd();
    let mut last_keep = Instant::now();
    loop {
        if fast_plane::sys::wait_readable(&[fd], 20).unwrap_or(0) == 0 {
            if stop.load(Ordering::Relaxed) {
                break;
            }
        }
        if last_keep.elapsed() > Duration::from_millis(500) {
            // Keep the subscription (a client renews it).
            let _ = socket.send_to(&subscribe(Some(token)), edge);
            last_keep = Instant::now();
        }
        loop {
            let count = batch.recv(&socket).unwrap_or(0);
            let now = now_unix_us();
            for index in 0..count {
                let data = batch.data(index);
                if Control::decode(data).is_some() {
                    continue;
                }
                if let Some(object) = receiver.push(av_mesh::client_compact::LegId::FIRST, data) {
                    if object.kind == UdpObjectKind::Part {
                        complete.entry(object.part).or_insert(now);
                    }
                }
            }
            if count < fast_plane::sys::RECV_BATCH {
                break;
            }
        }
    }
    let _ = socket.send_to(&Control::Unsubscribe { stream_id, token }.encode(), edge);
    complete
}

// ------------------------------------------------------------------ parts

pub(super) struct Part {
    /// The session (epoch) and its part number.
    pub(super) epoch: u64,
    pub(super) number: u64,
    /// Its slot from the run's start, in µs.
    pub(super) at_us: u64,
    pub(super) media_bytes: usize,
    pub(super) datagrams: Vec<Vec<u8>>,
}

/// A frame of `media_bytes` of session `epoch` (video_throughput's
/// `frame_envelope` with an epoch).
fn envelope(epoch: u64, sequence: u64, media_bytes: usize) -> Vec<u8> {
    let mut media = vec![0_u8; media_bytes];
    for (index, byte) in media.iter_mut().enumerate() {
        *byte = ((index as u64 * 31 + sequence * 7 + epoch) % 251) as u8;
    }
    let now_ns = i64::try_from(now_unix_us() * 1_000).unwrap();
    let stamp = |ns: i64| {
        ClockTimestamp::new(ns, "system:realtime:av-contrib", ClockConfidence::estimated(1_000_000))
            .unwrap()
    };
    let payload = encode_test_fmp4_slot((sequence == 0).then_some(&[7_u8; 900][..]), &media);
    let key = media_object::ObjectKey::for_payload(
        "default",
        STREAM.to_string(),
        "muxed-fmp4",
        epoch,
        0,
        sequence,
        1,
        &payload,
    )
    .unwrap();
    let init = media_object::ObjectKey::for_payload(
        "default",
        STREAM.to_string(),
        "muxed-fmp4-init",
        epoch,
        0,
        0,
        1,
        b"init",
    )
    .unwrap();
    let mut builder = MediaObject::builder(key, ObjectKind::Media, payload.to_vec())
        .with_deadline(stamp(now_ns + 600_000_000_000))
        .with_stage_timestamp(StageTimestamp::new(Stage::Packaged, stamp(now_ns)))
        .with_stage_timestamp(StageTimestamp::new(Stage::Published, stamp(now_ns)))
        .with_keyframe(sequence % FPS == 0)
        .with_configuration_epoch(1)
        .with_dependency(init);
    for (name, value) in [
        ("container", "fmp4".to_string()),
        ("duration-ms", PART_US.div_ceil(1_000).to_string()),
        ("duration-us", PART_US.to_string()),
        ("payload-format", "fmp4-slot-v1".to_string()),
        ("scheduler-class", "video".to_string()),
        ("track-composition", "video".to_string()),
        ("video-codec", "avc1.640033".to_string()),
        ("video-width", "3840".to_string()),
        ("video-height", "2160".to_string()),
        ("hls-msn", (sequence / FPS).to_string()),
        ("hls-part", (sequence % FPS).to_string()),
        ("hls-part-target-ms", PART_US.div_ceil(1_000).to_string()),
        ("hls-part-target-us", PART_US.to_string()),
        ("hls-target-duration-ms", "1000".to_string()),
        ("hls-target-duration-us", "1000000".to_string()),
    ] {
        builder = builder.with_metadata(name, value.into_bytes());
    }
    media_object::encode(&builder.build().unwrap()).unwrap()
}

/// The parts of `slots`: (epoch, number, slot µs, media bytes). Each part's
/// deadline is `base_us` + its slot + the budget, as the contributor stamps
/// it (its publication plus a budget fixed per stream); repair after the
/// sources, `repair_pct` % of K (at least 2).
pub(super) fn make_parts(slots: &[(u64, u64, u64, usize)], base_us: u64, repair_pct: u32) -> Vec<Part> {
    let threads = std::thread::available_parallelism()
        .map_or(4, |threads| threads.get())
        .clamp(1, 16);
    let mut parts: Vec<Option<Part>> = (0..slots.len()).map(|_| None).collect();
    let per_thread = slots.len().div_ceil(threads).max(1);
    std::thread::scope(|scope| {
        for (chunk, out) in parts.chunks_mut(per_thread).enumerate() {
            scope.spawn(move || {
                for (offset, slot) in out.iter_mut().enumerate() {
                    let (epoch, number, at_us, media_bytes) = slots[chunk * per_thread + offset];
                    let envelope = envelope(epoch, number, media_bytes);
                    let sources = envelope.len().div_ceil(usize::from(SYMBOL)) as u32;
                    let repair = (sources * repair_pct / 100).max(2);
                    let (mut datagrams, repairs) = fast_test_symbols(
                        &envelope,
                        relay_session::MediaPriority::VideoDelta,
                        SYMBOL,
                        u16::try_from(sources.max(400)).unwrap(),
                        repair,
                        base_us + at_us + BUDGET_US,
                    );
                    datagrams.extend(repairs);
                    *slot = Some(Part {
                        epoch,
                        number,
                        at_us,
                        media_bytes,
                        datagrams,
                    });
                }
            });
        }
    });
    parts.into_iter().map(Option::unwrap).collect()
}

/// Send each part at its slot from `start` to both first-hop forwarders,
/// each copy in a burst at the source's speed. Returns when each part's
/// first datagram left (unix µs).
fn send_parts(socket: &std::net::UdpSocket, targets: [SocketAddr; 2], parts: &[Part], start: Instant) -> Vec<u64> {
    let mut first = Vec::with_capacity(parts.len());
    let fd = socket.as_raw_fd();
    for part in parts {
        let due = start + Duration::from_micros(part.at_us);
        if let Some(wait) = due.checked_duration_since(Instant::now()) {
            std::thread::sleep(wait);
        }
        first.push(now_unix_us());
        let began = Instant::now();
        let mut bytes = 0_u64;
        let mut at = 0;
        while at < part.datagrams.len() {
            let chunk = (part.datagrams.len() - at).min(32);
            for target in targets {
                let mut sent = 0;
                while sent < chunk {
                    let taken = fast_plane::sys::send_batch(fd, chunk - sent, |index| {
                        (&part.datagrams[at + sent + index][..], target)
                    })
                    .unwrap_or(0);
                    if taken == 0 {
                        std::thread::sleep(Duration::from_micros(50));
                    }
                    sent += taken;
                }
            }
            bytes += part.datagrams[at..at + chunk]
                .iter()
                .map(|datagram| datagram.len() as u64)
                .sum::<u64>();
            at += chunk;
            let due = began + Duration::from_nanos(bytes * 8 * 1_000_000_000 / SOURCE_BITS_PER_SECOND);
            if let Some(wait) = due.checked_duration_since(Instant::now()) {
                if wait > Duration::from_micros(200) {
                    std::thread::sleep(wait);
                }
            }
        }
    }
    first
}

// ------------------------------------------------------------------ runs

/// The cases of the brief.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Case {
    /// (a) chain A at 50 % for 6 s.
    Dip50,
    /// (b) 6 s dips at 50 %, alternating chains, every 20 s for 2 minutes.
    Alternating,
    /// (c) chain A stopped for 3 s.
    Stop3,
    /// (d) both chains at 50 % for 6 s.
    Both,
    /// (e) a 2 s source pause, then a new session.
    Pause,
    /// No dip: the cost of the detector.
    Clean,
    /// (g) chain A's egress dropped for the whole run, before the stream
    /// starts (egress-iso lab egr11260339: a sink restarted while its
    /// primary's UDP was dropped never promoted its secondary).
    Dead,
    /// Chain A at 50 % for 300 ms and for 600 ms: a dip that ends about
    /// when the switch completes.
    Short300,
    Short600,
    /// Chain A at 50 % for 500 ms every 2 s for a minute.
    Repeat,
    /// int8 b3: chain A at 50 % for 6 s, then 25 s later chain B (the
    /// switched edge's new chain, the other edge's primary), two edges.
    Alt2,
    /// int8 b3: an edge with no subscriber for the 4K stream (it leases the
    /// audio only), no dip: it must not switch.
    NoSub,
    /// int8 b4: two edges, planned primaries on different chains; 6 s dips
    /// alternating A, B, A, ... every LP_ALT5_PERIOD_S (60) s, LP_ALT5_DIPS
    /// (5) of them: each edge returns to its planned primary between dips.
    Alt5,
}

impl Case {
    pub(super) fn parse(name: &str) -> Self {
        match name {
            "dip50" => Self::Dip50,
            "alt" => Self::Alternating,
            "stop3" => Self::Stop3,
            "both" => Self::Both,
            "pause" => Self::Pause,
            "clean" => Self::Clean,
            "dead" => Self::Dead,
            "short300" => Self::Short300,
            "short600" => Self::Short600,
            "repeat" => Self::Repeat,
            "alt2" => Self::Alt2,
            "nosub" => Self::NoSub,
            "alt5" => Self::Alt5,
            other => panic!("unknown case {other}"),
        }
    }

    pub(super) fn name(self) -> &'static str {
        match self {
            Self::Dip50 => "dip50",
            Self::Alternating => "alt",
            Self::Stop3 => "stop3",
            Self::Both => "both",
            Self::Pause => "pause",
            Self::Clean => "clean",
            Self::Dead => "dead",
            Self::Short300 => "short300",
            Self::Short600 => "short600",
            Self::Repeat => "repeat",
            Self::Alt2 => "alt2",
            Self::NoSub => "nosub",
            Self::Alt5 => "alt5",
        }
    }

    /// The run's length in seconds, and the dips of egress A and B.
    fn plan(self, shift_ms: u64) -> (u64, Vec<Dip>, Vec<Dip>) {
        let dip = |from_s: u64, ms: u64, share: f64| Dip {
            from_ms: from_s * 1_000 + shift_ms,
            to_ms: from_s * 1_000 + shift_ms + ms,
            share,
        };
        // (A dip from 0 starts before the source: the egress was cut
        // before the node heard its primary at all.)
        match self {
            Self::Dip50 => (20, vec![dip(8, 6_000, 0.5)], vec![]),
            Self::Alternating => (
                128,
                (0..3).map(|n| dip(10 + 40 * n, 6_000, 0.5)).collect(),
                (0..3).map(|n| dip(30 + 40 * n, 6_000, 0.5)).collect(),
            ),
            Self::Stop3 => (16, vec![dip(8, 3_000, 0.0)], vec![]),
            Self::Both => (20, vec![dip(8, 6_000, 0.5)], vec![dip(8, 6_000, 0.5)]),
            Self::Pause | Self::Clean => (20, vec![], vec![]),
            Self::Dead => (12, vec![dip(0, 12_000, 0.0)], vec![]),
            Self::Short300 => (16, vec![dip(8, 300, 0.5)], vec![]),
            Self::Alt2 => (42, vec![dip(8, 6_000, 0.5)], vec![dip(33, 6_000, 0.5)]),
            Self::NoSub => (20, vec![], vec![]),
            Self::Alt5 => {
                let period = env_u64("LP_ALT5_PERIOD_S", 60);
                let dips = env_u64("LP_ALT5_DIPS", 5);
                assert!(dips > 0, "LP_ALT5_DIPS must be greater than zero");
                let at = |n: u64| 10 + period * n;
                (
                    at(dips - 1) + 20,
                    (0..dips).filter(|n| n % 2 == 0).map(|n| dip(at(n), 6_000, 0.5)).collect(),
                    (0..dips).filter(|n| n % 2 == 1).map(|n| dip(at(n), 6_000, 0.5)).collect(),
                )
            }
            Self::Short600 => (16, vec![dip(8, 600, 0.5)], vec![]),
            Self::Repeat => (
                70,
                (0..30)
                    .map(|n| Dip {
                        from_ms: 6_000 + 2_000 * n + shift_ms,
                        to_ms: 6_500 + 2_000 * n + shift_ms,
                        share: 0.5,
                    })
                    .collect(),
                vec![],
            ),
        }
    }

    /// The parts' slots: (epoch, number, slot µs, media bytes).
    fn slots(self, seconds: u64, scale: usize) -> Vec<(u64, u64, u64, usize)> {
        let frames = (seconds * FPS) as usize;
        let sizes = frame_sizes(frames, (usize::MAX, usize::MAX));
        let size = |index: usize| sizes[index % sizes.len()] / scale;
        if self != Self::Pause {
            // LP_START_BURST: the sender's start as int8 r4's (ffmpeg's
            // probe): 17 frames within 50 ms, then real time.
            let burst = std::env::var_os("LP_START_BURST").is_some();
            return (0..frames)
                .map(|index| {
                    let at_us = if burst && index < 17 {
                        index as u64 * 3_000
                    } else if burst {
                        50_000 + (index as u64 - 17) * PART_US
                    } else {
                        index as u64 * PART_US
                    };
                    (0, index as u64, at_us, size(index))
                })
                .collect();
        }
        // Session 0 to 8 s, nothing to 10 s, then session 0 again to 14 s
        // (a pause), then session 1 from part 0 (a new session) at 14 s.
        let mut slots = Vec::new();
        for index in 0..frames {
            let at_us = index as u64 * PART_US;
            if (8_000_000..10_000_000).contains(&at_us) {
                continue;
            }
            if at_us < 14_000_000 {
                slots.push((0, index as u64, at_us, size(index)));
            } else {
                let number = index as u64 - 14 * FPS;
                slots.push((1, number, at_us, size(index)));
            }
        }
        slots
    }
}

/// What a run measured.
#[derive(Debug)]
pub(super) struct Run {
    pub(super) case: Case,
    pub(super) late_rule: bool,
    pub(super) parts: Vec<(u64, u64, u64)>,
    /// Per part sent: the source's first datagram, the viewer's decode.
    pub(super) first_us: Vec<u64>,
    pub(super) decoded_us: Vec<Option<u64>>,
    pub(super) edge_decoded_us: Vec<Option<u64>>,
    pub(super) measured_from: usize,
    pub(super) start_us: u64,
    pub(super) dips: Vec<(char, Dip)>,
    pub(super) late: Vec<(u64, late_primary::LateSnapshot)>,
    /// (t µs, edge primary-path video bytes, secondary-path video bytes).
    pub(super) bytes: Vec<(u64, u64, u64)>,
    pub(super) lease: [fast_plane::lease::LeaseSnapshotStats; 2],
    pub(super) failover: (u64, u64, u64),
    pub(super) failover_state: String,
    pub(super) egress: [(u64, u64, u64, u64); 2],
    pub(super) edge_cpu_s: f64,
    pub(super) process_cpu_s: f64,
    pub(super) media_mbit: f64,
    pub(super) kernel_dropped: u64,
    pub(super) tee_dropped: u64,
    /// Each UDP viewer's completion of each part (two-edge cases).
    pub(super) udp_viewers: Vec<(String, Vec<Option<u64>>)>,
    /// The second edge's late rule at the end.
    pub(super) edge2_late: Option<late_primary::LateSnapshot>,
    /// Two-edge cases: each change of (edge 1 home, edge 2 home), unix µs.
    pub(super) homes: Vec<(u64, bool, bool)>,
}

/// CPU seconds of this process's threads whose name starts with `prefix`.
fn thread_cpu_s(prefix: &str) -> f64 {
    let ticks = 100.0;
    let mut total = 0.0;
    let Ok(tasks) = std::fs::read_dir("/proc/self/task") else {
        return 0.0;
    };
    for task in tasks.flatten() {
        let path = task.path();
        let Ok(comm) = std::fs::read_to_string(path.join("comm")) else {
            continue;
        };
        if !comm.trim_end().starts_with(prefix) {
            continue;
        }
        let Ok(stat) = std::fs::read_to_string(path.join("stat")) else {
            continue;
        };
        let after = stat.rsplit_once(") ").map_or("", |(_, rest)| rest);
        let fields: Vec<&str> = after.split_whitespace().collect();
        let user: f64 = fields.get(11).and_then(|v| v.parse().ok()).unwrap_or(0.0);
        let system: f64 = fields.get(12).and_then(|v| v.parse().ok()).unwrap_or(0.0);
        total += (user + system) / ticks;
    }
    total
}

/// CPU seconds of the whole process so far.
fn process_cpu_s() -> f64 {
    // SAFETY: getrusage fills the struct it is given.
    let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
    unsafe { libc::getrusage(libc::RUSAGE_SELF, &mut usage) };
    let seconds = |tv: libc::timeval| tv.tv_sec as f64 + tv.tv_usec as f64 / 1e6;
    seconds(usage.ru_utime) + seconds(usage.ru_stime)
}

fn runtime(name: &str) -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name(name)
        .enable_all()
        .build()
        .unwrap()
}

fn lease_at(ip: Ipv4Addr, ports: [u16; 2], primary: &[Ipv4Addr], warm_mb: usize) -> Arc<LeaseChildren> {
    let lease = LeaseChildren::bind(
        LeaseChildConfig {
            bind: SocketAddr::from((ip, 0)),
            child_ports: ports,
            class_port_offset: OFFSET,
            primary_children: primary.iter().map(|ip| std::net::IpAddr::V4(*ip)).collect(),
            max_children: 16,
            ranked: true,
            warm_hold_us: 1_000_000,
        },
        64 << 20,
    )
    .unwrap();
    lease.set_warm_mb(warm_mb);
    lease
}

/// One run of `case`, with the late rule (and the lease children's deep
/// warm ring) on or off.
pub(super) fn run_case(case: Case, late_rule: bool, scale: usize, repair_pct: u32) -> Run {
    run_case_shifted(case, late_rule, scale, repair_pct, 0)
}

/// [`run_case`] with every dip `shift_ms` later (within a part's 41.7 ms:
/// where in a part's interval the dip, and so the switch, falls).
pub(super) fn run_case_shifted(case: Case, late_rule: bool, scale: usize, repair_pct: u32, shift_ms: u64) -> Run {
    let (seconds, dips_a, dips_b) = case.plan(shift_ms);
    let names = ["lp-f1a", "lp-f1b", "lp-ra", "lp-rb", "lp-edge", "lp-viewer"];
    let runtimes: Vec<tokio::runtime::Runtime> = names.iter().map(|name| runtime(name)).collect();
    let [rt_f1a, rt_f1b, rt_ra, rt_rb, rt_edge, rt_viewer] = &runtimes[..] else {
        unreachable!()
    };
    let slots = case.slots(seconds, scale);
    let base_us = now_unix_us();
    let parts = make_parts(&slots, base_us, repair_pct);
    let media_mbit = parts.iter().map(|part| part.media_bytes as f64).sum::<f64>() * 8.0
        / seconds as f64
        / 1e6;

    let edge_ip = loopback(2);
    let (ra_ip, rb_ip) = (loopback(1), loopback(3));
    let (edge_ports, edge_sockets) = bind_edge_class_ports(edge_ip);
    // A second edge (int8 b3's new-edge-2: chain B its primary, and a UDP
    // viewer on each edge): for alt2 and nosub, or LP_EDGE2.
    let two_edges = matches!(case, Case::Alt2 | Case::NoSub | Case::Alt5) || std::env::var_os("LP_EDGE2").is_some();
    let edge2_ip = loopback(4);
    let edge2_sockets = two_edges.then(|| {
        fast_plane::relay::bind_class_sockets(
            SocketAddr::from((edge2_ip, edge_ports[0])),
            Some(SocketAddr::from((edge2_ip, edge_ports[1]))),
            OFFSET,
            4 << 20,
        )
        .expect("the second edge's ports")
    });
    let warm_mb = if late_rule { 16 } else { 0 };
    let lease_a = lease_at(ra_ip, edge_ports, &[edge_ip], warm_mb);
    let edge2_primary = [edge2_ip];
    let lease_b = lease_at(rb_ip, edge_ports, if two_edges { &edge2_primary[..] } else { &[][..] }, warm_mb);
    let served = ServedSubscription {
        child: SocketAddr::from((edge_ip, 9_101)),
        stream_id: STREAM,
        backfill_parts_pending: 0,
        rank: None,
    };
    // An audio stream beside (LP_AUDIO=0: none): both forwarders send it
    // every child in full (the lane rule), as the deploy's PCM beside 4K.
    let audio = std::env::var("LP_AUDIO").as_deref() != Ok("0");
    let served_audio = ServedSubscription {
        stream_id: AUDIO_STREAM,
        ..served
    };
    let mut leased: Vec<ServedSubscription> = if audio { vec![served, served_audio] } else { vec![served] };
    if two_edges {
        let child = SocketAddr::from((edge2_ip, 9_101));
        leased.push(ServedSubscription { child, ..served });
        leased.push(ServedSubscription { child, ..served_audio });
    }
    lease_a.rebuild(&leased);
    lease_b.rebuild(&leased);
    // nosub (int8 b3's new-edge-3): the second edge takes the 4K stream for
    // its first seconds and then has no viewer of it: both forwarders drop
    // its lease of it (its audio stays).
    let unlease = (case == Case::NoSub).then(|| {
        let (lease_a, lease_b) = (Arc::clone(&lease_a), Arc::clone(&lease_b));
        let kept: Vec<ServedSubscription> = leased
            .iter()
            .copied()
            .filter(|lease| !(lease.child.ip() == std::net::IpAddr::V4(edge2_ip) && lease.stream_id == STREAM))
            .collect();
        std::thread::spawn(move || {
            std::thread::sleep(Duration::from_secs(6));
            lease_a.rebuild(&kept);
            lease_b.rebuild(&kept);
        })
    });
    let (shutdown_tx, shutdown_rx) = watch::channel(());
    // The regional forwarders' lease failover listeners.
    let listen = |rt: &tokio::runtime::Runtime, ip: Ipv4Addr, lease: &Arc<LeaseChildren>| {
        rt.block_on(async {
            let socket = UdpSocket::bind((ip, 0)).await.unwrap();
            let addr = socket.local_addr().unwrap();
            tokio::spawn(fast_control::run_lease_failover_listener(
                socket,
                Arc::clone(lease),
                TopologyGeneration::new(FAST_GENERATION).unwrap(),
                SubscriptionId::new(FAST_SUBSCRIPTION).unwrap(),
                shutdown_rx.clone(),
            ));
            addr
        })
    };
    let listener_a = listen(rt_ra, ra_ip, &lease_a);
    let listener_b = listen(rt_rb, rb_ip, &lease_b);
    let lease_addr = |lease: &LeaseChildren| lease.local_addr();

    // The viewer, behind a plain link from the edge.
    let mut viewer_link = Link::bind();
    let off = PartRepairConfig {
        requests: false,
        link_repair: false,
        initial_rtt_us: 50_000,
        window: fast_plane::part_repair::window_for("lp-viewer"),
        deadline_us: 1_000_000,
        regenerate_sources: false,
        store_bytes: fast_plane::part_repair::STORE_BYTES,
        clean_pause_us: fast_plane::part_repair::CLEAN_PAUSE_US,
    };
    let viewer = rt_viewer.block_on(chain_node("lp-viewer", viewer_link.child_parent(), None, off, false));

    // The edge: its two lease parents, its controller, its viewer.
    let controller = rt_edge.block_on(async {
        let args = Args::try_parse_from([
            "av-mesh".to_owned(),
            "--relay-failover-controller".to_owned(),
            format!("{edge_ip}:0={listener_b}"),
            "--relay-topology-generation".to_owned(),
            FAST_GENERATION.to_string(),
            "--relay-subscription-id".to_owned(),
            FAST_SUBSCRIPTION.to_string(),
            "--relay-primary-silence-ms".to_owned(),
            "100".to_owned(),
            "--relay-primary-recovery-ms".to_owned(),
            "500".to_owned(),
            "--relay-secondary-warm-ms".to_owned(),
            "300".to_owned(),
            "--relay-failover-heartbeat-ms".to_owned(),
            "25".to_owned(),
            "--relay-failover-lease-ms".to_owned(),
            "300".to_owned(),
            "--relay-primary-peer".to_owned(),
            lease_addr(&lease_a).to_string(),
            "--relay-secondary-peer".to_owned(),
            lease_addr(&lease_b).to_string(),
            "--relay-failover-primary-target".to_owned(),
            listener_a.to_string(),
            "--late-primary".to_owned(),
            late_rule.to_string(),
        ])
        .unwrap();
        RelayFailoverController::bind(&args).await.unwrap().unwrap()
    });
    let lane1 = two_edges.then(|| fast_plane::edge_clients::EdgeFastLane::new(0));
    let edge = rt_edge.block_on(start_node_with_lane(
        "lp-edge",
        edge_dispatch(lease_addr(&lease_a), lease_addr(&lease_b)),
        edge_sockets,
        vec![(viewer_link.parent_target(), RelayForwardRole::All)],
        None,
        Some(controller),
        lane1.clone(),
    ));
    // The second edge: chain B's forwarder its primary, its own controller.
    let rt_edge2 = runtime("lp-edge2");
    let edge2 = edge2_sockets.map(|sockets| {
        let controller = rt_edge2.block_on(async {
            let args = Args::try_parse_from([
                "av-mesh".to_owned(),
                "--relay-failover-controller".to_owned(),
                format!("{edge2_ip}:0={listener_a}"),
                "--relay-topology-generation".to_owned(),
                FAST_GENERATION.to_string(),
                "--relay-subscription-id".to_owned(),
                FAST_SUBSCRIPTION.to_string(),
                "--relay-primary-silence-ms".to_owned(),
                "100".to_owned(),
                "--relay-primary-recovery-ms".to_owned(),
                "500".to_owned(),
                "--relay-secondary-warm-ms".to_owned(),
                "300".to_owned(),
                "--relay-failover-heartbeat-ms".to_owned(),
                "25".to_owned(),
                "--relay-failover-lease-ms".to_owned(),
                "300".to_owned(),
                "--relay-primary-peer".to_owned(),
                lease_addr(&lease_b).to_string(),
                "--relay-secondary-peer".to_owned(),
                lease_addr(&lease_a).to_string(),
                "--relay-failover-primary-target".to_owned(),
                listener_b.to_string(),
                "--late-primary".to_owned(),
                late_rule.to_string(),
            ])
            .unwrap();
            RelayFailoverController::bind(&args).await.unwrap().unwrap()
        });
        let lane = fast_plane::edge_clients::EdgeFastLane::new(1);
        let node = rt_edge2.block_on(start_node_with_lane(
            "lp-edge2",
            edge_dispatch(lease_addr(&lease_b), lease_addr(&lease_a)),
            sockets,
            Vec::new(),
            None,
            Some(controller),
            Some(Arc::clone(&lane)),
        ));
        (node, lane)
    });
    // A UDP viewer on each edge's fast lane (two-edge cases).
    let mut services = Vec::new();
    let mut viewer_addrs: Vec<(String, SocketAddr)> = Vec::new();
    if let (Some(lane1), Some((edge2, lane2))) = (&lane1, &edge2) {
        for (name, rt, cache, lane, ip) in [
            ("viewer-edge1", rt_edge, &edge.cache, lane1, edge_ip),
            ("viewer-edge2", &rt_edge2, &edge2.cache, lane2, edge2_ip),
        ] {
            let (addr, task) = rt.block_on(client_service(cache, lane, ip, shutdown_rx.clone()));
            services.push(task);
            viewer_addrs.push((name.to_string(), addr));
        }
    }

    // The first hop's egress shapers, then the regional forwarders.
    let mut egress_a = Egress::bind(2);
    let mut egress_b = Egress::bind(2);
    let ra = rt_ra.block_on(start_node(
        "lp-ra",
        dispatch_of("lp-ra", &[egress_a.parent(0), egress_b.parent(1)]),
        bind_two_paths(Ipv4Addr::LOCALHOST),
        Vec::new(),
        Some(Arc::clone(&lease_a)),
        None,
    ));
    let rb = rt_rb.block_on(start_node(
        "lp-rb",
        dispatch_of("lp-rb", &[egress_b.parent(0), egress_a.parent(1)]),
        bind_two_paths(Ipv4Addr::LOCALHOST),
        Vec::new(),
        Some(Arc::clone(&lease_b)),
        None,
    ));
    // The deploy's first-hop lanes (int8 lab, rendered: `--relay-forward
    // ...,source` and `...,repair`, part repair off): a regional forwarder
    // takes its chain's sources and the other chain's repair, so a repair-
    // only child's repair comes by the other chain. LP_FULL_LANE=all: the
    // full lane also carries repair (the bench before, 9b023fb).
    let full_lane = if std::env::var("LP_FULL_LANE").as_deref() == Ok("all") {
        RelayForwardRole::All
    } else {
        RelayForwardRole::Source
    };
    let source = std::net::UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).unwrap();
    let _ = SockRef::from(&source).set_send_buffer_size(64 << 20);
    let source_addr = source.local_addr().unwrap();
    let f1a = rt_f1a.block_on(start_node(
        "lp-f1a",
        dispatch_of("lp-f1a", &[source_addr]),
        bind_one_path(Ipv4Addr::LOCALHOST),
        vec![
            (egress_a.target(0), full_lane),
            (egress_a.target(1), RelayForwardRole::Repair),
        ],
        None,
        None,
    ));
    let f1b = rt_f1b.block_on(start_node(
        "lp-f1b",
        dispatch_of("lp-f1b", &[source_addr]),
        bind_one_path(Ipv4Addr::LOCALHOST),
        vec![
            (egress_b.target(0), full_lane),
            (egress_b.target(1), RelayForwardRole::Repair),
        ],
        None,
        None,
    ));

    let start = Instant::now() + Duration::from_millis(200);
    let start_us = now_unix_us() + 200_000;
    egress_a.start(
        vec![(ra.audio_in[0], ra.video_in[0]), (rb.audio_in[1], rb.video_in[1])],
        dips_a.clone(),
        start,
    );
    egress_b.start(
        vec![(rb.audio_in[0], rb.video_in[0]), (ra.audio_in[1], ra.video_in[1])],
        dips_b.clone(),
        start,
    );
    viewer_link.start(viewer.video_in, Duration::from_micros(500), part_repair_chain::Loss::None, 1, start, 0);

    // Sample the edge: its late rule's counters, each path's video bytes.
    let edge_cache = Arc::clone(&edge.cache);
    let edge2_cache = edge2.as_ref().map(|(node, _)| Arc::clone(&node.cache));
    let sampling = Arc::new(AtomicBool::new(true));
    let sampler = {
        let sampling = Arc::clone(&sampling);
        std::thread::spawn(move || {
            let mut late: Vec<(u64, late_primary::LateSnapshot)> = Vec::new();
            let mut bytes = Vec::new();
            // Two-edge cases: when each edge was on its planned primary.
            let mut homes: Vec<(u64, bool, bool)> = Vec::new();
            let mut tick = 0_u64;
            while sampling.load(Ordering::Relaxed) {
                let now = now_unix_us();
                let ingress = edge_cache.relay_ingress_snapshot();
                let snapshot = ingress.late_primary;
                if std::env::var_os("LP_DEBUG").is_some() && tick % 20 == 0 {
                    eprintln!(
                        "t={} failover {} promotions {} primary age {} ms secondary repair age {} ms",
                        (now as i64 - start_us as i64) / 1_000,
                        ingress.failover_controller_state.as_str(),
                        ingress.failover_promotions,
                        ingress.failover_primary_source_age_ms,
                        ingress.failover_secondary_repair_age_ms
                    );
                }
                if let Some(cache) = &edge2_cache {
                    let home = (snapshot.home, cache.relay_ingress_snapshot().late_primary.home);
                    if homes.last().is_none_or(|(_, a, b)| (*a, *b) != home) {
                        homes.push((now, home.0, home.1));
                    }
                }
                let changed = late.last().is_none_or(|(_, last)| {
                    (last.promoted, last.caught_up, last.demoted, last.reverted, last.held_off, last.both_late, last.restored, last.late_detected, last.last_first_source_us, last.returned_home)
                        != (snapshot.promoted, snapshot.caught_up, snapshot.demoted, snapshot.reverted, snapshot.held_off, snapshot.both_late, snapshot.restored, snapshot.late_detected, snapshot.last_first_source_us, snapshot.returned_home)
                });
                if changed || (tick % 20 == 0 && std::env::var_os("LP_TRACE").is_some()) {
                    late.push((now, snapshot));
                }
                if tick % 10 == 0 {
                    if let Some(stats) = edge_cache.fast_plane.get() {
                        bytes.push((
                            now,
                            stats.video_rx_bytes[0].load(Ordering::Relaxed),
                            stats.video_rx_bytes[1].load(Ordering::Relaxed),
                        ));
                    }
                }
                tick += 1;
                std::thread::sleep(Duration::from_millis(5));
            }
            (late, bytes, homes)
        })
    };
    let viewers_stop = Arc::new(AtomicBool::new(false));
    let viewer_threads: Vec<(String, std::thread::JoinHandle<HashMap<u64, u64>>)> = viewer_addrs
        .iter()
        .filter(|(name, _)| !(case == Case::NoSub && name == "viewer-edge2"))
        .map(|(name, addr)| {
            let (addr, stop) = (*addr, Arc::clone(&viewers_stop));
            (name.clone(), std::thread::spawn(move || udp_viewer(addr, STREAM, stop)))
        })
        .collect();
    let edge_cpu_before = thread_cpu_s("lp-edge");
    let process_cpu_before = process_cpu_s();
    let audio_thread = audio.then(|| {
        let targets = [f1a.audio_in[0], f1b.audio_in[0]];
        let socket = source.try_clone().unwrap();
        std::thread::spawn(move || {
            let mut sequence = 0_u64;
            while sequence * AUDIO_PART_US < seconds * 1_000_000 {
                let due = start + Duration::from_micros(sequence * AUDIO_PART_US);
                if let Some(wait) = due.checked_duration_since(Instant::now()) {
                    std::thread::sleep(wait);
                }
                for symbol in fast_audio_symbols(AUDIO_STREAM, sequence, base_us + sequence * AUDIO_PART_US + BUDGET_US) {
                    for target in targets {
                        let _ = socket.send_to(&symbol, target);
                    }
                }
                sequence += 1;
            }
        })
    });
    let first_us = send_parts(&source, [f1a.video_in[0], f1b.video_in[0]], &parts, start);
    if let Some(thread) = audio_thread {
        if let Err(panic) = thread.join() {
            eprintln!("the audio sender panicked: {panic:?}");
        }
    }
    std::thread::sleep(Duration::from_millis(1_500));
    let edge_cpu_s = thread_cpu_s("lp-edge") - edge_cpu_before;
    let process_cpu_s = process_cpu_s() - process_cpu_before;
    sampling.store(false, Ordering::Relaxed);
    let (late, bytes, homes) = sampler.join().unwrap();
    viewers_stop.store(true, Ordering::Relaxed);
    if let Some(thread) = unlease {
        let _ = thread.join();
    }
    let udp_seen: Vec<(String, HashMap<u64, u64>)> = viewer_threads
        .into_iter()
        .map(|(name, thread)| (name, thread.join().unwrap_or_default()))
        .collect();
    let edge2_late = edge2
        .as_ref()
        .map(|(node, _)| node.cache.relay_ingress_snapshot().late_primary);

    // Every decode of each part number (a new session numbers from 0
    // again): a part's is the first at or after its send.
    let decoded = |cache: &LiveTsCache| -> HashMap<u64, Vec<u64>> {
        let mut by_seq: HashMap<u64, Vec<u64>> = HashMap::new();
        if let Some(journal) = cache.hops() {
            for event in journal.events(hop_journal::HopQuery {
                since_us: None,
                stream: Some(STREAM),
            }) {
                if event.stage == hop_journal::HopStage::RelayDecoded {
                    by_seq.entry(event.seq).or_default().push(event.t_us);
                }
            }
        }
        for times in by_seq.values_mut() {
            times.sort_unstable();
        }
        by_seq
    };
    // LP_HOPS: every hop event of the edge and the viewer for the parts
    // the viewer lacks (stage, ms from the run's start, peer, n).
    if std::env::var_os("LP_HOPS").is_some() {
        for (name, cache) in [("edge", &edge.cache), ("viewer", &viewer.cache), ("rb", &rb.cache), ("ra", &ra.cache)] {
            if let Some(journal) = cache.hops() {
                for event in journal.events(hop_journal::HopQuery { since_us: None, stream: Some(STREAM) }) {
                    if (194..=199).contains(&event.seq) {
                        eprintln!(
                            "hop {name} part {} {:?} at {:.1} ms peer {:?} n {:?}",
                            event.seq,
                            event.stage,
                            (event.t_us as f64 - start_us as f64) / 1e3,
                            event.peer,
                            event.n
                        );
                    }
                }
            }
        }
    }
    let at_viewer = decoded(&viewer.cache);
    let at_edge = decoded(&edge.cache);
    let lookup = |map: &HashMap<u64, Vec<u64>>, (part, first): (&Part, u64)| {
        map.get(&part.number)
            .and_then(|times| times.iter().find(|t| **t >= first).copied())
    };
    let decoded_us = parts.iter().zip(first_us.iter().copied()).map(|pair| lookup(&at_viewer, pair)).collect();
    let edge_decoded_us = parts.iter().zip(first_us.iter().copied()).map(|pair| lookup(&at_edge, pair)).collect();
    let snapshot = edge.cache.relay_ingress_snapshot();
    let failover = (
        snapshot.failover_promotions,
        snapshot.failover_demotions,
        snapshot.failover_commands_sent,
    );
    let failover_state = format!(
        "{} primary age {} ms secondary repair age {} ms",
        snapshot.failover_controller_state.as_str(),
        snapshot.failover_primary_source_age_ms,
        snapshot.failover_secondary_repair_age_ms
    );
    let lease = [lease_a.stats.snapshot(), lease_b.stats.snapshot()];
    let egress = [&egress_a, &egress_b].map(|egress| {
        (
            egress.stats.offered.load(Ordering::Relaxed),
            egress.stats.offered_bytes.load(Ordering::Relaxed),
            egress.stats.expired.load(Ordering::Relaxed),
            egress.stats.max_queue_us.load(Ordering::Relaxed),
        )
    });
    let audio_received: Vec<(String, u64, u64)> = [("f1a", &f1a), ("f1b", &f1b), ("ra", &ra), ("rb", &rb), ("edge", &edge)]
        .iter()
        .map(|(name, node)| {
            let stats = node.cache.relay_ingress_snapshot().fast_plane;
            (name.to_string(), stats.audio_received, stats.not_admitted)
        })
        .collect();
    if std::env::var_os("LP_DEBUG").is_some() {
        eprintln!("audio received / not admitted by node: {audio_received:?}");
    }
    let (kernel_dropped, tee_dropped) = [&f1a, &f1b, &ra, &rb, &edge]
        .iter()
        .map(|node| node.cache.relay_ingress_snapshot().fast_plane)
        .chain(std::iter::once(viewer.stats()))
        .fold((0, 0), |(kernel, tee), stats| {
            (kernel + stats.kernel_dropped, tee + stats.tee_dropped)
        });
    egress_a.stop();
    egress_b.stop();
    viewer_link.stop();
    let _ = shutdown_tx.send(());
    for (node, rt) in [(f1a, rt_f1a), (f1b, rt_f1b), (ra, rt_ra), (rb, rt_rb), (edge, rt_edge)] {
        rt.block_on(node.stop());
    }
    rt_viewer.block_on(viewer.stop());
    if let Some((node, _)) = edge2 {
        rt_edge2.block_on(node.stop());
    }
    for task in services {
        task.abort();
    }
    let mut dips: Vec<(char, Dip)> = dips_a.into_iter().map(|dip| ('A', dip)).collect();
    dips.extend(dips_b.into_iter().map(|dip| ('B', dip)));
    dips.sort_by_key(|(_, dip)| dip.from_ms);
    Run {
        case,
        late_rule,
        parts: parts.iter().map(|part| (part.epoch, part.number, part.at_us)).collect(),
        first_us,
        decoded_us,
        edge_decoded_us,
        // 2 s of warm-up.
        measured_from: parts.iter().position(|part| part.at_us >= 2_000_000).unwrap_or(0),
        start_us,
        dips,
        late,
        bytes,
        lease,
        failover,
        failover_state,
        egress,
        edge_cpu_s,
        process_cpu_s,
        media_mbit,
        kernel_dropped,
        tee_dropped,
        udp_viewers: udp_seen
            .into_iter()
            .map(|(name, seen)| {
                let decoded = parts
                    .iter()
                    .map(|part| (part.epoch == 0).then(|| seen.get(&part.number).copied()).flatten())
                    .collect();
                (name, decoded)
            })
            .collect(),
        edge2_late,
        homes,
    }
}

/// The lab's score of the viewer.
#[derive(Debug, Clone)]
pub(super) struct Score {
    pub(super) median_ms: f64,
    pub(super) worst_late_ms: f64,
    pub(super) worst_late_part: Option<(u64, u64)>,
    pub(super) late_parts: usize,
    pub(super) worst_gap_ms: f64,
    pub(super) missing: Vec<(u64, u64)>,
    pub(super) measured: usize,
}

impl Run {
    pub(super) fn score(&self) -> Score {
        Self::score_of(&self.parts, &self.first_us, &self.decoded_us, self.measured_from)
    }

    pub(super) fn edge_score(&self) -> Score {
        Self::score_of(&self.parts, &self.first_us, &self.edge_decoded_us, self.measured_from)
    }

    fn score_of(parts: &[(u64, u64, u64)], first_us: &[u64], decoded_us: &[Option<u64>], from: usize) -> Score {
        let mut latencies: Vec<(usize, f64)> = Vec::new();
        let mut missing = Vec::new();
        for index in from..parts.len() {
            match decoded_us[index] {
                Some(decoded) => latencies.push((index, decoded as f64 / 1e3 - first_us[index] as f64 / 1e3)),
                None => missing.push((parts[index].0, parts[index].1)),
            }
        }
        let mut sorted: Vec<f64> = latencies.iter().map(|(_, latency)| *latency).collect();
        sorted.sort_by(f64::total_cmp);
        let median = sorted.get(sorted.len() / 2).copied().unwrap_or(f64::NAN);
        let (worst_index, worst) = latencies
            .iter()
            .map(|(index, latency)| (*index, latency - median))
            .max_by(|a, b| a.1.total_cmp(&b.1))
            .unwrap_or((0, f64::NAN));
        let late_parts = latencies.iter().filter(|(_, latency)| latency - median > 250.0).count();
        // Gaps: in play order, when each part could first be shown.
        let mut available = 0_u64;
        let mut previous: Option<u64> = None;
        let mut worst_gap = 0_u64;
        for index in from..parts.len() {
            let Some(decoded) = decoded_us[index] else { continue };
            available = available.max(decoded);
            if let Some(previous) = previous {
                worst_gap = worst_gap.max(available - previous);
            }
            previous = Some(available);
        }
        Score {
            median_ms: median,
            worst_late_ms: worst,
            worst_late_part: latencies.iter().find(|(index, _)| *index == worst_index).map(|(index, _)| (parts[*index].0, parts[*index].1)),
            late_parts,
            worst_gap_ms: worst_gap as f64 / 1e3,
            missing,
            measured: parts.len() - from,
        }
    }

    /// The late rule's decisions as they happened, ms from the run's start.
    pub(super) fn timeline(&self) -> Vec<String> {
        let ms = |us: u64| if us == 0 { -1.0 } else { (us as f64 - self.start_us as f64) / 1e3 };
        self.late
            .iter()
            .map(|(at, s)| {
                format!(
                    "t={:.0} ticks {}/{} trail {:.0} other late {:.0} (max {:.0}) | late {} promoted {} caught_up {} demoted {} reverted {} held_off {} both_late {} restored {} returned home {} | late rose {:.0} trail began {:.0} detected {:.0} first source {:.0} caught up {:.0} trail at detection {:.0} ms (here {:.0} there {:.0})",
                    ms(*at), s.continuous_ticks, s.measured_ticks, s.trail_us as f64 / 1e3, s.other_late_us as f64 / 1e3, s.max_other_late_us as f64 / 1e3, s.late_detected, s.promoted, s.caught_up, s.demoted, s.reverted, s.held_off, s.both_late, s.restored, s.returned_home,
                    ms(s.last_late_rose_us), ms(s.last_trail_began_us), ms(s.last_detected_us), ms(s.last_first_source_us), ms(s.last_caught_up_us),
                    s.last_trail_at_detection_us as f64 / 1e3,
                    s.last_late_here_at_detection_us as f64 / 1e3,
                    s.last_late_there_at_detection_us as f64 / 1e3
                )
            })
            .collect()
    }

    /// The edge's video bytes from both parents within each window of
    /// `around` (the dips), over one stream's worth: the extra a switch
    /// costs, in MB.
    pub(super) fn bytes_between(&self, from_us: u64, to_us: u64) -> (u64, u64) {
        let at = |t: u64| {
            self.bytes
                .iter()
                .min_by_key(|(sample, _, _)| sample.abs_diff(t))
                .map_or((0, 0), |(_, p, s)| (*p, *s))
        };
        let (p0, s0) = at(from_us);
        let (p1, s1) = at(to_us);
        (p1.saturating_sub(p0), s1.saturating_sub(s0))
    }

    pub(super) fn json(&self) -> serde_json::Value {
        let score = self.score();
        let edge = self.edge_score();
        serde_json::json!({
            "case": self.case.name(),
            "late_rule": self.late_rule,
            "media_mbit": self.media_mbit,
            "start_us": self.start_us,
            "dips": self.dips.iter().map(|(chain, dip)| serde_json::json!({"chain": chain.to_string(), "from_ms": dip.from_ms, "to_ms": dip.to_ms, "share": dip.share})).collect::<Vec<_>>(),
            "viewer": {"median_ms": score.median_ms, "worst_late_ms": score.worst_late_ms, "worst_late_part": score.worst_late_part, "late_parts": score.late_parts, "worst_gap_ms": score.worst_gap_ms, "missing": score.missing, "measured": score.measured},
            "edge": {"median_ms": edge.median_ms, "worst_late_ms": edge.worst_late_ms, "worst_gap_ms": edge.worst_gap_ms, "missing": edge.missing.len()},
            "parts": self.parts.iter().zip(&self.first_us).zip(self.decoded_us.iter().zip(&self.edge_decoded_us)).map(|(((epoch, number, at_us), first), (viewer, edge))| serde_json::json!([epoch, number, at_us, first, viewer, edge])).collect::<Vec<_>>(),
            "late": self.late.iter().map(|(at, s)| serde_json::json!({"t_us": at, "snapshot": s})).collect::<Vec<_>>(),
            "edge_video_bytes": self.bytes,
            "udp_viewers": self.udp_viewers,
            "edge2_late": self.edge2_late,
            "planned_primary_home": self.homes,
            "lease_ra": self.lease[0],
            "lease_rb": self.lease[1],
            "failover": {"promotions": self.failover.0, "demotions": self.failover.1, "commands_sent": self.failover.2},
            "egress": self.egress.iter().map(|(offered, bytes, expired, max_queue_us)| serde_json::json!({"offered": offered, "bytes": bytes, "expired": expired, "max_queue_us": max_queue_us})).collect::<Vec<_>>(),
            "edge_runtime_cpu_s": self.edge_cpu_s,
            "process_cpu_s": self.process_cpu_s,
            "kernel_dropped": self.kernel_dropped,
            "tee_dropped": self.tee_dropped,
        })
    }

    /// The UDP viewers' scores (two-edge cases).
    pub(super) fn viewer_scores(&self) -> Vec<(String, Score)> {
        self.udp_viewers
            .iter()
            .map(|(name, decoded)| (name.clone(), Self::score_of(&self.parts, &self.first_us, decoded, self.measured_from)))
            .collect()
    }

    pub(super) fn row(&self) -> String {
        let mut row = self.row_edge();
        for (name, score) in self.viewer_scores() {
            row.push_str(&format!(
                "\n    {name}: whole {}/{}, median {:.0} ms, worst late {:.0} ms, gap {:.0} ms, missing {:?}",
                score.measured - score.missing.len(),
                score.measured,
                score.median_ms,
                score.worst_late_ms,
                score.worst_gap_ms,
                &score.missing[..score.missing.len().min(8)]
            ));
        }
        if self.udp_viewers.len() == 2 {
            // A viewer with a leg on each edge: each part when the first leg
            // had it whole.
            let both: Vec<Option<u64>> = self.udp_viewers[0]
                .1
                .iter()
                .zip(&self.udp_viewers[1].1)
                .map(|(a, b)| match (a, b) {
                    (Some(a), Some(b)) => Some(*a.min(b)),
                    (a, b) => a.or(*b),
                })
                .collect();
            let score = Self::score_of(&self.parts, &self.first_us, &both, self.measured_from);
            row.push_str(&format!(
                "\n    two legs: whole {}/{}, median {:.0} ms, worst late {:.0} ms, missing {:?}",
                score.measured - score.missing.len(),
                score.measured,
                score.median_ms,
                score.worst_late_ms,
                &score.missing[..score.missing.len().min(8)]
            ));
        }
        if !self.homes.is_empty() {
            // Per dip: were the edges split over the chains when it began
            // (each on its planned primary, which are on different chains),
            // and how long after it ended were they split again.
            let at = |t_us: u64| {
                self.homes
                    .iter()
                    .take_while(|(when, _, _)| *when <= t_us)
                    .last()
                    .map_or((true, true), |(_, a, b)| (*a, *b))
            };
            let mut dips: Vec<&(char, Dip)> = self.dips.iter().collect();
            dips.sort_by_key(|(_, dip)| dip.from_ms);
            let mut line = String::from("\n    split:");
            for (chain, dip) in dips {
                let began = self.start_us + dip.from_ms * 1_000;
                let ended = self.start_us + dip.to_ms * 1_000;
                let split = at(began) == (true, true);
                let again = self
                    .homes
                    .iter()
                    .find(|(when, a, b)| *when > ended && *a && *b)
                    .map(|(when, _, _)| (*when - ended) as f64 / 1e6);
                let again = match (at(ended + 1) == (true, true), again) {
                    (true, _) => "split at its end".to_string(),
                    (false, Some(s)) => format!("split {s:.1} s after"),
                    (false, None) => "not split again".to_string(),
                };
                line.push_str(&format!(" {chain}@{}s {} at start, {again};", dip.from_ms / 1_000, if split { "split" } else { "NOT split" }));
            }
            row.push_str(&line);
        }
        if let Some(late) = self.edge2_late {
            row.push_str(&format!(
                "\n    edge2 late rule: late {} promoted {} caught up {} demoted {} reverted {} held off {} both late {} restored {} returned home {} max trail {:.0} ms",
                late.late_detected, late.promoted, late.caught_up, late.demoted, late.reverted, late.held_off, late.both_late, late.restored, late.returned_home, late.max_trail_us as f64 / 1e3
            ));
        }
        row
    }

    fn row_edge(&self) -> String {
        let edge = self.edge_score();
        let last = self.late.last().map(|(_, s)| *s).unwrap_or_default();
        format!(
            "{}\n    edge: median {:.0} ms, worst late {:.0} ms, gap {:.0} ms, missing {}; late rule measured {} ticks, max trail {:.0} ms, last trail {:.0} ms; failover state {}",
            self.row_main(),
            edge.median_ms,
            edge.worst_late_ms,
            edge.worst_gap_ms,
            edge.missing.len(),
            last.measured_ticks,
            last.max_trail_us as f64 / 1e3,
            last.trail_us as f64 / 1e3,
            self.failover_state,
        )
    }

    fn row_main(&self) -> String {
        let score = self.score();
        let last = self.late.last().map(|(_, s)| *s).unwrap_or_default();
        format!(
            "| {} | {} | {:.0} | {:.0} | {:.0} | {} | {:.0} | {}/{} | {} | {}/{}/{}/{}/{}/{}/{} | silence-rule promotions {} | lease Ra demoted {} restored {}, Rb promoted {} replayed {} | egress expired {}/{} | kd {} td {} | edge rt cpu {:.2} s, process {:.1} s |",
            self.case.name(),
            if self.late_rule { "on" } else { "off" },
            self.media_mbit,
            score.median_ms,
            score.worst_late_ms,
            score.late_parts,
            score.worst_gap_ms,
            score.measured - score.missing.len(),
            score.measured,
            if score.missing.is_empty() { "-".to_string() } else { format!("{:?}", &score.missing[..score.missing.len().min(6)]) },
            last.late_detected, last.promoted, last.caught_up, last.demoted, last.reverted, last.held_off, last.both_late,
            self.failover.0,
            self.lease[0].primary_demotions,
            self.lease[0].primary_restores,
            self.lease[1].promotions,
            self.lease[1].warm_replayed,
            self.egress[0].2,
            self.egress[1].2,
            self.kernel_dropped,
            self.tee_dropped,
            self.edge_cpu_s,
            self.process_cpu_s,
        )
    }
}

pub(super) const HEADER: &str = "| case | late rule | Mbit/s | median ms | worst late ms | parts >250 ms | worst gap ms | whole | missing | late/promoted/caught up/demoted/reverted/held off/both late | silence rule | lease | egress | drops | cost |\n|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|";

fn env_list(name: &str, default: &str) -> Vec<String> {
    std::env::var(name)
        .unwrap_or_else(|_| default.into())
        .split(',')
        .map(|item| item.trim().to_string())
        .filter(|item| !item.is_empty())
        .collect()
}

/// The bench: LP_CASES (dip50,alt,stop3,both,pause,clean) × LP_MODES
/// (off,on); LP_SCALE divides the frames (1: 247 Mbit/s); LP_OUT keeps each
/// run's raw record as JSON.
#[test]
#[ignore = "a measurement: run it alone, in release"]
fn late_primary_chain_bench() {
    let scale: usize = std::env::var("LP_SCALE").ok().and_then(|v| v.parse().ok()).unwrap_or(1);
    let repair_pct: u32 = std::env::var("LP_REPAIR_PCT").ok().and_then(|v| v.parse().ok()).unwrap_or(5);
    let out = std::env::var("LP_OUT").ok();
    println!("{HEADER}");
    for case in env_list("LP_CASES", "dip50,alt,stop3,both,pause,clean,dead") {
        for mode in env_list("LP_MODES", "off,on") {
            let run = run_case(Case::parse(&case), mode == "on", scale, repair_pct);
            println!("{}", run.row());
            for line in run.timeline() {
                println!("    {line}");
            }
            for (chain, dip) in &run.dips {
                let from = run.start_us + dip.from_ms * 1_000;
                let (p, s) = run.bytes_between(from, from + 2_000_000);
                println!(
                    "    dip {chain} {}-{} ms: edge video bytes in the 2 s from its start: primary path {:.1} MB, secondary path {:.1} MB",
                    dip.from_ms, dip.to_ms, p as f64 / 1e6, s as f64 / 1e6
                );
            }
            if let Some(dir) = &out {
                std::fs::create_dir_all(dir).unwrap();
                let path = format!("{dir}/{case}-{mode}.json");
                std::fs::write(&path, serde_json::to_vec_pretty(&run.json()).unwrap()).unwrap();
            }
        }
    }
}

/// (a), swept: the dip's start moved across a part's interval in 5 ms
/// steps (0..40 ms), so that the beacon, the promotion, the replay and the
/// demotion fall at every phase of a part. Every step: none missing, none
/// more than 250 ms late, one switch. LP_SCALE (6: 41 Mbit/s; 1: 251).
#[test]
#[ignore = "nine runs of 20 s: run it alone, in release"]
fn a_switch_loses_no_part_wherever_in_a_part_the_dip_starts() {
    let scale: usize = std::env::var("LP_SCALE").ok().and_then(|v| v.parse().ok()).unwrap_or(6);
    let mut failures = Vec::new();
    for shift_ms in (0..=40).step_by(5) {
        let run = run_case_shifted(Case::Dip50, true, scale, 5, shift_ms);
        let score = run.score();
        let last = run.late.last().map(|(_, s)| *s).unwrap_or_default();
        eprintln!(
            "shift {shift_ms} ms: whole {}/{}, worst {:.0} ms, gap {:.0} ms, promoted {} caught up {} replay from {}",
            score.measured - score.missing.len(),
            score.measured,
            score.worst_late_ms,
            score.worst_gap_ms,
            last.promoted,
            last.caught_up,
            last.last_replay_from,
        );
        if !score.missing.is_empty() || score.worst_late_ms > 150.0 || score.worst_gap_ms > 500.0 || last.promoted != 1 {
            failures.push((shift_ms, score.missing.clone(), score.worst_late_ms));
        }
    }
    assert!(failures.is_empty(), "{failures:?}");
}

/// (a) in the suite, at a sixth of the rate (41 Mbit/s): chain A's
/// first-hop egress at 50 % for 6 s. The edge leaves its late primary: no
/// part at the viewer more than 250 ms late against its median, no gap
/// over 500 ms, none missing, none more than 150 ms late (the target); one
/// switch, made before the break.
#[test]
fn a_late_first_hop_is_left_for_the_secondary_chain_without_a_late_part() {
    // LP_SCALE=1: the same at 251 Mbit/s (alone, in release).
    let scale: usize = std::env::var("LP_SCALE").ok().and_then(|v| v.parse().ok()).unwrap_or(6);
    let run = run_case(Case::Dip50, true, scale, 5);
    let score = run.score();
    let last = run.late.last().map(|(_, s)| *s).unwrap_or_default();
    eprintln!("{}", run.row());
    for line in run.timeline() {
        eprintln!("    {line}");
    }
    assert!(score.missing.is_empty(), "missing {:?}", score.missing);
    assert!(score.worst_late_ms <= 150.0, "worst part {:.0} ms late", score.worst_late_ms);
    assert!(score.worst_gap_ms <= 500.0, "gap {:.0} ms", score.worst_gap_ms);
    assert_eq!((last.promoted, last.caught_up, last.reverted), (1, 1, 0), "{last:?}");
    assert_eq!(run.lease[0].primary_demotions, 1, "Ra demoted to repair");
    assert!(run.lease[1].warm_replayed > 0, "Rb replayed its warm ring");
}

/// (g) A primary that is never heard while the secondary shows the stream
/// (its repair) is silent, and is promoted after the silence; a node that
/// hears nothing at all promotes nothing. Fails on 74d0c04: it stays
/// arming, waiting for a first primary source.
#[tokio::test]
async fn a_primary_never_heard_is_promoted_once_the_secondary_shows_the_stream() {
    let target = UdpSocket::bind((Ipv4Addr::LOCALHOST, 0)).await.unwrap();
    let args = Args::try_parse_from([
        "av-mesh".to_owned(),
        "--relay-failover-controller".to_owned(),
        format!("127.0.0.1:0={}", target.local_addr().unwrap()),
        "--relay-topology-generation".to_owned(),
        FAST_GENERATION.to_string(),
        "--relay-subscription-id".to_owned(),
        FAST_SUBSCRIPTION.to_string(),
        "--relay-primary-silence-ms".to_owned(),
        "100".to_owned(),
    ])
    .unwrap();
    let mut controller = RelayFailoverController::bind(&args).await.unwrap().unwrap();
    let base = Instant::now();
    for ms in (0..=500).step_by(25) {
        controller.tick(base + Duration::from_millis(ms)).await;
    }
    assert_eq!(controller.snapshot().promotions, 0, "nothing heard: nothing promoted");
    let repair = RelayDatagramObservation {
        role: MediaDatagramRole::Repair,
        decoded: false,
    };
    let mut promoted_at = None;
    for ms in (500..=800).step_by(25) {
        let now = base + Duration::from_millis(ms);
        controller.observe(RelayIngressParentPath::Secondary, repair, now);
        controller.tick(now).await;
        if promoted_at.is_none() && controller.snapshot().promotions == 1 {
            promoted_at = Some(ms);
        }
    }
    let snapshot = controller.snapshot();
    assert_eq!(snapshot.promotions, 1, "{snapshot:?}");
    assert_eq!(snapshot.state, RelayFailoverControllerState::Promoted);
    assert_eq!(promoted_at, Some(600), "the silence after the secondary was first heard");
    // The command the secondary's listener got last promotes it.
    let mut buffer = [0_u8; 64];
    let mut last = None;
    while let Ok(Ok((len, _))) =
        tokio::time::timeout(Duration::from_millis(50), target.recv_from(&mut buffer)).await
    {
        if let Ok(command) = relay_session::FailoverLeaseCommand::decode(&buffer[..len]) {
            last = Some(command.mode);
        }
    }
    assert_eq!(last, Some(FailoverForwardMode::SourceAndRepair));
}
