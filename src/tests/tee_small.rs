//! teeperf2: the small-part lane's tee on an edge as a node runs it (cmpd9:
//! `tee-audio` at 12-22 % of a core on a 2-vCPU edge for one 1 ms stream
//! with no viewer, about 72 µs a part). An edge (`LaneEdge`: fast lane,
//! hole trigger at the deploy's 15 ms, hop journal) with part repair and a
//! decode pool, fed one stream of 1,000 one-symbol parts a second from
//! both its parents, as they forward it. Its processor time per part (the
//! `nt-tee-audio` thread), and the delay from a part's first datagram's
//! arrival (the kernel's time, `relay_first`) to its commit
//! (`relay_decoded`), p50 / p99 / max.
//!
//! Run it alone, in release, with `--ignored`, the node on two CPUs:
//! `taskset -c A,B av_mesh-… tee_small -- --ignored --nocapture` with
//! `TS_SOURCE_CPUS` (e.g. "0-27") the source's CPUs. Env: TS_SECONDS (10),
//! TS_STREAMS (1), TS_PARENTS (2).

use super::fast_lane::LaneEdge;
use super::video_throughput::threads_cpu_ns;
use super::*;

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(default)
}

fn source_cpus() -> Option<Vec<usize>> {
    let value = std::env::var("TS_SOURCE_CPUS").ok()?;
    let (from, to) = value.split_once('-')?;
    Some((from.parse().ok()?..=to.parse().ok()?).collect())
}

fn pin_to(cpus: &[usize]) {
    // SAFETY: a zeroed cpu_set_t is the empty set; CPU_SET writes within it.
    unsafe {
        let mut set: libc::cpu_set_t = std::mem::zeroed();
        for cpu in cpus {
            libc::CPU_SET(*cpu, &mut set);
        }
        libc::sched_setaffinity(0, std::mem::size_of::<libc::cpu_set_t>(), &set);
    }
}

fn quantiles(mut values: Vec<f64>) -> (f64, f64, f64, usize) {
    values.sort_by(f64::total_cmp);
    if values.is_empty() {
        return (f64::NAN, f64::NAN, f64::NAN, 0);
    }
    let at = |q: f64| values[((values.len() - 1) as f64 * q) as usize];
    (at(0.5), at(0.99), values[values.len() - 1], values.len())
}

#[test]
#[ignore = "a measurement: run it alone, in release, the node on two CPUs"]
fn edge_small_lane_tee_cost() {
    let _ = crate::memory::tune_allocator(true);
    let seconds = env_u64("TS_SECONDS", 10);
    let streams = env_u64("TS_STREAMS", 1);
    let parents = env_u64("TS_PARENTS", 2).clamp(1, 2) as usize;
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    let edge = rt.block_on(async {
        LaneEdge::start_with_holes(
            Ipv4Addr::new(127, 0, 0, 1),
            Duration::from_millis(edge_holes::DEFAULT_EDGE_HOLE_DISTANCE_MS),
            |config| {
                config.part_repair = Some(fast_plane::part_repair::PartRepair::start(
                    fast_plane::part_repair::PartRepairConfig::default(),
                    relay_session::RelayLimits::default(),
                ));
                config.decode_pool = fast_plane::decode_pool::DecodePool::start(
                    1,
                    fast_plane::decode_pool::DECODE_QUEUE_BYTES,
                );
            },
        )
        .await
    });
    let deadline = now_unix_us() + 600_000_000;
    let total = (seconds + 1) * 1_000;
    let parts: Vec<Vec<Vec<u8>>> = (0..total)
        .map(|sequence| {
            (0..streams)
                .map(|stream| {
                    let mut symbols = fast_audio_symbols(7_001 + stream, sequence, deadline);
                    assert_eq!(symbols.len(), 1, "one-symbol parts");
                    symbols.pop().unwrap()
                })
                .collect()
        })
        .collect();
    let fds: Vec<_> = (0..parents).map(|index| edge.forwarder_fd(index)).collect();
    let targets: Vec<_> = (0..parents).map(|index| edge.relay_port(index, false)).collect();
    let mut sent_us = vec![0_u64; total as usize];
    let source = source_cpus();
    // The TSC at the window's start, and its cycles a ns.
    let mut tsc = ((0_u64, Instant::now()), 1.0_f64);
    let (cpu, window_s) = std::thread::scope(|scope| {
        let sent_us = &mut sent_us;
        let tsc = &mut tsc;
        let parts = &parts;
        let (fds, targets) = (&fds, &targets);
        scope
            .spawn(move || {
                if let Some(cpus) = &source {
                    pin_to(cpus);
                }
                let start = Instant::now() + Duration::from_millis(20);
                let mut window = (0_u64, Instant::now());
                for (sequence, symbols) in parts.iter().enumerate() {
                    let due = start + Duration::from_millis(sequence as u64);
                    // Asleep for most of the gap (a profile's samples are
                    // the node's), then to the µs.
                    let left = due.saturating_duration_since(Instant::now());
                    if left > Duration::from_micros(150) {
                        std::thread::sleep(left - Duration::from_micros(120));
                    }
                    while Instant::now() < due {
                        std::hint::spin_loop();
                    }
                    if sequence == 1_000 {
                        window = (threads_cpu_ns(&["nt-tee-audio"]), Instant::now());
                        fast_plane::relay::stage_clock::reset();
                        tsc.0 = (fast_plane::relay::stage_clock::now(), Instant::now());
                    }
                    sent_us[sequence] = now_unix_us();
                    // Each parent forwards the part: the first copy is
                    // teed, the second is a duplicate.
                    for (fd, target) in fds.iter().zip(targets) {
                        let _ = fast_plane::sys::send_batch(*fd, symbols.len(), |index| {
                            (&symbols[index][..], *target)
                        });
                    }
                }
                std::thread::sleep(Duration::from_millis(200));
                let cpu = threads_cpu_ns(&["nt-tee-audio"]).saturating_sub(window.0);
                let (t0, i0) = tsc.0;
                tsc.1 = (fast_plane::relay::stage_clock::now() - t0) as f64
                    / i0.elapsed().as_nanos() as f64;
                (cpu, window.1.elapsed().as_secs_f64())
            })
            .join()
            .unwrap()
    });
    let measured = ((total - 1_000) * streams) as f64;
    let journal = edge.cache.hops().expect("the edge keeps a journal");
    let mut arrival_to_commit = Vec::new();
    let mut sent_to_commit = Vec::new();
    for stream in 0..streams {
        let events = journal.events(HopQuery {
            since_us: None,
            stream: Some(7_001 + stream),
        });
        let mut first = HashMap::new();
        for event in &events {
            if event.stage == HopStage::RelayFirst {
                first.insert(event.seq, event.t_us);
            }
        }
        for event in events.iter().filter(|event| event.stage == HopStage::RelayDecoded) {
            if event.seq < 1_000 {
                continue;
            }
            if let Some(at) = first.get(&event.seq) {
                arrival_to_commit.push(event.t_us.saturating_sub(*at) as f64);
            }
            if let Some(at) = sent_us.get(event.seq as usize) {
                sent_to_commit.push(event.t_us.saturating_sub(*at) as f64);
            }
        }
    }
    let (a50, a99, amax, n) = quantiles(arrival_to_commit);
    let (s50, s99, smax, _) = quantiles(sent_to_commit);
    let snapshot = edge.cache.relay_ingress_snapshot();
    println!(
        "edge small lane: {streams} stream(s) x 1,000 one-symbol parts/s from {parents} parent(s), {seconds} s: \
         tee-audio {:.1} % of a CPU, {:.1} µs a part; arrival->commit p50 {a50:.0} µs, p99 {a99:.0} \
         µs, max {amax:.0} µs ({n} parts); sent->commit p50 {s50:.0} µs, p99 {s99:.0} µs, max {smax:.0} \
         µs; decoded {}, tee_dropped {}",
        cpu as f64 / 1e7 / window_s,
        cpu as f64 / 1e3 / measured,
        snapshot.decoded_objects,
        snapshot.fast_plane.tee_dropped,
    );
    let names = [
        "item", "view+edge", "receiver", "pre-commit", "commit", "post-commit", "holes", "batch",
    ];
    let mut line = String::from("  stages, µs a part:");
    for (at, name) in names.iter().enumerate() {
        let cycles = fast_plane::relay::stage_clock::CYCLES[at].load(Ordering::Relaxed) as f64;
        line.push_str(&format!(" {name} {:.2}", cycles / tsc.1 / 1e3 / measured));
    }

    println!("{line}");
    rt.block_on(edge.stop());
}
