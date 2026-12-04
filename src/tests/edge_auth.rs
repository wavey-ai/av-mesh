//! Edge authentication (`needletail-edge-auth`) tests covering HTTP/LL-HLS,
//! admin route gating, WebTransport audio-epoch & media ingest, and Client-UDP.

use super::compact_lane::Payload;
use super::*;
use av_mesh::client_udp::{
    encode_subscribe_with_ticket, Control, RepairPolicy,
};
use needletail_edge_auth::{
    sign_ticket, sign_ticket_b64, tenant_id_from_str, AuthControlSnapshot, AuthError,
    EdgeAuthGate, EdgeTicketClaims, TenantCaps, FLAG_WILDCARD_STREAM, PERM_ADMIN, PERM_LISTEN,
    PERM_PUBLISH, TICKET_VERSION,
};
use tokio::time::timeout;

const TEST_KEY: [u8; 32] = [0x33u8; 32];
const STREAM_A: u64 = 801;
const STREAM_B: u64 = 802;

fn make_gate() -> EdgeAuthGate {
    EdgeAuthGate::new(AuthControlSnapshot::with_single_key(1, TEST_KEY))
}

fn mint_claims(
    tenant: &str,
    stream_id: u64,
    perms: u8,
    flags: u16,
    session_id: u64,
    exp_sec: u32,
    grant_epoch: u32,
) -> EdgeTicketClaims {
    EdgeTicketClaims {
        version: TICKET_VERSION,
        perms,
        kid: 1,
        flags,
        tenant_id: tenant_id_from_str(tenant),
        stream_id,
        session_id,
        exp_sec,
        grant_epoch,
    }
}

fn future_exp() -> u32 {
    (now_unix_sec() + 3600) as u32
}

async fn seeded_router_with_gate(gate: EdgeAuthGate) -> (AppRouter, Arc<CacheMeshHandle>) {
    let cache =
        LiveTsCache::with_ring(STREAM_A, Duration::from_millis(200), 400, 128, 64, 8, 0).await;
    let mesh = Arc::new(
        CacheMesh::new(
            Arc::clone(&cache.chunk_cache),
            CacheMeshConfig::new("edge-auth-test", "uk", unused_loopback_addr())
                .with_role(playlists::mesh::CacheMeshRole::Edge),
        )
        .start()
        .await
        .unwrap(),
    );
    for sequence in 0..8 {
        let (envelope, _) = Payload::Opus1.envelope(STREAM_A, sequence);
        cache.commit_stream_payload(STREAM_A, envelope).await.unwrap();
    }
    let router = app_router_for_tests(Arc::clone(&cache), Arc::clone(&mesh))
        .with_edge_auth(Some(gate));
    (router, mesh)
}

#[tokio::test]
async fn http_llhls_enforces_edge_auth_meters_egress_and_propagates_query_ticket() {
    let gate = make_gate();
    let tenant_id = tenant_id_from_str("prj_hls");
    let (router, mesh) = seeded_router_with_gate(gate.clone()).await;

    let valid_b64 = sign_ticket_b64(
        &mint_claims("prj_hls", STREAM_A, PERM_LISTEN, 0, 1001, future_exp(), 1),
        &TEST_KEY,
    );
    let wrong_stream_b64 = sign_ticket_b64(
        &mint_claims("prj_hls", STREAM_B, PERM_LISTEN, 0, 1002, future_exp(), 1),
        &TEST_KEY,
    );
    let publish_only_b64 = sign_ticket_b64(
        &mint_claims("prj_hls", STREAM_A, PERM_PUBLISH, 0, 1003, future_exp(), 1),
        &TEST_KEY,
    );
    let expired_b64 = sign_ticket_b64(
        &mint_claims("prj_hls", STREAM_A, PERM_LISTEN, 0, 1004, 1_000, 1),
        &TEST_KEY,
    );
    let bad_mac_b64 = sign_ticket_b64(
        &mint_claims("prj_hls", STREAM_A, PERM_LISTEN, 0, 1005, future_exp(), 1),
        &[0x99u8; 32],
    );

    // 401 Unauthorized on missing, malformed, expired, and bad MAC
    let missing = get_for_tests(&router, &format!("/live/{STREAM_A}/master.m3u8")).await;
    assert_eq!(missing.status, StatusCode::UNAUTHORIZED);

    let malformed = get_for_tests(&router, &format!("/live/{STREAM_A}/master.m3u8?t=not-a-ticket")).await;
    assert_eq!(malformed.status, StatusCode::UNAUTHORIZED);

    let expired = get_for_tests(
        &router,
        &format!("/live/{STREAM_A}/master.m3u8?t={expired_b64}"),
    )
    .await;
    assert_eq!(expired.status, StatusCode::UNAUTHORIZED);

    let bad_mac = get_for_tests(
        &router,
        &format!("/live/{STREAM_A}/master.m3u8?t={bad_mac_b64}"),
    )
    .await;
    assert_eq!(bad_mac.status, StatusCode::UNAUTHORIZED);

    // 403 Forbidden on wrong stream and wrong permission
    let wrong_stream = get_for_tests(
        &router,
        &format!("/live/{STREAM_A}/stream.m3u8?t={wrong_stream_b64}"),
    )
    .await;
    assert_eq!(wrong_stream.status, StatusCode::FORBIDDEN);

    let wrong_perm = get_for_tests(
        &router,
        &format!("/live/{STREAM_A}/stream.m3u8?t={publish_only_b64}"),
    )
    .await;
    assert_eq!(wrong_perm.status, StatusCode::FORBIDDEN);

    // 200 OK on master.m3u8 with ?t=<ticket>, propagating ?t= to variant URIs
    let master_resp = get_for_tests(
        &router,
        &format!("/live/{STREAM_A}/master.m3u8?t={valid_b64}"),
    )
    .await;
    assert_eq!(master_resp.status, StatusCode::OK);
    let master_len = master_resp.body.as_ref().map_or(0, Bytes::len) as u64;
    let master_body = body_text(master_resp);
    assert!(
        master_body.contains(&format!("/live/{STREAM_A}/stream.m3u8?t={valid_b64}")),
        "master.m3u8 must propagate ?t= onto variant playlist URI:\n{master_body}"
    );

    // 200 OK on stream.m3u8 with ?t=<ticket>, propagating ?t= onto part/init URIs
    let media_resp = get_for_tests(
        &router,
        &format!("/live/{STREAM_A}/stream.m3u8?t={valid_b64}"),
    )
    .await;
    assert_eq!(media_resp.status, StatusCode::OK);
    let media_len = media_resp.body.as_ref().map_or(0, Bytes::len) as u64;
    let media_body = body_text(media_resp);
    assert!(
        media_body.contains(&format!("?t={valid_b64}")),
        "stream.m3u8 must propagate ?t= onto media URIs:\n{media_body}"
    );

    // 200 OK on part via Authorization: Bearer header
    let part_req = Request::builder()
        .method(Method::GET)
        .uri(format!("/live/{STREAM_A}/part0.mp4"))
        .header(http::header::AUTHORIZATION, format!("Bearer {valid_b64}"))
        .body(())
        .unwrap();
    let part_resp = router.route(part_req).await.unwrap();
    assert_eq!(part_resp.status, StatusCode::OK);
    let part_len = part_resp.body.as_ref().map_or(0, Bytes::len) as u64;
    assert!(part_len > 0);

    // Verify TenantMeter recorded exact request count and egress bytes
    let usage = gate.meter().snapshot();
    let entry = usage
        .iter()
        .find(|u| u.tenant_id == tenant_id.to_string() && u.stream_id == STREAM_A.to_string())
        .expect("tenant usage entry recorded");
    assert_eq!(entry.requests, 3);
    assert_eq!(entry.bytes_out, master_len + media_len + part_len);

    // 1-second snapshot bump revokes tenant epoch immediately -> 403 Forbidden
    let mut next_snap = AuthControlSnapshot::with_single_key(1, TEST_KEY);
    next_snap.version = 2;
    next_snap.tenant_min_epoch.insert(tenant_id, 2);
    assert!(gate.apply_snapshot(next_snap));

    let revoked = get_for_tests(
        &router,
        &format!("/live/{STREAM_A}/stream.m3u8?t={valid_b64}"),
    )
    .await;
    assert_eq!(revoked.status, StatusCode::FORBIDDEN);

    // Suspended tenant -> 403 Forbidden even for a fresh epoch ticket
    let fresh_b64 = sign_ticket_b64(
        &mint_claims("prj_hls", STREAM_A, PERM_LISTEN, 0, 1006, future_exp(), 5),
        &TEST_KEY,
    );
    let mut susp_snap = AuthControlSnapshot::with_single_key(1, TEST_KEY);
    susp_snap.version = 3;
    susp_snap.tenant_caps.insert(
        tenant_id,
        TenantCaps {
            suspended: true,
            ..Default::default()
        },
    );
    assert!(gate.apply_snapshot(susp_snap));
    let suspended = get_for_tests(
        &router,
        &format!("/live/{STREAM_A}/stream.m3u8?t={fresh_b64}"),
    )
    .await;
    assert_eq!(suspended.status, StatusCode::FORBIDDEN);

    mesh.shutdown();
}

#[tokio::test]
async fn admin_routes_require_perm_admin_or_isolated_admin_bind() {
    let gate = make_gate();
    let (router, mesh) = seeded_router_with_gate(gate.clone()).await;

    let listen_b64 = sign_ticket_b64(
        &mint_claims(
            "prj_ops",
            0,
            PERM_LISTEN,
            FLAG_WILDCARD_STREAM,
            2001,
            future_exp(),
            1,
        ),
        &TEST_KEY,
    );
    let admin_b64 = sign_ticket_b64(
        &mint_claims(
            "prj_ops",
            0,
            PERM_ADMIN,
            FLAG_WILDCARD_STREAM,
            2002,
            future_exp(),
            1,
        ),
        &TEST_KEY,
    );

    let get_paths = [
        "/api/mesh",
        "/api/mesh/local",
        "/api/status",
        "/api/node",
        "/api/stats",
        "/metrics",
        "/api/hops",
        "/api/stalls",
        "/api/auth/status",
    ];
    for path in get_paths {
        // Missing ticket -> 401
        let missing = get_for_tests(&router, path).await;
        assert_eq!(missing.status, StatusCode::UNAUTHORIZED, "missing ticket on {path}");

        // PERM_LISTEN ticket -> 403
        let req_listen = Request::builder()
            .method(Method::GET)
            .uri(path)
            .header(http::header::AUTHORIZATION, format!("Bearer {listen_b64}"))
            .body(())
            .unwrap();
        let forbidden = router.route(req_listen).await.unwrap();
        assert_eq!(forbidden.status, StatusCode::FORBIDDEN, "PERM_LISTEN on {path}");

        // PERM_ADMIN ticket -> 200
        let req_admin = Request::builder()
            .method(Method::GET)
            .uri(path)
            .header(http::header::AUTHORIZATION, format!("Bearer {admin_b64}"))
            .body(())
            .unwrap();
        let ok = router.route(req_admin).await.unwrap();
        assert_eq!(ok.status, StatusCode::OK, "PERM_ADMIN on {path}");

        if path == "/api/auth/status" {
            let parsed: serde_json::Value =
                serde_json::from_slice(ok.body.as_ref().unwrap()).unwrap();
            assert_eq!(parsed["enabled"], true);
            assert!(parsed["metrics"]["mac_verifications"].as_u64().unwrap() >= 1);
            assert!(parsed["usage"].is_array());
        }
    }

    // POST /api/control/warm-stream via route_body: 401 missing, 403 listen, 202 admin
    let post_control = |auth_header: Option<String>| {
        let mut builder = Request::builder()
            .method(Method::POST)
            .uri("/api/control/warm-stream");
        if let Some(h) = auth_header {
            builder = builder.header(http::header::AUTHORIZATION, h);
        }
        let req = builder.body(()).unwrap();
        let body: BodyStream = Box::pin(futures_util::stream::iter(vec![Ok(Bytes::from_static(
            br#"{"stream_id":801}"#,
        ))]));
        (req, body)
    };
    let (req, body) = post_control(None);
    assert_eq!(
        router.route_body(req, body).await.unwrap().status,
        StatusCode::UNAUTHORIZED
    );
    let (req, body) = post_control(Some(format!("Bearer {listen_b64}")));
    assert_eq!(
        router.route_body(req, body).await.unwrap().status,
        StatusCode::FORBIDDEN
    );
    let (req, body) = post_control(Some(format!("Bearer {admin_b64}")));
    assert_eq!(
        router.route_body(req, body).await.unwrap().status,
        StatusCode::ACCEPTED
    );

    // PublicOnly mode (when --admin-bind is active) hides admin routes & WS on public port
    let public_only = router.clone().with_admin_routes_mode(AdminRoutesMode::PublicOnly);
    let req_admin = Request::builder()
        .method(Method::GET)
        .uri("/api/auth/status")
        .header(http::header::AUTHORIZATION, format!("Bearer {admin_b64}"))
        .body(())
        .unwrap();
    assert_eq!(public_only.route(req_admin).await.unwrap().status, StatusCode::NOT_FOUND);
    assert!(public_only.websocket_handler("/ws/mesh").is_none());
    assert!(public_only.websocket_handler("/api/mesh/ws").is_none());

    // AdminOnly mode (--admin-bind listener) serves admin routes and hides playback
    let admin_only = router.clone().with_admin_routes_mode(AdminRoutesMode::AdminOnly);
    assert_eq!(
        get_for_tests(&admin_only, "/api/auth/status").await.status,
        StatusCode::OK
    );
    assert_eq!(
        get_for_tests(&admin_only, &format!("/live/{STREAM_A}/stream.m3u8"))
            .await
            .status,
        StatusCode::NOT_FOUND
    );
    assert!(admin_only.websocket_handler("/ws/mesh").is_some());
    assert!(admin_only.websocket_handler("/api/mesh/ws").is_some());

    mesh.shutdown();
}

#[tokio::test]
async fn webtransport_audio_epoch_and_publish_enforce_auth_and_1s_revocation() {
    let gate = make_gate();
    let tenant_id = tenant_id_from_str("prj_wt");
    let (router, mesh) = seeded_router_with_gate(gate.clone()).await;

    // Unscoped WAVEY-AUDIO-EPOCH/1 broadcast-all is rejected when auth is enabled
    let err_v1 = router
        .run_audio_epoch_subscription(AUDIO_EPOCH_SUBSCRIPTION, |_| Ok(()))
        .await;
    assert_eq!(err_v1, Err(AuthError::MissingPermission));

    // WAVEY-AUDIO-EPOCH/2 without ticket -> MissingToken
    let err_missing = router
        .run_audio_epoch_subscription(format!("WAVEY-AUDIO-EPOCH/2 {STREAM_A}").as_bytes(), |_| {
            Ok(())
        })
        .await;
    assert_eq!(err_missing, Err(AuthError::MissingToken));

    // WAVEY-AUDIO-EPOCH/2 with wrong-stream ticket -> StreamMismatch
    let wrong_b64 = sign_ticket_b64(
        &mint_claims("prj_wt", STREAM_B, PERM_LISTEN, 0, 3001, future_exp(), 1),
        &TEST_KEY,
    );
    let err_wrong = router
        .run_audio_epoch_subscription(
            format!("WAVEY-AUDIO-EPOCH/2 {STREAM_A} {wrong_b64}").as_bytes(),
            |_| Ok(()),
        )
        .await;
    assert_eq!(err_wrong, Err(AuthError::StreamMismatch));

    // WAVEY-AUDIO-EPOCH/2 with valid ticket -> admitted, metered, and revoked within 1s
    let valid_b64 = sign_ticket_b64(
        &mint_claims("prj_wt", STREAM_A, PERM_LISTEN, 0, 3002, future_exp(), 1),
        &TEST_KEY,
    );
    let sub_payload = format!("WAVEY-AUDIO-EPOCH/2 {STREAM_A} {valid_b64}").into_bytes();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Bytes>();
    let router_task = router.clone();
    let handle = tokio::spawn(async move {
        router_task
            .run_audio_epoch_subscription(&sub_payload, move |bytes| {
                tx.send(bytes).map_err(|e| e.to_string())
            })
            .await
    });

    // Wait briefly for subscription to attach to broadcast channel
    tokio::time::sleep(Duration::from_millis(30)).await;
    let payload_bytes = Bytes::from_static(b"AEP1-audio-epoch-frame-0001");
    router
        .audio_epochs
        .send(AudioEpochDatagram {
            session_id: Some(STREAM_A),
            bytes: payload_bytes.clone(),
        })
        .unwrap();
    let got = timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("received datagram")
        .unwrap();
    assert_eq!(got, payload_bytes);

    let snap_active = gate.meter().snapshot();
    let entry = snap_active
        .iter()
        .find(|u| u.tenant_id == tenant_id.to_string() && u.stream_id == STREAM_A.to_string())
        .expect("wt meter entry");
    assert_eq!(entry.active_sessions, 1);
    assert_eq!(entry.bytes_out, payload_bytes.len() as u64);

    // Revoke tenant epoch via 1-second snapshot bump -> forwarding stops immediately
    let mut revoked_snap = AuthControlSnapshot::with_single_key(1, TEST_KEY);
    revoked_snap.version = 2;
    revoked_snap.tenant_min_epoch.insert(tenant_id, 2);
    assert!(gate.apply_snapshot(revoked_snap));

    let res = timeout(Duration::from_secs(2), handle)
        .await
        .expect("session closes within 1s after revocation")
        .unwrap();
    assert_eq!(res, Err(AuthError::TenantEpochRevoked));

    // Active session count returns to 0 on Drop
    let snap_after = gate.meter().snapshot();
    let entry_after = snap_after
        .iter()
        .find(|u| u.tenant_id == tenant_id.to_string() && u.stream_id == STREAM_A.to_string())
        .unwrap();
    assert_eq!(entry_after.active_sessions, 0);

    // WebTransport publish ingest gating (unauthenticated rejected, PERM_PUBLISH admitted)
    let mut publish_auth = None;
    let mut admin_auth = None;
    assert_eq!(
        router.authorize_webtransport_publish(Some(STREAM_A), publish_auth),
        Err(AuthError::MissingToken)
    );
    let pub_b64 = sign_ticket_b64(
        &mint_claims("prj_wt", STREAM_A, PERM_PUBLISH, 0, 3003, future_exp(), 3),
        &TEST_KEY,
    );
    let auth_resp = router
        .webtransport_handle_bidi_with_auth(
            Bytes::from(format!("WAVEY-PUBLISH-AUTH/1 {STREAM_A} {pub_b64}")),
            &mut publish_auth,
            &mut admin_auth,
        )
        .await
        .unwrap();
    let auth_json: serde_json::Value = serde_json::from_slice(&auth_resp).unwrap();
    assert_eq!(auth_json["ok"], true);
    assert!(router
        .authorize_webtransport_publish(Some(STREAM_A), publish_auth)
        .is_ok());
    assert_eq!(
        router.authorize_webtransport_publish(Some(STREAM_B), publish_auth),
        Err(AuthError::StreamMismatch)
    );

    mesh.shutdown();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn client_udp_sub_enforces_56b_ntl1_ticket_and_1s_revocation_sweep() {
    let gate = make_gate();
    let tenant_id = tenant_id_from_str("prj_udp");
    let (router, mesh) = seeded_router_with_gate(gate.clone()).await;

    let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let edge_addr = socket.local_addr().unwrap();
    let mut config = edge_udp::EdgeUdpConfig::with_defaults(1_200, 64);
    config.edge_auth = Some(gate.clone());
    config.admit_on_first_part = true;
    config.first_part_at_once = true;
    config.fresh_head = Duration::ZERO;
    let (shutdown_tx, shutdown_rx) = watch::channel(());
    let stats = Arc::clone(&router.edge_udp_stats);
    tokio::spawn(edge_udp::run_edge_udp(
        edge_udp::EdgeSockets::single(socket),
        router.clone(),
        config,
        stats,
        Vec::new(),
        shutdown_rx,
    ));

    let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let mut buf = vec![0_u8; 2_048];
    let make_sub = |stream_id: u64, token: Option<u64>| Control::Subscribe {
        stream_id,
        from_part: None,
        repair: RepairPolicy::default(),
        token,
        fast_lane: false,
        compact: None,
        others: Vec::new(),
        resume: false,
    };

    // 1. Missing ticket -> REFUSED unauthorized
    client
        .send_to(&make_sub(STREAM_A, None).encode(), edge_addr)
        .await
        .unwrap();
    let (len, _) = timeout(Duration::from_secs(2), client.recv_from(&mut buf))
        .await
        .expect("refused for missing ticket")
        .unwrap();
    assert!(
        matches!(
            Control::decode(&buf[..len]),
            Some(Control::Refused { stream_id: STREAM_A, ref reason }) if reason == "unauthorized"
        ),
        "expected REFUSED unauthorized, got {:?}",
        String::from_utf8_lossy(&buf[..len])
    );

    // 2. Wrong-stream 56-byte NTL1 ticket -> REFUSED stream-mismatch
    let wrong_raw = sign_ticket(
        &mint_claims("prj_udp", STREAM_B, PERM_LISTEN, 0, 4001, future_exp(), 1),
        &TEST_KEY,
    );
    client
        .send_to(
            &encode_subscribe_with_ticket(&make_sub(STREAM_A, None), &wrong_raw),
            edge_addr,
        )
        .await
        .unwrap();
    let (len, _) = timeout(Duration::from_secs(2), client.recv_from(&mut buf))
        .await
        .expect("refused for wrong stream")
        .unwrap();
    assert!(
        matches!(
            Control::decode(&buf[..len]),
            Some(Control::Refused { stream_id: STREAM_A, ref reason }) if reason == "stream-mismatch"
        ),
        "expected REFUSED stream-mismatch, got {:?}",
        String::from_utf8_lossy(&buf[..len])
    );

    // 3. Valid 56-byte NTL1 ticket -> TOKEN -> repeat SUB -> OK + media datagrams + metering
    let valid_raw = sign_ticket(
        &mint_claims("prj_udp", STREAM_A, PERM_LISTEN, 0, 4002, future_exp(), 1),
        &TEST_KEY,
    );
    client
        .send_to(
            &encode_subscribe_with_ticket(&make_sub(STREAM_A, None), &valid_raw),
            edge_addr,
        )
        .await
        .unwrap();
    let (len, _) = timeout(Duration::from_secs(2), client.recv_from(&mut buf))
        .await
        .expect("received TOKEN")
        .unwrap();
    let token = match Control::decode(&buf[..len]) {
        Some(Control::Token {
            stream_id: STREAM_A,
            token,
        }) => token,
        other => panic!("expected TOKEN, got {other:?}"),
    };

    client
        .send_to(
            &encode_subscribe_with_ticket(&make_sub(STREAM_A, Some(token)), &valid_raw),
            edge_addr,
        )
        .await
        .unwrap();
    let mut got_ok = false;
    let mut got_media = false;
    let deadline = Instant::now() + Duration::from_secs(2);
    while (!got_ok || !got_media) && Instant::now() < deadline {
        let (len, _) = timeout(Duration::from_secs(2), client.recv_from(&mut buf))
            .await
            .expect("received OK or media")
            .unwrap();
        match Control::decode(&buf[..len]) {
            Some(Control::Subscribed {
                stream_id: STREAM_A,
                ..
            }) => got_ok = true,
            Some(_) => {}
            None => got_media = true,
        }
    }
    assert!(got_ok, "expected OK for authenticated UDP SUB");
    assert!(got_media, "expected media datagrams for authenticated UDP SUB");

    let snap_active = gate.meter().snapshot();
    let entry = snap_active
        .iter()
        .find(|u| u.tenant_id == tenant_id.to_string() && u.stream_id == STREAM_A.to_string())
        .expect("udp meter entry");
    assert_eq!(entry.active_sessions, 1);
    assert!(entry.bytes_out > 0, "expected metered UDP egress bytes > 0");

    // 4. 1-second snapshot epoch bump kicks the peer with REFUSED revoked
    let mut next_snap = AuthControlSnapshot::with_single_key(1, TEST_KEY);
    next_snap.version = 2;
    next_snap.tenant_min_epoch.insert(tenant_id, 2);
    assert!(gate.apply_snapshot(next_snap));

    let mut kicked = false;
    let kick_deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < kick_deadline {
        if let Ok(Ok((len, _))) = timeout(Duration::from_millis(500), client.recv_from(&mut buf)).await
        {
            if matches!(
                Control::decode(&buf[..len]),
                Some(Control::Refused { stream_id: STREAM_A, ref reason }) if reason == "revoked"
            ) {
                kicked = true;
                break;
            }
        }
    }
    assert!(kicked, "expected 1s revocation sweep to kick UDP peer with REFUSED revoked");

    let snap_after = gate.meter().snapshot();
    let entry_after = snap_after
        .iter()
        .find(|u| u.tenant_id == tenant_id.to_string() && u.stream_id == STREAM_A.to_string())
        .unwrap();
    assert_eq!(entry_after.active_sessions, 0);

    let _ = shutdown_tx.send(());
    mesh.shutdown();
}
