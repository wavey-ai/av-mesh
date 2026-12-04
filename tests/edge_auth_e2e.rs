//! End-to-end integration tests for `needletail-edge-auth` running against the
//! compiled `av-mesh` binary (works on both macOS and Linux).

use av_mesh::client_udp::{encode_subscribe_with_ticket, Control, RepairPolicy};
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use bytes::Bytes;
use http::{Method, Request, StatusCode};
use http_body_util::{BodyExt, Full};
use hyper::service::service_fn;
use hyper_util::rt::TokioIo;
use needletail_edge_auth::{
    sign_ticket, sign_ticket_b64, tenant_id_from_str, AuthControlSnapshot, EdgeTicketClaims,
    FLAG_WILDCARD_STREAM, PERM_ADMIN, PERM_LISTEN, PERM_PUBLISH, TICKET_VERSION,
};
use std::net::{SocketAddr, TcpListener as StdTcpListener, UdpSocket as StdUdpSocket};
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::time::timeout;
use tokio_rustls::rustls;

const TEST_KEY: [u8; 32] = [0x5Au8; 32];
const STREAM_A: u64 = 801;
const STREAM_B: u64 = 802;

struct ChildGuard(Child);
impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_tcp_port() -> u16 {
    StdTcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn free_udp_port() -> u16 {
    StdUdpSocket::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn now_sec() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

fn mint(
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

fn write_temp_tls() -> (std::path::PathBuf, std::path::PathBuf) {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])
        .unwrap();
    let dir = std::env::temp_dir().join(format!(
        "av-mesh-edge-auth-test-{}-{}",
        std::process::id(),
        free_tcp_port()
    ));
    std::fs::create_dir_all(&dir).unwrap();
    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    std::fs::write(&cert_path, cert.cert.pem()).unwrap();
    std::fs::write(&key_path, cert.key_pair.serialize_pem()).unwrap();
    (cert_path, key_path)
}

#[derive(Debug)]
struct NoCertVerify;
impl rustls::client::danger::ServerCertVerifier for NoCertVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn verify_tls13_signature(
        &self,
        _message: &[u8],
        _cert: &rustls::pki_types::CertificateDer<'_>,
        _dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        Ok(rustls::client::danger::HandshakeSignatureValid::assertion())
    }
    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}

fn tls_connector() -> tokio_rustls::TlsConnector {
    let cfg = rustls::ClientConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .dangerous()
    .with_custom_certificate_verifier(Arc::new(NoCertVerify))
    .with_no_client_auth();
    tokio_rustls::TlsConnector::from(Arc::new(cfg))
}

async fn https_request_try(
    port: u16,
    method: Method,
    path_and_query: &str,
    auth_bearer: Option<&str>,
    body: Option<&[u8]>,
) -> anyhow::Result<(StatusCode, Vec<u8>)> {
    let tcp = TcpStream::connect(("127.0.0.1", port)).await?;
    let server_name = rustls::pki_types::ServerName::try_from("localhost")?;
    let tls = tls_connector().connect(server_name, tcp).await?;
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(tls)).await?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder()
        .method(method)
        .uri(path_and_query)
        .header("host", format!("127.0.0.1:{port}"));
    if let Some(tok) = auth_bearer {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
    let payload = body.map(Bytes::copy_from_slice).unwrap_or_default();
    let req = builder.body(Full::new(payload))?;
    let resp = sender.send_request(req).await?;
    let status = resp.status();
    let bytes = resp.into_body().collect().await?.to_bytes().to_vec();
    Ok((status, bytes))
}

async fn https_request(
    port: u16,
    method: Method,
    path_and_query: &str,
    auth_bearer: Option<&str>,
    body: Option<&[u8]>,
) -> (StatusCode, Vec<u8>) {
    https_request_try(port, method, path_and_query, auth_bearer, body)
        .await
        .expect("HTTPS request to av-mesh")
}

async fn wait_for_up(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if let Ok(Ok((StatusCode::OK, _))) = timeout(
            Duration::from_millis(500),
            https_request_try(port, Method::GET, "/up", None, None),
        )
        .await
        {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("av-mesh did not become ready on port {port}");
}

async fn spawn_mock_snapshot_server(
    snapshot: Arc<Mutex<AuthControlSnapshot>>,
    expected_bearer: &'static str,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let snap_ref = Arc::clone(&snapshot);
            tokio::spawn(async move {
                let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                    let snap_ref = Arc::clone(&snap_ref);
                    async move {
                        let auth_ok = req
                            .headers()
                            .get("authorization")
                            .and_then(|v| v.to_str().ok())
                            == Some(&format!("Bearer {expected_bearer}"));
                        if !auth_ok {
                            return Ok::<_, hyper::Error>(
                                hyper::Response::builder()
                                    .status(StatusCode::UNAUTHORIZED)
                                    .body(Full::new(Bytes::from_static(b"unauthorized")))
                                    .unwrap(),
                            );
                        }
                        let wire = snap_ref.lock().unwrap().to_wire();
                        let json = serde_json::to_vec(&wire).unwrap();
                        Ok(hyper::Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "application/json")
                            .body(Full::new(Bytes::from(json)))
                            .unwrap())
                    }
                });
                let _ = hyper::server::conn::http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    addr
}

#[tokio::test]
async fn edge_auth_e2e_http_admin_udp_and_1s_snapshot_revocation() {
    let (cert_path, key_path) = write_temp_tls();
    let http_port = free_tcp_port();
    let udp_port = free_udp_port();
    let mesh_port = free_udp_port();
    let fec_port = free_udp_port();
    let media_fec_port = free_udp_port();

    let snap = Arc::new(Mutex::new(AuthControlSnapshot::with_single_key(1, TEST_KEY)));
    let snap_addr = spawn_mock_snapshot_server(Arc::clone(&snap), "poller-secret").await;
    let key_arg = format!("1:{}", URL_SAFE_NO_PAD.encode(TEST_KEY));

    let bin = env!("CARGO_BIN_EXE_av-mesh");
    let child = Command::new(bin)
        .args([
            "--http-port",
            &http_port.to_string(),
            "--mesh-bind",
            &format!("127.0.0.1:{mesh_port}"),
            "--fec-bind",
            &format!("127.0.0.1:{fec_port}"),
            "--media-fec-bind",
            &format!("127.0.0.1:{media_fec_port}"),
            "--client-udp-bind",
            &format!("127.0.0.1:{udp_port}"),
            "--stream-id",
            &STREAM_A.to_string(),
            "--cert",
            cert_path.to_str().unwrap(),
            "--key",
            key_path.to_str().unwrap(),
            "--stall-journal-capacity",
            "0",
            "--hop-journal-capacity",
            "0",
            "--start-warm-ms",
            "0",
            "--edge-auth-key",
            &key_arg,
            "--edge-auth-url",
            &format!("http://{snap_addr}/snapshot"),
            "--edge-auth-bearer",
            "poller-secret",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn av-mesh");
    let _guard = ChildGuard(child);

    wait_for_up(http_port).await;

    let exp = (now_sec() + 3600) as u32;
    let tenant = "prj_e2e";
    let tenant_id = tenant_id_from_str(tenant);
    let listen_a = sign_ticket_b64(&mint(tenant, STREAM_A, PERM_LISTEN, 0, 1, exp, 1), &TEST_KEY);
    let listen_b = sign_ticket_b64(&mint(tenant, STREAM_B, PERM_LISTEN, 0, 2, exp, 1), &TEST_KEY);
    let publish_a = sign_ticket_b64(&mint(tenant, STREAM_A, PERM_PUBLISH, 0, 3, exp, 1), &TEST_KEY);
    let admin_tok = sign_ticket_b64(
        &mint("prj_ops", 0, PERM_ADMIN, FLAG_WILDCARD_STREAM, 4, exp, 1),
        &TEST_KEY,
    );

    // 1. HTTP/LL-HLS enforcement
    assert_eq!(
        https_request(http_port, Method::GET, "/live/master.m3u8", None, None)
            .await
            .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        https_request(
            http_port,
            Method::GET,
            "/live/master.m3u8?t=bad-token",
            None,
            None
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        https_request(
            http_port,
            Method::GET,
            &format!("/live/master.m3u8?t={listen_b}"),
            None,
            None
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        https_request(
            http_port,
            Method::GET,
            &format!("/live/master.m3u8?t={publish_a}"),
            None,
            None
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );

    let (status, master_bytes) = https_request(
        http_port,
        Method::GET,
        &format!("/live/master.m3u8?t={listen_a}"),
        None,
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let master_text = String::from_utf8(master_bytes.clone()).unwrap();
    assert!(
        master_text.contains(&format!("?t={listen_a}")),
        "master.m3u8 must preserve ?t=:\n{master_text}"
    );

    // 2. Admin route gating (401 missing, 403 PERM_LISTEN, 200 PERM_ADMIN)
    for path in ["/api/auth/status", "/api/mesh", "/api/status", "/api/stats", "/metrics"] {
        assert_eq!(
            https_request(http_port, Method::GET, path, None, None).await.0,
            StatusCode::UNAUTHORIZED,
            "missing ticket on {path}"
        );
        assert_eq!(
            https_request(http_port, Method::GET, path, Some(&listen_a), None)
                .await
                .0,
            StatusCode::FORBIDDEN,
            "PERM_LISTEN on {path}"
        );
        let (st, body) =
            https_request(http_port, Method::GET, path, Some(&admin_tok), None).await;
        assert_eq!(st, StatusCode::OK, "PERM_ADMIN on {path}");
        if path == "/api/auth/status" {
            let v: serde_json::Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(v["enabled"], true);
            let usage = v["usage"].as_array().unwrap();
            let entry = usage
                .iter()
                .find(|u| {
                    u["tenant_id"] == tenant_id.to_string()
                        && u["stream_id"] == STREAM_A.to_string()
                })
                .expect("metered egress entry in /api/auth/status");
            assert_eq!(entry["requests"].as_u64().unwrap(), 1);
            assert_eq!(
                entry["bytes_out"].as_u64().unwrap(),
                master_bytes.len() as u64
            );
        }
    }

    // POST /api/control/warm-stream requires PERM_ADMIN
    assert_eq!(
        https_request(
            http_port,
            Method::POST,
            "/api/control/warm-stream",
            None,
            Some(br#"{"stream_id":801}"#),
        )
        .await
        .0,
        StatusCode::UNAUTHORIZED
    );
    assert_eq!(
        https_request(
            http_port,
            Method::POST,
            "/api/control/warm-stream",
            Some(&listen_a),
            Some(br#"{"stream_id":801}"#),
        )
        .await
        .0,
        StatusCode::FORBIDDEN
    );
    assert_eq!(
        https_request(
            http_port,
            Method::POST,
            "/api/control/warm-stream",
            Some(&admin_tok),
            Some(br#"{"stream_id":801}"#),
        )
        .await
        .0,
        StatusCode::ACCEPTED
    );

    // 3. Client-UDP SUB with 56-byte raw NTL1 ticket (missing rejected, wrong stream rejected, valid gets TOKEN)
    let udp_client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
    let edge_udp_addr: SocketAddr = format!("127.0.0.1:{udp_port}").parse().unwrap();
    let sub = Control::Subscribe {
        stream_id: STREAM_A,
        from_part: None,
        repair: RepairPolicy::default(),
        token: None,
        fast_lane: false,
        compact: None,
        others: Vec::new(),
        resume: false,
    };
    let mut buf = vec![0u8; 2048];
    udp_client.send_to(&sub.encode(), edge_udp_addr).await.unwrap();
    let (n, _) = timeout(Duration::from_secs(2), udp_client.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        Control::decode(&buf[..n]),
        Some(Control::Refused { stream_id: STREAM_A, ref reason }) if reason == "unauthorized"
    ));

    let wrong_raw = sign_ticket(&mint(tenant, STREAM_B, PERM_LISTEN, 0, 10, exp, 1), &TEST_KEY);
    udp_client
        .send_to(&encode_subscribe_with_ticket(&sub, &wrong_raw), edge_udp_addr)
        .await
        .unwrap();
    let (n, _) = timeout(Duration::from_secs(2), udp_client.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        Control::decode(&buf[..n]),
        Some(Control::Refused { stream_id: STREAM_A, ref reason }) if reason == "stream-mismatch"
    ));

    let valid_raw = sign_ticket(&mint(tenant, STREAM_A, PERM_LISTEN, 0, 11, exp, 1), &TEST_KEY);
    udp_client
        .send_to(&encode_subscribe_with_ticket(&sub, &valid_raw), edge_udp_addr)
        .await
        .unwrap();
    let (n, _) = timeout(Duration::from_secs(2), udp_client.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        Control::decode(&buf[..n]),
        Some(Control::Token { stream_id: STREAM_A, .. })
    ));

    // 4. 1-second snapshot poller picks up tenant epoch revocation and immediately returns 403
    {
        let mut s = snap.lock().unwrap();
        s.version = 2;
        s.tenant_min_epoch.insert(tenant_id, 2);
    }
    let deadline = Instant::now() + Duration::from_secs(4);
    let mut revoked = false;
    while Instant::now() < deadline {
        let (st, _) = https_request(
            http_port,
            Method::GET,
            &format!("/live/master.m3u8?t={listen_a}"),
            None,
            None,
        )
        .await;
        if st == StatusCode::FORBIDDEN {
            revoked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    assert!(revoked, "1s snapshot poller must propagate epoch revocation");

    // Confirm UDP rejects revoked ticket too
    udp_client
        .send_to(&encode_subscribe_with_ticket(&sub, &valid_raw), edge_udp_addr)
        .await
        .unwrap();
    let (n, _) = timeout(Duration::from_secs(2), udp_client.recv_from(&mut buf))
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        Control::decode(&buf[..n]),
        Some(Control::Refused { stream_id: STREAM_A, ref reason }) if reason == "revoked"
    ));
}

#[tokio::test]
async fn admin_bind_isolates_admin_routes_from_public_port() {
    let (cert_path, key_path) = write_temp_tls();
    let http_port = free_tcp_port();
    let admin_port = free_tcp_port();
    let mesh_port = free_udp_port();
    let fec_port = free_udp_port();
    let media_fec_port = free_udp_port();
    let key_arg = format!("1:{}", URL_SAFE_NO_PAD.encode(TEST_KEY));

    let bin = env!("CARGO_BIN_EXE_av-mesh");
    let child = Command::new(bin)
        .args([
            "--http-port",
            &http_port.to_string(),
            "--admin-bind",
            &format!("127.0.0.1:{admin_port}"),
            "--mesh-bind",
            &format!("127.0.0.1:{mesh_port}"),
            "--fec-bind",
            &format!("127.0.0.1:{fec_port}"),
            "--media-fec-bind",
            &format!("127.0.0.1:{media_fec_port}"),
            "--stream-id",
            &STREAM_A.to_string(),
            "--cert",
            cert_path.to_str().unwrap(),
            "--key",
            key_path.to_str().unwrap(),
            "--stall-journal-capacity",
            "0",
            "--hop-journal-capacity",
            "0",
            "--start-warm-ms",
            "0",
            "--edge-auth-key",
            &key_arg,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn av-mesh");
    let _guard = ChildGuard(child);

    wait_for_up(http_port).await;
    wait_for_up(admin_port).await;

    // Public port hides admin routes (404)
    assert_eq!(
        https_request(http_port, Method::GET, "/api/auth/status", None, None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        https_request(http_port, Method::GET, "/api/mesh", None, None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );

    // Admin port serves admin routes (200) and hides playback (404)
    assert_eq!(
        https_request(admin_port, Method::GET, "/api/auth/status", None, None)
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        https_request(admin_port, Method::GET, "/live/master.m3u8", None, None)
            .await
            .0,
        StatusCode::NOT_FOUND
    );
}
