//! Tests for egress client builder, egress IP verification, SessionGateway,
//! and source-scan enforcement (Plan 0028 Phase B3/B4/B5/B8).

use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use chrono::{DateTime, Utc};
use tantra_core::{
    Clock, EgressConfig, EgressError, HolderId, LeaseError, LeaseGrant, SecretString, SessionKey,
    SessionLease,
};
use tantra_exec_auth::{
    GatewayState, HttpEgressCheck, SessionGateway, build_http_client, verify_egress_ip,
    verify_live_egress,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[test]
fn build_http_client_validates_egress_config() {
    let bad_scheme = EgressConfig {
        proxy_url: Some(SecretString::new("ftp://proxy.local:8080")),
        ..Default::default()
    };
    assert!(matches!(
        build_http_client(&bad_scheme, Duration::from_secs(5)),
        Err(EgressError::InvalidConfig(_))
    ));

    let empty_no_proxy = EgressConfig {
        no_proxy: vec!["".to_owned()],
        ..Default::default()
    };
    assert!(matches!(
        build_http_client(&empty_no_proxy, Duration::from_secs(5)),
        Err(EgressError::InvalidConfig(_))
    ));

    let valid = EgressConfig {
        bind_addr: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
        proxy_url: Some(SecretString::new("http://127.0.0.1:8888")),
        no_proxy: vec!["localhost".to_owned(), "127.0.0.1".to_owned()],
    };
    build_http_client(&valid, Duration::from_secs(5)).expect("valid egress config must build");
}

#[tokio::test]
async fn loopback_http_request_and_live_egress_check() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback");
    let addr = listener.local_addr().expect("local addr");

    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.expect("accept");
            let mut buf = [0u8; 512];
            let _ = stream.read(&mut buf).await;
            let body = "203.0.113.42";
            let resp = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                body.len(),
                body
            );
            stream.write_all(resp.as_bytes()).await.expect("write");
        }
    });

    let client = build_http_client(&EgressConfig::default(), Duration::from_secs(2))
        .expect("default egress client");
    let url = format!("http://{addr}/ip");

    let resp = client.get(&url).send().await.expect("loopback GET");
    assert_eq!(resp.text().await.expect("body"), "203.0.113.42");

    let check = HttpEgressCheck::with_endpoint(client, &url);
    let allowed = [IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42))];
    let verified = verify_live_egress(&check, &allowed)
        .await
        .expect("allowed IP must pass");
    assert_eq!(verified, allowed[0]);

    server.await.expect("server task");
}

#[test]
fn egress_check_fails_closed_on_mismatch_and_unreachable() {
    let observed = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10));
    let allowed = [IpAddr::V4(Ipv4Addr::new(203, 0, 113, 42))];
    let static_check = HttpEgressCheck::from_ip(observed);

    let err = verify_egress_ip(&static_check, &allowed).expect_err("mismatch must fail closed");
    assert_eq!(
        err,
        EgressError::IpMismatch {
            observed,
            allowed: allowed.to_vec(),
        }
    );

    let client =
        build_http_client(&EgressConfig::default(), Duration::from_millis(250)).expect("client");
    // Port 1 on loopback refuses connections immediately.
    let unreachable_check = HttpEgressCheck::with_endpoint(client, "http://127.0.0.1:1/ip");
    let err =
        verify_egress_ip(&unreachable_check, &allowed).expect_err("unreachable must fail closed");
    assert!(matches!(err, EgressError::CheckFailed(_)));
}

struct MockClock(Mutex<DateTime<Utc>>);

impl MockClock {
    fn new(now: DateTime<Utc>) -> Self {
        Self(Mutex::new(now))
    }
}

impl Clock for MockClock {
    fn now(&self) -> DateTime<Utc> {
        *self.0.lock().expect("clock")
    }
}

struct FailingRenewLease {
    clock: Arc<MockClock>,
    fail_renew: AtomicBool,
    released: AtomicBool,
}

impl SessionLease for FailingRenewLease {
    fn acquire(
        &self,
        _key: &SessionKey,
        _holder: &HolderId,
        ttl: Duration,
    ) -> Result<LeaseGrant, LeaseError> {
        let now = self.clock.now();
        Ok(LeaseGrant {
            epoch: 7,
            expires_at: now + chrono::Duration::from_std(ttl).expect("ttl"),
        })
    }

    fn renew(
        &self,
        _key: &SessionKey,
        grant: &LeaseGrant,
        ttl: Duration,
    ) -> Result<LeaseGrant, LeaseError> {
        if self.fail_renew.load(Ordering::SeqCst) {
            return Err(LeaseError::Unavailable(
                tantra_core::PortError::ConnectionFailed("lease backend down".to_owned()),
            ));
        }
        let now = self.clock.now();
        Ok(LeaseGrant {
            epoch: grant.epoch,
            expires_at: now + chrono::Duration::from_std(ttl).expect("ttl"),
        })
    }

    fn release(&self, _key: &SessionKey, _grant: &LeaseGrant) -> Result<(), LeaseError> {
        self.released.store(true, Ordering::SeqCst);
        Ok(())
    }
}

#[tokio::test]
async fn session_gateway_refuses_new_orders_on_renew_failure_allows_cancels_until_expiry() {
    let t0 = DateTime::parse_from_rfc3339("2026-06-01T09:15:00Z")
        .expect("ts")
        .with_timezone(&Utc);
    let clock = Arc::new(MockClock::new(t0));
    let lease = Arc::new(FailingRenewLease {
        clock: Arc::clone(&clock),
        fail_renew: AtomicBool::new(true),
        released: AtomicBool::new(false),
    });

    let key = SessionKey::try_new("zerodha", "gw-key-1").expect("key");
    let holder = HolderId::try_new("gw-node-1").expect("holder");
    let ttl = Duration::from_millis(90);

    let gw = SessionGateway::acquire_and_start_with_clock(
        Arc::clone(&lease) as Arc<dyn SessionLease>,
        key,
        holder,
        ttl,
        Arc::clone(&clock) as Arc<dyn Clock>,
    )
    .await
    .expect("gateway start");

    let grant = gw.current_grant().expect("active grant");
    assert_eq!(gw.state(), GatewayState::Active(grant));
    gw.check_new_order(t0, grant.epoch)
        .expect("active allows new");
    gw.check_cancel(t0, grant.epoch)
        .expect("active allows cancel");

    // Stale epoch is always refused.
    assert_eq!(
        gw.check_new_order(t0, grant.epoch - 1),
        Err(LeaseError::Expired)
    );
    assert_eq!(
        gw.check_cancel(t0, grant.epoch - 1),
        Err(LeaseError::Expired)
    );

    // Wait for first renew tick (ttl / 3 = 30ms); clock is still < expires_at.
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(gw.state(), GatewayState::RenewFailed(grant));
    assert_eq!(
        gw.check_new_order(t0, grant.epoch),
        Err(LeaseError::Expired)
    );
    gw.check_cancel(t0, grant.epoch)
        .expect("RenewFailed still allows cancels before expires_at");

    // Once past expires_at, even cancels are refused.
    let expired_at = grant.expires_at + chrono::Duration::seconds(1);
    assert_eq!(
        gw.check_cancel(expired_at, grant.epoch),
        Err(LeaseError::Expired)
    );

    gw.shutdown().await.expect("shutdown");
    assert_eq!(gw.state(), GatewayState::Expired);
    assert!(lease.released.load(Ordering::SeqCst));
}

#[test]
fn no_reqwest_client_builder_outside_egress_module() {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let crates_dir = manifest_dir
        .parent()
        .expect("crates dir")
        .canonicalize()
        .expect("canonicalize crates dir");

    let mut violations = Vec::new();
    for entry in std::fs::read_dir(&crates_dir).expect("read crates dir") {
        let entry = entry.expect("dir entry");
        let src_dir = entry.path().join("src");
        if !src_dir.is_dir() {
            continue;
        }
        collect_builder_violations(&src_dir, &mut violations);
    }

    assert!(
        violations.is_empty(),
        "found reqwest::Client::builder outside egress.rs: {violations:?}"
    );
}

fn collect_builder_violations(dir: &Path, violations: &mut Vec<String>) {
    for entry in std::fs::read_dir(dir).expect("read src dir") {
        let entry = entry.expect("entry");
        let path = entry.path();
        if path.is_dir() {
            collect_builder_violations(&path, violations);
        } else if path.extension().and_then(|e| e.to_str()) == Some("rs") {
            let is_egress = path.file_name().and_then(|n| n.to_str()) == Some("egress.rs");
            if is_egress {
                continue;
            }
            let content = std::fs::read_to_string(&path).expect("read rs file");
            if content.contains("reqwest::Client::builder") {
                violations.push(path.display().to_string());
            }
        }
    }
}
