use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hub_core::config::{CompatMatrix, HubConfig};
use hub_core::env::parse_nul_env;
use hub_core::error::HubError;
use hub_core::mdns::{build_txt_properties, truncate_utf8_bytes};
use hub_core::network::is_allowed_peer_ip;
use hub_core::pairing::{PairingManager, PendingPairDecision};
use hub_core::paths::{HubPaths, is_ignored_browse_dir, resolve_within_roots};
use hub_core::pki::{PkiManager, compute_sas, sha256_hex};
use hub_core::probe::parse_semver_from_output;
use hub_core::runtime::{OutboundMsg, OutboundQueue};
use hub_core::storage::{CURRENT_SCHEMA_VERSION, Database, now_ms, now_secs};
use hub_proto::{
    DeviceKind, ErrorCode, EventKind, HarnessId, MAX_PAIRED_DEVICES, NormMode, OpState,
    PairRequest, PairRevealRequest, PairStartRequest, WS_CLOSE_BACKPRESSURE,
};
use rcgen::{
    CertificateParams, CustomExtension, DistinguishedName, DnType, KeyPair, PKCS_ECDSA_P256_SHA256,
    PKCS_ECDSA_P384_SHA384, SanType,
};
use sha2::{Digest, Sha256};
use std::fs;
use std::net::IpAddr;
use std::path::PathBuf;
use time::{Duration as TimeDuration, OffsetDateTime};
use ulid::Ulid;
use x509_parser::prelude::{FromDer, ParsedExtension, X509Certificate};

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let dir = std::env::temp_dir().join(format!("rdhub-{prefix}-{}", Ulid::new()));
        Self(dir)
    }

    fn path(&self) -> &std::path::Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn generate_p256_csr(cn: &str) -> (KeyPair, String, Vec<u8>) {
    let key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut params = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, cn);
    params.distinguished_name = dn;
    let csr = params.serialize_request(&key).unwrap();
    let pem = csr.pem().unwrap();
    let der = csr.der().to_vec();
    (key, pem, der)
}

#[test]
fn h1_1_data_dir_permissions_config_and_sqlite_migrations() {
    let tmp = TempDir::new("h1-1");
    let paths = HubPaths::from_root(tmp.path());
    paths.ensure_and_validate().unwrap();

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(paths.root()).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(paths.pki_dir()).unwrap().permissions().mode() & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(paths.blobs_dir())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o700
        );
        assert_eq!(
            fs::metadata(paths.logs_dir()).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }

    let cfg = HubConfig::load_or_create(&paths).unwrap();
    assert_eq!(cfg, HubConfig::default());
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(paths.config_file())
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
    }

    let db = Database::open(&paths.db_file()).unwrap();
    assert_eq!(db.schema_version().unwrap(), CURRENT_SCHEMA_VERSION);
    assert_eq!(db.journal_mode().unwrap().to_ascii_lowercase(), "wal");

    let tables = db.table_names().unwrap();
    let expected = vec![
        "blobs",
        "checkpoints",
        "devices",
        "events",
        "invites",
        "items",
        "meta",
        "projects",
        "queue",
        "quotas",
        "receipts",
        "roots",
        "sessions",
        "text_bindings",
        "turns",
        "usage_daily",
    ];
    assert_eq!(
        tables, expected,
        "all 16 tables from 03-hub.md §5 must exist"
    );

    // Secondary sid indexes exist without bumping user_version (older builds can still open it).
    let indexes = db.index_names().unwrap();
    for idx in [
        "idx_events_sid",
        "idx_turns_sid_idx",
        "idx_checkpoints_sid_created",
        "idx_queue_sid",
    ] {
        assert!(indexes.iter().any(|i| i == idx), "missing index {idx}");
    }
    assert_eq!(db.schema_version().unwrap(), 1);

    // List reads go through the separate read-only WAL connection and see committed writes.
    assert!(db.has_reader_connection());
    db.add_root("/tmp/rd-reader-check", now_ms()).unwrap();
    assert_eq!(db.list_roots().unwrap(), vec!["/tmp/rd-reader-check"]);
    let (busy, _, _) = db.wal_checkpoint_truncate().unwrap();
    assert_eq!(busy, 0);
    assert_eq!(db.list_roots().unwrap(), vec!["/tmp/rd-reader-check"]);

    // Fail-closed on looser permissions
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(paths.config_file(), fs::Permissions::from_mode(0o644)).unwrap();
        let err = paths.ensure_and_validate().unwrap_err();
        assert!(matches!(err, HubError::InsecurePermissions { .. }));
        fs::set_permissions(paths.config_file(), fs::Permissions::from_mode(0o600)).unwrap();

        fs::set_permissions(paths.pki_dir(), fs::Permissions::from_mode(0o755)).unwrap();
        let err = paths.ensure_and_validate().unwrap_err();
        assert!(matches!(err, HubError::InsecurePermissions { .. }));
        fs::set_permissions(paths.pki_dir(), fs::Permissions::from_mode(0o700)).unwrap();
    }

    // Reject unknown newer schema version
    drop(db);
    {
        let raw = rusqlite::Connection::open(paths.db_file()).unwrap();
        raw.execute_batch("PRAGMA user_version = 99;").unwrap();
    }
    let err = Database::open(&paths.db_file()).err().unwrap();
    assert!(matches!(
        err,
        HubError::UnsupportedSchemaVersion {
            found: 99,
            max_supported: 1
        }
    ));
}

#[test]
fn h1_2_pki_ca_server_device_certs_and_csr_validation() {
    let tmp = TempDir::new("h1-2");
    let paths = HubPaths::from_root(tmp.path());
    paths.ensure_and_validate().unwrap();
    let db = Database::open(&paths.db_file()).unwrap();

    let pki = PkiManager::load_or_init(&paths, &db).unwrap();
    assert_eq!(pki.instance_id().len(), 26);
    assert!(
        pki.instance_id()
            .bytes()
            .all(|b| matches!(b, b'a'..=b'z' | b'2'..=b'7'))
    );
    assert_eq!(
        pki.server_name(),
        format!("hub-{}.rdhub.internal", pki.instance_id())
    );
    assert_eq!(pki.ca_fingerprint_b64url().len(), 43);

    // Inspect CA fields
    let (_, ca_cert) = X509Certificate::from_der(pki.ca_der()).unwrap();
    let bc = ca_cert.basic_constraints().unwrap().unwrap();
    assert!(bc.value.ca);
    assert_eq!(bc.value.path_len_constraint, Some(0));
    let ca_days = (ca_cert.validity().not_after.timestamp()
        - ca_cert.validity().not_before.timestamp())
        / 86_400;
    assert!((3649..=3651).contains(&ca_days));

    // Inspect Server cert fields & SANs
    let srv_der = pki.server_der();
    let (_, srv_cert) = X509Certificate::from_der(&srv_der).unwrap();
    assert!(!srv_cert.is_ca());
    let srv_days = (srv_cert.validity().not_after.timestamp()
        - srv_cert.validity().not_before.timestamp())
        / 86_400;
    assert!((396..=398).contains(&srv_days));
    let san = srv_cert.subject_alternative_name().unwrap().unwrap();
    let has_stable_dns = san.value.general_names.iter().any(|gn| match gn {
        x509_parser::extensions::GeneralName::DNSName(d) => *d == pki.server_name(),
        _ => false,
    });
    assert!(
        has_stable_dns,
        "server cert SAN must contain stable internal DNS"
    );
    let has_loopback = san.value.general_names.iter().any(|gn| match gn {
        x509_parser::extensions::GeneralName::IPAddress(ip) => ip == &[127, 0, 0, 1],
        _ => false,
    });
    assert!(has_loopback, "server cert SAN must contain 127.0.0.1");

    // Reload PKI from disk -> CA DER & instanceId must remain identical
    let pki2 = PkiManager::load_or_init(&paths, &db).unwrap();
    assert_eq!(pki2.instance_id(), pki.instance_id());
    assert_eq!(pki2.ca_der(), pki.ca_der());
    assert_eq!(pki2.server_der(), pki.server_der());

    // Tampered CSR signature must fail
    let (_, valid_csr_pem, mut valid_csr_der) = generate_p256_csr("RD Agent Hub Device");
    let last_idx = valid_csr_der.len() - 1;
    valid_csr_der[last_idx] ^= 0xff;
    let tampered_pem = format!(
        "-----BEGIN CERTIFICATE REQUEST-----\n{}\n-----END CERTIFICATE REQUEST-----\n",
        base64::engine::general_purpose::STANDARD.encode(&valid_csr_der)
    );
    assert!(pki2.issue_device_cert(&tampered_pem).is_err());

    // Non-P-256 (P-384) CSR must fail
    let p384_key = KeyPair::generate_for(&PKCS_ECDSA_P384_SHA384).unwrap();
    let p384_csr = CertificateParams::default()
        .serialize_request(&p384_key)
        .unwrap()
        .pem()
        .unwrap();
    assert!(pki2.issue_device_cert(&p384_csr).is_err());

    // CSR with rogue extensions (evil SAN + custom extension) -> MUST NOT copy any extensions!
    let rogue_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut rogue_params = CertificateParams::default();
    rogue_params.subject_alt_names = vec![SanType::DnsName("evil.example.com".try_into().unwrap())];
    rogue_params
        .custom_extensions
        .push(CustomExtension::from_oid_content(
            &[1, 3, 6, 1, 4, 1, 99999, 1],
            b"rogue-ext".to_vec(),
        ));
    let rogue_csr_pem = rogue_params
        .serialize_request(&rogue_key)
        .unwrap()
        .pem()
        .unwrap();

    let issued = pki2.issue_device_cert(&rogue_csr_pem).unwrap();
    let (_, dev_cert) = X509Certificate::from_der(&issued.cert_der).unwrap();
    assert!(!dev_cert.is_ca(), "device cert must never be CA");
    assert!(
        dev_cert.subject_alternative_name().unwrap().is_none(),
        "device cert must not copy requester SANs"
    );
    assert!(
        !dev_cert
            .extensions()
            .iter()
            .any(|e| e.oid.to_id_string() == "1.3.6.1.4.1.99999.1"),
        "device cert must not copy custom requester extensions"
    );
    let mut saw_client_auth = false;
    let mut saw_server_auth = false;
    for ext in dev_cert.extensions() {
        if let ParsedExtension::ExtendedKeyUsage(eku) = ext.parsed_extension() {
            saw_client_auth = eku.client_auth;
            saw_server_auth = eku.server_auth;
        }
    }
    assert!(saw_client_auth);
    assert!(!saw_server_auth);
    let dev_days = (dev_cert.validity().not_after.timestamp()
        - dev_cert.validity().not_before.timestamp())
        / 86_400;
    assert!((179..=181).contains(&dev_days));

    // Also verify normal CSR succeeds
    let issued_normal = pki2.issue_device_cert(&valid_csr_pem).unwrap();
    assert_eq!(issued_normal.fingerprint.len(), 64);

    // Server cert auto-renewal when <30 days remain
    let ca_key_pem = fs::read_to_string(paths.ca_key()).unwrap();
    let ca_key = KeyPair::from_pem(&ca_key_pem).unwrap();
    let ca_params = CertificateParams::from_ca_cert_pem(pki.ca_pem()).unwrap();
    let ca_issuer = ca_params.self_signed(&ca_key).unwrap();
    let expiring_srv_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
    let mut short_params = CertificateParams::new(vec![pki.server_name().to_string()]).unwrap();
    let now = OffsetDateTime::now_utc();
    short_params.not_before = now - TimeDuration::days(10);
    short_params.not_after = now + TimeDuration::days(10); // <30 days left
    let short_cert = short_params
        .signed_by(&expiring_srv_key, &ca_issuer, &ca_key)
        .unwrap();
    hub_core::paths::write_private_file(
        &paths.server_key(),
        expiring_srv_key.serialize_pem().as_bytes(),
    )
    .unwrap();
    hub_core::paths::write_private_file(&paths.server_pem(), short_cert.pem().as_bytes()).unwrap();

    let pki3 = PkiManager::load_or_init(&paths, &db).unwrap();
    assert_ne!(
        pki3.server_der(),
        short_cert.der().as_ref(),
        "server cert with <30d left must auto-renew"
    );
}

#[test]
fn h1_4_sas_canonical_fixed_vector_and_pairing_rules() {
    // EXACT canonical test vector shared with HarmonyOS HubWirePolicy
    let ca_der = b"test-ca-der";
    let csr_der = b"test-csr-der";
    let hub_nonce: [u8; 32] = std::array::from_fn(|i| i as u8);
    let phone_nonce: [u8; 32] = std::array::from_fn(|i| (0x20 + i) as u8);

    let sas = compute_sas(ca_der, csr_der, &hub_nonce, &phone_nonce);
    assert_eq!(sas.len(), 6);
    assert!(sas.bytes().all(|b| b.is_ascii_digit()));

    // Independently recompute to verify exact formula
    let mut hasher = Sha256::new();
    hasher.update(b"rdhub-sas-v1");
    hasher.update(ca_der);
    hasher.update(csr_der);
    hasher.update(hub_nonce);
    hasher.update(phone_nonce);
    let digest = hasher.finalize();
    let expected = format!(
        "{:06}",
        u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]) % 1_000_000
    );
    assert_eq!(sas, expected);
    assert_eq!(sas, "649023", "canonical SAS vector value");

    // Pairing rules: QR single-use, expiry, hashed invite storage, 16-device limit, SAS busy/disabled/commit mismatch
    let tmp = TempDir::new("h1-4-pair");
    let paths = HubPaths::from_root(tmp.path());
    paths.ensure_and_validate().unwrap();
    let db = Database::open(&paths.db_file()).unwrap();
    let pki = PkiManager::load_or_init(&paths, &db).unwrap();
    let pairing = PairingManager::new();

    // Invite stored only as hash
    let inv = pairing
        .create_invite(&db, &pki, "TestMac", 9450, vec![])
        .unwrap();
    assert!(inv.uri.starts_with("rdhub://pair?d="));
    assert!(!inv.qr_unicode.is_empty());

    let (_, csr_pem, _) = generate_p256_csr("Phone 1");
    let resp = pairing
        .redeem_qr_pair(
            &db,
            &pki,
            "TestMac",
            vec![],
            PairRequest {
                code: inv.payload.k.clone(),
                csr: csr_pem.clone(),
                name: "Phone 1".to_string(),
                kind: DeviceKind::Phone,
            },
        )
        .unwrap();
    assert_eq!(resp.server_name, pki.server_name());

    // Reusing same code fails with PAIR_CODE_INVALID
    let err = pairing
        .redeem_qr_pair(
            &db,
            &pki,
            "TestMac",
            vec![],
            PairRequest {
                code: inv.payload.k.clone(),
                csr: csr_pem.clone(),
                name: "Phone 2".to_string(),
                kind: DeviceKind::Phone,
            },
        )
        .unwrap_err();
    assert_eq!(err.into_error_body().code, ErrorCode::PairCodeInvalid);

    // Expired invite fails with PAIR_EXPIRED
    let expired_code = "expired-code-value";
    db.replace_invite(
        &sha256_hex(expired_code.as_bytes()),
        (now_secs() - 10) as i64,
    )
    .unwrap();
    let err = pairing
        .redeem_qr_pair(
            &db,
            &pki,
            "TestMac",
            vec![],
            PairRequest {
                code: expired_code.to_string(),
                csr: csr_pem.clone(),
                name: "Phone 3".to_string(),
                kind: DeviceKind::Phone,
            },
        )
        .unwrap_err();
    assert_eq!(err.into_error_body().code, ErrorCode::PairExpired);

    // Discovery disabled -> PAIR_DISABLED
    let commit = URL_SAFE_NO_PAD.encode(Sha256::digest(phone_nonce));
    let err = pairing
        .start_discovery_pair(
            &db,
            &pki,
            false,
            PairStartRequest {
                csr: csr_pem.clone(),
                name: "Pad".to_string(),
                kind: DeviceKind::Tablet,
                commit: commit.clone(),
            },
        )
        .unwrap_err();
    assert_eq!(err.into_error_body().code, ErrorCode::PairDisabled);

    // Discovery start -> concurrent start returns PAIR_BUSY -> bad nonce returns PAIR_COMMIT_MISMATCH
    let started = pairing
        .start_discovery_pair(
            &db,
            &pki,
            true,
            PairStartRequest {
                csr: csr_pem.clone(),
                name: "Pad".to_string(),
                kind: DeviceKind::Tablet,
                commit: commit.clone(),
            },
        )
        .unwrap();
    let err_busy = pairing
        .start_discovery_pair(
            &db,
            &pki,
            true,
            PairStartRequest {
                csr: csr_pem.clone(),
                name: "Pad 2".to_string(),
                kind: DeviceKind::Tablet,
                commit: commit.clone(),
            },
        )
        .unwrap_err();
    assert_eq!(err_busy.into_error_body().code, ErrorCode::PairBusy);

    let wrong_nonce = [0x99u8; 32];
    let err_mismatch = pairing
        .reveal_discovery_pair(
            &pki,
            PairRevealRequest {
                pair_id: started.pair_id,
                phone_nonce: URL_SAFE_NO_PAD.encode(wrong_nonce),
            },
        )
        .unwrap_err();
    assert_eq!(
        err_mismatch.into_error_body().code,
        ErrorCode::PairCommitMismatch
    );

    // Start again, reveal properly, deny
    let started2 = pairing
        .start_discovery_pair(
            &db,
            &pki,
            true,
            PairStartRequest {
                csr: csr_pem.clone(),
                name: "Pad".to_string(),
                kind: DeviceKind::Tablet,
                commit,
            },
        )
        .unwrap();
    pairing
        .reveal_discovery_pair(
            &pki,
            PairRevealRequest {
                pair_id: started2.pair_id.clone(),
                phone_nonce: URL_SAFE_NO_PAD.encode(phone_nonce),
            },
        )
        .unwrap();
    let view = pairing.pending_pair_view().unwrap();
    assert!(view.sas.is_some());
    assert_eq!(view.decision, PendingPairDecision::Pending);
    pairing.deny_pending_pair(&started2.pair_id).unwrap();

    // Fill up to 16 devices and verify 17th fails with PAIR_LIMIT
    for idx in 2..=MAX_PAIRED_DEVICES {
        let inv = pairing
            .create_invite(&db, &pki, "TestMac", 9450, vec![])
            .unwrap();
        let (_, c, _) = generate_p256_csr(&format!("Dev {idx}"));
        pairing
            .redeem_qr_pair(
                &db,
                &pki,
                "TestMac",
                vec![],
                PairRequest {
                    code: inv.payload.k,
                    csr: c,
                    name: format!("Dev {idx}"),
                    kind: DeviceKind::Phone,
                },
            )
            .unwrap();
    }
    let inv17 = pairing
        .create_invite(&db, &pki, "TestMac", 9450, vec![])
        .unwrap();
    let (_, c17, _) = generate_p256_csr("Dev 17");
    let err17 = pairing
        .redeem_qr_pair(
            &db,
            &pki,
            "TestMac",
            vec![],
            PairRequest {
                code: inv17.payload.k,
                csr: c17,
                name: "Dev 17".to_string(),
                kind: DeviceKind::Phone,
            },
        )
        .unwrap_err();
    assert_eq!(err17.into_error_body().code, ErrorCode::PairLimit);
}

#[test]
fn h1_3_peer_ip_filter_and_path_security() {
    for ok_ip in [
        "127.0.0.1",
        "10.0.0.1",
        "172.16.0.1",
        "172.31.255.254",
        "192.168.1.23",
        "100.64.0.1",
        "100.127.255.254",
        "::1",
        "fc00::1",
        "fd12:3456::1",
        "::ffff:192.168.1.23",
        "::ffff:100.100.100.100",
    ] {
        let ip: IpAddr = ok_ip.parse().unwrap();
        assert!(is_allowed_peer_ip(ip), "expected {ok_ip} to be allowed");
    }

    for bad_ip in [
        "169.254.1.1",
        "fe80::1",
        "8.8.8.8",
        "1.1.1.1",
        "100.128.0.1",
        "172.32.0.1",
        "2001:4860:4860::8888",
        "::ffff:8.8.8.8",
        "::ffff:169.254.10.20",
    ] {
        let ip: IpAddr = bad_ip.parse().unwrap();
        assert!(!is_allowed_peer_ip(ip), "expected {bad_ip} to be rejected");
    }

    // Path canonicalization & symlink escape protection
    let tmp = TempDir::new("paths");
    let root = tmp.path().join("allowed");
    let inside = root.join("subproject");
    let outside = tmp.path().join("secret");
    fs::create_dir_all(&inside).unwrap();
    fs::create_dir_all(&outside).unwrap();

    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&outside, root.join("escape_link")).unwrap();
    }

    let roots = vec![root.clone()];
    let resolved = resolve_within_roots(&roots, &root, "subproject").unwrap();
    assert_eq!(resolved, fs::canonicalize(&inside).unwrap());

    let err_dotdot = resolve_within_roots(&roots, &root, "../secret").unwrap_err();
    assert_eq!(
        err_dotdot.into_error_body().code,
        ErrorCode::PathOutsideRoot
    );

    let err_abs = resolve_within_roots(&roots, &root, outside.to_str().unwrap()).unwrap_err();
    assert_eq!(err_abs.into_error_body().code, ErrorCode::PathOutsideRoot);

    #[cfg(unix)]
    {
        let err_symlink = resolve_within_roots(&roots, &root, "escape_link").unwrap_err();
        assert_eq!(
            err_symlink.into_error_body().code,
            ErrorCode::PathOutsideRoot
        );
    }

    assert!(is_ignored_browse_dir(".git"));
    assert!(is_ignored_browse_dir("node_modules"));
    assert!(is_ignored_browse_dir("target"));
    assert!(!is_ignored_browse_dir("src"));
}

#[tokio::test]
async fn h1_5_event_log_receipts_and_outbound_backpressure() {
    let tmp = TempDir::new("events-receipts");
    let paths = HubPaths::from_root(tmp.path());
    paths.ensure_and_validate().unwrap();
    let db = Database::open(&paths.db_file()).unwrap();

    // Monotonic seq & replay
    let e1 = db
        .append_event(
            EventKind::HubUpdated,
            None,
            &serde_json::json!({"n": 1}),
            now_ms(),
        )
        .unwrap();
    let e2 = db
        .append_event(
            EventKind::HubUpdated,
            None,
            &serde_json::json!({"n": 2}),
            now_ms(),
        )
        .unwrap();
    let e3 = db
        .append_event(
            EventKind::HubUpdated,
            None,
            &serde_json::json!({"n": 3}),
            now_ms(),
        )
        .unwrap();
    assert_eq!((e1.seq, e2.seq, e3.seq), (1, 2, 3));

    let replayed = db.events_since(1).unwrap().unwrap();
    assert_eq!(replayed.len(), 2);
    assert_eq!(replayed[0].seq, 2);
    assert_eq!(replayed[1].seq, 3);

    // Prune to max 1 row -> events_since(1) must return None (resume.ok = false)
    db.prune_events(1, 3_600_000, 10_000_000, now_ms()).unwrap();
    assert!(db.events_since(1).unwrap().is_none());
    assert_eq!(db.events_since(3).unwrap().unwrap().len(), 0);

    // Receipt restart recovery: opening DB alone (or read-only) must NOT corrupt running receipts;
    // only explicit recover_inflight_receipts() transitions running -> unknown.
    assert!(
        db.insert_running_receipt("dev1", "op1", "session.create", "hash1", now_ms())
            .unwrap()
    );
    let db_ro = Database::open_read_only(&paths.db_file()).unwrap();
    assert_eq!(
        db_ro.get_receipt("dev1", "op1").unwrap().unwrap().state,
        OpState::Running
    );
    drop(db_ro);
    drop(db);
    let db_reopened = Database::open(&paths.db_file()).unwrap();
    assert_eq!(
        db_reopened
            .get_receipt("dev1", "op1")
            .unwrap()
            .unwrap()
            .state,
        OpState::Running
    );
    assert_eq!(db_reopened.recover_inflight_receipts().unwrap(), 1);
    let rec = db_reopened.get_receipt("dev1", "op1").unwrap().unwrap();
    assert_eq!(rec.state, OpState::Unknown);

    // OutboundQueue drops item.delta first, then closes with 4008 when still full
    let q = OutboundQueue::new(3);
    assert!(q.push_frame("non-delta-1".into(), false));
    assert!(q.push_frame("delta-1".into(), true));
    assert!(q.push_frame("delta-2".into(), true));
    // Queue is at capacity 3; pushing non-delta-2 should drop delta-1 & delta-2 and succeed
    assert!(q.push_frame("non-delta-2".into(), false));
    assert!(q.push_frame("non-delta-3".into(), false));
    // Now queue holds 3 non-delta frames; pushing one more must close with 4008
    assert!(!q.push_frame("non-delta-4".into(), false));
    match q.pop().await {
        Some(OutboundMsg::Close { code, .. }) => assert_eq!(code, WS_CLOSE_BACKPRESSURE),
        other => panic!("expected backpressure close 4008, got {other:?}"),
    }
}

#[test]
fn h1_7_and_h1_8_env_compat_probe_and_mdns_txt() {
    let raw = b"Welcome banner\n__RDHUB_ENV_START__\0PATH=/opt/homebrew/bin:/usr/bin\0LANG=en_US.UTF-8\0MULTI=line1\nline2\0";
    let parsed = parse_nul_env(raw);
    assert_eq!(
        parsed.get("PATH").map(String::as_str),
        Some("/opt/homebrew/bin:/usr/bin")
    );
    assert_eq!(
        parsed.get("MULTI").map(String::as_str),
        Some("line1\nline2")
    );

    let compat = CompatMatrix::load_default();
    let v_ok = parse_semver_from_output("codex-cli 0.172.0").unwrap();
    let v_new = parse_semver_from_output("codex-cli 0.999.0").unwrap();
    assert!(!compat.is_untested(HarnessId::Codex, &v_ok));
    assert!(compat.is_untested(HarnessId::Codex, &v_new));
    let v_dsh = parse_semver_from_output("dsh 0.1.2-rc.1").unwrap();
    assert!(!compat.is_untested(HarnessId::Dsh, &v_dsh));

    let long_utf8 = "这是一台非常非常非常非常长的中文测试电脑名称超过四十字节";
    let truncated = truncate_utf8_bytes(long_utf8, 40);
    assert!(truncated.len() <= 40);
    let props = build_txt_properties("abcdefghijklmnopqrstuvwxyz", long_utf8, true);
    assert_eq!(props.get("v").map(String::as_str), Some("2"));
    assert_eq!(props.get("pair").map(String::as_str), Some("1"));
    assert!(props.get("n").unwrap().len() <= 40);

    // Effective cap helper
    let cfg = HubConfig {
        cap: NormMode::AutoEdit,
        ..HubConfig::default()
    };
    assert_eq!(cfg.effective_cap(Some(NormMode::Full)), NormMode::AutoEdit);
    assert_eq!(cfg.effective_cap(Some(NormMode::Ask)), NormMode::Ask);
    assert_eq!(cfg.effective_cap(None), NormMode::AutoEdit);
}
