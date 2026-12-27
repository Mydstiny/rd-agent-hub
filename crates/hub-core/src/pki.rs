use crate::error::{HubError, HubResult};
use crate::network::server_cert_san_ips;
use crate::paths::{HubPaths, write_private_file};
use crate::storage::Database;
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use hub_proto::{
    CA_CERT_VALIDITY_DAYS, DEVICE_CERT_VALIDITY_DAYS, ErrorCode, SAS_DOMAIN,
    SERVER_CERT_RENEW_WINDOW_DAYS, SERVER_CERT_VALIDITY_DAYS,
};
use rand::RngCore;
use rcgen::{
    BasicConstraints, Certificate, CertificateParams, DistinguishedName, DnType,
    ExtendedKeyUsagePurpose, IsCa, KeyPair, KeyUsagePurpose, PKCS_ECDSA_P256_SHA256, PublicKeyData,
    SanType, SignatureAlgorithm,
};
use ring::signature::{ECDSA_P256_SHA256_ASN1, UnparsedPublicKey};
use rustls::DigitallySignedStruct;
use rustls::SignatureScheme;
use rustls::client::danger::HandshakeSignatureValid;
use rustls::crypto::verify_tls13_signature;
use rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use rustls_pki_types::{CertificateDer, PrivateKeyDer, UnixTime};
use sha2::{Digest, Sha256};
use std::fs;
use std::io::Cursor;
use std::sync::{Arc, RwLock};
use time::{Duration, OffsetDateTime};
use x509_parser::certification_request::X509CertificationRequest;
use x509_parser::oid_registry;
use x509_parser::pem::parse_x509_pem;
use x509_parser::prelude::{FromDer, ParsedExtension, X509Certificate};

const OID_EC_P256: &str = "1.2.840.10045.3.1.7";
const OID_ECDSA_SHA256: &str = "1.2.840.10045.4.3.2";

#[derive(Debug, Clone)]
pub struct IssuedDeviceCert {
    pub cert_pem: String,
    pub cert_der: Vec<u8>,
    pub fingerprint: String,
    pub expires_at_ms: i64,
}

#[derive(Debug, Clone)]
pub struct ValidatedCsr {
    pub csr_der: Vec<u8>,
    pub pubkey_bitstring: Vec<u8>,
}

struct RawP256PublicKey {
    raw_bytes: Vec<u8>,
}

impl PublicKeyData for RawP256PublicKey {
    fn der_bytes(&self) -> &[u8] {
        &self.raw_bytes
    }

    fn algorithm(&self) -> &'static SignatureAlgorithm {
        &PKCS_ECDSA_P256_SHA256
    }
}

#[derive(Debug)]
struct ServerCertState {
    key_pem: String,
    pem: String,
    der: Vec<u8>,
}

pub struct PkiManager {
    instance_id: String,
    server_name: String,
    ca_key: KeyPair,
    ca_issuer_cert: Certificate,
    ca_pem: String,
    ca_der: Vec<u8>,
    ca_subject_raw: Vec<u8>,
    ca_pubkey_bytes: Vec<u8>,
    server: Arc<RwLock<ServerCertState>>,
}

#[derive(Debug)]
struct DynamicServerCertResolver {
    ca_der: Vec<u8>,
    server: Arc<RwLock<ServerCertState>>,
}

impl rustls::server::ResolvesServerCert for DynamicServerCertResolver {
    fn resolve(
        &self,
        _client_hello: rustls::server::ClientHello<'_>,
    ) -> Option<Arc<rustls::sign::CertifiedKey>> {
        let guard = self.server.read().unwrap();
        let key_der = extract_private_key_der(&guard.key_pem).ok()?;
        let signing_key = rustls::crypto::ring::sign::any_supported_type(&key_der).ok()?;
        let chain = vec![
            CertificateDer::from(guard.der.clone()),
            CertificateDer::from(self.ca_der.clone()),
        ];
        Some(Arc::new(rustls::sign::CertifiedKey::new(
            chain,
            signing_key,
        )))
    }
}

impl PkiManager {
    pub fn load_or_init(paths: &HubPaths, db: &Database) -> HubResult<Self> {
        let instance_id = match db.get_meta("instance_id")? {
            Some(id) if id.len() == 26 => id,
            _ => {
                let id = generate_instance_id();
                db.set_meta("instance_id", &id)?;
                id
            }
        };
        let server_name = format!("hub-{instance_id}.rdhub.internal");

        // Load or generate ECDSA P-256 CA
        let (ca_key, ca_issuer_cert, ca_pem, ca_der) = if paths.ca_key().exists()
            && paths.ca_pem().exists()
        {
            let key_pem = fs::read_to_string(paths.ca_key())?;
            let cert_pem = fs::read_to_string(paths.ca_pem())?;
            let ca_key = KeyPair::from_pem(&key_pem)
                .map_err(|e| HubError::Pki(format!("invalid ca.key: {e}")))?;
            let ca_der = extract_first_cert_der(&cert_pem)?;
            let (_, parsed_ca) = X509Certificate::from_der(&ca_der)
                .map_err(|e| HubError::Pki(format!("parse ca.pem der: {e}")))?;
            if ca_key.public_key_raw() != parsed_ca.public_key().subject_public_key.data.as_ref() {
                return Err(HubError::Pki(
                    "ca.key public key does not match ca.pem certificate".to_string(),
                ));
            }
            let params = CertificateParams::from_ca_cert_pem(&cert_pem)
                .map_err(|e| HubError::Pki(format!("invalid ca.pem params: {e}")))?;
            let ca_issuer_cert = params
                .self_signed(&ca_key)
                .map_err(|e| HubError::Pki(format!("reconstruct ca issuer: {e}")))?;
            (ca_key, ca_issuer_cert, cert_pem, ca_der)
        } else {
            let ca_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)
                .map_err(|e| HubError::Pki(format!("generate ca key: {e}")))?;
            let mut params = CertificateParams::default();
            let mut dn = DistinguishedName::new();
            dn.push(
                DnType::CommonName,
                format!("RD Agent Hub CA ({instance_id})"),
            );
            params.distinguished_name = dn;
            params.is_ca = IsCa::Ca(BasicConstraints::Constrained(0));
            params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
            let now = OffsetDateTime::now_utc();
            params.not_before = now - Duration::minutes(5);
            params.not_after = now + Duration::days(i64::from(CA_CERT_VALIDITY_DAYS));

            let ca_cert = params
                .self_signed(&ca_key)
                .map_err(|e| HubError::Pki(format!("self-sign ca cert: {e}")))?;
            let cert_pem = ca_cert.pem();
            let key_pem = ca_key.serialize_pem();
            let ca_der = ca_cert.der().to_vec();

            write_private_file(&paths.ca_key(), key_pem.as_bytes())?;
            write_private_file(&paths.ca_pem(), cert_pem.as_bytes())?;
            (ca_key, ca_cert, cert_pem, ca_der)
        };

        let (_, ca_x509) = X509Certificate::from_der(&ca_der)
            .map_err(|e| HubError::Pki(format!("parse ca der: {e}")))?;
        let ca_subject_raw = ca_x509.subject().as_raw().to_vec();
        let ca_pubkey_bytes = ca_x509.public_key().subject_public_key.data.to_vec();

        // Load or renew server cert (auto-renew if missing, invalid, mismatched key, wrong SAN, or <30 days left)
        let (server_key_pem, server_pem, server_der) =
            if paths.server_key().exists() && paths.server_pem().exists() {
                let sk_pem = fs::read_to_string(paths.server_key())?;
                let sc_pem = fs::read_to_string(paths.server_pem())?;
                if let Ok(sc_der) = extract_first_cert_der(&sc_pem)
                    && server_cert_is_usable(&sc_der, &sk_pem, &server_name, &ca_pubkey_bytes)
                {
                    (sk_pem, sc_pem, sc_der)
                } else {
                    generate_and_save_server_cert(paths, &server_name, &ca_issuer_cert, &ca_key)?
                }
            } else {
                generate_and_save_server_cert(paths, &server_name, &ca_issuer_cert, &ca_key)?
            };

        Ok(Self {
            instance_id,
            server_name,
            ca_key,
            ca_issuer_cert,
            ca_pem,
            ca_der,
            ca_subject_raw,
            ca_pubkey_bytes,
            server: Arc::new(RwLock::new(ServerCertState {
                key_pem: server_key_pem,
                pem: server_pem,
                der: server_der,
            })),
        })
    }

    pub fn instance_id(&self) -> &str {
        &self.instance_id
    }

    pub fn server_name(&self) -> &str {
        &self.server_name
    }

    pub fn ca_pem(&self) -> &str {
        &self.ca_pem
    }

    pub fn ca_der(&self) -> &[u8] {
        &self.ca_der
    }

    pub fn server_pem(&self) -> String {
        self.server.read().unwrap().pem.clone()
    }

    pub fn server_der(&self) -> Vec<u8> {
        self.server.read().unwrap().der.clone()
    }

    /// Checks if the current server certificate has < 30 days validity remaining (or fails checks)
    /// and atomically renews it on disk and in memory for new TLS handshakes (P3-01).
    pub fn renew_server_cert_if_needed(&self, paths: &HubPaths) -> HubResult<bool> {
        let needs_renew = {
            let guard = self.server.read().unwrap();
            !server_cert_is_usable(
                &guard.der,
                &guard.key_pem,
                &self.server_name,
                &self.ca_pubkey_bytes,
            )
        };
        if !needs_renew {
            return Ok(false);
        }
        let (sk_pem, sc_pem, sc_der) = generate_and_save_server_cert(
            paths,
            &self.server_name,
            &self.ca_issuer_cert,
            &self.ca_key,
        )?;
        let mut guard = self.server.write().unwrap();
        guard.key_pem = sk_pem;
        guard.pem = sc_pem;
        guard.der = sc_der;
        Ok(true)
    }

    /// Base64url (no pad, 43 chars) SHA-256 fingerprint of CA DER for QR invite payloads (02-protocol.md section 4.1).
    pub fn ca_fingerprint_b64url(&self) -> String {
        URL_SAFE_NO_PAD.encode(Sha256::digest(&self.ca_der))
    }

    /// Lowercase hex SHA-256 fingerprint of CA DER.
    pub fn ca_fingerprint_hex(&self) -> String {
        sha256_hex(&self.ca_der)
    }

    /// Reads the CA SHA-256 base64url fingerprint from `ca.pem` strictly read-only without initializing PKI.
    pub fn read_ca_fingerprint_b64url_read_only(paths: &HubPaths) -> Option<String> {
        let cert_pem = fs::read_to_string(paths.ca_pem()).ok()?;
        let ca_der = extract_first_cert_der(&cert_pem).ok()?;
        Some(URL_SAFE_NO_PAD.encode(Sha256::digest(&ca_der)))
    }

    /// Builds a TLS 1.3-only `rustls::ServerConfig` sending `[server_cert, ca_cert]`
    /// and using our custom optional `ClientCertVerifier` (02-protocol.md section 2, 03-hub.md section 6).
    pub fn build_tls_server_config(&self) -> HubResult<Arc<rustls::ServerConfig>> {
        // Validate initial key parses before starting TLS listener
        {
            let guard = self.server.read().unwrap();
            let _ = extract_private_key_der(&guard.key_pem)?;
        }
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let verifier = Arc::new(HubClientCertVerifier {
            ca_subject_raw: self.ca_subject_raw.clone(),
            ca_pubkey_bytes: self.ca_pubkey_bytes.clone(),
            root_hints: vec![rustls::DistinguishedName::from(self.ca_subject_raw.clone())],
        });
        let resolver = Arc::new(DynamicServerCertResolver {
            ca_der: self.ca_der.clone(),
            server: Arc::clone(&self.server),
        });

        let cfg = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|e| HubError::Pki(format!("tls 1.3 config: {e}")))?
            .with_client_cert_verifier(verifier)
            .with_cert_resolver(resolver);

        Ok(Arc::new(cfg))
    }

    /// Validates a device CSR PEM: checks ECDSA P-256 key type and verifies proof-of-possession signature.
    pub fn validate_csr(&self, csr_pem: &str) -> HubResult<ValidatedCsr> {
        validate_csr_pem(csr_pem)
    }

    /// Signs a 180-day `clientAuth` device certificate from a validated CSR.
    /// NEVER copies any extensions or SANs requested by the CSR (02-protocol.md section 4.1).
    pub fn issue_device_cert(&self, csr_pem: &str) -> HubResult<IssuedDeviceCert> {
        let validated = validate_csr_pem(csr_pem)?;
        self.issue_device_cert_from_validated(&validated)
    }

    pub fn issue_device_cert_from_validated(
        &self,
        validated: &ValidatedCsr,
    ) -> HubResult<IssuedDeviceCert> {
        let mut params = CertificateParams::default();
        let mut dn = DistinguishedName::new();
        dn.push(DnType::CommonName, "RD Agent Hub Device");
        params.distinguished_name = dn;
        params.is_ca = IsCa::NoCa;
        params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params.subject_alt_names = Vec::new();
        let now = OffsetDateTime::now_utc();
        let not_after = now + Duration::days(i64::from(DEVICE_CERT_VALIDITY_DAYS));
        params.not_before = now - Duration::minutes(5);
        params.not_after = not_after;

        let pub_key = RawP256PublicKey {
            raw_bytes: validated.pubkey_bitstring.clone(),
        };
        let cert = params
            .signed_by(&pub_key, &self.ca_issuer_cert, &self.ca_key)
            .map_err(|e| HubError::Pki(format!("sign device cert: {e}")))?;

        let cert_der = cert.der().to_vec();
        let cert_pem = cert.pem();
        let fingerprint = sha256_hex(&cert_der);
        let expires_at_ms = not_after.unix_timestamp() * 1000;

        Ok(IssuedDeviceCert {
            cert_pem,
            cert_der,
            fingerprint,
            expires_at_ms,
        })
    }
}

fn generate_and_save_server_cert(
    paths: &HubPaths,
    server_name: &str,
    ca_issuer_cert: &Certificate,
    ca_key: &KeyPair,
) -> HubResult<(String, String, Vec<u8>)> {
    let server_key = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256)
        .map_err(|e| HubError::Pki(format!("generate server key: {e}")))?;
    let mut params = CertificateParams::default();
    let mut dn = DistinguishedName::new();
    dn.push(DnType::CommonName, server_name);
    params.distinguished_name = dn;
    params.is_ca = IsCa::NoCa;
    params.key_usages = vec![KeyUsagePurpose::DigitalSignature];
    params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];

    let mut sans = vec![
        SanType::DnsName(
            server_name
                .to_string()
                .try_into()
                .map_err(|e| HubError::Pki(format!("invalid server DNS name: {e}")))?,
        ),
        SanType::DnsName(
            "localhost"
                .to_string()
                .try_into()
                .map_err(|e| HubError::Pki(format!("invalid localhost DNS name: {e}")))?,
        ),
    ];
    for ip in server_cert_san_ips() {
        sans.push(SanType::IpAddress(ip));
    }
    params.subject_alt_names = sans;

    let now = OffsetDateTime::now_utc();
    params.not_before = now - Duration::minutes(5);
    params.not_after = now + Duration::days(i64::from(SERVER_CERT_VALIDITY_DAYS));

    let server_cert = params
        .signed_by(&server_key, ca_issuer_cert, ca_key)
        .map_err(|e| HubError::Pki(format!("sign server cert: {e}")))?;

    let sk_pem = server_key.serialize_pem();
    let sc_pem = server_cert.pem();
    let sc_der = server_cert.der().to_vec();

    write_private_file(&paths.server_key(), sk_pem.as_bytes())?;
    write_private_file(&paths.server_pem(), sc_pem.as_bytes())?;
    Ok((sk_pem, sc_pem, sc_der))
}

fn server_cert_is_usable(
    server_der: &[u8],
    server_key_pem: &str,
    expected_dns: &str,
    ca_pubkey_bytes: &[u8],
) -> bool {
    let Ok((rem, cert)) = X509Certificate::from_der(server_der) else {
        return false;
    };
    if !rem.is_empty() {
        return false;
    }

    // Verify server private key matches server certificate public key (P3-01)
    let Ok(server_key) = KeyPair::from_pem(server_key_pem) else {
        return false;
    };
    if server_key.public_key_raw() != cert.public_key().subject_public_key.data.as_ref() {
        return false;
    }

    // Verify signature against CA public key
    let verifier = UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, ca_pubkey_bytes);
    if verifier
        .verify(
            cert.tbs_certificate.as_ref(),
            cert.signature_value.data.as_ref(),
        )
        .is_err()
    {
        return false;
    }

    // Verify remaining validity >= 30 days
    let now_secs = OffsetDateTime::now_utc().unix_timestamp();
    let not_before = cert.validity().not_before.timestamp();
    let not_after = cert.validity().not_after.timestamp();
    let renew_window_secs = i64::from(SERVER_CERT_RENEW_WINDOW_DAYS) * 86_400;
    if now_secs < not_before || (not_after - now_secs) < renew_window_secs {
        return false;
    }

    // Verify stable DNS SAN is present
    let Ok(Some(san_ext)) = cert.subject_alternative_name() else {
        return false;
    };
    san_ext.value.general_names.iter().any(|gn| match gn {
        x509_parser::extensions::GeneralName::DNSName(name) => *name == expected_dns,
        _ => false,
    })
}

/// Validates a PEM-encoded ECDSA P-256 CSR and verifies its self-signature (Proof of Possession).
pub fn validate_csr_pem(csr_pem: &str) -> HubResult<ValidatedCsr> {
    let (_, pem) = parse_x509_pem(csr_pem.as_bytes())
        .map_err(|_| HubError::protocol(ErrorCode::BadRequest, "invalid CSR PEM"))?;
    if pem.label != "CERTIFICATE REQUEST" && pem.label != "NEW CERTIFICATE REQUEST" {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "PEM block is not a certificate signing request",
        ));
    }

    let (rem, csr) = X509CertificationRequest::from_der(&pem.contents)
        .map_err(|_| HubError::protocol(ErrorCode::BadRequest, "invalid CSR DER"))?;
    if !rem.is_empty() {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "CSR contains trailing data",
        ));
    }

    // Verify algorithm is ECDSA P-256
    let spki = &csr.certification_request_info.subject_pki;
    if spki.algorithm.algorithm != oid_registry::OID_KEY_TYPE_EC_PUBLIC_KEY {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "CSR public key must be ECDSA P-256",
        ));
    }
    let curve_ok = spki
        .algorithm
        .parameters
        .as_ref()
        .and_then(|p| p.as_oid().ok())
        .is_some_and(|oid| oid.to_id_string() == OID_EC_P256);
    if !curve_ok {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "CSR curve must be P-256 (prime256v1)",
        ));
    }

    if csr.signature_algorithm.algorithm.to_id_string() != OID_ECDSA_SHA256 {
        return Err(HubError::protocol(
            ErrorCode::BadRequest,
            "CSR signature algorithm must be ecdsa-with-SHA256",
        ));
    }

    let pubkey_bitstring = spki.subject_public_key.data.to_vec();
    let verifier = UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, &pubkey_bitstring);
    verifier
        .verify(
            csr.certification_request_info.raw,
            csr.signature_value.data.as_ref(),
        )
        .map_err(|_| {
            HubError::protocol(
                ErrorCode::BadRequest,
                "CSR self-signature verification failed",
            )
        })?;

    Ok(ValidatedCsr {
        csr_der: pem.contents,
        pubkey_bitstring,
    })
}

/// Checks whether an X.509 certificate DER is currently within its `[notBefore, notAfter]` window.
pub fn cert_is_time_valid(cert_der: &[u8], now_secs: i64) -> bool {
    let Ok((_, cert)) = X509Certificate::from_der(cert_der) else {
        return false;
    };
    let nb = cert.validity().not_before.timestamp();
    let na = cert.validity().not_after.timestamp();
    now_secs >= nb && now_secs <= na
}

/// Computes the 6-digit SAS verification code (02-protocol.md section 4.2):
/// `digest = SHA256("rdhub-sas-v1" || caDer || csrDer || hubNonce || phoneNonce)`
/// `sas = format!("{:06}", u32::from_be_bytes(digest[0..4]) % 1_000_000)`
pub fn compute_sas(
    ca_der: &[u8],
    csr_der: &[u8],
    hub_nonce_raw: &[u8],
    phone_nonce_raw: &[u8],
) -> String {
    let mut hasher = Sha256::new();
    hasher.update(SAS_DOMAIN);
    hasher.update(ca_der);
    hasher.update(csr_der);
    hasher.update(hub_nonce_raw);
    hasher.update(phone_nonce_raw);
    let digest = hasher.finalize();
    let val = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]) % 1_000_000;
    format!("{val:06}")
}

pub fn sha256_hex(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

/// Generates a 26-character lowercase RFC 4648 base32 (no padding) string from 16 random bytes.
pub fn generate_instance_id() -> String {
    let mut raw = [0u8; 16];
    rand::rngs::OsRng.fill_bytes(&mut raw);
    base32_lower_nopad(&raw)
}

pub fn base32_lower_nopad(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
    let mut out = String::with_capacity((bytes.len() * 8).div_ceil(5));
    let mut buf: u32 = 0;
    let mut bits: u32 = 0;
    for &b in bytes {
        buf = (buf << 8) | u32::from(b);
        bits += 8;
        while bits >= 5 {
            bits -= 5;
            let idx = ((buf >> bits) & 0x1f) as usize;
            out.push(ALPHABET[idx] as char);
        }
    }
    if bits > 0 {
        let idx = ((buf << (5 - bits)) & 0x1f) as usize;
        out.push(ALPHABET[idx] as char);
    }
    out
}

pub fn extract_first_cert_der(pem_text: &str) -> HubResult<Vec<u8>> {
    let mut cursor = Cursor::new(pem_text.as_bytes());
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cursor)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| HubError::Pki(format!("failed to parse certificate PEM: {e}")))?;
    certs
        .into_iter()
        .next()
        .map(|c| c.to_vec())
        .ok_or_else(|| HubError::Pki("PEM file contains no certificates".to_string()))
}

pub fn extract_private_key_der(pem_text: &str) -> HubResult<PrivateKeyDer<'static>> {
    let mut cursor = Cursor::new(pem_text.as_bytes());
    rustls_pemfile::private_key(&mut cursor)
        .map_err(|e| HubError::Pki(format!("failed to parse private key PEM: {e}")))?
        .ok_or_else(|| HubError::Pki("PEM file contains no private key".to_string()))
}

#[derive(Debug)]
struct HubClientCertVerifier {
    ca_subject_raw: Vec<u8>,
    ca_pubkey_bytes: Vec<u8>,
    root_hints: Vec<rustls::DistinguishedName>,
}

impl ClientCertVerifier for HubClientCertVerifier {
    fn offer_client_auth(&self) -> bool {
        true
    }

    fn client_auth_mandatory(&self) -> bool {
        false
    }

    fn root_hint_subjects(&self) -> &[rustls::DistinguishedName] {
        &self.root_hints
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _now: UnixTime,
    ) -> Result<ClientCertVerified, rustls::Error> {
        let (rem, cert) = X509Certificate::from_der(end_entity.as_ref()).map_err(|_| {
            rustls::Error::InvalidCertificate(rustls::CertificateError::BadEncoding)
        })?;
        if !rem.is_empty() {
            return Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::BadEncoding,
            ));
        }

        // Must not be a CA certificate
        if let Ok(Some(bc)) = cert.basic_constraints()
            && bc.value.ca
        {
            return Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::InvalidPurpose,
            ));
        }

        // Must carry clientAuth EKU
        let has_client_auth = cert
            .extensions()
            .iter()
            .any(|ext| match ext.parsed_extension() {
                ParsedExtension::ExtendedKeyUsage(eku) => eku.client_auth,
                _ => false,
            });
        if !has_client_auth {
            return Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::InvalidPurpose,
            ));
        }

        // Issuer DN must match our CA subject DN
        if cert.issuer().as_raw() != self.ca_subject_raw.as_slice() {
            return Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::UnknownIssuer,
            ));
        }

        // Verify signature directly against our CA's P-256 public key
        let verifier = UnparsedPublicKey::new(&ECDSA_P256_SHA256_ASN1, &self.ca_pubkey_bytes);
        verifier
            .verify(
                cert.tbs_certificate.as_ref(),
                cert.signature_value.data.as_ref(),
            )
            .map_err(|_| {
                rustls::Error::InvalidCertificate(rustls::CertificateError::BadSignature)
            })?;

        // Note: expiry and revocation are checked in the HTTP auth layer so /v2/ws
        // returns structured HTTP 401 JSON (`DEVICE_UNKNOWN`/`DEVICE_REVOKED`/`DEVICE_EXPIRED`)
        // before WebSocket upgrade (03-hub.md section 6).
        Ok(ClientCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        _message: &[u8],
        _cert: &CertificateDer<'_>,
        _dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::InappropriateHandshakeMessage {
            expect_types: vec![],
            got_type: rustls::HandshakeType::CertificateVerify,
        })
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        let algs = rustls::crypto::ring::default_provider().signature_verification_algorithms;
        verify_tls13_signature(message, cert, dss, &algs)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        rustls::crypto::ring::default_provider()
            .signature_verification_algorithms
            .supported_schemes()
    }
}
