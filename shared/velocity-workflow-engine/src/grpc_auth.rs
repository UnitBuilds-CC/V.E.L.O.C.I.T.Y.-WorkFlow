//! gRPC data-plane authentication — API keys and JWT (HS256) enforcement.
//!
//! Mirrors the HTTP health-plane semantics from `velocity-server-bootstrap`:
//! - API key via `x-api-key` metadata or `authorization: Bearer <key>`
//! - JWT (HS256) via `authorization: Bearer <token>` when a secret is set,
//!   with `exp`, `iss`, and `aud` claim validation
//!
//! On top of authentication the interceptor applies a per-credential token
//! bucket to failed attempts (brute-force throttle) and emits structured
//! audit events for denials when auditing is enabled.
//!
//! Authentication is optional — with no keys and no secret configured every
//! request is allowed (development mode).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use hmac::{Hmac, Mac};
use sha2::Sha256;
use tonic::{Request, Status};

/// Security configuration for the gRPC endpoint.
#[derive(Debug, Clone, Default)]
pub struct GrpcSecurityConfig {
    /// Accepted API keys (constant-time compared). Empty = no API-key auth.
    pub api_keys: Vec<String>,
    /// HS256 secret for JWT validation. Empty = JWT disabled.
    pub jwt_secret: String,
    /// Required `iss` claim (empty = not checked).
    pub jwt_issuer: String,
    /// Required `aud` claim (empty = not checked).
    pub jwt_audience: String,
    /// Failed-attempt token bucket burst per credential. 0 = no rate limiting.
    pub rate_limit_burst: u64,
    /// Tokens per second refilled into each bucket. 0 = no refill.
    pub rate_limit_refill: f64,
    /// Emit structured audit events for auth denials and throttling.
    pub audit_enabled: bool,
}

impl GrpcSecurityConfig {
    /// True when any enforcement is configured.
    pub fn is_enabled(&self) -> bool {
        !self.api_keys.is_empty() || !self.jwt_secret.is_empty()
    }
}

/// Authenticate gRPC call metadata against the security config.
///
/// Returns the authenticated identity (e.g. `api-key:abcd1234...` or
/// `jwt:user-123`) or a denial reason.
pub fn authenticate_request(
    security: &GrpcSecurityConfig,
    metadata: &tonic::metadata::MetadataMap,
) -> Result<String, String> {
    if !security.is_enabled() {
        return Ok("anonymous".to_string());
    }

    // X-API-Key metadata takes precedence when present.
    if let Some(key) = metadata.get("x-api-key").and_then(|v| v.to_str().ok()) {
        return validate_api_key(security, key);
    }

    let auth = match metadata.get("authorization").and_then(|v| v.to_str().ok()) {
        Some(a) => a,
        None => return Err("missing credentials".to_string()),
    };

    let token = match auth
        .strip_prefix("Bearer ")
        .or_else(|| auth.strip_prefix("bearer "))
    {
        Some(t) => t,
        None => return Err("unsupported authorization scheme".to_string()),
    };

    // Fast path: bearer token used as a plain API key.
    if let Ok(identity) = validate_api_key(security, token) {
        return Ok(identity);
    }

    if !security.jwt_secret.is_empty() {
        return validate_jwt_hs256(
            token,
            &security.jwt_secret,
            &security.jwt_issuer,
            &security.jwt_audience,
        );
    }

    Err("invalid credentials".to_string())
}

fn validate_api_key(security: &GrpcSecurityConfig, key: &str) -> Result<String, String> {
    for configured in &security.api_keys {
        if constant_time_eq(key.as_bytes(), configured.as_bytes()) {
            return Ok(format!("api-key:{}...", &key[..key.len().min(8)]));
        }
    }
    Err("invalid API key".to_string())
}

/// Validate a compact HS256 JWT and return its identity.
pub fn validate_jwt_hs256(
    token: &str,
    secret: &str,
    issuer: &str,
    audience: &str,
) -> Result<String, String> {
    let mut parts = token.split('.');
    let (header_b64, payload_b64, sig_b64) =
        match (parts.next(), parts.next(), parts.next(), parts.next()) {
            (Some(h), Some(p), Some(s), None)
                if !h.is_empty() && !p.is_empty() && !s.is_empty() =>
            {
                (h, p, s)
            }
            _ => return Err("malformed JWT".to_string()),
        };

    let header_bytes =
        base64url_decode(header_b64).ok_or_else(|| "bad JWT header encoding".to_string())?;
    let header: serde_json::Value =
        serde_json::from_slice(&header_bytes).map_err(|_| "bad JWT header JSON".to_string())?;
    if header.get("alg").and_then(|v| v.as_str()) != Some("HS256") {
        return Err("unsupported JWT alg (expected HS256)".to_string());
    }

    let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes())
        .map_err(|_| "invalid JWT secret".to_string())?;
    mac.update(format!("{}.{}", header_b64, payload_b64).as_bytes());
    let signature =
        base64url_decode(sig_b64).ok_or_else(|| "bad JWT signature encoding".to_string())?;
    mac.verify_slice(&signature)
        .map_err(|_| "invalid JWT signature".to_string())?;

    let payload_bytes =
        base64url_decode(payload_b64).ok_or_else(|| "bad JWT payload encoding".to_string())?;
    let claims: serde_json::Value =
        serde_json::from_slice(&payload_bytes).map_err(|_| "bad JWT payload JSON".to_string())?;

    if let Some(exp) = claims.get("exp").and_then(|v| v.as_i64()) {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs() as i64)
            .unwrap_or(0);
        if now >= exp {
            return Err("JWT expired".to_string());
        }
    }
    if !issuer.is_empty() && claims.get("iss").and_then(|v| v.as_str()) != Some(issuer) {
        return Err("JWT issuer mismatch".to_string());
    }
    if !audience.is_empty() && claims.get("aud").and_then(|v| v.as_str()) != Some(audience) {
        return Err("JWT audience mismatch".to_string());
    }

    let subject = claims
        .get("sub")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown");
    Ok(format!("jwt:{}", subject))
}

/// Per-credential token bucket that throttles failed authentication
/// attempts, so brute-forcing API keys or JWTs is throttled to the
/// configured refill rate after `burst` consecutive failures.
#[derive(Debug)]
pub struct AuthRateLimiter {
    burst: u64,
    refill_rate: f64,
    buckets: Mutex<HashMap<String, (f64, Instant)>>,
}

impl AuthRateLimiter {
    /// Create a limiter. `burst == 0` disables limiting entirely.
    pub fn new(burst: u64, refill_rate: f64) -> Self {
        Self {
            burst,
            refill_rate,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// True when limiting is active.
    pub fn is_enabled(&self) -> bool {
        self.burst > 0
    }

    /// Record one failed attempt for `key`. Returns `true` while the caller
    /// may still receive normal Unauthenticated responses, `false` once the
    /// bucket is exhausted (caller should reject with ResourceExhausted).
    pub fn record_failure(&self, key: &str) -> bool {
        if self.burst == 0 {
            return true;
        }
        let mut buckets = self.buckets.lock().expect("rate limiter poisoned");
        // Opportunistic prune so attacker-controlled keys cannot grow the map.
        if buckets.len() > 4096 {
            let now = Instant::now();
            buckets.retain(|_, (tokens, last)| {
                let refilled = *tokens + now.duration_since(*last).as_secs_f64() * self.refill_rate;
                refilled < self.burst as f64
            });
        }
        let burst_f = self.burst as f64;
        let now = Instant::now();
        let (tokens, last) = buckets.entry(key.to_string()).or_insert((burst_f, now));
        let refilled =
            (*tokens + now.duration_since(*last).as_secs_f64() * self.refill_rate).min(burst_f);
        *last = now;
        if refilled < 1.0 {
            *tokens = refilled;
            return false;
        }
        *tokens = refilled - 1.0;
        true
    }
}

/// Extract the credential the client presented (for rate-limit keying and
/// audit context). Never contains a valid secret — only rejected material.
fn credential_key(metadata: &tonic::metadata::MetadataMap) -> String {
    if let Some(key) = metadata.get("x-api-key").and_then(|v| v.to_str().ok()) {
        return truncate_for_audit(key);
    }
    if let Some(auth) = metadata.get("authorization").and_then(|v| v.to_str().ok()) {
        if let Some(token) = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "))
        {
            return truncate_for_audit(token);
        }
        return truncate_for_audit(auth);
    }
    "anonymous".to_string()
}

fn truncate_for_audit(value: &str) -> String {
    let cut: String = value.chars().take(20).collect();
    if value.len() > 20 {
        format!("{cut}…")
    } else {
        cut
    }
}

/// Tonic interceptor closure for `Server::layer(InterceptorLayer::new(...))`.
///
/// Attaches the authenticated identity as `x-velocity-identity` metadata so
/// downstream handlers can log/audit it. Failed attempts consume tokens from
/// a per-credential bucket (`resource_exhausted` once drained) and are
/// audited when `audit_enabled`.
pub fn interceptor(
    security: Arc<GrpcSecurityConfig>,
) -> impl Fn(Request<()>) -> Result<Request<()>, Status> + Clone {
    let limiter = Arc::new(AuthRateLimiter::new(
        security.rate_limit_burst,
        security.rate_limit_refill,
    ));
    move |req: Request<()>| match authenticate_request(&security, req.metadata()) {
        Ok(identity) => {
            let mut req = req;
            if let Ok(value) = identity.parse() {
                req.metadata_mut().insert("x-velocity-identity", value);
            }
            Ok(req)
        }
        Err(reason) => {
            let key = credential_key(req.metadata());
            let allowed = limiter.record_failure(&key);
            if security.audit_enabled {
                if allowed {
                    tracing::warn!(
                        target: "velocity_audit",
                        event = "grpc_auth_denied",
                        credential = %key,
                        reason = %reason,
                        "gRPC data-plane authentication denied"
                    );
                } else {
                    tracing::warn!(
                        target: "velocity_audit",
                        event = "grpc_auth_rate_limited",
                        credential = %key,
                        "gRPC data-plane auth failure rate limit exceeded"
                    );
                }
            }
            if !allowed {
                return Err(Status::resource_exhausted(
                    "too many failed authentication attempts; retry later",
                ));
            }
            Err(Status::unauthenticated(reason))
        }
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for i in 0..a.len() {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

/// Decode unpadded base64url (RFC 4648 §5), the JWT encoding.
fn base64url_decode(input: &str) -> Option<Vec<u8>> {
    fn value(c: u8) -> Option<u8> {
        match c {
            b'A'..=b'Z' => Some(c - b'A'),
            b'a'..=b'z' => Some(c - b'a' + 26),
            b'0'..=b'9' => Some(c - b'0' + 52),
            b'-' => Some(62),
            b'_' => Some(63),
            _ => None,
        }
    }
    let bytes: Vec<u8> = input.bytes().filter(|&b| b != b'=').collect();
    let mut out = Vec::with_capacity(bytes.len() * 3 / 4);
    let mut buf: u32 = 0;
    let mut bits = 0;
    for b in bytes {
        buf = (buf << 6) | u32::from(value(b)?);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push(((buf >> bits) & 0xFF) as u8);
        }
    }
    Some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn security(api_keys: Vec<&str>, jwt_secret: &str) -> GrpcSecurityConfig {
        GrpcSecurityConfig {
            api_keys: api_keys.into_iter().map(String::from).collect(),
            jwt_secret: jwt_secret.to_string(),
            jwt_issuer: String::new(),
            jwt_audience: String::new(),
            rate_limit_burst: 0,
            rate_limit_refill: 0.0,
            audit_enabled: false,
        }
    }

    fn metadata_with(pairs: &[(&str, &str)]) -> tonic::metadata::MetadataMap {
        let mut map = tonic::metadata::MetadataMap::new();
        for (k, v) in pairs {
            let key: tonic::metadata::AsciiMetadataKey = k.parse().unwrap();
            map.insert(key, v.parse().unwrap());
        }
        map
    }

    /// Build a real HS256 JWT for tests.
    fn make_jwt(secret: &str, payload_json: &str) -> String {
        fn b64url(data: &[u8]) -> String {
            const ALPHA: &[u8] =
                b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
            let mut out = String::new();
            for chunk in data.chunks(3) {
                let mut buf = [0u8; 3];
                buf[..chunk.len()].copy_from_slice(chunk);
                let n = ((buf[0] as u32) << 16) | ((buf[1] as u32) << 8) | buf[2] as u32;
                let chars = match chunk.len() {
                    3 => 4,
                    2 => 3,
                    _ => 2,
                };
                for i in 0..chars {
                    out.push(ALPHA[((n >> (18 - 6 * i)) & 63) as usize] as char);
                }
            }
            out
        }
        let header = b64url(br#"{"alg":"HS256","typ":"JWT"}"#);
        let payload = b64url(payload_json.as_bytes());
        let mut mac = Hmac::<Sha256>::new_from_slice(secret.as_bytes()).unwrap();
        mac.update(format!("{}.{}", header, payload).as_bytes());
        let sig = b64url(&mac.finalize().into_bytes());
        format!("{}.{}.{}", header, payload, sig)
    }

    #[test]
    fn test_disabled_allows_everything() {
        let sec = security(vec![], "");
        let map = metadata_with(&[]);
        assert_eq!(authenticate_request(&sec, &map).unwrap(), "anonymous");
    }

    #[test]
    fn test_api_key_via_x_api_key() {
        let sec = security(vec!["prod-key-1"], "");
        let map = metadata_with(&[("x-api-key", "prod-key-1")]);
        assert!(authenticate_request(&sec, &map)
            .unwrap()
            .starts_with("api-key:"));
    }

    #[test]
    fn test_api_key_via_bearer() {
        let sec = security(vec!["prod-key-1"], "");
        let map = metadata_with(&[("authorization", "Bearer prod-key-1")]);
        assert!(authenticate_request(&sec, &map).is_ok());
    }

    #[test]
    fn test_bad_api_key_denied() {
        let sec = security(vec!["prod-key-1"], "");
        let map = metadata_with(&[("authorization", "Bearer wrong-key")]);
        assert!(authenticate_request(&sec, &map).is_err());
    }

    #[test]
    fn test_missing_credentials_denied() {
        let sec = security(vec!["prod-key-1"], "");
        let map = metadata_with(&[]);
        let err = authenticate_request(&sec, &map).unwrap_err();
        assert!(err.contains("missing"));
    }

    #[test]
    fn test_jwt_valid_and_expired() {
        let secret = "jwt-test-secret";
        let sec = security(vec![], secret);
        let future = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs()
            + 3600;
        let token = make_jwt(secret, &format!(r#"{{"sub":"user-1","exp":{future}}}"#));
        let map = metadata_with(&[("authorization", &format!("Bearer {token}"))]);
        assert_eq!(authenticate_request(&sec, &map).unwrap(), "jwt:user-1");

        let expired = make_jwt(secret, r#"{"sub":"user-1","exp":1000}"#);
        let map = metadata_with(&[("authorization", &format!("Bearer {expired}"))]);
        assert!(authenticate_request(&sec, &map)
            .unwrap_err()
            .contains("expired"));
    }

    #[test]
    fn test_jwt_tampered_signature_denied() {
        let secret = "jwt-test-secret";
        let sec = security(vec![], secret);
        let token = make_jwt(secret, r#"{"sub":"user-1"}"#);
        // Flip the first signature character.
        let last = token.rfind('.').unwrap();
        let mut bytes = token.into_bytes();
        bytes[last + 1] = if bytes[last + 1] == b'A' { b'B' } else { b'A' };
        let token = String::from_utf8(bytes).unwrap();
        let map = metadata_with(&[("authorization", &format!("Bearer {token}"))]);
        assert!(authenticate_request(&sec, &map)
            .unwrap_err()
            .contains("signature"));
    }

    #[test]
    fn test_jwt_wrong_secret_denied() {
        let sec = security(vec![], "server-secret");
        let token = make_jwt("attacker-secret", r#"{"sub":"user-1"}"#);
        let map = metadata_with(&[("authorization", &format!("Bearer {token}"))]);
        assert!(authenticate_request(&sec, &map).is_err());
    }

    #[test]
    fn test_jwt_issuer_audience_enforced() {
        let mut sec = security(vec![], "secret");
        sec.jwt_issuer = "velocity".to_string();
        sec.jwt_audience = "workers".to_string();

        let good = make_jwt("secret", r#"{"sub":"u","iss":"velocity","aud":"workers"}"#);
        let map = metadata_with(&[("authorization", &format!("Bearer {good}"))]);
        assert!(authenticate_request(&sec, &map).is_ok());

        let bad_iss = make_jwt("secret", r#"{"sub":"u","iss":"other","aud":"workers"}"#);
        let map = metadata_with(&[("authorization", &format!("Bearer {bad_iss}"))]);
        assert!(authenticate_request(&sec, &map)
            .unwrap_err()
            .contains("issuer"));
    }

    #[test]
    fn test_unsupported_scheme_denied() {
        let sec = security(vec!["k"], "");
        let map = metadata_with(&[("authorization", "Basic abc")]);
        assert!(authenticate_request(&sec, &map)
            .unwrap_err()
            .contains("scheme"));
    }

    // ─── Rate limiting / auditing ────────────────────────────────────────

    #[test]
    fn test_rate_limiter_throttles_after_burst() {
        let limiter = AuthRateLimiter::new(3, 0.0);
        assert!(limiter.record_failure("attacker"));
        assert!(limiter.record_failure("attacker"));
        assert!(limiter.record_failure("attacker"));
        assert!(
            !limiter.record_failure("attacker"),
            "4th failure must be throttled"
        );
        // A different credential is unaffected.
        assert!(limiter.record_failure("other"));
    }

    #[test]
    fn test_rate_limiter_refills_over_time() {
        let limiter = AuthRateLimiter::new(1, 1000.0);
        assert!(limiter.record_failure("k"));
        assert!(!limiter.record_failure("k"));
        std::thread::sleep(std::time::Duration::from_millis(20));
        assert!(limiter.record_failure("k"), "bucket should have refilled");
    }

    #[test]
    fn test_rate_limiter_disabled_never_throttles() {
        let limiter = AuthRateLimiter::new(0, 0.0);
        assert!(!limiter.is_enabled());
        for _ in 0..100 {
            assert!(limiter.record_failure("k"));
        }
    }

    #[test]
    fn test_interceptor_rate_limits_brute_force() {
        let mut sec = security(vec!["real-key"], "");
        sec.rate_limit_burst = 2;
        sec.audit_enabled = true;
        let intercept = interceptor(Arc::new(sec));

        let bad = || {
            let mut req = Request::new(());
            req.metadata_mut().insert(
                "authorization"
                    .parse::<tonic::metadata::AsciiMetadataKey>()
                    .unwrap(),
                "Bearer wrong".parse().unwrap(),
            );
            intercept(req)
        };

        // First two failures: plain Unauthenticated.
        for _ in 0..2 {
            let err = bad().expect_err("denied");
            assert_eq!(err.code(), tonic::Code::Unauthenticated);
        }
        // Third failure: throttled with ResourceExhausted.
        let err = bad().expect_err("denied");
        assert_eq!(err.code(), tonic::Code::ResourceExhausted);
        assert!(err.message().contains("too many"));

        // A valid key is still accepted while brute force is throttled.
        let mut good = Request::new(());
        good.metadata_mut().insert(
            "authorization"
                .parse::<tonic::metadata::AsciiMetadataKey>()
                .unwrap(),
            "Bearer real-key".parse().unwrap(),
        );
        assert!(intercept(good).is_ok());
    }

    #[test]
    fn test_credential_key_extraction() {
        let map = metadata_with(&[("x-api-key", "presented-key")]);
        assert_eq!(credential_key(&map), "presented-key");
        let map = metadata_with(&[]);
        assert_eq!(credential_key(&map), "anonymous");
        // Long credentials are truncated for audit output.
        let long = "x".repeat(100);
        let map = metadata_with(&[("authorization", &format!("Bearer {long}"))]);
        let key = credential_key(&map);
        assert!(key.len() <= 26, "truncated: {key}");
    }
}
