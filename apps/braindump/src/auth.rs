use std::collections::HashMap;
use std::fmt;
use std::net::IpAddr;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use base64::Engine as _;
use rand::{TryRng, rngs::SysRng};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use crate::config::LoginSecret;

pub const MAX_SESSIONS: usize = 64;
pub const SESSION_TTL: Duration = Duration::from_secs(8 * 60 * 60);
pub const LOGIN_WINDOW: Duration = Duration::from_secs(60);
pub const MAX_GLOBAL_ATTEMPTS_PER_WINDOW: usize = 20;
pub const MAX_CLIENT_ATTEMPTS_PER_WINDOW: usize = 5;
pub const SESSION_COOKIE_NAME: &str = "braindump_session";

impl LoginSecret {
    pub fn verify(&self, candidate: &str) -> bool {
        let candidate_digest: [u8; 32] = Sha256::digest(candidate.as_bytes()).into();
        let matches = self.0.ct_eq(&candidate_digest).unwrap_u8() == 1;
        let acceptable = !candidate.is_empty()
            && !candidate
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control());
        matches && acceptable
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthError {
    EntropyUnavailable,
    StorageUnavailable,
}

impl fmt::Display for AuthError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::EntropyUnavailable => "secure randomness unavailable",
            Self::StorageUnavailable => "session storage unavailable",
        })
    }
}

impl std::error::Error for AuthError {}

struct SessionRecord {
    csrf_token: String,
    created_at: Instant,
    expires_at: Instant,
    sequence: u64,
}

#[derive(Default)]
struct SessionState {
    entries: HashMap<[u8; 32], SessionRecord>,
    next_sequence: u64,
}

pub struct SessionStore {
    state: Mutex<SessionState>,
}

pub struct SessionTokens {
    pub session_id: String,
    pub csrf_token: String,
    pub set_cookie: String,
}

impl fmt::Debug for SessionTokens {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("SessionTokens")
            .field("session_id", &"[REDACTED]")
            .field("csrf_token", &"[REDACTED]")
            .finish()
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ValidatedSession {
    pub csrf_token: String,
}

impl Default for SessionStore {
    fn default() -> Self {
        Self::new()
    }
}

impl SessionStore {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(SessionState::default()),
        }
    }

    pub fn create_session(&self, cookie_secure: bool) -> Result<SessionTokens, AuthError> {
        self.create_session_at(Instant::now(), cookie_secure)
    }

    pub fn create_session_at(
        &self,
        now: Instant,
        cookie_secure: bool,
    ) -> Result<SessionTokens, AuthError> {
        let mut session_bytes = [0_u8; 32];
        let mut csrf_bytes = [0_u8; 32];
        let mut rng = SysRng;
        rng.try_fill_bytes(&mut session_bytes)
            .map_err(|_| AuthError::EntropyUnavailable)?;
        rng.try_fill_bytes(&mut csrf_bytes)
            .map_err(|_| AuthError::EntropyUnavailable)?;
        let session_id = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(session_bytes);
        let csrf_token = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(csrf_bytes);
        let key: [u8; 32] = Sha256::digest(session_id.as_bytes()).into();
        let mut state = self
            .state
            .lock()
            .map_err(|_| AuthError::StorageUnavailable)?;
        state.entries.retain(|_, entry| entry.expires_at > now);
        if state.entries.len() >= MAX_SESSIONS
            && let Some(oldest) = state
                .entries
                .iter()
                .min_by_key(|(_, entry)| (entry.created_at, entry.sequence))
                .map(|(key, _)| *key)
        {
            state.entries.remove(&oldest);
        }
        state.next_sequence = state.next_sequence.saturating_add(1);
        let sequence = state.next_sequence;
        state.entries.insert(
            key,
            SessionRecord {
                csrf_token: csrf_token.clone(),
                created_at: now,
                expires_at: now + SESSION_TTL,
                sequence,
            },
        );
        Ok(SessionTokens {
            set_cookie: session_cookie(&session_id, cookie_secure),
            session_id,
            csrf_token,
        })
    }

    pub fn validate_session(&self, session_id: &str) -> Option<ValidatedSession> {
        self.validate_session_at(session_id, Instant::now())
    }

    pub fn validate_session_at(&self, session_id: &str, now: Instant) -> Option<ValidatedSession> {
        let decoded = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(session_id)
            .ok()?;
        if decoded.len() != 32
            || base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&decoded) != session_id
        {
            return None;
        }
        let key: [u8; 32] = Sha256::digest(session_id.as_bytes()).into();
        let mut state = self.state.lock().ok()?;
        state.entries.retain(|_, entry| entry.expires_at > now);
        state
            .entries
            .get(&key)
            .filter(|entry| entry.expires_at > now)
            .map(|entry| ValidatedSession {
                csrf_token: entry.csrf_token.clone(),
            })
    }

    pub fn revoke_session(&self, session_id: &str) -> bool {
        let key: [u8; 32] = Sha256::digest(session_id.as_bytes()).into();
        self.state
            .lock()
            .map(|mut state| state.entries.remove(&key).is_some())
            .unwrap_or(false)
    }

    pub fn active_count_at(&self, now: Instant) -> usize {
        let Ok(mut state) = self.state.lock() else {
            return 0;
        };
        state.entries.retain(|_, entry| entry.expires_at > now);
        state.entries.len()
    }
}

pub fn session_cookie(session_id: &str, secure: bool) -> String {
    format!(
        "{SESSION_COOKIE_NAME}={session_id}; Path=/braindump/; HttpOnly; SameSite=Strict; Max-Age=28800{}",
        if secure { "; Secure" } else { "" }
    )
}

pub fn clear_session_cookie(secure: bool) -> String {
    format!(
        "{SESSION_COOKIE_NAME}=; Path=/braindump/; HttpOnly; SameSite=Strict; Max-Age=0{}",
        if secure { "; Secure" } else { "" }
    )
}

pub fn csrf_token_matches(expected: &str, candidate: &str) -> bool {
    let expected_digest: [u8; 32] = Sha256::digest(expected.as_bytes()).into();
    let candidate_digest: [u8; 32] = Sha256::digest(candidate.as_bytes()).into();
    let matches = expected_digest.ct_eq(&candidate_digest).unwrap_u8() == 1;
    !expected.is_empty() && !candidate.is_empty() && matches
}

#[derive(Default)]
struct RateState {
    window_started_at: Option<Instant>,
    global_attempts: usize,
    clients: HashMap<Option<IpAddr>, usize>,
}

pub struct LoginRateLimiter {
    state: Mutex<RateState>,
}

impl Default for LoginRateLimiter {
    fn default() -> Self {
        Self::new()
    }
}

impl LoginRateLimiter {
    pub fn new() -> Self {
        Self {
            state: Mutex::new(RateState::default()),
        }
    }

    pub fn allow_attempt(&self, trusted_peer_ip: Option<IpAddr>) -> bool {
        self.allow_attempt_at(Instant::now(), trusted_peer_ip)
    }

    pub fn allow_attempt_at(&self, now: Instant, trusted_peer_ip: Option<IpAddr>) -> bool {
        let Ok(mut state) = self.state.lock() else {
            return false;
        };
        if state
            .window_started_at
            .is_none_or(|start| now.saturating_duration_since(start) >= LOGIN_WINDOW)
        {
            state.window_started_at = Some(now);
            state.global_attempts = 0;
            state.clients.clear();
        }
        let client_attempts = state.clients.get(&trusted_peer_ip).copied().unwrap_or(0);
        if state.global_attempts >= MAX_GLOBAL_ATTEMPTS_PER_WINDOW
            || client_attempts >= MAX_CLIENT_ATTEMPTS_PER_WINDOW
        {
            return false;
        }
        state.global_attempts += 1;
        *state.clients.entry(trusted_peer_ip).or_default() += 1;
        true
    }

    pub fn allow_request_at(
        &self,
        now: Instant,
        trusted_peer_ip: Option<IpAddr>,
        _headers: &axum::http::HeaderMap,
    ) -> bool {
        self.allow_attempt_at(now, trusted_peer_ip)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::LoginSecret;
    use std::net::{IpAddr, Ipv4Addr};

    const SECRET: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

    fn login_secret() -> LoginSecret {
        LoginSecret::from_value(SECRET).expect("test secret")
    }

    #[test]
    fn session_login_secret_requires_256_bit_entropy_and_verifies_in_constant_time() {
        let secret = login_secret();
        assert!(secret.verify(SECRET));
        assert!(!secret.verify("different-secret-material-which-is-long-enough"));
        assert!(!secret.verify(""));
        assert!(!format!("{secret:?}").contains(SECRET));
    }

    #[test]
    fn session_lifecycle_enforces_eight_hour_absolute_expiry_logout_and_restart_invalidation() {
        let now = Instant::now();
        let store = SessionStore::new();
        let tokens = store.create_session_at(now, true).expect("create session");
        assert!(!format!("{tokens:?}").contains(&tokens.session_id));
        assert!(
            store
                .validate_session_at(
                    &tokens.session_id,
                    now + SESSION_TTL - Duration::from_nanos(1)
                )
                .is_some()
        );
        assert!(
            store
                .validate_session_at(&tokens.session_id, now + SESSION_TTL)
                .is_none()
        );
        let next = store.create_session(false).expect("new session");
        assert!(store.validate_session(&next.session_id).is_some());
        assert!(store.revoke_session(&next.session_id));
        assert!(store.validate_session_at(&next.session_id, now).is_none());
        let restarted = SessionStore::default();
        assert!(
            restarted
                .validate_session_at(&tokens.session_id, now)
                .is_none()
        );
    }

    #[test]
    fn session_store_enforces_max_64_bounded_capacity_and_evicts_expired_or_oldest() {
        let now = Instant::now();
        let store = SessionStore::new();
        let mut ids = Vec::new();
        for offset in 0..MAX_SESSIONS {
            ids.push(
                store
                    .create_session_at(now + Duration::from_secs(offset as u64), false)
                    .expect("fill session store")
                    .session_id,
            );
        }
        let last_time = now + Duration::from_secs(MAX_SESSIONS as u64);
        let newest = store
            .create_session_at(last_time, false)
            .expect("evict oldest");
        assert_eq!(store.active_count_at(last_time), MAX_SESSIONS);
        assert!(store.validate_session_at(&ids[0], last_time).is_none());
        assert!(store.validate_session_at(&ids[1], last_time).is_some());
        assert!(
            store
                .validate_session_at(&newest.session_id, last_time)
                .is_some()
        );

        let expired = SessionStore::new();
        let old = expired
            .create_session_at(now, false)
            .expect("create expiring session");
        let after_expiry = now + SESSION_TTL;
        let current = expired
            .create_session_at(after_expiry, false)
            .expect("prune expired session");
        assert_eq!(expired.active_count_at(after_expiry), 1);
        assert!(
            expired
                .validate_session_at(&old.session_id, after_expiry)
                .is_none()
        );
        assert!(
            expired
                .validate_session_at(&current.session_id, after_expiry)
                .is_some()
        );
    }

    #[test]
    fn session_cookie_is_httponly_samesite_strict_scoped_to_braindump_and_secure_by_default() {
        let token = "opaque-token";
        assert_eq!(
            session_cookie(token, true),
            "braindump_session=opaque-token; Path=/braindump/; HttpOnly; SameSite=Strict; Max-Age=28800; Secure"
        );
        assert_eq!(
            session_cookie(token, false),
            "braindump_session=opaque-token; Path=/braindump/; HttpOnly; SameSite=Strict; Max-Age=28800"
        );
        assert_eq!(
            clear_session_cookie(true),
            "braindump_session=; Path=/braindump/; HttpOnly; SameSite=Strict; Max-Age=0; Secure"
        );
    }

    #[test]
    fn session_login_rate_limiter_enforces_client_and_global_caps_and_ignores_spoofed_or_malformed_proxy_headers()
     {
        let now = Instant::now();
        let limiter = LoginRateLimiter::default();
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            "x-forwarded-for",
            "192.0.2.1".parse().expect("valid spoofed header"),
        );
        headers.insert(
            "x-real-ip",
            "198.51.100.2".parse().expect("valid spoofed header"),
        );
        headers.insert(
            "forwarded",
            "for=unknown; malformed"
                .parse()
                .expect("malformed proxy value accepted as header bytes"),
        );
        for _ in 0..MAX_CLIENT_ATTEMPTS_PER_WINDOW {
            assert!(limiter.allow_request_at(now, None, &headers));
        }
        assert!(!limiter.allow_request_at(now, None, &headers));

        let ip1 = Some(IpAddr::V4(Ipv4Addr::new(192, 0, 2, 3)));
        let global = LoginRateLimiter::new();
        for index in 0..MAX_GLOBAL_ATTEMPTS_PER_WINDOW {
            let ip = Some(IpAddr::V4(Ipv4Addr::new(192, 0, 2, (index + 10) as u8)));
            assert!(global.allow_attempt_at(now, ip));
        }
        assert!(!global.allow_attempt_at(now, ip1));
        assert!(global.allow_attempt_at(now + LOGIN_WINDOW, ip1));
    }

    #[test]
    fn security_csrf_comparison_accepts_only_exact_token() {
        assert!(csrf_token_matches(
            "A_random_csrf_value_0123456789",
            "A_random_csrf_value_0123456789"
        ));
        assert!(!csrf_token_matches(
            "A_random_csrf_value_0123456789",
            "a_random_csrf_value_0123456789"
        ));
        assert!(!csrf_token_matches(
            "A_random_csrf_value_0123456789",
            "short"
        ));
        assert!(!csrf_token_matches("", ""));
    }
}
