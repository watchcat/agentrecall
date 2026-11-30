use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex, RwLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use axum::http::{HeaderMap, header};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CredentialRecord {
    pub token_hash: String,
    pub owner_id: String,
    pub client_id: String,
    #[serde(default)]
    pub scopes: HashSet<String>,
    #[serde(default)]
    pub allowed_namespaces: HashSet<String>,
    #[serde(default = "default_active")]
    pub active: bool,
}

fn default_active() -> bool {
    true
}

#[derive(Clone, Debug)]
pub struct AuthContext {
    pub owner_id: String,
    pub client_id: String,
    pub scopes: HashSet<String>,
    pub allowed_namespaces: HashSet<String>,
    pub token_fingerprint: String,
}

impl AuthContext {
    pub fn has_scope(&self, scope: &str) -> bool {
        self.scopes.contains(scope)
    }

    pub fn allows_namespace(&self, namespace: &str) -> bool {
        self.allowed_namespaces.contains(namespace)
    }
}

/// Credential records shared by every clone of the store. Replaced atomically on reload.
struct LoadedCredentials {
    records: Arc<Vec<CredentialRecord>>,
    digest: [u8; 32],
}

#[derive(Clone)]
pub struct AuthStore {
    path: Arc<PathBuf>,
    loaded: Arc<RwLock<LoadedCredentials>>,
}

impl AuthStore {
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let (records, digest) = read_credentials(path)?;
        Ok(Self {
            path: Arc::new(path.to_path_buf()),
            loaded: Arc::new(RwLock::new(LoadedCredentials {
                records: Arc::new(records),
                digest,
            })),
        })
    }

    /// Re-reads the token file and swaps in its records when the contents changed.
    ///
    /// Returns `Ok(true)` when new records were applied and `Ok(false)` when the file is
    /// unchanged. An unreadable or invalid file returns an error and keeps the last good
    /// records active, so a partially written Secret cannot lock every client out.
    pub fn reload(&self) -> anyhow::Result<bool> {
        let (records, digest) = read_credentials(&self.path)?;
        let mut loaded = self
            .loaded
            .write()
            .map_err(|_| anyhow::anyhow!("credential store lock poisoned"))?;
        if loaded.digest == digest {
            return Ok(false);
        }
        loaded.records = Arc::new(records);
        loaded.digest = digest;
        Ok(true)
    }

    /// Polls the token file in the background so client changes apply without a restart.
    pub fn spawn_reloader(&self, interval: Duration) -> tokio::task::JoinHandle<()> {
        let store = self.clone();
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            loop {
                ticker.tick().await;
                match store.reload() {
                    Ok(true) => tracing::info!(
                        credentials = store.credential_count(),
                        "client credentials reloaded"
                    ),
                    Ok(false) => {}
                    Err(error) => tracing::warn!(
                        error = %error,
                        "client credential reload rejected; keeping last good credentials"
                    ),
                }
            }
        })
    }

    pub fn credential_count(&self) -> usize {
        self.loaded
            .read()
            .map(|loaded| loaded.records.len())
            .unwrap_or(0)
    }

    pub fn authenticate(&self, headers: &HeaderMap) -> Result<AuthContext, AuthFailure> {
        if headers.get_all(header::AUTHORIZATION).iter().count() != 1 {
            return Err(AuthFailure::Unauthorized);
        }
        let raw = headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .ok_or(AuthFailure::Unauthorized)?;
        let (scheme, token) = raw.split_once(' ').ok_or(AuthFailure::Unauthorized)?;
        if !scheme.eq_ignore_ascii_case("Bearer") || token.is_empty() || token.contains(' ') {
            return Err(AuthFailure::Unauthorized);
        }
        let hash = hash_token(token);
        let records = self
            .loaded
            .read()
            .map_err(|_| AuthFailure::Unauthorized)?
            .records
            .clone();
        let mut matched = None;
        for credential in records.iter() {
            let equal = credential
                .token_hash
                .as_bytes()
                .ct_eq(hash.as_bytes())
                .unwrap_u8()
                == 1;
            if equal && credential.active {
                matched = Some(credential);
            }
        }
        let credential = matched.ok_or(AuthFailure::Unauthorized)?;
        Ok(AuthContext {
            owner_id: credential.owner_id.clone(),
            client_id: credential.client_id.clone(),
            scopes: credential.scopes.clone(),
            allowed_namespaces: credential.allowed_namespaces.clone(),
            token_fingerprint: hash,
        })
    }
}

/// Reads and validates a token file. Returns the records and the SHA-256 of the raw bytes.
fn read_credentials(path: &Path) -> anyhow::Result<(Vec<CredentialRecord>, [u8; 32])> {
    let content = fs::read_to_string(path).map_err(|error| {
        anyhow::anyhow!(
            "could not read credentials file {}: {error}",
            path.display()
        )
    })?;
    let credentials: Vec<CredentialRecord> = serde_json::from_str(&content)
        .map_err(|error| anyhow::anyhow!("credentials file is invalid JSON: {error}"))?;
    for entry in &credentials {
        if entry.token_hash.len() != 64 || hex::decode(&entry.token_hash).is_err() {
            anyhow::bail!("each credential token_hash must be a 64-character SHA-256 hex digest");
        }
        if entry.owner_id.trim().is_empty() || entry.client_id.trim().is_empty() {
            anyhow::bail!("credential owner_id and client_id must be non-empty");
        }
    }
    let digest: [u8; 32] = Sha256::digest(content.as_bytes()).into();
    Ok((credentials, digest))
}

#[derive(Debug, Clone, Copy)]
pub enum AuthFailure {
    Unauthorized,
}

pub fn hash_token(token: &str) -> String {
    hex::encode(Sha256::digest(token.as_bytes()))
}

#[derive(Clone)]
pub struct RateLimiter {
    buckets: Arc<Mutex<HashMap<String, VecDeque<Instant>>>>,
    max_per_minute: usize,
    rejections: Arc<AtomicU64>,
}

impl RateLimiter {
    pub fn new(max_per_minute: usize) -> Self {
        Self {
            buckets: Arc::new(Mutex::new(HashMap::new())),
            max_per_minute,
            rejections: Arc::new(AtomicU64::new(0)),
        }
    }

    pub fn allow(&self, key: &str) -> bool {
        let Ok(mut buckets) = self.buckets.lock() else {
            self.rejections.fetch_add(1, Ordering::Relaxed);
            return false;
        };
        let bucket = buckets.entry(key.to_owned()).or_default();
        let now = Instant::now();
        while bucket
            .front()
            .is_some_and(|instant| now.duration_since(*instant) >= Duration::from_secs(60))
        {
            bucket.pop_front();
        }
        if bucket.len() >= self.max_per_minute {
            self.rejections.fetch_add(1, Ordering::Relaxed);
            return false;
        }
        bucket.push_back(now);
        true
    }

    pub fn rejections_total(&self) -> u64 {
        self.rejections.load(Ordering::Relaxed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::http::{HeaderValue, header};
    use std::{collections::HashSet, fs};
    use tempfile::tempdir;

    fn record(token: &str, client: &str, active: bool) -> CredentialRecord {
        CredentialRecord {
            token_hash: hash_token(token),
            owner_id: "owner-a".into(),
            client_id: client.into(),
            scopes: HashSet::from(["memory:read".into()]),
            allowed_namespaces: HashSet::from(["shared".into()]),
            active,
        }
    }

    fn bearer(token: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).expect("header"),
        );
        headers
    }

    #[test]
    fn only_authorization_bearer_authenticates_and_hash_is_stored() {
        let temp = tempdir().expect("temp directory");
        let path = temp.path().join("tokens.json");
        let token = "test-token-that-is-not-a-real-secret";
        let entry = CredentialRecord {
            token_hash: hash_token(token),
            owner_id: "owner-a".into(),
            client_id: "cue".into(),
            scopes: HashSet::from(["memory:read".into()]),
            allowed_namespaces: HashSet::from(["shared".into()]),
            active: true,
        };
        fs::write(&path, serde_json::to_vec(&vec![entry]).expect("serialize"))
            .expect("write tokens");
        let auth = AuthStore::load(&path).expect("load tokens");
        let mut headers = HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).expect("header"),
        );
        let context = auth.authenticate(&headers).expect("valid bearer");
        assert_eq!(context.client_id, "cue");
        assert!(!context.token_fingerprint.contains(token));
    }

    #[test]
    fn query_or_non_bearer_tokens_are_not_accepted() {
        let temp = tempdir().expect("temp directory");
        let path = temp.path().join("tokens.json");
        fs::write(&path, "[]").expect("write tokens");
        let auth = AuthStore::load(&path).expect("load tokens");
        assert!(matches!(
            auth.authenticate(&HeaderMap::new()),
            Err(AuthFailure::Unauthorized)
        ));
    }

    #[test]
    fn rate_limiter_counts_rejections_without_exposing_client_keys() {
        let limiter = RateLimiter::new(1);
        assert!(limiter.allow("fingerprint-a"));
        assert!(!limiter.allow("fingerprint-a"));
        assert_eq!(limiter.rejections_total(), 1);
        assert!(limiter.allow("fingerprint-b"));
        assert_eq!(limiter.rejections_total(), 1);
    }

    #[test]
    fn reload_adds_and_revokes_clients_without_restart() {
        let temp = tempdir().expect("temp directory");
        let path = temp.path().join("tokens.json");
        fs::write(
            &path,
            serde_json::to_vec(&vec![record("token-a", "client-a", true)]).expect("serialize"),
        )
        .expect("write tokens");
        let auth = AuthStore::load(&path).expect("load tokens");
        let observer = auth.clone();
        assert!(auth.authenticate(&bearer("token-a")).is_ok());
        assert!(auth.authenticate(&bearer("token-b")).is_err());

        fs::write(
            &path,
            serde_json::to_vec(&vec![
                record("token-a", "client-a", false),
                record("token-b", "client-b", true),
            ])
            .expect("serialize"),
        )
        .expect("write tokens");
        assert!(auth.reload().expect("reload applies"));
        assert!(!auth.reload().expect("unchanged file"));

        // Clones share the reloaded records, so every request path sees the change.
        assert!(observer.authenticate(&bearer("token-a")).is_err());
        let context = observer
            .authenticate(&bearer("token-b"))
            .expect("new client accepted");
        assert_eq!(context.client_id, "client-b");
        assert_eq!(observer.credential_count(), 2);
    }

    #[test]
    fn invalid_reload_keeps_last_good_credentials() {
        let temp = tempdir().expect("temp directory");
        let path = temp.path().join("tokens.json");
        fs::write(
            &path,
            serde_json::to_vec(&vec![record("token-a", "client-a", true)]).expect("serialize"),
        )
        .expect("write tokens");
        let auth = AuthStore::load(&path).expect("load tokens");

        fs::write(&path, "[{\"token_hash\":\"not-a-digest\"").expect("write partial file");
        assert!(auth.reload().is_err());
        assert!(auth.authenticate(&bearer("token-a")).is_ok());

        fs::write(
            &path,
            serde_json::to_vec(&vec![CredentialRecord {
                owner_id: " ".into(),
                ..record("token-b", "client-b", true)
            }])
            .expect("serialize"),
        )
        .expect("write invalid owner");
        assert!(auth.reload().is_err());
        assert!(auth.authenticate(&bearer("token-a")).is_ok());
        assert!(auth.authenticate(&bearer("token-b")).is_err());
    }
}
