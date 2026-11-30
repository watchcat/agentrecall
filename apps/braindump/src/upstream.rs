use std::fmt;
use std::time::Duration;

use axum::http::Method;
use reqwest::header::{ACCEPT, AUTHORIZATION, HeaderValue};
use reqwest::redirect::Policy;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use url::Url;

use crate::config::SecretToken;

const NAMESPACES_PATH: &str = "/_internal/braindump/namespaces";
const CATALOG_PATH: &str = "/_internal/braindump/catalog";
const GET_PATH: &str = "/_internal/braindump/get";
const UPDATE_PATH: &str = "/_internal/braindump/update";
const SEARCH_PATH: &str = "/_internal/braindump/search";
const TRANSFER_PATH: &str = "/_internal/braindump/transfer";
const REPLICATION_PATH: &str = "/_internal/braindump/replication";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum MemoryKind {
    Fact,
    Preference,
    Goal,
    Project,
    Procedure,
    Event,
    Other,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum Provenance {
    UserStated,
    AgentInferred,
    Imported,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct Memory {
    pub id: String,
    pub namespace: String,
    pub content: String,
    pub title: Option<String>,
    pub kind: MemoryKind,
    pub tags: Vec<String>,
    pub confidence: f32,
    pub importance: f32,
    pub provenance: Provenance,
    pub source_client: String,
    pub created_at: String,
    pub updated_at: String,
    pub expires_at: Option<String>,
    pub revision: i64,
    pub deleted_at: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NamespaceSummary {
    pub name: String,
    pub active_count: u64,
    pub conflict_count: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct NamespacesOutput {
    pub namespaces: Vec<NamespaceSummary>,
}

/// One replication log row from the provider replica's point of view. It carries counts and
/// replica IDs only, never memory content.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationRun {
    pub started_at: String,
    pub finished_at: String,
    pub peer_replica_id: String,
    pub role: String,
    pub outcome: String,
    pub sent_count: u64,
    pub received_count: u64,
    pub conflict_count: u64,
    pub error_kind: Option<String>,
    pub repeat_count: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct ReplicationLogOutput {
    pub replica_id: String,
    pub peer_replica_id: Option<String>,
    pub last_successful_sync_at: Option<String>,
    pub sent_last_24h: u64,
    pub received_last_24h: u64,
    pub unresolved_conflicts: u64,
    pub runs: Vec<ReplicationRun>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct CatalogInput {
    pub namespace: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kinds: Option<Vec<MemoryKind>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags_any: Option<Vec<String>>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CatalogItem {
    pub memory: Memory,
    pub has_unresolved_conflict: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CatalogOutput {
    pub items: Vec<CatalogItem>,
    pub next_cursor: Option<String>,
    pub total_count: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GetInput {
    pub memory_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CatalogGetOutput {
    pub memory: Option<Memory>,
    pub has_unresolved_conflict: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum PatchValue<T> {
    #[default]
    Omitted,
    Clear,
    Set(T),
}

impl<T> PatchValue<T> {
    pub fn is_omitted(&self) -> bool {
        matches!(self, Self::Omitted)
    }
}

impl<T: Serialize> Serialize for PatchValue<T> {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::Omitted | Self::Clear => serializer.serialize_none(),
            Self::Set(value) => value.serialize(serializer),
        }
    }
}

impl<'de, T: Deserialize<'de>> Deserialize<'de> for PatchValue<T> {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        match Option::<T>::deserialize(deserializer)? {
            Some(value) => Ok(Self::Set(value)),
            None => Ok(Self::Clear),
        }
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct UpdateInput {
    pub memory_id: String,
    pub expected_revision: i64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<String>,
    #[serde(default, skip_serializing_if = "PatchValue::is_omitted")]
    pub title: PatchValue<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<MemoryKind>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confidence: Option<f32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub importance: Option<f32>,
    #[serde(default, skip_serializing_if = "PatchValue::is_omitted")]
    pub expires_at: PatchValue<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CatalogUpdateInput {
    pub namespace: String,
    pub patch: UpdateInput,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CatalogUpdateOutput {
    pub memory: Memory,
    pub updated: bool,
    pub has_unresolved_conflict: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum SearchMode {
    Hybrid,
    Lexical,
    Semantic,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct SearchInput {
    pub query: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u8>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kinds: Option<Vec<MemoryKind>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tags_any: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_expired: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<SearchMode>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
pub struct MemoryResult {
    #[serde(flatten)]
    pub memory: Memory,
    pub relevance: f32,
    pub match_reason: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct SearchOutput {
    pub results: Vec<MemoryResult>,
    pub next_cursor: Option<String>,
    pub search_mode: SearchMode,
    pub degraded_reason: Option<String>,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "kebab-case")]
pub enum TransferOperation {
    Copy,
    Move,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TransferInput {
    pub memory_id: String,
    pub source_namespace: String,
    pub destination_namespace: String,
    pub expected_revision: i64,
    pub operation: TransferOperation,
    pub client_request_id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub confirm_move: Option<bool>,
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct TransferOutput {
    pub operation: TransferOperation,
    pub source_memory_id: String,
    pub source_namespace: String,
    pub destination_namespace: String,
    pub memory: Memory,
    pub source_deleted_at_commit: bool,
    pub replayed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MutationKind {
    Update,
    Transfer,
}

#[derive(Clone, PartialEq, Eq)]
pub enum UpstreamError {
    Busy,
    ReadTimeout,
    MutationTimeout {
        operation: MutationKind,
        client_request_id: Option<String>,
    },
    RedirectRefused {
        status: u16,
    },
    RevisionConflict {
        current_revision: Option<i64>,
    },
    ReplicationConflict,
    QuotaExceeded,
    SemanticUnavailable,
    InvalidArgument {
        field: Option<String>,
    },
    Unauthorized,
    Forbidden,
    NotFound,
    RateLimited,
    TemporarilyUnavailable,
    Rejected {
        status: u16,
    },
    Transport,
    InvalidResponse,
    RequestSerialization,
    InvalidBaseUrl,
    InvalidAuthorizationHeader,
}

impl fmt::Debug for UpstreamError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Busy => formatter.write_str("Busy"),
            Self::ReadTimeout => formatter.write_str("ReadTimeout"),
            Self::MutationTimeout { operation, .. } => formatter
                .debug_struct("MutationTimeout")
                .field("operation", operation)
                .field("client_request_id", &"[REDACTED]")
                .finish(),
            Self::RedirectRefused { status } => formatter
                .debug_struct("RedirectRefused")
                .field("status", status)
                .finish(),
            Self::RevisionConflict { current_revision } => formatter
                .debug_struct("RevisionConflict")
                .field("current_revision", current_revision)
                .finish(),
            Self::ReplicationConflict => formatter.write_str("ReplicationConflict"),
            Self::QuotaExceeded => formatter.write_str("QuotaExceeded"),
            Self::SemanticUnavailable => formatter.write_str("SemanticUnavailable"),
            Self::InvalidArgument { .. } => {
                formatter.write_str("InvalidArgument { field: [REDACTED] }")
            }
            Self::Unauthorized => formatter.write_str("Unauthorized"),
            Self::Forbidden => formatter.write_str("Forbidden"),
            Self::NotFound => formatter.write_str("NotFound"),
            Self::RateLimited => formatter.write_str("RateLimited"),
            Self::TemporarilyUnavailable => formatter.write_str("TemporarilyUnavailable"),
            Self::Rejected { status } => formatter
                .debug_struct("Rejected")
                .field("status", status)
                .finish(),
            Self::Transport => formatter.write_str("Transport"),
            Self::InvalidResponse => formatter.write_str("InvalidResponse"),
            Self::RequestSerialization => formatter.write_str("RequestSerialization"),
            Self::InvalidBaseUrl => formatter.write_str("InvalidBaseUrl"),
            Self::InvalidAuthorizationHeader => formatter.write_str("InvalidAuthorizationHeader"),
        }
    }
}

impl fmt::Display for UpstreamError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::Busy => "upstream concurrency limit is busy",
            Self::ReadTimeout => "upstream read timed out",
            Self::MutationTimeout { .. } => {
                "upstream mutation timed out; commit outcome is uncertain"
            }
            Self::RedirectRefused { .. } => "upstream redirect refused",
            Self::RevisionConflict { .. } => "upstream revision conflict",
            Self::ReplicationConflict => "upstream replication conflict",
            Self::QuotaExceeded => "upstream quota exceeded",
            Self::SemanticUnavailable => "upstream semantic search unavailable",
            Self::InvalidArgument { .. } => "upstream rejected an invalid argument",
            Self::Unauthorized => "upstream unauthorized",
            Self::Forbidden => "upstream forbidden",
            Self::NotFound => "upstream resource not found",
            Self::RateLimited => "upstream rate limited",
            Self::TemporarilyUnavailable => "upstream temporarily unavailable",
            Self::Rejected { .. } => "upstream rejected the request",
            Self::Transport => "upstream transport failed",
            Self::InvalidResponse => "upstream returned an invalid response",
            Self::RequestSerialization => "could not serialize upstream request",
            Self::InvalidBaseUrl => "configured upstream base URL is invalid",
            Self::InvalidAuthorizationHeader => {
                "configured upstream token is not a valid header value"
            }
        };
        formatter.write_str(message)
    }
}

impl std::error::Error for UpstreamError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClientBuildError {
    InvalidConcurrency,
    InvalidTimeout,
    HttpClient,
}

impl fmt::Display for ClientBuildError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(match self {
            Self::InvalidConcurrency => "upstream concurrency must be in 1..=64",
            Self::InvalidTimeout => "upstream timeout must be between 50ms and 25s",
            Self::HttpClient => "could not initialize upstream HTTP client",
        })
    }
}

impl std::error::Error for ClientBuildError {}

#[derive(Clone)]
pub struct UpstreamClient {
    client: reqwest::Client,
    base_url: Url,
    token: SecretToken,
    semaphore: std::sync::Arc<Semaphore>,
    timeout: Duration,
}

impl fmt::Debug for UpstreamClient {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("UpstreamClient")
            .field("base_url", &self.base_url)
            .field("token", &"[REDACTED]")
            .field("available_permits", &self.semaphore.available_permits())
            .field("timeout", &self.timeout)
            .finish()
    }
}

#[derive(Clone)]
enum RequestClass {
    Read,
    Mutation {
        operation: MutationKind,
        client_request_id: Option<String>,
    },
}

impl RequestClass {
    fn timeout_error(&self) -> UpstreamError {
        match self {
            Self::Read => UpstreamError::ReadTimeout,
            Self::Mutation {
                operation,
                client_request_id,
            } => UpstreamError::MutationTimeout {
                operation: *operation,
                client_request_id: client_request_id.clone(),
            },
        }
    }
}

impl UpstreamClient {
    pub fn new(
        base_url: Url,
        token: SecretToken,
        concurrency: usize,
        timeout: Duration,
    ) -> Result<Self, ClientBuildError> {
        if !(1..=64).contains(&concurrency) {
            return Err(ClientBuildError::InvalidConcurrency);
        }
        if !(Duration::from_millis(50)..=Duration::from_secs(25)).contains(&timeout) {
            return Err(ClientBuildError::InvalidTimeout);
        }
        let client = reqwest::Client::builder()
            .redirect(Policy::none())
            .timeout(timeout)
            .build()
            .map_err(|_| ClientBuildError::HttpClient)?;
        Ok(Self {
            client,
            base_url,
            token,
            semaphore: std::sync::Arc::new(Semaphore::new(concurrency)),
            timeout,
        })
    }

    pub async fn namespaces(&self) -> Result<NamespacesOutput, UpstreamError> {
        self.request(Method::GET, NAMESPACES_PATH, None, RequestClass::Read)
            .await
    }

    pub async fn replication_log(&self) -> Result<ReplicationLogOutput, UpstreamError> {
        self.request(Method::GET, REPLICATION_PATH, None, RequestClass::Read)
            .await
    }

    pub async fn catalog(&self, input: &CatalogInput) -> Result<CatalogOutput, UpstreamError> {
        let body = serialize_request(input)?;
        self.request(Method::POST, CATALOG_PATH, Some(body), RequestClass::Read)
            .await
    }

    pub async fn get(&self, input: &GetInput) -> Result<CatalogGetOutput, UpstreamError> {
        let body = serialize_request(input)?;
        self.request(Method::POST, GET_PATH, Some(body), RequestClass::Read)
            .await
    }

    pub async fn update(
        &self,
        input: &CatalogUpdateInput,
    ) -> Result<CatalogUpdateOutput, UpstreamError> {
        let body = serialize_request(input)?;
        self.request(
            Method::POST,
            UPDATE_PATH,
            Some(body),
            RequestClass::Mutation {
                operation: MutationKind::Update,
                client_request_id: None,
            },
        )
        .await
    }

    pub async fn search(&self, input: &SearchInput) -> Result<SearchOutput, UpstreamError> {
        let body = serialize_request(input)?;
        self.request(Method::POST, SEARCH_PATH, Some(body), RequestClass::Read)
            .await
    }

    pub async fn transfer(&self, input: &TransferInput) -> Result<TransferOutput, UpstreamError> {
        let body = serialize_request(input)?;
        self.request(
            Method::POST,
            TRANSFER_PATH,
            Some(body),
            RequestClass::Mutation {
                operation: MutationKind::Transfer,
                client_request_id: Some(input.client_request_id.clone()),
            },
        )
        .await
    }

    async fn request<T: DeserializeOwned>(
        &self,
        method: Method,
        path: &'static str,
        body: Option<Value>,
        class: RequestClass,
    ) -> Result<T, UpstreamError> {
        let _permit: OwnedSemaphorePermit = self
            .semaphore
            .clone()
            .try_acquire_owned()
            .map_err(|_| UpstreamError::Busy)?;
        let url = self
            .base_url
            .join(path)
            .map_err(|_| UpstreamError::InvalidBaseUrl)?;
        let authorization = format!("Bearer {}", self.token.as_str());
        let authorization = HeaderValue::from_bytes(authorization.as_bytes())
            .map_err(|_| UpstreamError::InvalidAuthorizationHeader)?;
        let mut request = self
            .client
            .request(method, url)
            .header(AUTHORIZATION, authorization)
            .header(ACCEPT, "application/json")
            .timeout(self.timeout);
        if let Some(body) = body {
            request = request.json(&body);
        }
        let response = request.send().await.map_err(|error| {
            if error.is_timeout() {
                class.timeout_error()
            } else {
                UpstreamError::Transport
            }
        })?;
        let status = response.status();
        if status.is_redirection() {
            return Err(UpstreamError::RedirectRefused {
                status: status.as_u16(),
            });
        }
        let bytes = response.bytes().await.map_err(|error| {
            if error.is_timeout() {
                class.timeout_error()
            } else {
                UpstreamError::Transport
            }
        })?;
        if !status.is_success() {
            return Err(map_provider_error(status.as_u16(), &bytes));
        }
        serde_json::from_slice(&bytes).map_err(|_| UpstreamError::InvalidResponse)
    }
}

fn serialize_request<T: Serialize>(input: &T) -> Result<Value, UpstreamError> {
    serde_json::to_value(input).map_err(|_| UpstreamError::RequestSerialization)
}

#[derive(Deserialize)]
struct ProviderErrorEnvelope {
    error: ProviderErrorBody,
}

#[derive(Deserialize)]
struct ProviderErrorBody {
    code: String,
    #[serde(default)]
    field: Option<String>,
    #[serde(default)]
    details: Option<Value>,
}

fn map_provider_error(status: u16, body: &[u8]) -> UpstreamError {
    if let Ok(envelope) = serde_json::from_slice::<ProviderErrorEnvelope>(body) {
        let ProviderErrorBody {
            code,
            field,
            details,
        } = envelope.error;
        return match code.as_str() {
            "revision_conflict" => UpstreamError::RevisionConflict {
                current_revision: details
                    .as_ref()
                    .and_then(|details| details.get("current_revision"))
                    .and_then(Value::as_i64),
            },
            "replication_conflict" => UpstreamError::ReplicationConflict,
            "quota_exceeded" => UpstreamError::QuotaExceeded,
            "semantic_unavailable" => UpstreamError::SemanticUnavailable,
            "invalid_argument" => UpstreamError::InvalidArgument { field },
            "unauthorized" => UpstreamError::Unauthorized,
            "forbidden" => UpstreamError::Forbidden,
            "not_found" => UpstreamError::NotFound,
            "rate_limited" => UpstreamError::RateLimited,
            "temporarily_unavailable" => UpstreamError::TemporarilyUnavailable,
            _ => status_fallback(status),
        };
    }
    status_fallback(status)
}

fn status_fallback(status: u16) -> UpstreamError {
    match status {
        401 => UpstreamError::Unauthorized,
        403 => UpstreamError::Forbidden,
        404 => UpstreamError::NotFound,
        429 => UpstreamError::RateLimited,
        503 => UpstreamError::TemporarilyUnavailable,
        _ => UpstreamError::Rejected { status },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Body;
    use axum::extract::State;
    use axum::http::{HeaderValue, Request, Response, StatusCode, header};
    use http_body_util::BodyExt;
    use serde_json::{Value, json};
    use std::net::SocketAddr;
    use std::sync::{Arc, Mutex};
    use tokio::net::TcpListener;
    use tokio::sync::mpsc;
    use tokio::task::JoinHandle;
    use tokio::time::sleep;

    const TEST_TOKEN: &str = "server-only-token-for-test";

    #[derive(Clone, Debug)]
    struct SeenRequest {
        method: String,
        path: String,
        authorization: Option<String>,
        accept: Option<String>,
        cookie: Option<String>,
        body: Value,
    }

    #[derive(Clone)]
    enum MockBehavior {
        Wire,
        Redirect,
        Errors,
        Slow(mpsc::UnboundedSender<String>),
    }

    #[derive(Clone)]
    struct MockState {
        behavior: MockBehavior,
        requests: Arc<Mutex<Vec<SeenRequest>>>,
    }

    fn memory_json() -> Value {
        json!({
            "id": "memory-1",
            "namespace": "personal",
            "content": "A representative memory",
            "title": "Example",
            "kind": "fact",
            "tags": ["demo"],
            "confidence": 0.9,
            "importance": 0.7,
            "provenance": "user-stated",
            "source_client": "braindump-operator",
            "created_at": "2026-11-28T00:00:00Z",
            "updated_at": "2026-11-28T00:00:00Z",
            "expires_at": null,
            "revision": 3,
            "deleted_at": null
        })
    }

    async fn mock_handler(
        State(state): State<MockState>,
        request: Request<Body>,
    ) -> Response<Body> {
        let (parts, body) = request.into_parts();
        let body_bytes = body
            .collect()
            .await
            .map(|collected| collected.to_bytes())
            .unwrap_or_default();
        let body_value = if body_bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&body_bytes).unwrap_or(Value::Null)
        };
        let seen = SeenRequest {
            method: parts.method.to_string(),
            path: parts.uri.path().to_owned(),
            authorization: parts
                .headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
            accept: parts
                .headers
                .get(header::ACCEPT)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
            cookie: parts
                .headers
                .get(header::COOKIE)
                .and_then(|value| value.to_str().ok())
                .map(str::to_owned),
            body: body_value,
        };
        if let Ok(mut requests) = state.requests.lock() {
            requests.push(seen.clone());
        }
        let path = seen.path.as_str();
        match state.behavior {
            MockBehavior::Redirect => {
                let mut response = Response::new(Body::empty());
                *response.status_mut() = StatusCode::FOUND;
                response.headers_mut().insert(
                    header::LOCATION,
                    HeaderValue::from_static("/unexpected-followed-redirect"),
                );
                response
            }
            MockBehavior::Errors => {
                let body = match path {
                    UPDATE_PATH => {
                        json!({"error":{"code":"revision_conflict","message":"ignored","details":{"current_revision":9}}})
                    }
                    CATALOG_PATH => json!({"error":{"code":"quota_exceeded","message":"ignored"}}),
                    SEARCH_PATH => {
                        json!({"error":{"code":"semantic_unavailable","message":"ignored"}})
                    }
                    _ => json!({"error":{"code":"temporarily_unavailable","message":"ignored"}}),
                };
                json_response(StatusCode::CONFLICT, body)
            }
            MockBehavior::Slow(started) => {
                let _ = started.send(path.to_owned());
                sleep(Duration::from_millis(250)).await;
                json_response(StatusCode::OK, json!({"namespaces": []}))
            }
            MockBehavior::Wire => {
                let memory = memory_json();
                let body = match path {
                    NAMESPACES_PATH => {
                        json!({"namespaces":[{"name":"personal","active_count":1,"conflict_count":0}]})
                    }
                    REPLICATION_PATH => replication_log_json(),
                    CATALOG_PATH => {
                        json!({"items":[{"memory":memory,"has_unresolved_conflict":false}],"next_cursor":null,"total_count":1})
                    }
                    GET_PATH => json!({"memory":memory,"has_unresolved_conflict":false}),
                    UPDATE_PATH => {
                        json!({"memory":memory,"updated":true,"has_unresolved_conflict":false})
                    }
                    SEARCH_PATH => {
                        let mut result = memory;
                        let object = result.as_object_mut().expect("memory fixture object");
                        object.insert("relevance".to_owned(), json!(0.95));
                        object.insert("match_reason".to_owned(), Value::Null);
                        json!({"results":[result],"next_cursor":null,"search_mode":"hybrid","degraded_reason":null})
                    }
                    TRANSFER_PATH => {
                        json!({"operation":"copy","source_memory_id":"memory-1","source_namespace":"personal","destination_namespace":"archive","memory":memory,"source_deleted_at_commit":false,"replayed":false})
                    }
                    _ => json!({"error":{"code":"not_found","message":"not found"}}),
                };
                json_response(StatusCode::OK, body)
            }
        }
    }

    fn json_response(status: StatusCode, body: Value) -> Response<Body> {
        let mut response = Response::new(Body::from(body.to_string()));
        *response.status_mut() = status;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response
    }

    async fn start_mock(
        behavior: MockBehavior,
    ) -> (Url, JoinHandle<()>, Arc<Mutex<Vec<SeenRequest>>>) {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("bind mock listener");
        let address = listener.local_addr().expect("mock listener address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let state = MockState {
            behavior,
            requests: Arc::clone(&requests),
        };
        let router = Router::new().fallback(mock_handler).with_state(state);
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        let url = Url::parse(&format!("http://{address}/")).expect("mock URL");
        (url, task, requests)
    }

    fn test_client(base_url: Url, concurrency: usize, timeout: Duration) -> UpstreamClient {
        let config = crate::config::ConfigInput {
            bind: None,
            public_origin: Some("https://example.test".to_owned()),
            dev_insecure_cookie: None,
            login_secret: Some(
                "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff".to_owned(),
            ),
            upstream_url: Some(base_url.to_string()),
            upstream_token: Some(TEST_TOKEN.to_owned()),
            upstream_concurrency: None,
            upstream_timeout: None,
        };
        let validated = crate::config::CompanionConfig::from_input(config).expect("test config");
        UpstreamClient::new(
            validated.upstream_base_url,
            validated.upstream_token,
            concurrency,
            timeout,
        )
        .expect("test upstream client")
    }

    fn empty_catalog_input() -> CatalogInput {
        CatalogInput {
            namespace: "personal".to_owned(),
            limit: Some(10),
            cursor: None,
            kinds: Some(vec![MemoryKind::Fact]),
            tags_any: Some(vec!["demo".to_owned()]),
        }
    }

    fn empty_update_input() -> CatalogUpdateInput {
        CatalogUpdateInput {
            namespace: "personal".to_owned(),
            patch: UpdateInput {
                memory_id: "memory-1".to_owned(),
                expected_revision: 3,
                content: None,
                title: PatchValue::Omitted,
                kind: None,
                tags: None,
                confidence: None,
                importance: None,
                expires_at: PatchValue::Omitted,
            },
        }
    }

    fn empty_search_input() -> SearchInput {
        SearchInput {
            query: "example".to_owned(),
            namespace: Some("personal".to_owned()),
            limit: Some(5),
            kinds: Some(vec![MemoryKind::Fact]),
            tags_any: None,
            include_expired: Some(false),
            cursor: None,
            mode: Some(SearchMode::Hybrid),
        }
    }

    fn empty_transfer_input() -> TransferInput {
        TransferInput {
            memory_id: "memory-1".to_owned(),
            source_namespace: "personal".to_owned(),
            destination_namespace: "archive".to_owned(),
            expected_revision: 3,
            operation: TransferOperation::Copy,
            client_request_id: "request-123".to_owned(),
            confirm_move: None,
        }
    }

    #[test]
    fn upstream_patch_value_distinguishes_omitted_null_clear_and_value() {
        let omitted = UpdateInput {
            memory_id: "m1".to_owned(),
            expected_revision: 1,
            content: None,
            title: PatchValue::Omitted,
            kind: None,
            tags: None,
            confidence: None,
            importance: None,
            expires_at: PatchValue::Omitted,
        };
        let omitted_json = serde_json::to_value(omitted).expect("serialize omitted patch");
        assert!(omitted_json.get("title").is_none());
        assert!(omitted_json.get("expires_at").is_none());

        let cleared = UpdateInput {
            memory_id: "m1".to_owned(),
            expected_revision: 1,
            content: None,
            title: PatchValue::Clear,
            kind: None,
            tags: None,
            confidence: None,
            importance: None,
            expires_at: PatchValue::Clear,
        };
        let cleared_json = serde_json::to_value(cleared).expect("serialize clear patch");
        assert_eq!(cleared_json.get("title"), Some(&Value::Null));
        assert_eq!(cleared_json.get("expires_at"), Some(&Value::Null));

        let set = UpdateInput {
            memory_id: "m1".to_owned(),
            expected_revision: 1,
            content: None,
            title: PatchValue::Set("New title".to_owned()),
            kind: None,
            tags: None,
            confidence: None,
            importance: None,
            expires_at: PatchValue::Set("2027-01-01T00:00:00Z".to_owned()),
        };
        let set_json = serde_json::to_value(set).expect("serialize set patch");
        assert_eq!(set_json.get("title"), Some(&json!("New title")));
        assert_eq!(
            set_json.get("expires_at"),
            Some(&json!("2027-01-01T00:00:00Z"))
        );
    }

    fn replication_log_json() -> Value {
        json!({
            "replica_id":"cloud-a","peer_replica_id":"local-a",
            "last_successful_sync_at":"2026-11-30T13:32:00.000Z",
            "sent_last_24h":5,"received_last_24h":18,"unresolved_conflicts":1,
            "runs":[{
                "started_at":"2026-11-30T13:32:00.000Z","finished_at":"2026-11-30T13:32:00.000Z",
                "peer_replica_id":"local-a","role":"responder","outcome":"completed",
                "sent_count":5,"received_count":18,"conflict_count":0,
                "error_kind":null,"repeat_count":1
            }]
        })
    }

    #[tokio::test]
    async fn upstream_client_reads_the_replication_log_as_a_bearer_authenticated_get() {
        let (base_url, server, requests) = start_mock(MockBehavior::Wire).await;
        let client = test_client(base_url, 4, Duration::from_secs(2));
        let log = client.replication_log().await.expect("replication log");
        assert_eq!(log.peer_replica_id.as_deref(), Some("local-a"));
        assert_eq!((log.sent_last_24h, log.received_last_24h), (5, 18));
        assert_eq!(log.runs[0].received_count, 18);
        let recorded = requests.lock().expect("request log").clone();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].method, "GET");
        assert_eq!(recorded[0].path, REPLICATION_PATH);
        server.abort();
    }

    #[tokio::test]
    async fn upstream_client_attaches_server_only_bearer_and_forwards_all_six_typed_routes() {
        let (base_url, server, requests) = start_mock(MockBehavior::Wire).await;
        let client = test_client(base_url, 4, Duration::from_secs(2));
        let namespaces = client.namespaces().await.expect("namespaces");
        assert_eq!(namespaces.namespaces[0].active_count, 1);
        let catalog = client
            .catalog(&empty_catalog_input())
            .await
            .expect("catalog");
        assert_eq!(catalog.items[0].memory.kind, MemoryKind::Fact);
        let get = client
            .get(&GetInput {
                memory_id: "memory-1".to_owned(),
                namespace: Some("personal".to_owned()),
            })
            .await
            .expect("get");
        assert_eq!(get.memory.expect("memory").revision, 3);
        let updated = client.update(&empty_update_input()).await.expect("update");
        assert!(updated.updated);
        let search = client.search(&empty_search_input()).await.expect("search");
        assert_eq!(search.results[0].relevance, 0.95);
        let transfer = client
            .transfer(&empty_transfer_input())
            .await
            .expect("transfer");
        assert!(!transfer.source_deleted_at_commit);

        let recorded = requests.lock().expect("request log").clone();
        assert_eq!(recorded.len(), 6);
        let expected = [
            ("GET", NAMESPACES_PATH),
            ("POST", CATALOG_PATH),
            ("POST", GET_PATH),
            ("POST", UPDATE_PATH),
            ("POST", SEARCH_PATH),
            ("POST", TRANSFER_PATH),
        ];
        for (actual, (method, path)) in recorded.iter().zip(expected) {
            assert_eq!(actual.method, method);
            assert_eq!(actual.path, path);
            assert_eq!(
                actual.authorization.as_deref(),
                Some("Bearer server-only-token-for-test")
            );
            assert_eq!(actual.accept.as_deref(), Some("application/json"));
            assert!(actual.cookie.is_none());
        }
        assert_eq!(recorded[1].body["kinds"][0], "fact");
        assert_eq!(recorded[3].body["patch"]["expected_revision"], 3);
        assert_eq!(recorded[4].body["mode"], "hybrid");
        assert_eq!(recorded[5].body["operation"], "copy");
        server.abort();
    }

    #[tokio::test]
    async fn upstream_client_refuses_redirects_and_never_follows_location() {
        let (base_url, server, requests) = start_mock(MockBehavior::Redirect).await;
        let client = test_client(base_url, 2, Duration::from_secs(2));
        let error = client
            .namespaces()
            .await
            .expect_err("redirect must be refused");
        assert_eq!(error, UpstreamError::RedirectRefused { status: 302 });
        assert_eq!(requests.lock().expect("request log").len(), 1);
        server.abort();
    }

    #[tokio::test]
    async fn upstream_client_preserves_revision_conflict_quota_and_semantic_unavailable_errors() {
        let (base_url, server, _) = start_mock(MockBehavior::Errors).await;
        let client = test_client(base_url, 4, Duration::from_secs(2));
        assert_eq!(
            client
                .update(&empty_update_input())
                .await
                .expect_err("revision conflict"),
            UpstreamError::RevisionConflict {
                current_revision: Some(9)
            }
        );
        assert_eq!(
            client
                .catalog(&empty_catalog_input())
                .await
                .expect_err("quota"),
            UpstreamError::QuotaExceeded
        );
        assert_eq!(
            client
                .search(&empty_search_input())
                .await
                .expect_err("semantic unavailable"),
            UpstreamError::SemanticUnavailable
        );
        server.abort();
    }

    #[tokio::test]
    async fn upstream_client_enforces_concurrency_limit_and_flags_mutation_timeout_uncertainty() {
        let (started_tx, mut started_rx) = mpsc::unbounded_channel();
        let (base_url, server, _) = start_mock(MockBehavior::Slow(started_tx)).await;
        let client = test_client(base_url, 1, Duration::from_millis(100));
        let first_client = client.clone();
        let read_task = tokio::spawn(async move { first_client.namespaces().await });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(2), started_rx.recv())
                .await
                .expect("server should receive first request")
                .expect("start signal"),
            NAMESPACES_PATH
        );
        assert_eq!(
            client.namespaces().await.expect_err("permit is occupied"),
            UpstreamError::Busy
        );
        assert_eq!(
            read_task.await.expect("read task"),
            Err(UpstreamError::ReadTimeout)
        );

        let update_error = client
            .update(&empty_update_input())
            .await
            .expect_err("update timeout is uncertain");
        assert_eq!(
            update_error,
            UpstreamError::MutationTimeout {
                operation: MutationKind::Update,
                client_request_id: None,
            }
        );

        let transfer_input = empty_transfer_input();
        let transfer_error = client
            .transfer(&transfer_input)
            .await
            .expect_err("transfer timeout is uncertain");
        assert_eq!(
            transfer_error,
            UpstreamError::MutationTimeout {
                operation: MutationKind::Transfer,
                client_request_id: Some("request-123".to_owned()),
            }
        );
        assert!(!update_error.to_string().contains("guaranteed rejection"));
        server.abort();
    }
}
