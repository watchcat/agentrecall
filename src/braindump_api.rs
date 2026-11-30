use crate::{
    auth::AuthContext,
    domain::{AppError, CatalogInput, CatalogUpdateInput, GetInput},
    http_server::AppState,
};
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderValue, StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};

const MAX_BODY_BYTES: usize = 64 * 1024;
const OPERATOR_CLIENT_ID: &str = "braindump-operator";

pub(crate) fn routes(state: AppState) -> Router<AppState> {
    if !state.config.braindump_api_enabled {
        return Router::new();
    }
    Router::new()
        .route("/_internal/braindump/namespaces", get(namespaces))
        .route("/_internal/braindump/catalog", post(catalog))
        .route("/_internal/braindump/get", post(catalog_get))
        .route("/_internal/braindump/update", post(catalog_update))
        .route("/_internal/braindump/search", post(search))
        .route("/_internal/braindump/transfer", post(transfer))
        .route("/_internal/braindump/replication", get(replication_log))
        .route_layer(middleware::from_fn_with_state(state, authenticate_operator))
}

pub(crate) async fn no_store(request: Request<Body>, next: Next) -> Response {
    let path = request.uri().path();
    let is_private = path == "/_internal/braindump" || path.starts_with("/_internal/braindump/");
    let mut response = if is_private {
        private_deadline(next.run(request), std::time::Duration::from_secs(25)).await
    } else {
        next.run(request).await
    };
    if is_private {
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    }
    response
}

async fn private_deadline<F>(operation: F, duration: std::time::Duration) -> Response
where
    F: std::future::Future<Output = Response>,
{
    match tokio::time::timeout(duration, operation).await {
        Ok(response) => response,
        Err(_) => app_error_response(AppError::TemporarilyUnavailable),
    }
}

async fn authenticate_operator(
    State(state): State<AppState>,
    mut request: Request<Body>,
    next: Next,
) -> Response {
    let auth = match state.auth.authenticate(request.headers()) {
        Ok(auth) => auth,
        Err(_) => return unauthorized_response(),
    };
    if auth.client_id != OPERATOR_CLIENT_ID {
        return app_error_response(AppError::Forbidden);
    }
    if !state.rate_limiter.allow(&auth.token_fingerprint) {
        return error_response(
            StatusCode::TOO_MANY_REQUESTS,
            "rate_limited",
            "The request rate limit has been reached.",
            None,
            None,
        );
    }
    request.extensions_mut().insert(auth);
    next.run(request).await
}

async fn namespaces(State(state): State<AppState>, request: Request<Body>) -> Response {
    let auth = match request_auth(&request) {
        Ok(auth) => auth,
        Err(error) => return error.into_response(),
    };
    if let Err(error) = require_empty_body(request.into_body()).await {
        return error.into_response();
    }
    let memory = state.memory.clone();
    match run_blocking(state.braindump_admission.clone(), move || {
        memory.namespaces(&auth)
    })
    .await
    {
        Ok(output) => success_response(output),
        Err(error) => dispatch_error_response(error),
    }
}

async fn replication_log(State(state): State<AppState>, request: Request<Body>) -> Response {
    let auth = match request_auth(&request) {
        Ok(auth) => auth,
        Err(error) => return error.into_response(),
    };
    if let Err(error) = require_empty_body(request.into_body()).await {
        return error.into_response();
    }
    // The configured peer is shown even before the first exchange has been logged.
    let configured_peer = state
        .config
        .peer_replica_id
        .clone()
        .or_else(|| state.config.trusted_replica_id.clone());
    let memory = state.memory.clone();
    match run_blocking(state.braindump_admission.clone(), move || {
        memory.replication_log(&auth).map(|mut output| {
            output.peer_replica_id = configured_peer;
            output
        })
    })
    .await
    {
        Ok(output) => success_response(output),
        Err(error) => dispatch_error_response(error),
    }
}

async fn catalog(State(state): State<AppState>, request: Request<Body>) -> Response {
    let auth = match request_auth(&request) {
        Ok(auth) => auth,
        Err(error) => return error.into_response(),
    };
    let input = match decode_json::<CatalogInput>(request.into_body()).await {
        Ok(input) => input,
        Err(error) => return error.into_response(),
    };
    let memory = state.memory.clone();
    match run_blocking(state.braindump_admission.clone(), move || {
        memory.catalog(&auth, input)
    })
    .await
    {
        Ok(output) => success_response(output),
        Err(error) => dispatch_error_response(error),
    }
}

async fn catalog_get(State(state): State<AppState>, request: Request<Body>) -> Response {
    let auth = match request_auth(&request) {
        Ok(auth) => auth,
        Err(error) => return error.into_response(),
    };
    let input = match decode_json::<GetInput>(request.into_body()).await {
        Ok(input) => input,
        Err(error) => return error.into_response(),
    };
    let memory = state.memory.clone();
    match run_blocking(state.braindump_admission.clone(), move || {
        memory.catalog_get(&auth, input)
    })
    .await
    {
        Ok(output) => success_response(output),
        Err(error) => dispatch_error_response(error),
    }
}

async fn catalog_update(State(state): State<AppState>, request: Request<Body>) -> Response {
    let auth = match request_auth(&request) {
        Ok(auth) => auth,
        Err(error) => return error.into_response(),
    };
    let input = match decode_json::<CatalogUpdateInput>(request.into_body()).await {
        Ok(input) => input,
        Err(error) => return error.into_response(),
    };
    let memory = state.memory.clone();
    match run_blocking(state.braindump_admission.clone(), move || {
        memory.catalog_update(&auth, input)
    })
    .await
    {
        Ok(output) => success_response(output),
        Err(error) => dispatch_error_response(error),
    }
}

async fn search(State(state): State<AppState>, request: Request<Body>) -> Response {
    let auth = match request_auth(&request) {
        Ok(auth) => auth,
        Err(error) => return error.into_response(),
    };
    let input = match decode_json::<crate::domain::SearchInput>(request.into_body()).await {
        Ok(input) => input,
        Err(error) => return error.into_response(),
    };
    if input.namespace.is_none() {
        return app_error_response(crate::domain::invalid(
            "namespace",
            "namespace must be explicitly provided",
        ));
    }
    let memory = state.memory.clone();
    match run_blocking(state.braindump_admission.clone(), move || {
        memory.search(&auth, input)
    })
    .await
    {
        Ok(output) => success_response(output),
        Err(error) => dispatch_error_response(error),
    }
}

async fn transfer(State(state): State<AppState>, request: Request<Body>) -> Response {
    let auth = match request_auth(&request) {
        Ok(auth) => auth,
        Err(error) => return error.into_response(),
    };
    let input = match decode_json::<crate::domain::TransferInput>(request.into_body()).await {
        Ok(input) => input,
        Err(error) => return error.into_response(),
    };
    let memory = state.memory.clone();
    match run_blocking(state.braindump_admission.clone(), move || {
        memory.transfer(&auth, input)
    })
    .await
    {
        Ok(output) => success_response(output),
        Err(error) => dispatch_error_response(error),
    }
}

enum RequestError {
    Unauthorized,
    InvalidBody,
}

impl IntoResponse for RequestError {
    fn into_response(self) -> Response {
        match self {
            Self::Unauthorized => unauthorized_response(),
            Self::InvalidBody => invalid_body_response(),
        }
    }
}

fn request_auth(request: &Request<Body>) -> Result<AuthContext, RequestError> {
    request
        .extensions()
        .get::<AuthContext>()
        .cloned()
        .ok_or(RequestError::Unauthorized)
}

async fn decode_json<T: DeserializeOwned>(body: Body) -> Result<T, RequestError> {
    let bytes = to_bytes(body, MAX_BODY_BYTES)
        .await
        .map_err(|_| RequestError::InvalidBody)?;
    serde_json::from_slice(&bytes).map_err(|_| RequestError::InvalidBody)
}

async fn require_empty_body(body: Body) -> Result<(), RequestError> {
    let bytes = to_bytes(body, MAX_BODY_BYTES)
        .await
        .map_err(|_| RequestError::InvalidBody)?;
    if bytes.is_empty() {
        Ok(())
    } else {
        Err(RequestError::InvalidBody)
    }
}

fn invalid_body_response() -> Response {
    error_response(
        StatusCode::BAD_REQUEST,
        "invalid_argument",
        "The request body is invalid or exceeds the permitted size.",
        Some("body"),
        None,
    )
}

enum DispatchError {
    Busy,
    Closed,
    Service(AppError),
    Join,
}

async fn run_blocking<T, F>(
    admission: std::sync::Arc<tokio::sync::Semaphore>,
    operation: F,
) -> Result<T, DispatchError>
where
    T: Send + 'static,
    F: FnOnce() -> Result<T, AppError> + Send + 'static,
{
    let permit = admission.try_acquire_owned().map_err(|error| match error {
        tokio::sync::TryAcquireError::NoPermits => DispatchError::Busy,
        tokio::sync::TryAcquireError::Closed => DispatchError::Closed,
    })?;
    let result = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        operation()
    })
    .await
    .map_err(|_| DispatchError::Join)?;
    result.map_err(DispatchError::Service)
}

fn dispatch_error_response(error: DispatchError) -> Response {
    match error {
        DispatchError::Busy => error_response(
            StatusCode::TOO_MANY_REQUESTS,
            "busy",
            "The private API is busy.",
            None,
            None,
        ),
        DispatchError::Service(error) => app_error_response(error),
        DispatchError::Closed | DispatchError::Join => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "temporarily_unavailable",
            "The service is temporarily unavailable.",
            None,
            None,
        ),
    }
}

fn app_error_response(error: AppError) -> Response {
    match error {
        AppError::InvalidArgument { field, .. } => error_response(
            StatusCode::BAD_REQUEST,
            "invalid_argument",
            "The request is invalid.",
            Some(&field),
            None,
        ),
        AppError::Forbidden => error_response(
            StatusCode::FORBIDDEN,
            "forbidden",
            "The operation is not permitted for this credential.",
            None,
            None,
        ),
        AppError::NotFound => error_response(
            StatusCode::NOT_FOUND,
            "not_found",
            "The requested memory was not found.",
            None,
            None,
        ),
        AppError::RevisionConflict { current_revision } => error_response(
            StatusCode::CONFLICT,
            "revision_conflict",
            "The memory changed since the supplied revision.",
            None,
            Some(current_revision),
        ),
        AppError::ReplicationConflict => error_response(
            StatusCode::CONFLICT,
            "replication_conflict",
            "The memory has an unresolved replication conflict.",
            None,
            None,
        ),
        AppError::QuotaExceeded => error_response(
            StatusCode::TOO_MANY_REQUESTS,
            "quota_exceeded",
            "The owner's memory quota has been reached.",
            None,
            None,
        ),
        AppError::SemanticUnavailable => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "semantic_unavailable",
            "Semantic search is unavailable.",
            None,
            None,
        ),
        AppError::TemporarilyUnavailable => error_response(
            StatusCode::SERVICE_UNAVAILABLE,
            "temporarily_unavailable",
            "The service is temporarily unavailable.",
            None,
            None,
        ),
        AppError::IdempotencyConflict => error_response(
            StatusCode::BAD_REQUEST,
            "invalid_argument",
            "The request is invalid.",
            None,
            None,
        ),
    }
}

fn unauthorized_response() -> Response {
    let mut response = error_response(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "A valid bearer credential is required.",
        None,
        None,
    );
    response.headers_mut().insert(
        header::WWW_AUTHENTICATE,
        HeaderValue::from_static("Bearer realm=\"braindump\""),
    );
    response
}

fn error_response(
    status: StatusCode,
    code: &str,
    message: &str,
    field: Option<&str>,
    current_revision: Option<i64>,
) -> Response {
    let mut error = Map::new();
    error.insert("code".to_owned(), Value::String(code.to_owned()));
    error.insert("message".to_owned(), Value::String(message.to_owned()));
    if let Some(field) = field {
        error.insert("field".to_owned(), Value::String(field.to_owned()));
    }
    if let Some(revision) = current_revision {
        error.insert("current_revision".to_owned(), Value::from(revision));
    }
    let mut response = (status, Json(serde_json::json!({"error": error}))).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn success_response(value: impl Serialize) -> Response {
    let mut response = (StatusCode::OK, Json(value)).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        auth::{AuthStore, CredentialRecord, hash_token},
        config::Config,
        http_server::{AppState, build_app},
        memory_service::{CursorSigningKeys, MemoryService},
        store::Store,
    };
    use axum::http::{Method, Request};
    use std::{collections::HashSet, fs, sync::Arc};
    use tempfile::{TempDir, tempdir};
    use tokio::sync::{Semaphore, oneshot};
    use tokio_util::sync::CancellationToken;
    use tower::ServiceExt;

    fn credential(
        token: &str,
        owner_id: &str,
        client_id: &str,
        scopes: &[&str],
        namespaces: &[&str],
        active: bool,
    ) -> CredentialRecord {
        CredentialRecord {
            token_hash: hash_token(token),
            owner_id: owner_id.to_owned(),
            client_id: client_id.to_owned(),
            scopes: scopes
                .iter()
                .map(|scope| (*scope).to_owned())
                .collect::<HashSet<_>>(),
            allowed_namespaces: namespaces
                .iter()
                .map(|namespace| (*namespace).to_owned())
                .collect::<HashSet<_>>(),
            active,
        }
    }

    fn test_state(
        enabled: bool,
        credentials: Vec<CredentialRecord>,
        admission_capacity: usize,
    ) -> (AppState, TempDir) {
        let directory = tempdir().expect("temporary test directory");
        let tokens_file = directory.path().join("tokens.json");
        fs::write(
            &tokens_file,
            serde_json::to_vec(&credentials).expect("serialize synthetic credentials"),
        )
        .expect("write synthetic credentials");
        let auth = AuthStore::load(&tokens_file).expect("load synthetic credentials");
        let db_path = directory.path().join("private-api.duckdb");
        let store = Store::open(&db_path, "private-api-test-replica", 100)
            .expect("open temporary DuckDB file");
        let memory = MemoryService::new(store, vec![3; 32]);
        let config = Config {
            bind: "127.0.0.1:0".parse().expect("bind address"),
            db_path,
            tokens_file,
            replica_id: "private-api-test-replica".to_owned(),
            role: "local".to_owned(),
            allowed_hosts: Vec::new(),
            allowed_origins: Vec::new(),
            cursor_keys: CursorSigningKeys::current_only(vec![3; 32]),
            quota_per_owner: 100,
            replication_token: None,
            peer_url: None,
            peer_token: None,
            peer_replica_id: None,
            trusted_replica_id: None,
            embedding_provider: None,
            embedding_cache_dir: directory.path().join("models"),
            braindump_api_enabled: enabled,
        };
        let mut state = AppState::new(config, auth, memory);
        state.braindump_admission = Arc::new(Semaphore::new(admission_capacity));
        (state, directory)
    }

    fn test_app(
        enabled: bool,
        credentials: Vec<CredentialRecord>,
        admission_capacity: usize,
    ) -> (Router, TempDir) {
        let (state, directory) = test_state(enabled, credentials, admission_capacity);
        (build_app(state, CancellationToken::new()), directory)
    }

    async fn send(
        app: &Router,
        method: Method,
        path: &str,
        token: Option<&str>,
        body: Body,
    ) -> Response {
        let mut builder = Request::builder().method(method).uri(path);
        if let Some(token) = token {
            builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
        }
        app.clone()
            .oneshot(builder.body(body).expect("build HTTP request"))
            .await
            .expect("dispatch HTTP request")
    }

    async fn json_body(response: Response) -> Value {
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read response body");
        serde_json::from_slice(&bytes).expect("parse response JSON")
    }

    fn assert_no_store(response: &Response) {
        assert_eq!(
            response
                .headers()
                .get(header::CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("no-store")
        );
    }

    struct ApiSearchEmbedding {
        calls: std::sync::atomic::AtomicUsize,
        fail: std::sync::atomic::AtomicBool,
    }

    impl ApiSearchEmbedding {
        fn new() -> Self {
            Self {
                calls: std::sync::atomic::AtomicUsize::new(0),
                fail: std::sync::atomic::AtomicBool::new(false),
            }
        }

        fn reset(&self) {
            self.calls.store(0, std::sync::atomic::Ordering::SeqCst);
        }
    }

    impl crate::embedding::EmbeddingProvider for ApiSearchEmbedding {
        fn model(&self) -> crate::embedding::EmbeddingModel {
            crate::embedding::EmbeddingModel {
                name: "braindump-api-test".to_owned(),
                version: "1".to_owned(),
                dimension: 3,
            }
        }

        fn embed(&self, _text: &str) -> Result<Vec<f32>, String> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self.fail.load(std::sync::atomic::Ordering::SeqCst) {
                Err("synthetic embedding failure".to_owned())
            } else {
                Ok(vec![1.0, 0.0, 0.0])
            }
        }
    }

    fn configured_search_state(
        enabled: bool,
        credentials: Vec<CredentialRecord>,
        admission_capacity: usize,
    ) -> (AppState, TempDir, Arc<ApiSearchEmbedding>) {
        let (state, directory) = test_state(enabled, credentials, admission_capacity);
        let provider = Arc::new(ApiSearchEmbedding::new());
        state
            .memory
            .store()
            .configure_embeddings(provider.clone())
            .expect("configure deterministic synthetic embedding provider");
        (state, directory, provider)
    }

    fn search_credentials() -> Vec<CredentialRecord> {
        vec![
            credential(
                "operator-read-token",
                "owner-one",
                "braindump-operator",
                &["memory:read", "memory:write"],
                &["team", "other", "empty"],
                true,
            ),
            credential(
                "operator-owner-two-token",
                "owner-two",
                "braindump-operator",
                &["memory:read", "memory:write"],
                &["team"],
                true,
            ),
            credential(
                "operator-write-only-token",
                "owner-one",
                "braindump-operator",
                &["memory:write"],
                &["team"],
                true,
            ),
            credential(
                "ordinary-read-token",
                "owner-one",
                "ordinary-client",
                &["memory:read"],
                &["team"],
                true,
            ),
            credential(
                "inactive-operator-token",
                "owner-one",
                "braindump-operator",
                &["memory:read"],
                &["team"],
                false,
            ),
        ]
    }

    fn search_request(query: &str, namespace: &str, mode: Option<&str>) -> Value {
        let mut value = serde_json::json!({ "query": query, "namespace": namespace });
        if let Some(mode) = mode {
            value["mode"] = Value::String(mode.to_owned());
        }
        value
    }

    fn assert_flattened_search(body: &Value) {
        assert!(
            body["results"].is_array(),
            "search output has results array: {body}"
        );
        for result in body["results"].as_array().expect("results array") {
            assert!(
                result["id"].is_string(),
                "result has flattened id: {result}"
            );
            assert!(
                result["content"].is_string(),
                "result has flattened content: {result}"
            );
            assert!(
                result["relevance"].is_number(),
                "result has relevance: {result}"
            );
            assert!(
                result.get("memory").is_none(),
                "result is not nested: {result}"
            );
        }
    }

    #[tokio::test]
    async fn braindump_api_search_default_off_is_not_found_and_no_store() {
        let (app, _directory) = test_app(false, search_credentials(), 1);
        let response = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            search_request("needle", "team", None),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_no_store(&response);
    }

    #[tokio::test]
    async fn braindump_api_search_auth_validation_and_scope_fail_before_embedding() {
        let (state, _directory, provider) = configured_search_state(true, search_credentials(), 2);
        let app = build_app(state, CancellationToken::new());
        provider
            .fail
            .store(true, std::sync::atomic::Ordering::SeqCst);

        let missing_auth = send(
            &app,
            Method::POST,
            "/_internal/braindump/search",
            None,
            Body::from(r#"{"query":"needle","namespace":"team"}"#),
        )
        .await;
        assert_eq!(missing_auth.status(), StatusCode::UNAUTHORIZED);
        assert_no_store(&missing_auth);
        let inactive = post_json(
            &app,
            "/_internal/braindump/search",
            "inactive-operator-token",
            search_request("needle", "team", None),
        )
        .await;
        assert_eq!(inactive.status(), StatusCode::UNAUTHORIZED);
        assert_no_store(&inactive);
        let ordinary = post_json(
            &app,
            "/_internal/braindump/search",
            "ordinary-read-token",
            search_request("needle", "team", None),
        )
        .await;
        assert_eq!(ordinary.status(), StatusCode::FORBIDDEN);
        assert_no_store(&ordinary);
        let write_only = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-write-only-token",
            search_request("needle", "team", None),
        )
        .await;
        assert_eq!(write_only.status(), StatusCode::FORBIDDEN);
        assert_no_store(&write_only);

        let invalid_cases = [
            (serde_json::json!({"query":"needle"}), Some("namespace")),
            (
                serde_json::json!({"query":"needle","namespace":null}),
                Some("namespace"),
            ),
            (
                serde_json::json!({"query":"needle","namespace":"  "}),
                Some("namespace"),
            ),
            (
                serde_json::json!({"query":"","namespace":"team"}),
                Some("query"),
            ),
            (
                serde_json::json!({"query":"needle","namespace":"team","limit":0}),
                Some("limit"),
            ),
            (
                serde_json::json!({"query":"needle","namespace":"team","extra":true}),
                Some("body"),
            ),
            (
                serde_json::json!({"query":"needle","namespace":"team","mode":"HYBRID"}),
                Some("body"),
            ),
        ];
        for (value, expected_field) in invalid_cases {
            let response = post_json(
                &app,
                "/_internal/braindump/search",
                "operator-read-token",
                value,
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_no_store(&response);
            let body = json_body(response).await;
            if let Some(expected_field) = expected_field {
                assert_eq!(body["error"]["field"], expected_field, "{body}");
            }
        }

        let duplicate = send(
            &app,
            Method::POST,
            "/_internal/braindump/search",
            Some("operator-read-token"),
            Body::from(r#"{"query":"needle","query":"again","namespace":"team"}"#),
        )
        .await;
        assert_eq!(duplicate.status(), StatusCode::BAD_REQUEST);
        assert_no_store(&duplicate);
        let duplicate_body = json_body(duplicate).await;
        assert_eq!(duplicate_body["error"]["field"], "body");

        let prefixed = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            search_request("needle", "team-extra", Some("lexical")),
        )
        .await;
        assert_eq!(prefixed.status(), StatusCode::FORBIDDEN);
        assert_no_store(&prefixed);
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn braindump_api_search_modes_are_flat_scoped_and_degrade_safely() {
        let (state, _directory, provider) = configured_search_state(true, search_credentials(), 4);
        let alpha = save_synthetic(
            &state,
            "operator-read-token",
            "team",
            "owner-one team needle alpha",
        );
        let beta = save_synthetic(
            &state,
            "operator-read-token",
            "team",
            "owner-one team needle beta",
        );
        save_synthetic(
            &state,
            "operator-read-token",
            "other",
            "owner-one other needle secret",
        );
        save_synthetic(
            &state,
            "operator-owner-two-token",
            "team",
            "owner-two team needle private",
        );
        provider.reset();
        let app = build_app(state, CancellationToken::new());

        for mode in ["semantic", "hybrid", "lexical"] {
            provider.reset();
            let response = post_json(
                &app,
                "/_internal/braindump/search",
                "operator-read-token",
                search_request("needle", "team", Some(mode)),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK, "mode={mode}");
            assert_no_store(&response);
            let body = json_body(response).await;
            assert_flattened_search(&body);
            assert_eq!(body["search_mode"], mode, "{body}");
            assert!(
                body.get("degraded_reason").is_none(),
                "healthy search is not degraded: {body}"
            );
            let results = body["results"].as_array().expect("results array");
            assert_eq!(results.len(), 2, "both scoped records in mode {mode}");
            let mut ids = results
                .iter()
                .map(|result| result["id"].as_str().expect("id"))
                .collect::<Vec<_>>();
            ids.sort_unstable();
            let mut expected_ids = vec![alpha.id.as_str(), beta.id.as_str()];
            expected_ids.sort_unstable();
            assert_eq!(ids, expected_ids);
            assert_eq!(
                provider.calls.load(std::sync::atomic::Ordering::SeqCst),
                usize::from(mode != "lexical")
            );
            for result in results {
                assert_eq!(result["namespace"], "team");
                assert!(
                    result["content"]
                        .as_str()
                        .expect("content")
                        .starts_with("owner-one team"),
                    "owner and selected namespace are isolated: {result}"
                );
            }
            if mode == "lexical" {
                assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 0);
            }
        }

        provider.reset();
        let omitted_mode = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            search_request("needle", "team", None),
        )
        .await;
        assert_eq!(omitted_mode.status(), StatusCode::OK);
        assert_no_store(&omitted_mode);
        let omitted_body = json_body(omitted_mode).await;
        assert!(
            omitted_body["search_mode"].is_string(),
            "actual automatic mode is reported: {omitted_body}"
        );
        assert!(
            omitted_body.get("degraded_reason").is_none(),
            "healthy automatic search has no degradation: {omitted_body}"
        );

        provider.reset();
        provider
            .fail
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let semantic_failure = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            search_request("needle", "team", Some("semantic")),
        )
        .await;
        assert_eq!(semantic_failure.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_no_store(&semantic_failure);
        let semantic_body = json_body(semantic_failure).await;
        assert_eq!(semantic_body["error"]["code"], "semantic_unavailable");
        assert_eq!(
            semantic_body["error"]["message"],
            "Semantic search is unavailable."
        );
        assert!(semantic_body.get("results").is_none());
        assert_eq!(
            semantic_body["error"]
                .as_object()
                .expect("error envelope")
                .len(),
            2
        );
        assert!(provider.calls.load(std::sync::atomic::Ordering::SeqCst) > 0);
        assert!(
            !semantic_body
                .to_string()
                .contains("synthetic embedding failure")
        );

        provider.reset();
        let hybrid_failure = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            search_request("needle", "team", Some("hybrid")),
        )
        .await;
        assert_eq!(hybrid_failure.status(), StatusCode::OK);
        assert_no_store(&hybrid_failure);
        let hybrid_body = json_body(hybrid_failure).await;
        assert_flattened_search(&hybrid_body);
        assert_eq!(hybrid_body["search_mode"], "lexical");
        assert!(hybrid_body["degraded_reason"].is_string());
        assert!(
            !hybrid_body
                .to_string()
                .contains("synthetic embedding failure")
        );

        provider.reset();
        let lexical_failure = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            search_request("needle", "team", Some("lexical")),
        )
        .await;
        assert_eq!(lexical_failure.status(), StatusCode::OK);
        assert_no_store(&lexical_failure);
        let lexical_body = json_body(lexical_failure).await;
        assert_flattened_search(&lexical_body);
        assert_eq!(lexical_body["search_mode"], "lexical");
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        provider
            .fail
            .store(false, std::sync::atomic::Ordering::SeqCst);
        provider.reset();
        let empty = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            search_request("no matching synthetic words", "empty", Some("semantic")),
        )
        .await;
        assert_eq!(empty.status(), StatusCode::OK);
        assert_no_store(&empty);
        let empty_body = json_body(empty).await;
        assert_flattened_search(&empty_body);
        assert!(
            empty_body["results"]
                .as_array()
                .expect("results array")
                .is_empty()
        );
        assert_eq!(empty_body["search_mode"], "semantic");
        assert!(empty_body.get("degraded_reason").is_none());
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn braindump_api_search_cursor_is_scoped_and_mode_bound_before_embedding() {
        let (state, _directory, provider) = configured_search_state(true, search_credentials(), 3);
        save_synthetic(&state, "operator-read-token", "team", "cursor needle alpha");
        save_synthetic(&state, "operator-read-token", "team", "cursor needle beta");
        save_synthetic(&state, "operator-read-token", "team", "cursor needle gamma");
        provider.reset();
        let app = build_app(state, CancellationToken::new());

        let first = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            serde_json::json!({"query":"cursor needle","namespace":"team","limit":1,"mode":"hybrid"}),
        )
        .await;
        assert_eq!(first.status(), StatusCode::OK);
        assert_no_store(&first);
        let first_body = json_body(first).await;
        assert_flattened_search(&first_body);
        let cursor = first_body
            .get("next_cursor")
            .and_then(Value::as_str)
            .expect("limited populated search supplies next_cursor")
            .to_owned();

        provider
            .fail
            .store(true, std::sync::atomic::Ordering::SeqCst);
        provider.reset();
        let changed_namespace = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            serde_json::json!({"query":"cursor needle","namespace":"other","limit":1,"mode":"hybrid","cursor":cursor}),
        )
        .await;
        assert_eq!(changed_namespace.status(), StatusCode::BAD_REQUEST);
        assert_no_store(&changed_namespace);
        let changed_namespace_body = json_body(changed_namespace).await;
        assert_eq!(changed_namespace_body["error"]["field"], "cursor");
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        let changed_mode = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            serde_json::json!({"query":"cursor needle","namespace":"team","limit":1,"mode":"semantic","cursor":cursor}),
        )
        .await;
        assert_eq!(changed_mode.status(), StatusCode::BAD_REQUEST);
        assert_no_store(&changed_mode);
        let changed_mode_body = json_body(changed_mode).await;
        assert_eq!(changed_mode_body["error"]["field"], "cursor");
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        let continued = post_json(
            &app,
            "/_internal/braindump/search",
            "operator-read-token",
            serde_json::json!({"query":"cursor needle","namespace":"team","limit":1,"mode":"hybrid","cursor":cursor}),
        )
        .await;
        assert_eq!(continued.status(), StatusCode::OK);
        assert_no_store(&continued);
        let continued_body = json_body(continued).await;
        assert_flattened_search(&continued_body);
        assert_eq!(continued_body["search_mode"], "lexical");
        assert_eq!(
            continued_body["results"]
                .as_array()
                .expect("continued results")
                .len(),
            1
        );
        assert_ne!(
            first_body["results"][0]["id"],
            continued_body["results"][0]["id"]
        );
        assert!(continued_body["degraded_reason"].is_string());
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn braindump_api_search_rejects_actual_oversize_and_admission_without_inference() {
        let (state, _directory, provider) = configured_search_state(true, search_credentials(), 1);
        let app = build_app(state, CancellationToken::new());
        provider
            .fail
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let oversized = Request::builder()
            .method(Method::POST)
            .uri("/_internal/braindump/search")
            .header(header::AUTHORIZATION, "Bearer operator-read-token")
            .header(header::CONTENT_LENGTH, "1")
            .body(Body::from(serde_json::to_vec(&serde_json::json!({"query":"x".repeat(MAX_BODY_BYTES + 1),"namespace":"team","mode":"semantic"})).expect("syntactically valid oversized search JSON")))
            .expect("oversized request with deliberately false Content-Length");
        let oversized_response = app
            .clone()
            .oneshot(oversized)
            .await
            .expect("dispatch oversized request");
        assert_eq!(oversized_response.status(), StatusCode::BAD_REQUEST);
        assert_no_store(&oversized_response);
        let oversized_body = json_body(oversized_response).await;
        assert_eq!(oversized_body["error"]["field"], "body");
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::SeqCst), 0);

        let (busy_state, _busy_directory, busy_provider) =
            configured_search_state(true, search_credentials(), 0);
        let busy_app = build_app(busy_state, CancellationToken::new());
        busy_provider
            .fail
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let busy = post_json(
            &busy_app,
            "/_internal/braindump/search",
            "operator-read-token",
            search_request("needle", "team", Some("semantic")),
        )
        .await;
        assert_eq!(busy.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_no_store(&busy);
        let busy_body = json_body(busy).await;
        assert_eq!(busy_body["error"]["code"], "busy");
        assert_eq!(
            busy_provider
                .calls
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );

        let (closed_state, _closed_directory, closed_provider) =
            configured_search_state(true, search_credentials(), 1);
        closed_state.braindump_admission.close();
        let closed_app = build_app(closed_state, CancellationToken::new());
        closed_provider
            .fail
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let closed = post_json(
            &closed_app,
            "/_internal/braindump/search",
            "operator-read-token",
            search_request("needle", "team", Some("semantic")),
        )
        .await;
        assert_eq!(closed.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_no_store(&closed);
        let closed_body = json_body(closed).await;
        assert_eq!(closed_body["error"]["code"], "temporarily_unavailable");
        assert_eq!(
            closed_provider
                .calls
                .load(std::sync::atomic::Ordering::SeqCst),
            0
        );
    }

    #[tokio::test]
    async fn search_mode_channels_semantic_error_is_safe() {
        let error = AppError::SemanticUnavailable;
        assert_eq!(error.to_string(), "semantic search unavailable");
        assert_eq!(error.code(), "semantic_unavailable");
        assert_eq!(error.safe_message(), "Semantic search is unavailable.");

        let response = app_error_response(error);
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            response
                .headers()
                .get(header::CACHE_CONTROL)
                .and_then(|value| value.to_str().ok()),
            Some("no-store")
        );
        let body = json_body(response).await;
        assert_eq!(body["error"]["code"].as_str(), Some("semantic_unavailable"));
        assert_eq!(
            body["error"]["message"].as_str(),
            Some("Semantic search is unavailable.")
        );
        assert!(body["error"]["field"].is_null());
        assert!(body["error"]["current_revision"].is_null());
        assert_eq!(body["error"].as_object().map(serde_json::Map::len), Some(2));
        assert!(
            !body["error"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("retry")
        );
        assert!(
            !body["error"]["message"]
                .as_str()
                .unwrap_or_default()
                .contains("provider")
        );
    }

    #[tokio::test]
    async fn braindump_api_catalog_private_routes_are_hidden_off_and_auth_is_operator_only() {
        let credentials = vec![
            credential(
                "operator-token",
                "owner-a",
                OPERATOR_CLIENT_ID,
                &["memory:read", "memory:write"],
                &["alpha"],
                true,
            ),
            credential(
                "ordinary-token",
                "owner-a",
                "cue",
                &["memory:read", "memory:write"],
                &["alpha"],
                true,
            ),
            credential(
                "inactive-token",
                "owner-a",
                OPERATOR_CLIENT_ID,
                &["memory:read"],
                &["alpha"],
                false,
            ),
            credential(
                "write-only-token",
                "owner-a",
                OPERATOR_CLIENT_ID,
                &["memory:write"],
                &["alpha"],
                true,
            ),
            credential(
                "read-only-token",
                "owner-a",
                OPERATOR_CLIENT_ID,
                &["memory:read"],
                &["alpha"],
                true,
            ),
        ];
        let (disabled, _disabled_dir) = test_app(false, credentials.clone(), 4);
        let response = send(
            &disabled,
            Method::GET,
            "/_internal/braindump/namespaces",
            None,
            Body::empty(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_no_store(&response);

        let (app, _directory) = test_app(true, credentials, 4);
        let missing = send(
            &app,
            Method::GET,
            "/_internal/braindump/namespaces",
            None,
            Body::empty(),
        )
        .await;
        assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
        assert!(missing.headers().contains_key(header::WWW_AUTHENTICATE));
        assert_no_store(&missing);
        let missing_json = json_body(missing).await;
        assert_eq!(missing_json["error"]["code"], "unauthorized");
        assert!(missing_json["error"]["field"].is_null());

        for (token, status) in [
            ("inactive-token", StatusCode::UNAUTHORIZED),
            ("ordinary-token", StatusCode::FORBIDDEN),
        ] {
            let response = send(
                &app,
                Method::GET,
                "/_internal/braindump/namespaces",
                Some(token),
                Body::empty(),
            )
            .await;
            assert_eq!(response.status(), status);
            assert_no_store(&response);
        }

        let mut duplicate = Request::builder()
            .method(Method::GET)
            .uri("/_internal/braindump/namespaces")
            .body(Body::empty())
            .expect("build duplicate-header request");
        duplicate.headers_mut().append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer operator-token"),
        );
        duplicate.headers_mut().append(
            header::AUTHORIZATION,
            HeaderValue::from_static("Bearer operator-token"),
        );
        let response = app
            .clone()
            .oneshot(duplicate)
            .await
            .expect("dispatch duplicate-header request");
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        assert_no_store(&response);

        let response = send(
            &app,
            Method::GET,
            "/_internal/braindump/namespaces",
            Some("write-only-token"),
            Body::empty(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let response = send(
            &app,
            Method::POST,
            "/_internal/braindump/update",
            Some("read-only-token"),
            Body::from(r#"{"namespace":"alpha","patch":{"memory_id":"00000000-0000-4000-8000-000000000001","expected_revision":1,"content":"synthetic"}}"#),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn braindump_api_catalog_discovery_catalog_detail_and_scoped_errors_use_safe_shapes() {
        let credentials = vec![
            credential(
                "operator-a",
                "owner-a",
                OPERATOR_CLIENT_ID,
                &["memory:read", "memory:write"],
                &["alpha"],
                true,
            ),
            credential(
                "operator-b",
                "owner-b",
                OPERATOR_CLIENT_ID,
                &["memory:read", "memory:write"],
                &["beta"],
                true,
            ),
        ];
        let (app, _directory) = test_app(true, credentials, 4);
        let response = send(
            &app,
            Method::GET,
            "/_internal/braindump/namespaces",
            Some("operator-a"),
            Body::empty(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_no_store(&response);
        let namespaces = json_body(response).await;
        assert_eq!(namespaces["namespaces"][0]["name"], "alpha");
        assert_eq!(
            namespaces["namespaces"]
                .as_array()
                .expect("namespace array")
                .len(),
            1
        );
        assert_eq!(namespaces["namespaces"][0]["active_count"], 0);
        assert_eq!(namespaces["namespaces"][0]["conflict_count"], 0);

        let response = send(
            &app,
            Method::POST,
            "/_internal/braindump/catalog",
            Some("operator-a"),
            Body::from(r#"{"namespace":"alpha"}"#),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let catalog = json_body(response).await;
        assert_eq!(catalog["items"], serde_json::json!([]));
        assert_eq!(catalog["next_cursor"], Value::Null);
        assert_eq!(catalog["total_count"], 0);

        let response = send(
            &app,
            Method::POST,
            "/_internal/braindump/get",
            Some("operator-a"),
            Body::from(
                r#"{"memory_id":"00000000-0000-4000-8000-000000000001","namespace":"alpha"}"#,
            ),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let detail = json_body(response).await;
        assert_eq!(detail["memory"], Value::Null);
        assert_eq!(detail["has_unresolved_conflict"], false);

        let response = send(
            &app,
            Method::POST,
            "/_internal/braindump/catalog",
            Some("operator-a"),
            Body::from(r#"{"namespace":"beta"}"#),
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        assert_eq!(json_body(response).await["error"]["code"], "forbidden");

        let response = send(
            &app,
            Method::GET,
            "/_internal/braindump/namespaces",
            Some("operator-b"),
            Body::empty(),
        )
        .await;
        let namespaces_b = json_body(response).await;
        assert_eq!(namespaces_b["namespaces"][0]["name"], "beta");
        assert_eq!(
            namespaces_b["namespaces"]
                .as_array()
                .expect("namespace array")
                .len(),
            1
        );

        let response = send(
            &app,
            Method::POST,
            "/_internal/braindump/update",
            Some("operator-a"),
            Body::from(r#"{"namespace":"alpha","patch":{"memory_id":"00000000-0000-4000-8000-000000000001","expected_revision":1,"content":"synthetic"}}"#),
        )
        .await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let error = json_body(response).await;
        assert_eq!(error["error"]["code"], "not_found");
        assert!(error["error"]["current_revision"].is_null());
    }

    #[tokio::test]
    async fn braindump_api_catalog_strict_json_actual_body_limit_and_busy_admission_are_safe() {
        let credentials = vec![credential(
            "operator-token",
            "owner-a",
            OPERATOR_CLIENT_ID,
            &["memory:read", "memory:write"],
            &["alpha"],
            true,
        )];
        let (app, _directory) = test_app(true, credentials.clone(), 4);
        for raw in [r#"{"#, r#"{"namespace":"alpha","owner_id":"other"}"#] {
            let response = send(
                &app,
                Method::POST,
                "/_internal/braindump/catalog",
                Some("operator-token"),
                Body::from(raw),
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_no_store(&response);
            assert_eq!(
                json_body(response).await["error"]["code"],
                "invalid_argument"
            );
        }
        let oversized = Body::from(vec![b'x'; MAX_BODY_BYTES + 1]);
        let response = send(
            &app,
            Method::POST,
            "/_internal/braindump/catalog",
            Some("operator-token"),
            oversized,
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_no_store(&response);

        let (busy_app, _busy_directory) = test_app(true, credentials, 0);
        let response = send(
            &busy_app,
            Method::POST,
            "/_internal/braindump/catalog",
            Some("operator-token"),
            Body::from(r#"{"namespace":"alpha"}"#),
        )
        .await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        let error = json_body(response).await;
        assert_eq!(error["error"]["code"], "busy");
        assert!(error["error"]["field"].is_null());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn braindump_api_catalog_cancelled_request_does_not_release_admission_while_store_work_runs()
     {
        let admission = Arc::new(Semaphore::new(1));
        let (started_tx, started_rx) = oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let task = tokio::spawn(run_blocking(admission.clone(), move || {
            let _ = started_tx.send(());
            release_rx
                .recv()
                .map_err(|_| AppError::TemporarilyUnavailable)?;
            Ok(())
        }));
        started_rx.await.expect("blocking work started");
        task.abort();
        let _ = task.await;
        assert_eq!(admission.available_permits(), 0);
        release_tx.send(()).expect("release blocking work");
        let permit = admission
            .acquire()
            .await
            .expect("permit released after work");
        drop(permit);
    }

    fn save_synthetic(
        state: &AppState,
        token: &str,
        namespace: &str,
        label: &str,
    ) -> crate::domain::Memory {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).expect("synthetic bearer"),
        );
        let auth = state
            .auth
            .authenticate(&headers)
            .expect("synthetic credential");
        let input: crate::domain::SaveInput = serde_json::from_value(serde_json::json!({
            "namespace": namespace, "content": label, "title": "synthetic title", "tags": ["old"],
            "expires_at": "2099-01-01T00:00:00Z"
        }))
        .expect("synthetic save input");
        state
            .memory
            .save(&auth, input)
            .expect("save run-owned fixture")
            .memory
    }

    async fn post_json(app: &Router, path: &str, token: &str, value: Value) -> Response {
        send(
            app,
            Method::POST,
            path,
            Some(token),
            Body::from(serde_json::to_vec(&value).expect("request JSON")),
        )
        .await
    }

    #[tokio::test]
    async fn braindump_api_catalog_populated_records_edit_and_owner_isolation() {
        let credentials = vec![
            credential(
                "a",
                "owner-a",
                OPERATOR_CLIENT_ID,
                &["memory:read", "memory:write"],
                &["alpha", "zeta"],
                true,
            ),
            credential(
                "b",
                "owner-b",
                OPERATOR_CLIENT_ID,
                &["memory:read", "memory:write"],
                &["alpha", "hidden-b"],
                true,
            ),
        ];
        let (state, _directory) = test_state(true, credentials, 4);
        let own = save_synthetic(&state, "a", "alpha", "owner a synthetic memory");
        let foreign = save_synthetic(&state, "b", "alpha", "owner b private sentinel");
        let app = build_app(state, CancellationToken::new());
        let response = send(
            &app,
            Method::GET,
            "/_internal/braindump/namespaces",
            Some("a"),
            Body::empty(),
        )
        .await;
        assert_no_store(&response);
        let discovered = json_body(response).await;
        assert_eq!(
            discovered,
            serde_json::json!({"namespaces":[
                {"name":"alpha","active_count":1,"conflict_count":0},
                {"name":"zeta","active_count":0,"conflict_count":0}
            ]})
        );
        let response = post_json(
            &app,
            "/_internal/braindump/catalog",
            "a",
            serde_json::json!({"namespace":"alpha"}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_no_store(&response);
        let page = json_body(response).await;
        assert_eq!(page["total_count"], 1);
        assert_eq!(page["items"].as_array().expect("items").len(), 1);
        assert_eq!(page["items"][0]["memory"]["id"], own.id);
        assert_eq!(page["items"][0]["has_unresolved_conflict"], false);
        assert!(!page.to_string().contains("owner b private sentinel"));
        for (namespace, id) in [("alpha", foreign.id.as_str()), ("zeta", own.id.as_str())] {
            let response = post_json(
                &app,
                "/_internal/braindump/get",
                "a",
                serde_json::json!({"namespace":namespace,"memory_id":id}),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            assert_eq!(
                json_body(response).await,
                serde_json::json!({"memory":null,"has_unresolved_conflict":false})
            );
            let response = post_json(&app, "/_internal/braindump/update", "a", serde_json::json!({"namespace":namespace,"patch":{"memory_id":id,"expected_revision":999,"content":"denied edit"}})).await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            let error = json_body(response).await;
            assert_eq!(error["error"]["code"], "not_found");
            assert!(error["error"].get("current_revision").is_none());
        }
        let patch = serde_json::json!({"namespace":"alpha","patch":{
            "memory_id":own.id,"expected_revision":1,"content":"  canonical updated content  ",
            "title":null,"expires_at":null,"tags":[]
        }});
        let response = post_json(&app, "/_internal/braindump/update", "a", patch.clone()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_no_store(&response);
        let updated = json_body(response).await;
        assert_eq!(updated["updated"], true);
        assert_eq!(updated["has_unresolved_conflict"], false);
        assert_eq!(updated["memory"]["revision"], 2);
        assert_eq!(updated["memory"]["namespace"], "alpha");
        assert_eq!(updated["memory"]["content"], "canonical updated content");
        assert_eq!(updated["memory"]["title"], Value::Null);
        assert_eq!(updated["memory"]["expires_at"], Value::Null);
        assert_eq!(updated["memory"]["tags"], serde_json::json!([]));
        assert_eq!(updated["memory"]["created_at"], own.created_at);
        assert_eq!(updated["memory"]["source_client"], own.source_client);
        let response = post_json(&app, "/_internal/braindump/update", "a", patch).await;
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_no_store(&response);
        let stale = json_body(response).await;
        assert_eq!(stale["error"]["code"], "revision_conflict");
        assert_eq!(stale["error"]["current_revision"], 2);
        let response = post_json(
            &app,
            "/_internal/braindump/get",
            "a",
            serde_json::json!({"namespace":"alpha","memory_id":own.id}),
        )
        .await;
        assert_eq!(json_body(response).await["memory"], updated["memory"]);
    }

    #[tokio::test]
    async fn braindump_api_catalog_off_all_paths_and_malformed_bearers() {
        let credentials = vec![credential(
            "a",
            "owner-a",
            OPERATOR_CLIENT_ID,
            &["memory:read", "memory:write"],
            &["alpha"],
            true,
        )];
        let (off, _off_directory) = test_app(false, credentials.clone(), 4);
        for (method, path) in [
            (Method::GET, "namespaces"),
            (Method::POST, "catalog"),
            (Method::POST, "get"),
            (Method::POST, "update"),
        ] {
            let response = send(
                &off,
                method,
                &format!("/_internal/braindump/{path}"),
                Some("a"),
                Body::empty(),
            )
            .await;
            assert_eq!(response.status(), StatusCode::NOT_FOUND);
            assert_no_store(&response);
        }
        let (app, _directory) = test_app(true, credentials, 4);
        for bearer in [
            "Bearer wrong",
            "Basic a",
            "Bearer",
            "Bearer ",
            "Bearer a extra",
        ] {
            let request = Request::builder()
                .uri("/_internal/braindump/namespaces")
                .header(header::AUTHORIZATION, bearer)
                .body(Body::empty())
                .expect("malformed bearer request");
            let response = app
                .clone()
                .oneshot(request)
                .await
                .expect("malformed bearer dispatch");
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
            assert_no_store(&response);
            assert!(response.headers().contains_key(header::WWW_AUTHENTICATE));
            assert_eq!(json_body(response).await["error"]["code"], "unauthorized");
        }
        for path in ["catalog", "get"] {
            let body = if path == "get" {
                serde_json::json!({"namespace":"alpha","memory_id":"00000000-0000-4000-8000-000000000001"})
            } else {
                serde_json::json!({"namespace":"alpha"})
            };
            let credentials = vec![credential(
                "write-only",
                "owner-a",
                OPERATOR_CLIENT_ID,
                &["memory:write"],
                &["alpha"],
                true,
            )];
            let (no_read, _directory) = test_app(true, credentials, 4);
            let response = post_json(
                &no_read,
                &format!("/_internal/braindump/{path}"),
                "write-only",
                body,
            )
            .await;
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert_no_store(&response);
        }
    }

    #[tokio::test]
    async fn braindump_api_catalog_strict_wrappers_and_actual_bytes_ignore_length_claim() {
        use http_body_util::BodyExt;
        let credentials = vec![credential(
            "a",
            "owner-a",
            OPERATOR_CLIENT_ID,
            &["memory:read", "memory:write"],
            &["alpha"],
            true,
        )];
        let (app, _directory) = test_app(true, credentials, 4);
        let id = "00000000-0000-4000-8000-000000000001";
        let invalid = [
            ("get", serde_json::json!({"memory_id":id})),
            (
                "get",
                serde_json::json!({"namespace":"alpha","memory_id":id,"owner":"private sentinel"}),
            ),
            (
                "update",
                serde_json::json!({"namespace":"alpha","owner_id":"private sentinel","patch":{"memory_id":id,"expected_revision":1,"content":"x"}}),
            ),
            (
                "update",
                serde_json::json!({"namespace":"alpha","patch":{"memory_id":id,"expected_revision":1,"namespace":"other","content":"x"}}),
            ),
        ];
        for (path, body) in invalid {
            let response =
                post_json(&app, &format!("/_internal/braindump/{path}"), "a", body).await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_no_store(&response);
            let error = json_body(response).await;
            assert_eq!(error["error"]["code"], "invalid_argument");
            assert!(!error.to_string().contains("private sentinel"));
        }
        for path in ["catalog", "get", "update", "namespaces"] {
            // The advertised input frame and Content-Length are one byte, but
            // the mapped actual frame is 64KiB+1. Only byte accounting catches it.
            let bytes = axum::body::Bytes::from(vec![b'x'; MAX_BODY_BYTES + 1]);
            let body = Body::new(
                http_body_util::Full::new(axum::body::Bytes::from_static(b"x"))
                    .map_frame(move |frame| frame.map_data(|_| bytes.clone())),
            );
            let method = if path == "namespaces" {
                Method::GET
            } else {
                Method::POST
            };
            let request = Request::builder()
                .method(method)
                .uri(format!("/_internal/braindump/{path}"))
                .header(header::AUTHORIZATION, "Bearer a")
                .header(header::CONTENT_LENGTH, "1")
                .body(body)
                .expect("misleading size request");
            let response = app
                .clone()
                .oneshot(request)
                .await
                .expect("actual bytes dispatch");
            assert_eq!(response.status(), StatusCode::BAD_REQUEST);
            assert_no_store(&response);
            let error = json_body(response).await;
            assert_eq!(error["error"]["code"], "invalid_argument");
            assert_eq!(error["error"]["field"], "body");
        }
        let response = send(
            &app,
            Method::GET,
            "/_internal/braindump/namespaces",
            Some("a"),
            Body::from("{}"),
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn braindump_api_catalog_closed_admission_join_failure_and_typed_timeout() {
        let credentials = vec![credential(
            "a",
            "owner-a",
            OPERATOR_CLIENT_ID,
            &["memory:read"],
            &["alpha"],
            true,
        )];
        let (state, _directory) = test_state(true, credentials, 4);
        state.braindump_admission.close();
        let app = build_app(state, CancellationToken::new());
        let response = send(
            &app,
            Method::GET,
            "/_internal/braindump/namespaces",
            Some("a"),
            Body::empty(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_no_store(&response);
        assert_eq!(
            json_body(response).await["error"]["code"],
            "temporarily_unavailable"
        );
        let admission = Arc::new(Semaphore::new(1));
        let result: Result<(), DispatchError> =
            run_blocking(admission.clone(), || panic!("synthetic worker panic")).await;
        let response = dispatch_error_response(result.expect_err("join error"));
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(admission.available_permits(), 1);
        let response = private_deadline(
            std::future::pending::<Response>(),
            std::time::Duration::ZERO,
        )
        .await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_no_store(&response);
        let error = json_body(response).await;
        assert_eq!(error["error"]["code"], "temporarily_unavailable");
        assert!(
            !error["error"]["message"]
                .as_str()
                .expect("safe message")
                .contains("retry")
        );
    }

    #[tokio::test]
    async fn braindump_api_catalog_error_mapping_is_generic_and_revision_scoped() {
        let cases = [
            (
                AppError::InvalidArgument {
                    field: "content".into(),
                    message: "PRIVATE_SQL_TOKEN_MEMORY_SENTINEL".into(),
                },
                StatusCode::BAD_REQUEST,
                "invalid_argument",
            ),
            (AppError::Forbidden, StatusCode::FORBIDDEN, "forbidden"),
            (AppError::NotFound, StatusCode::NOT_FOUND, "not_found"),
            (
                AppError::RevisionConflict {
                    current_revision: 7,
                },
                StatusCode::CONFLICT,
                "revision_conflict",
            ),
            (
                AppError::ReplicationConflict,
                StatusCode::CONFLICT,
                "replication_conflict",
            ),
            (
                AppError::QuotaExceeded,
                StatusCode::TOO_MANY_REQUESTS,
                "quota_exceeded",
            ),
            (
                AppError::TemporarilyUnavailable,
                StatusCode::SERVICE_UNAVAILABLE,
                "temporarily_unavailable",
            ),
            (
                AppError::IdempotencyConflict,
                StatusCode::BAD_REQUEST,
                "invalid_argument",
            ),
        ];
        for (error, status, code) in cases {
            let response = app_error_response(error);
            assert_eq!(response.status(), status);
            assert_no_store(&response);
            let value = json_body(response).await;
            assert_eq!(value.as_object().expect("envelope").len(), 1);
            assert_eq!(value["error"]["code"], code);
            assert!(
                !value
                    .to_string()
                    .contains("PRIVATE_SQL_TOKEN_MEMORY_SENTINEL")
            );
            assert_eq!(
                value["error"].get("current_revision").is_some(),
                code == "revision_conflict"
            );
        }
    }

    #[tokio::test]
    async fn braindump_api_catalog_reuses_existing_shared_rate_limiter() {
        let credentials = vec![credential(
            "a",
            "owner-a",
            OPERATOR_CLIENT_ID,
            &["memory:read"],
            &["alpha"],
            true,
        )];
        let (mut state, _directory) = test_state(true, credentials, 4);
        state.rate_limiter = crate::auth::RateLimiter::new(1);
        let shared = state.rate_limiter.clone();
        assert!(shared.allow(&hash_token("a")));
        let app = build_app(state, CancellationToken::new());
        let response = send(
            &app,
            Method::GET,
            "/_internal/braindump/namespaces",
            Some("a"),
            Body::empty(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_no_store(&response);
        assert_eq!(json_body(response).await["error"]["code"], "rate_limited");
        assert_eq!(shared.rejections_total(), 1);
        let response = send(&app, Method::GET, "/health/live", None, Body::empty()).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(response.headers().get(header::CACHE_CONTROL).is_none());
        assert_eq!(
            json_body(response).await,
            serde_json::json!({"status":"alive"})
        );
    }

    const BRAINDUMP_TRANSFER_PATH: &str = "/_internal/braindump/transfer";

    fn braindump_api_transfer_snapshot(
        memory: &MemoryService,
        owner: &str,
    ) -> (i64, i64, i64, i64, i64) {
        memory
            .store()
            .transfer_test_snapshot(owner)
            .expect("same locked Store content-free synthetic snapshot")
    }

    fn braindump_api_transfer_operator(token: &str, namespaces: &[&str]) -> CredentialRecord {
        credential(
            token,
            "owner-1",
            "braindump-operator",
            &["memory:read", "memory:write", "memory:delete"],
            namespaces,
            true,
        )
    }

    fn braindump_api_transfer_auth(state: &AppState, token: &str) -> crate::auth::AuthContext {
        let mut headers = axum::http::HeaderMap::new();
        headers.insert(
            axum::http::header::AUTHORIZATION,
            axum::http::HeaderValue::from_str(&format!("Bearer {token}"))
                .expect("synthetic bearer"),
        );
        state
            .auth
            .authenticate(&headers)
            .expect("synthetic credential")
    }

    fn braindump_api_transfer_request(
        memory: &crate::domain::Memory,
        source_namespace: &str,
        destination_namespace: &str,
        operation: &str,
        client_request_id: &str,
    ) -> Value {
        let mut value = serde_json::json!({
            "memory_id": memory.id,
            "source_namespace": source_namespace,
            "destination_namespace": destination_namespace,
            "expected_revision": memory.revision,
            "operation": operation,
            "client_request_id": client_request_id
        });
        if operation == "move" {
            value["confirm_move"] = Value::Bool(true);
        }
        value
    }

    #[tokio::test]
    async fn braindump_api_transfer_is_default_off_and_private() {
        let (app, _directory) = test_app(
            false,
            vec![braindump_api_transfer_operator(
                "operator-token",
                &["personal", "archive"],
            )],
            2,
        );
        let response = send(
            &app,
            Method::POST,
            BRAINDUMP_TRANSFER_PATH,
            Some("operator-token"),
            Body::from("{}"),
        )
        .await;
        assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
        assert_no_store(&response);
    }

    #[tokio::test]
    async fn braindump_api_transfer_auth_scopes_and_both_namespace_allowlists_are_enforced() {
        let credentials = vec![
            braindump_api_transfer_operator("operator-token", &["personal", "archive"]),
            credential(
                "non-operator",
                "owner-1",
                "other-client",
                &["memory:read", "memory:write", "memory:delete"],
                &["personal", "archive"],
                true,
            ),
            credential(
                "no-read",
                "owner-1",
                "braindump-operator",
                &["memory:write", "memory:delete"],
                &["personal", "archive"],
                true,
            ),
            credential(
                "no-write",
                "owner-1",
                "braindump-operator",
                &["memory:read", "memory:delete"],
                &["personal", "archive"],
                true,
            ),
            credential(
                "no-delete",
                "owner-1",
                "braindump-operator",
                &["memory:read", "memory:write"],
                &["personal", "archive"],
                true,
            ),
            braindump_api_transfer_operator("source-only", &["personal"]),
            braindump_api_transfer_operator("destination-only", &["archive"]),
        ];
        let (state, _directory) = test_state(true, credentials, 4);
        let source = save_synthetic(&state, "operator-token", "personal", "auth source");
        let memory = state.memory.clone();
        let auth = braindump_api_transfer_auth(&state, "operator-token");
        let app = build_app(state, CancellationToken::new());
        let copy =
            braindump_api_transfer_request(&source, "personal", "archive", "copy", "auth-copy");
        let movement =
            braindump_api_transfer_request(&source, "personal", "archive", "move", "auth-move");
        let cases: Vec<(Option<&str>, Value, axum::http::StatusCode, &str)> = vec![
            (
                None,
                copy.clone(),
                axum::http::StatusCode::UNAUTHORIZED,
                "unauthorized",
            ),
            (
                Some("invalid-token"),
                copy.clone(),
                axum::http::StatusCode::UNAUTHORIZED,
                "unauthorized",
            ),
            (
                Some("non-operator"),
                copy.clone(),
                axum::http::StatusCode::FORBIDDEN,
                "forbidden",
            ),
            (
                Some("no-read"),
                copy.clone(),
                axum::http::StatusCode::FORBIDDEN,
                "forbidden",
            ),
            (
                Some("no-write"),
                copy.clone(),
                axum::http::StatusCode::FORBIDDEN,
                "forbidden",
            ),
            (
                Some("no-delete"),
                movement,
                axum::http::StatusCode::FORBIDDEN,
                "forbidden",
            ),
            (
                Some("source-only"),
                copy.clone(),
                axum::http::StatusCode::FORBIDDEN,
                "forbidden",
            ),
            (
                Some("destination-only"),
                copy,
                axum::http::StatusCode::FORBIDDEN,
                "forbidden",
            ),
        ];
        for (token, payload, expected_status, expected_code) in cases {
            let response = send(
                &app,
                Method::POST,
                BRAINDUMP_TRANSFER_PATH,
                token,
                Body::from(serde_json::to_vec(&payload).expect("request JSON")),
            )
            .await;
            assert_no_store(&response);
            assert_eq!(response.status(), expected_status);
            let body = json_body(response).await;
            assert_eq!(body["error"]["code"].as_str(), Some(expected_code));
            assert_eq!(
                braindump_api_transfer_snapshot(&memory, "owner-1"),
                (1, 0, 0, 1, 1)
            );
        }
        let unchanged = memory
            .store()
            .get_record(&auth, &source.id, "personal")
            .expect("read unchanged source")
            .expect("source remains live");
        assert_eq!(unchanged.id, source.id);
        assert_eq!(unchanged.content, source.content);
        assert_eq!(unchanged.revision, source.revision);
        assert!(
            memory
                .store()
                .get_record(&auth, &source.id, "archive")
                .expect("check destination")
                .is_none()
        );
    }

    #[tokio::test]
    async fn braindump_api_transfer_rejects_invalid_and_actual_oversized_bodies_without_mutation() {
        let (state, _directory) = test_state(
            true,
            vec![braindump_api_transfer_operator(
                "operator-token",
                &["personal", "archive"],
            )],
            4,
        );
        let source = save_synthetic(&state, "operator-token", "personal", "body source");
        let memory = state.memory.clone();
        let auth = braindump_api_transfer_auth(&state, "operator-token");
        let app = build_app(state, CancellationToken::new());
        let valid = braindump_api_transfer_request(
            &source,
            "personal",
            "archive",
            "copy",
            "body-validation",
        );
        let mut unknown = valid.clone();
        unknown["owner_id"] = Value::String("attacker-controlled".to_owned());
        let mut missing = valid.clone();
        missing
            .as_object_mut()
            .expect("request object")
            .remove("memory_id");
        let mut wrong_type = valid.clone();
        wrong_type["expected_revision"] = Value::String("1".to_owned());
        let mut unconfirmed_move = valid.clone();
        unconfirmed_move["operation"] = Value::String("move".to_owned());
        unconfirmed_move
            .as_object_mut()
            .expect("request object")
            .remove("confirm_move");
        let mut same_namespace_move = braindump_api_transfer_request(
            &source,
            "personal",
            "personal",
            "move",
            "same-namespace-move",
        );
        same_namespace_move["confirm_move"] = Value::Bool(true);
        for payload in [
            unknown,
            missing,
            wrong_type,
            unconfirmed_move,
            same_namespace_move,
        ] {
            let response =
                post_json(&app, BRAINDUMP_TRANSFER_PATH, "operator-token", payload).await;
            assert_no_store(&response);
            assert_eq!(response.status(), axum::http::StatusCode::BAD_REQUEST);
            let body = json_body(response).await;
            assert_eq!(body["error"]["code"].as_str(), Some("invalid_argument"));
            assert_eq!(
                braindump_api_transfer_snapshot(&memory, "owner-1"),
                (1, 0, 0, 1, 1)
            );
        }
        let malformed = send(
            &app,
            Method::POST,
            BRAINDUMP_TRANSFER_PATH,
            Some("operator-token"),
            Body::from("{"),
        )
        .await;
        assert_no_store(&malformed);
        assert_eq!(malformed.status(), axum::http::StatusCode::BAD_REQUEST);
        assert_eq!(
            json_body(malformed).await["error"]["field"].as_str(),
            Some("body")
        );

        let mut oversized_input = valid.clone();
        oversized_input["client_request_id"] = Value::String("x".repeat(MAX_BODY_BYTES + 1024));
        let oversized =
            serde_json::to_vec(&oversized_input).expect("strict transfer-shaped oversized JSON");
        serde_json::from_slice::<crate::domain::TransferInput>(&oversized)
            .expect("otherwise well-typed strict transfer DTO");
        let oversized_request = Request::builder()
            .method(Method::POST)
            .uri(BRAINDUMP_TRANSFER_PATH)
            .header(axum::http::header::AUTHORIZATION, "Bearer operator-token")
            .header(axum::http::header::CONTENT_LENGTH, "1")
            .body(Body::from(oversized))
            .expect("oversized request");
        let oversized_response = app
            .clone()
            .oneshot(oversized_request)
            .await
            .expect("dispatch oversized request");
        assert_no_store(&oversized_response);
        assert_eq!(
            oversized_response.status(),
            axum::http::StatusCode::BAD_REQUEST
        );
        assert_eq!(
            json_body(oversized_response).await["error"]["field"].as_str(),
            Some("body"),
            "the real byte-limit error must be distinguished from validation"
        );
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (1, 0, 0, 1, 1)
        );
        let mut small_but_invalid = valid;
        small_but_invalid["client_request_id"] = Value::String("x".repeat(129));
        let response = post_json(
            &app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            small_but_invalid,
        )
        .await;
        assert_no_store(&response);
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            json_body(response).await["error"]["field"],
            "client_request_id"
        );
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (1, 0, 0, 1, 1)
        );

        let unchanged = memory
            .store()
            .get_record(&auth, &source.id, "personal")
            .expect("read unchanged source")
            .expect("source remains live");
        assert_eq!(unchanged.content, source.content);
        assert_eq!(unchanged.revision, source.revision);
        assert!(
            memory
                .store()
                .get_record(&auth, &source.id, "archive")
                .expect("check destination")
                .is_none()
        );
    }

    #[tokio::test]
    async fn braindump_api_transfer_reports_busy_and_closed_admission_without_writes() {
        let credential =
            braindump_api_transfer_operator("operator-token", &["personal", "archive"]);
        let (state, _directory) = test_state(true, vec![credential.clone()], 0);
        let source = save_synthetic(&state, "operator-token", "personal", "busy source");
        let memory = state.memory.clone();
        let auth = braindump_api_transfer_auth(&state, "operator-token");
        let app = build_app(state, CancellationToken::new());
        let payload =
            braindump_api_transfer_request(&source, "personal", "archive", "copy", "busy-request");
        let busy = post_json(&app, BRAINDUMP_TRANSFER_PATH, "operator-token", payload).await;
        assert_no_store(&busy);
        assert_eq!(busy.status(), axum::http::StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            json_body(busy).await["error"]["code"].as_str(),
            Some("busy")
        );
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (1, 0, 0, 1, 1)
        );
        assert!(
            memory
                .store()
                .get_record(&auth, &source.id, "archive")
                .expect("check busy destination")
                .is_none()
        );

        let (closed_state, _closed_directory) = test_state(true, vec![credential], 1);
        let closed_source =
            save_synthetic(&closed_state, "operator-token", "personal", "closed source");
        let closed_memory = closed_state.memory.clone();
        let closed_auth = braindump_api_transfer_auth(&closed_state, "operator-token");
        closed_state.braindump_admission.close();
        let closed_app = build_app(closed_state, CancellationToken::new());
        let closed_payload = braindump_api_transfer_request(
            &closed_source,
            "personal",
            "archive",
            "copy",
            "closed-request",
        );
        let closed = post_json(
            &closed_app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            closed_payload,
        )
        .await;
        assert_no_store(&closed);
        assert_eq!(closed.status(), axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(
            json_body(closed).await["error"]["code"].as_str(),
            Some("temporarily_unavailable")
        );
        assert_eq!(
            braindump_api_transfer_snapshot(&closed_memory, "owner-1"),
            (1, 0, 0, 1, 1)
        );
        assert!(
            closed_memory
                .store()
                .get_record(&closed_auth, &closed_source.id, "archive")
                .expect("check closed destination")
                .is_none()
        );
    }

    #[tokio::test]
    async fn braindump_api_transfer_same_namespace_copy_replays_once_and_rejects_changed_fingerprint()
     {
        let (state, _directory) = test_state(
            true,
            vec![braindump_api_transfer_operator(
                "operator-token",
                &["personal"],
            )],
            4,
        );
        let source = save_synthetic(&state, "operator-token", "personal", "same namespace copy");
        let memory = state.memory.clone();
        let auth = braindump_api_transfer_auth(&state, "operator-token");
        let app = build_app(state, CancellationToken::new());
        let payload = braindump_api_transfer_request(
            &source,
            "personal",
            "personal",
            "copy",
            "same-namespace-idempotency",
        );
        let first_response = post_json(
            &app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            payload.clone(),
        )
        .await;
        assert_no_store(&first_response);
        assert_eq!(first_response.status(), axum::http::StatusCode::OK);
        let first = json_body(first_response).await;
        assert_eq!(first.as_object().expect("receipt object").len(), 7);
        assert_eq!(first["operation"].as_str(), Some("copy"));
        assert_eq!(first["source_memory_id"].as_str(), Some(source.id.as_str()));
        assert_eq!(first["source_namespace"].as_str(), Some("personal"));
        assert_eq!(first["destination_namespace"].as_str(), Some("personal"));
        assert_eq!(first["source_deleted_at_commit"], Value::Bool(false));
        assert_eq!(first["replayed"], Value::Bool(false));
        let destination_id = first["memory"]["id"]
            .as_str()
            .expect("destination identity")
            .to_owned();
        assert_ne!(destination_id, source.id);
        assert_eq!(first["memory"]["namespace"].as_str(), Some("personal"));
        assert_eq!(
            first["memory"]["content"].as_str(),
            Some(source.content.as_str())
        );
        assert_eq!(
            first["memory"]["source_client"].as_str(),
            Some("braindump-operator")
        );
        assert_eq!(
            uuid::Uuid::parse_str(&destination_id)
                .expect("fresh destination UUID")
                .get_version_num(),
            7
        );
        assert_eq!(first["memory"]["created_at"], first["memory"]["updated_at"]);
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (2, 0, 1, 2, 2)
        );

        let replay_response = post_json(
            &app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            payload.clone(),
        )
        .await;
        assert_no_store(&replay_response);
        assert_eq!(replay_response.status(), axum::http::StatusCode::OK);
        let replay = json_body(replay_response).await;
        assert_eq!(replay["replayed"], Value::Bool(true));
        assert_eq!(
            replay["memory"]["id"].as_str(),
            Some(destination_id.as_str())
        );
        assert_eq!(replay["memory"]["content"], first["memory"]["content"]);

        let mut changed_fingerprint = payload;
        changed_fingerprint["expected_revision"] = Value::from(source.revision + 1);
        let changed = post_json(
            &app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            changed_fingerprint,
        )
        .await;
        assert_no_store(&changed);
        assert_eq!(changed.status(), axum::http::StatusCode::BAD_REQUEST);
        assert_eq!(
            json_body(changed).await["error"]["code"].as_str(),
            Some("invalid_argument")
        );
        let stored_copy = memory
            .store()
            .get_record(&auth, &destination_id, "personal")
            .expect("read copied record")
            .expect("original copy remains live");
        assert_eq!(stored_copy.content, source.content);
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (2, 0, 1, 2, 2)
        );
        assert!(
            memory
                .store()
                .get_record(&auth, &source.id, "personal")
                .expect("source remains live")
                .is_some()
        );
    }

    #[tokio::test]
    async fn braindump_api_transfer_cross_namespace_move_replays_historical_receipt_separately_from_current_detail()
     {
        let (state, _directory) = test_state(
            true,
            vec![braindump_api_transfer_operator(
                "operator-token",
                &["personal", "archive"],
            )],
            4,
        );
        let source = save_synthetic(&state, "operator-token", "personal", "move source");
        let memory = state.memory.clone();
        let auth = braindump_api_transfer_auth(&state, "operator-token");
        let app = build_app(state, CancellationToken::new());
        let payload = braindump_api_transfer_request(
            &source,
            "personal",
            "archive",
            "move",
            "cross-namespace-move",
        );
        let first_response = post_json(
            &app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            payload.clone(),
        )
        .await;
        assert_no_store(&first_response);
        assert_eq!(first_response.status(), axum::http::StatusCode::OK);
        let first = json_body(first_response).await;
        assert_eq!(first["operation"].as_str(), Some("move"));
        assert_eq!(first["source_memory_id"].as_str(), Some(source.id.as_str()));
        assert_eq!(first["source_namespace"].as_str(), Some("personal"));
        assert_eq!(first["destination_namespace"].as_str(), Some("archive"));
        assert_eq!(first["source_deleted_at_commit"], Value::Bool(true));
        assert_eq!(first["replayed"], Value::Bool(false));
        let destination_id = first["memory"]["id"]
            .as_str()
            .expect("destination identity")
            .to_owned();
        assert_ne!(destination_id, source.id);
        assert_eq!(first["memory"]["revision"].as_i64(), Some(1));
        assert_eq!(
            first["memory"]["content"].as_str(),
            Some(source.content.as_str())
        );
        assert!(
            memory
                .store()
                .get_record(&auth, &source.id, "personal")
                .expect("check moved source")
                .is_none()
        );

        memory
            .store()
            .update_record(
                &auth,
                &destination_id,
                "archive",
                1,
                crate::store::UpdatePatch {
                    content: Some("edited after transfer".to_owned()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("edit synthetic destination after commit");
        let current_detail = memory
            .store()
            .get_record(&auth, &destination_id, "archive")
            .expect("read current destination detail")
            .expect("current destination exists");
        assert_eq!(current_detail.content, "edited after transfer");

        let replay_response = post_json(
            &app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            payload.clone(),
        )
        .await;
        assert_no_store(&replay_response);
        assert_eq!(replay_response.status(), axum::http::StatusCode::OK);
        let replay = json_body(replay_response).await;
        assert_eq!(replay["replayed"], Value::Bool(true));
        assert_eq!(replay["source_deleted_at_commit"], Value::Bool(true));
        assert_eq!(
            replay["memory"]["id"].as_str(),
            Some(destination_id.as_str())
        );
        assert_eq!(
            replay["memory"]["content"].as_str(),
            Some(source.content.as_str())
        );
        assert_eq!(
            memory
                .store()
                .get_record(&auth, &destination_id, "archive")
                .expect("recheck current destination")
                .expect("current destination remains live")
                .content,
            "edited after transfer"
        );

        let detail = post_json(
            &app,
            "/_internal/braindump/get",
            "operator-token",
            serde_json::json!({"namespace":"archive","memory_id":destination_id}),
        )
        .await;
        assert_no_store(&detail);
        assert_eq!(detail.status(), StatusCode::OK);
        let current = json_body(detail).await;
        assert_eq!(current["memory"]["content"], "edited after transfer");
        assert_eq!(current["memory"]["revision"], 2);
        assert_eq!(replay["memory"], first["memory"]);
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (2, 1, 1, 4, 4)
        );
        let mut changed_fingerprint = payload;
        changed_fingerprint["expected_revision"] = Value::from(source.revision + 1);
        let changed = post_json(
            &app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            changed_fingerprint,
        )
        .await;
        assert_no_store(&changed);
        assert_eq!(changed.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            json_body(changed).await["error"]["code"],
            "invalid_argument"
        );
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (2, 1, 1, 4, 4)
        );
        assert!(
            memory
                .store()
                .get_record(&auth, &source.id, "personal")
                .expect("source remains deleted")
                .is_none()
        );
    }

    #[tokio::test]
    async fn braindump_api_transfer_scoped_missing_wrong_namespace_stale_and_expired_sources_are_safe()
     {
        let credentials = vec![
            braindump_api_transfer_operator("operator-token", &["personal", "archive"]),
            credential(
                "other-owner-token",
                "owner-2",
                "braindump-operator",
                &["memory:read", "memory:write", "memory:delete"],
                &["personal", "archive"],
                true,
            ),
        ];
        let (state, _directory) = test_state(true, credentials, 4);
        let source = save_synthetic(&state, "operator-token", "personal", "private source");
        let foreign = save_synthetic(
            &state,
            "other-owner-token",
            "personal",
            "must not be disclosed",
        );
        let memory = state.memory.clone();
        let auth = braindump_api_transfer_auth(&state, "operator-token");
        let foreign_auth = braindump_api_transfer_auth(&state, "other-owner-token");
        let app = build_app(state, CancellationToken::new());

        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (1, 0, 0, 1, 2)
        );
        let missing = braindump_api_transfer_request(
            &foreign,
            "personal",
            "archive",
            "copy",
            "cross-owner-missing",
        );
        let response = post_json(&app, BRAINDUMP_TRANSFER_PATH, "operator-token", missing).await;
        assert_no_store(&response);
        assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
        let missing_body = json_body(response).await;
        assert_eq!(missing_body["error"]["code"].as_str(), Some("not_found"));
        assert!(!missing_body.to_string().contains("must not be disclosed"));
        assert!(
            memory
                .store()
                .get_record(&foreign_auth, &foreign.id, "personal")
                .expect("foreign owner's source remains live")
                .is_some()
        );

        let wrong_namespace = braindump_api_transfer_request(
            &source,
            "archive",
            "personal",
            "copy",
            "wrong-selected-namespace",
        );
        let response = post_json(
            &app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            wrong_namespace,
        )
        .await;
        assert_no_store(&response);
        assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
        assert_eq!(
            json_body(response).await["error"]["code"].as_str(),
            Some("not_found")
        );

        let mut stale = braindump_api_transfer_request(
            &source,
            "personal",
            "archive",
            "copy",
            "stale-source-revision",
        );
        stale["expected_revision"] = Value::from(source.revision + 1);
        let response = post_json(&app, BRAINDUMP_TRANSFER_PATH, "operator-token", stale).await;
        assert_no_store(&response);
        assert_eq!(response.status(), axum::http::StatusCode::CONFLICT);
        let stale_body = json_body(response).await;
        assert_eq!(
            stale_body["error"]["code"].as_str(),
            Some("revision_conflict")
        );
        assert_eq!(
            stale_body["error"]["current_revision"].as_i64(),
            Some(source.revision)
        );

        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (1, 0, 0, 1, 2)
        );
        let expired = memory
            .store()
            .update_record(
                &auth,
                &source.id,
                "personal",
                source.revision,
                crate::store::UpdatePatch {
                    content: None,
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: Some(Some("2000-01-01T00:00:00Z".to_owned())),
                },
            )
            .expect("set deterministic past expiry on synthetic record");
        assert_eq!(expired.memory.revision, source.revision + 1);
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (1, 0, 0, 2, 3)
        );
        assert!(
            memory
                .store()
                .get_record(&auth, &source.id, "personal")
                .expect("expired source lookup")
                .is_none()
        );
        let expired_request = braindump_api_transfer_request(
            &expired.memory,
            "personal",
            "archive",
            "copy",
            "expired-source",
        );
        let response = post_json(
            &app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            expired_request,
        )
        .await;
        assert_no_store(&response);
        assert_eq!(response.status(), axum::http::StatusCode::NOT_FOUND);
        assert_eq!(
            json_body(response).await["error"]["code"].as_str(),
            Some("not_found")
        );
        assert!(
            memory
                .store()
                .get_record(&auth, &source.id, "archive")
                .expect("no destination was written")
                .is_none()
        );
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (1, 0, 0, 2, 3)
        );
    }

    #[tokio::test]
    async fn braindump_api_transfer_refuses_a_conflicted_source_without_mutation() {
        let (state, _directory) = test_state(
            true,
            vec![braindump_api_transfer_operator(
                "operator-token",
                &["personal", "archive"],
            )],
            4,
        );
        let source = save_synthetic(&state, "operator-token", "personal", "conflict base");
        let base_event_id = state
            .memory
            .store()
            .pending_events("transfer-api-test-peer", 10)
            .expect("read actual source Save event")
            .into_iter()
            .find(|event| {
                event.memory_id == source.id
                    && matches!(event.operation, crate::domain::MutationOperation::Save)
            })
            .expect("source Save event exists")
            .event_id;
        let memory = state.memory.clone();
        let auth = braindump_api_transfer_auth(&state, "operator-token");
        let local = memory
            .store()
            .update_record(
                &auth,
                &source.id,
                "personal",
                source.revision,
                crate::store::UpdatePatch {
                    content: Some("local branch".to_owned()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("create local branch");
        let mut remote_branch = source.clone();
        remote_branch.content = "remote branch".to_owned();
        remote_branch.revision = source.revision + 1;
        remote_branch.updated_at = chrono::Utc::now().to_rfc3339();
        remote_branch.version_event_id = None;
        let remote_event = crate::domain::MutationEvent {
            event_id: uuid::Uuid::now_v7().to_string(),
            origin_replica_id: "remote-test-replica".to_owned(),
            origin_seq: 1,
            owner_id: "owner-1".to_owned(),
            client_id: "remote-test-client".to_owned(),
            memory_id: source.id.clone(),
            namespace: "personal".to_owned(),
            operation: crate::domain::MutationOperation::Update,
            base_event_id: Some(base_event_id),
            payload: crate::domain::MutationPayload::Record(remote_branch),
            created_at: chrono::Utc::now().to_rfc3339(),
            idempotency: None,
        };
        memory
            .store()
            .apply_remote_events("remote-test-replica", &[remote_event])
            .expect("install synthetic concurrent remote branch");
        let before = braindump_api_transfer_snapshot(&memory, "owner-1");
        assert!(
            memory
                .store()
                .conflict_count()
                .expect("real retained conflict")
                > 0
        );
        let app = build_app(state, CancellationToken::new());
        let request = braindump_api_transfer_request(
            &local.memory,
            "personal",
            "archive",
            "copy",
            "conflicted-source",
        );
        let response = post_json(&app, BRAINDUMP_TRANSFER_PATH, "operator-token", request).await;
        assert_no_store(&response);
        assert_eq!(response.status(), axum::http::StatusCode::CONFLICT);
        assert_eq!(
            json_body(response).await["error"]["code"].as_str(),
            Some("replication_conflict")
        );
        assert_eq!(braindump_api_transfer_snapshot(&memory, "owner-1"), before);
        assert!(
            memory
                .store()
                .get_record(&auth, &source.id, "archive")
                .expect("no destination was written")
                .is_none()
        );
    }

    #[tokio::test]
    async fn braindump_api_transfer_copy_quota_move_at_quota_and_replay_scope_revocation() {
        let credentials = vec![
            braindump_api_transfer_operator("operator-token", &["personal", "archive"]),
            credential(
                "revoked-delete",
                "owner-1",
                OPERATOR_CLIENT_ID,
                &["memory:read", "memory:write"],
                &["personal", "archive"],
                true,
            ),
            braindump_api_transfer_operator("revoked-source", &["archive"]),
        ];
        let (state, _directory) = test_state(true, credentials, 4);
        let source = save_synthetic(&state, "operator-token", "personal", "quota source");
        for index in 1..100 {
            save_synthetic(
                &state,
                "operator-token",
                "personal",
                &format!("quota fixture {index}"),
            );
        }
        let memory = state.memory.clone();
        let app = build_app(state, CancellationToken::new());
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (100, 0, 0, 100, 100)
        );
        let copy =
            braindump_api_transfer_request(&source, "personal", "archive", "copy", "quota-copy");
        let rejected = post_json(&app, BRAINDUMP_TRANSFER_PATH, "operator-token", copy).await;
        assert_no_store(&rejected);
        assert_eq!(rejected.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(json_body(rejected).await["error"]["code"], "quota_exceeded");
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (100, 0, 0, 100, 100)
        );
        let movement = braindump_api_transfer_request(
            &source,
            "personal",
            "archive",
            "move",
            "quota-neutral-move",
        );
        let response = post_json(
            &app,
            BRAINDUMP_TRANSFER_PATH,
            "operator-token",
            movement.clone(),
        )
        .await;
        assert_no_store(&response);
        assert_eq!(response.status(), StatusCode::OK);
        let committed = json_body(response).await;
        assert_eq!(committed["source_deleted_at_commit"], true);
        assert_eq!(committed["replayed"], false);
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (101, 1, 1, 102, 102)
        );
        for token in ["revoked-delete", "revoked-source"] {
            let response = post_json(&app, BRAINDUMP_TRANSFER_PATH, token, movement.clone()).await;
            assert_no_store(&response);
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert_eq!(json_body(response).await["error"]["code"], "forbidden");
            assert_eq!(
                braindump_api_transfer_snapshot(&memory, "owner-1"),
                (101, 1, 1, 102, 102)
            );
        }
        let response = post_json(&app, BRAINDUMP_TRANSFER_PATH, "operator-token", movement).await;
        assert_no_store(&response);
        assert_eq!(response.status(), StatusCode::OK);
        let replay = json_body(response).await;
        assert_eq!(replay["memory"], committed["memory"]);
        assert_eq!(replay["replayed"], true);
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (101, 1, 1, 102, 102)
        );
    }

    struct TransferResponseLossEmbedding {
        calls: std::sync::atomic::AtomicUsize,
        block_next: std::sync::atomic::AtomicBool,
        started: std::sync::mpsc::SyncSender<()>,
        release: std::sync::Mutex<std::sync::mpsc::Receiver<()>>,
    }

    impl TransferResponseLossEmbedding {
        fn new(
            started: std::sync::mpsc::SyncSender<()>,
            release: std::sync::mpsc::Receiver<()>,
        ) -> Self {
            Self {
                calls: std::sync::atomic::AtomicUsize::new(0),
                block_next: std::sync::atomic::AtomicBool::new(false),
                started,
                release: std::sync::Mutex::new(release),
            }
        }

        fn arm_destination_sync(&self) {
            self.block_next
                .store(true, std::sync::atomic::Ordering::SeqCst);
        }

        fn calls(&self) -> usize {
            self.calls.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    impl crate::embedding::EmbeddingProvider for TransferResponseLossEmbedding {
        fn model(&self) -> crate::embedding::EmbeddingModel {
            crate::embedding::EmbeddingModel {
                name: "transfer-response-loss-test".to_owned(),
                version: "1".to_owned(),
                dimension: 3,
            }
        }

        fn embed(&self, _text: &str) -> Result<Vec<f32>, String> {
            self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if self
                .block_next
                .swap(false, std::sync::atomic::Ordering::SeqCst)
            {
                self.started
                    .send(())
                    .map_err(|_| "response-loss test stopped observing the provider".to_owned())?;
                self.release
                    .lock()
                    .map_err(|_| "response-loss release channel lock was poisoned".to_owned())?
                    .recv_timeout(std::time::Duration::from_secs(10))
                    .map_err(|_| "response-loss provider was not released in time".to_owned())?;
            }
            Ok(vec![0.25, 0.5, 0.75])
        }
    }

    struct TransferResponseLossRelease(Option<std::sync::mpsc::Sender<()>>);

    impl TransferResponseLossRelease {
        fn release(&mut self) {
            if let Some(sender) = self.0.take() {
                let _send_result = sender.send(());
            }
        }
    }

    impl Drop for TransferResponseLossRelease {
        fn drop(&mut self) {
            self.release();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn transfer_response_loss_move_cancelled_after_postcommit_sync_replays_without_writes() {
        let token = "response-loss-operator-token";
        let (state, _directory) = test_state(
            true,
            vec![braindump_api_transfer_operator(
                token,
                &["personal", "archive"],
            )],
            1,
        );
        let (started_tx, started_rx) = std::sync::mpsc::sync_channel(1);
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let mut release = TransferResponseLossRelease(Some(release_tx));
        let provider = Arc::new(TransferResponseLossEmbedding::new(started_tx, release_rx));
        state
            .memory
            .store()
            .configure_embeddings(provider.clone())
            .expect("configure valid counting response-loss provider");
        let source = save_synthetic(&state, token, "personal", "source survives response loss");
        let auth = braindump_api_transfer_auth(&state, token);
        let memory = state.memory.clone();
        let admission = state.braindump_admission.clone();
        let app = build_app(state, CancellationToken::new());
        let payload = braindump_api_transfer_request(
            &source,
            "personal",
            "archive",
            "move",
            "response-loss-same-request-key",
        );
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (1, 0, 0, 1, 1)
        );
        let before_events = memory
            .store()
            .events_after(0, 10)
            .expect("read events before transfer");
        assert_eq!(before_events.len(), 1);
        let calls_before_transfer = provider.calls();

        // Source setup and its model/vector are complete; only the new destination sync is armed.
        provider.arm_destination_sync();
        let request_app = app.clone();
        let request_payload = payload.clone();
        let request_task = tokio::spawn(async move {
            post_json(
                &request_app,
                BRAINDUMP_TRANSFER_PATH,
                token,
                request_payload,
            )
            .await
        });
        let started = tokio::task::spawn_blocking(move || {
            started_rx.recv_timeout(std::time::Duration::from_secs(5))
        })
        .await;
        if !matches!(started, Ok(Ok(()))) {
            request_task.abort();
            release.release();
            panic!(
                "transfer did not enter destination post-commit inference within the finite wait"
            );
        }
        assert_eq!(provider.calls(), calls_before_transfer + 1);
        assert_eq!(
            admission.available_permits(),
            0,
            "the transfer worker owns admission while inference is blocked"
        );

        // Lose the HTTP response only after the real transfer worker reached post-commit sync.
        request_task.abort();
        let cancelled_request =
            tokio::time::timeout(std::time::Duration::from_secs(5), request_task)
                .await
                .expect("cancelled HTTP caller finishes promptly");
        match cancelled_request {
            Err(error) => assert!(
                error.is_cancelled(),
                "the transfer caller was cancelled after commit"
            ),
            Ok(_) => panic!("blocked transfer unexpectedly returned a response before release"),
        }
        assert_eq!(
            admission.available_permits(),
            0,
            "cancelling the response must not release the worker's permit"
        );
        release.release();
        let permit = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            admission.clone().acquire_owned(),
        )
        .await
        .expect("worker finishes and returns admission after release")
        .expect("admission remains open");
        drop(permit);
        assert_eq!(admission.available_permits(), 1);

        // The response was lost, but the committed Move is fully present in the same Store.
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (2, 1, 1, 3, 3)
        );
        let events = memory
            .store()
            .events_after(0, 10)
            .expect("read same-Store events after postcommit cancellation");
        assert_eq!(events.len(), 3);
        let save_event = &events[1];
        let delete_event = &events[2];
        assert_eq!(save_event.origin_seq, 2);
        assert!(matches!(
            &save_event.operation,
            crate::domain::MutationOperation::Save
        ));
        assert!(save_event.base_event_id.is_none());
        let destination_id = match &save_event.payload {
            crate::domain::MutationPayload::Record(dest) => {
                assert_ne!(dest.id, source.id);
                assert_eq!(dest.namespace, "archive");
                assert_eq!(dest.revision, 1);
                assert_eq!(dest.content, source.content);
                dest.id.clone()
            }
            crate::domain::MutationPayload::Tombstone(_) => {
                panic!("expected destination record payload")
            }
        };
        assert_eq!(delete_event.origin_seq, 3);
        assert!(matches!(
            &delete_event.operation,
            crate::domain::MutationOperation::Delete
        ));
        assert_eq!(delete_event.memory_id, source.id);
        assert_eq!(
            delete_event.base_event_id.as_deref(),
            Some(before_events[0].event_id.as_str())
        );
        match &delete_event.payload {
            crate::domain::MutationPayload::Tombstone(tombstone) => {
                assert_eq!(tombstone.memory_id, source.id);
                assert_eq!(tombstone.namespace, "personal");
                assert_eq!(tombstone.revision, 2);
                assert_eq!(tombstone.version_event_id, delete_event.event_id);
            }
            crate::domain::MutationPayload::Record(_) => panic!("expected move tombstone payload"),
        }
        assert!(
            memory
                .store()
                .get_record(&auth, &source.id, "personal")
                .expect("moved source is tombstoned in same Store")
                .is_none()
        );
        let current_dest = memory
            .store()
            .get_record(&auth, &destination_id, "archive")
            .expect("read live destination from same Store")
            .expect("destination exists in same Store");
        assert_eq!(current_dest.revision, 1);
        assert_eq!(current_dest.content, source.content);
        assert_eq!(provider.calls(), calls_before_transfer + 1);

        // Retry the exact same HTTP request and key before any destination edit: zero new inference or writes.
        let first_retry_response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            post_json(&app, BRAINDUMP_TRANSFER_PATH, token, payload.clone()),
        )
        .await
        .expect("same-key transfer retry completes within the test bound");
        assert_no_store(&first_retry_response);
        assert_eq!(first_retry_response.status(), axum::http::StatusCode::OK);
        let first_replay = json_body(first_retry_response).await;
        assert_eq!(first_replay["replayed"], Value::Bool(true));
        assert_eq!(first_replay["source_deleted_at_commit"], Value::Bool(true));
        assert_eq!(first_replay["memory"]["id"], destination_id);
        assert_eq!(first_replay["memory"]["revision"], 1);
        assert_eq!(first_replay["memory"]["content"], source.content);
        assert_eq!(provider.calls(), calls_before_transfer + 1);
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (2, 1, 1, 3, 3)
        );

        // Subsequent destination edit advances current detail (revision 2), while historical replay stays revision 1.
        memory
            .store()
            .update_record(
                &auth,
                &destination_id,
                "archive",
                1,
                crate::store::UpdatePatch {
                    content: Some("edited after response loss".to_owned()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("edit destination after lost-response commit");
        let calls_after_edit = provider.calls();
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (2, 1, 1, 4, 4)
        );

        let second_retry_response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            post_json(&app, BRAINDUMP_TRANSFER_PATH, token, payload),
        )
        .await
        .expect("same-key transfer retry after destination edit completes within the test bound");
        assert_no_store(&second_retry_response);
        assert_eq!(second_retry_response.status(), axum::http::StatusCode::OK);
        let second_replay = json_body(second_retry_response).await;
        assert_eq!(second_replay["replayed"], Value::Bool(true));
        assert_eq!(second_replay["source_deleted_at_commit"], Value::Bool(true));
        assert_eq!(second_replay["memory"]["id"], destination_id);
        assert_eq!(second_replay["memory"]["revision"], 1);
        assert_eq!(second_replay["memory"]["content"], source.content);
        assert_eq!(provider.calls(), calls_after_edit);
        assert_eq!(
            braindump_api_transfer_snapshot(&memory, "owner-1"),
            (2, 1, 1, 4, 4)
        );

        // Current destination detail is fetched separately via POST /_internal/braindump/get.
        let get_response = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            post_json(
                &app,
                "/_internal/braindump/get",
                token,
                serde_json::json!({"memory_id": destination_id, "namespace": "archive"}),
            ),
        )
        .await
        .expect("private current-destination read completes within the test bound");
        assert_no_store(&get_response);
        assert_eq!(get_response.status(), axum::http::StatusCode::OK);
        let current_detail = json_body(get_response).await;
        assert_eq!(current_detail["memory"]["id"], destination_id);
        assert_eq!(current_detail["memory"]["revision"], 2);
        assert_eq!(
            current_detail["memory"]["content"],
            "edited after response loss"
        );
    }
}
