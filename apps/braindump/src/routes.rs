#![allow(clippy::result_large_err)]

use std::net::SocketAddr;
use std::sync::Arc;

use axum::body::{Body, Bytes, to_bytes};
use axum::extract::{ConnectInfo, Request, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Redirect, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::de::DeserializeOwned;
use serde_json::json;

use crate::auth::{
    LoginRateLimiter, SESSION_COOKIE_NAME, SessionStore, ValidatedSession, clear_session_cookie,
    csrf_token_matches,
};
use crate::config::{CompanionConfig, MAX_PRIVATE_BODY_BYTES, exact_public_origin};
use crate::upstream::{
    CatalogInput, CatalogUpdateInput, GetInput, MutationKind, SearchInput, TransferInput,
    UpstreamClient, UpstreamError,
};

const LOGIN_PATH: &str = "/braindump/api/login";
const SESSION_PATH: &str = "/braindump/api/session";
const LOGOUT_PATH: &str = "/braindump/api/logout";
pub const CSP: &str = "default-src 'none'; script-src 'self'; style-src 'self'; font-src 'self'; img-src 'self'; connect-src 'self'; base-uri 'none'; form-action 'self'; frame-ancestors 'none'";
const INDEX_HTML: &str = include_str!("../static/index.html");
const APP_CSS: &str = include_str!("../static/css/app.css");
const APP_JS: &str = include_str!("../static/js/app.mjs");
const STATE_JS: &str = include_str!("../static/js/state.mjs");
const INTER_FONT: &[u8] = include_bytes!("../static/fonts/Inter.woff2");
const ICONS_SVG: &str = include_str!("../static/icons.svg");
const LICENSES_MD: &str = include_str!("../static/LICENSES.md");

#[derive(Clone)]
pub struct AppState {
    pub config: CompanionConfig,
    pub sessions: Arc<SessionStore>,
    pub login_limiter: Arc<LoginRateLimiter>,
    pub upstream: Arc<UpstreamClient>,
}

impl AppState {
    pub fn new(config: CompanionConfig, upstream: UpstreamClient) -> Self {
        Self {
            config,
            sessions: Arc::new(SessionStore::new()),
            login_limiter: Arc::new(LoginRateLimiter::new()),
            upstream: Arc::new(upstream),
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct LoginInput {
    secret: String,
}

pub fn build_app(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(health))
        .route("/braindump", get(braindump_redirect))
        .route("/braindump/", get(index_html))
        .route("/braindump/static/css/app.css", get(app_css))
        .route("/braindump/static/js/app.mjs", get(app_js))
        .route("/braindump/static/js/state.mjs", get(state_js))
        .route("/braindump/static/fonts/Inter.woff2", get(inter_font))
        .route("/braindump/static/icons.svg", get(icons_svg))
        .route("/braindump/static/LICENSES.md", get(licenses_md))
        .route(LOGIN_PATH, post(login))
        .route(SESSION_PATH, get(session_status))
        .route(LOGOUT_PATH, post(logout))
        .route("/braindump/api/namespaces", get(namespaces))
        .route("/braindump/api/replication", get(replication_log))
        .route("/braindump/api/catalog", post(catalog))
        .route("/braindump/api/get", post(get_memory))
        .route("/braindump/api/update", post(update))
        .route("/braindump/api/search", post(search))
        .route("/braindump/api/transfer", post(transfer))
        .fallback(not_found)
        .layer(middleware::from_fn(security_headers))
        .with_state(state)
}

async fn security_headers(request: Request, next: Next) -> Response {
    let mut response = next.run(request).await;
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        "x-content-type-options",
        HeaderValue::from_static("nosniff"),
    );
    headers.insert("x-frame-options", HeaderValue::from_static("DENY"));
    headers.insert("referrer-policy", HeaderValue::from_static("no-referrer"));
    headers.insert("content-security-policy", HeaderValue::from_static(CSP));
    response
}

async fn health() -> Response {
    Json(json!({"status":"ok"})).into_response()
}

async fn braindump_redirect() -> Response {
    Redirect::permanent("/braindump/").into_response()
}

fn static_asset(content_type: &'static str, body: Body) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = StatusCode::OK;
    response
        .headers_mut()
        .insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    response
}

async fn index_html() -> Response {
    static_asset("text/html; charset=utf-8", Body::from(INDEX_HTML))
}

async fn app_css() -> Response {
    static_asset("text/css; charset=utf-8", Body::from(APP_CSS))
}

async fn app_js() -> Response {
    static_asset("text/javascript; charset=utf-8", Body::from(APP_JS))
}

async fn state_js() -> Response {
    static_asset("text/javascript; charset=utf-8", Body::from(STATE_JS))
}

async fn inter_font() -> Response {
    static_asset("font/woff2", Body::from(INTER_FONT.to_vec()))
}

async fn icons_svg() -> Response {
    static_asset("image/svg+xml; charset=utf-8", Body::from(ICONS_SVG))
}

async fn licenses_md() -> Response {
    static_asset("text/markdown; charset=utf-8", Body::from(LICENSES_MD))
}

async fn not_found() -> Response {
    error(StatusCode::NOT_FOUND, "not_found", "not found")
}

fn error(status: StatusCode, code: &'static str, message: &'static str) -> Response {
    (
        status,
        Json(json!({"error":{"code":code,"message":message}})),
    )
        .into_response()
}

fn origin_error() -> Response {
    error(
        StatusCode::FORBIDDEN,
        "forbidden",
        "origin validation failed",
    )
}

fn unauthorized() -> Response {
    error(
        StatusCode::UNAUTHORIZED,
        "unauthorized",
        "authentication required",
    )
}

fn csrf_error() -> Response {
    error(
        StatusCode::FORBIDDEN,
        "csrf_invalid",
        "CSRF token validation failed",
    )
}

fn payload_too_large() -> Response {
    error(
        StatusCode::PAYLOAD_TOO_LARGE,
        "payload_too_large",
        "request body exceeds 64 KiB",
    )
}

fn rate_limited() -> Response {
    error(
        StatusCode::TOO_MANY_REQUESTS,
        "rate_limited",
        "too many login attempts",
    )
}

fn bad_json() -> Response {
    error(
        StatusCode::BAD_REQUEST,
        "invalid_argument",
        "invalid JSON request",
    )
}

fn unsupported_media() -> Response {
    error(
        StatusCode::UNSUPPORTED_MEDIA_TYPE,
        "invalid_argument",
        "application/json is required",
    )
}

fn upstream_unavailable() -> Response {
    error(
        StatusCode::BAD_GATEWAY,
        "upstream_unavailable",
        "request could not be completed",
    )
}

fn one_header<'a>(headers: &'a HeaderMap, name: &'static str) -> Option<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    if values.next().is_some() {
        return None;
    }
    Some(value)
}

fn valid_origin(headers: &HeaderMap, config: &CompanionConfig) -> bool {
    one_header(headers, "origin")
        .is_some_and(|origin| exact_public_origin(&config.public_origin, origin))
}

fn optional_get_origin(headers: &HeaderMap, config: &CompanionConfig) -> bool {
    let mut values = headers.get_all("origin").iter();
    match values.next() {
        None => true,
        Some(value) => {
            values.next().is_none()
                && value
                    .to_str()
                    .ok()
                    .is_some_and(|origin| exact_public_origin(&config.public_origin, origin))
        }
    }
}

fn json_content_type(headers: &HeaderMap) -> bool {
    let Some(value) = one_header(headers, "content-type") else {
        return false;
    };
    let mut parts = value.split(';');
    if !parts
        .next()
        .is_some_and(|part| part.trim().eq_ignore_ascii_case("application/json"))
    {
        return false;
    }
    parts.all(|part| part.trim().eq_ignore_ascii_case("charset=utf-8"))
}

fn session_id_from_cookie(headers: &HeaderMap) -> Option<String> {
    let mut found: Option<String> = None;
    for value in headers.get_all("cookie").iter() {
        let raw = value.to_str().ok()?;
        for part in raw.split(';') {
            let Some((name, value)) = part.trim().split_once('=') else {
                continue;
            };
            if name.trim() == SESSION_COOKIE_NAME {
                if found.is_some() || value.trim().is_empty() {
                    return None;
                }
                found = Some(value.trim().to_owned());
            }
        }
    }
    found
}

fn current_session(
    headers: &HeaderMap,
    state: &AppState,
) -> Result<(String, ValidatedSession), Response> {
    let id = session_id_from_cookie(headers).ok_or_else(unauthorized)?;
    let session = state
        .sessions
        .validate_session(&id)
        .ok_or_else(unauthorized)?;
    Ok((id, session))
}

fn valid_csrf(headers: &HeaderMap, session: &ValidatedSession) -> bool {
    one_header(headers, "x-csrf-token")
        .is_some_and(|value| csrf_token_matches(&session.csrf_token, value))
}

fn decode_body<T: DeserializeOwned>(bytes: &Bytes) -> Result<T, Response> {
    serde_json::from_slice(bytes).map_err(|_| bad_json())
}

async fn limited_body(body: Body) -> Result<Bytes, Response> {
    to_bytes(body, MAX_PRIVATE_BODY_BYTES)
        .await
        .map_err(|_| payload_too_large())
}

async fn login(State(state): State<AppState>, request: Request) -> Response {
    if !valid_origin(request.headers(), &state.config) {
        return origin_error();
    }
    if !json_content_type(request.headers()) {
        return unsupported_media();
    }
    let peer_ip = request
        .extensions()
        .get::<ConnectInfo<SocketAddr>>()
        .map(|info| info.0.ip());
    if !state.login_limiter.allow_attempt(peer_ip) {
        return rate_limited();
    }
    let bytes = match limited_body(request.into_body()).await {
        Ok(bytes) => bytes,
        Err(response) => return response,
    };
    let input: LoginInput = match decode_body(&bytes) {
        Ok(input) => input,
        Err(response) => return response,
    };
    if !state.config.login_secret.verify(&input.secret) {
        return error(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "invalid credentials",
        );
    }
    let tokens = match state.sessions.create_session(state.config.cookie_secure) {
        Ok(tokens) => tokens,
        Err(_) => {
            return error(
                StatusCode::SERVICE_UNAVAILABLE,
                "temporarily_unavailable",
                "session unavailable",
            );
        }
    };
    let mut response = Json(json!({
        "authenticated": true,
        "csrf_token": tokens.csrf_token,
    }))
    .into_response();
    match HeaderValue::from_str(&tokens.set_cookie) {
        Ok(cookie) => {
            response.headers_mut().insert(header::SET_COOKIE, cookie);
            response
        }
        Err(_) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "request could not be completed",
        ),
    }
}

async fn session_status(State(state): State<AppState>, request: Request) -> Response {
    if !optional_get_origin(request.headers(), &state.config) {
        return origin_error();
    }
    match current_session(request.headers(), &state) {
        Ok((_, session)) => Json(json!({
            "authenticated": true,
            "csrf_token": session.csrf_token,
        }))
        .into_response(),
        Err(response) => response,
    }
}

async fn authorize_post(
    state: &AppState,
    request: Request,
    require_json: bool,
) -> Result<(Bytes, ValidatedSession), Response> {
    if !valid_origin(request.headers(), &state.config) {
        return Err(origin_error());
    }
    if require_json && !json_content_type(request.headers()) {
        return Err(unsupported_media());
    }
    let (parts, body) = request.into_parts();
    let bytes = limited_body(body).await?;
    let (_, session) = current_session(&parts.headers, state)?;
    if !valid_csrf(&parts.headers, &session) {
        return Err(csrf_error());
    }
    Ok((bytes, session))
}

async fn logout(State(state): State<AppState>, request: Request) -> Response {
    let session_id = match session_id_from_cookie(request.headers()) {
        Some(id) => id,
        None => return unauthorized(),
    };
    let (_bytes, _session) = match authorize_post(&state, request, false).await {
        Ok(value) => value,
        Err(response) => return response,
    };
    if !state.sessions.revoke_session(&session_id) {
        return unauthorized();
    }
    let mut response = Json(json!({"authenticated": false})).into_response();
    match HeaderValue::from_str(&clear_session_cookie(state.config.cookie_secure)) {
        Ok(cookie) => {
            response.headers_mut().insert(header::SET_COOKIE, cookie);
            response
        }
        Err(_) => error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal_error",
            "request could not be completed",
        ),
    }
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct BffGetInput {
    namespace: String,
    memory_id: String,
}

fn nonempty(value: &str) -> bool {
    !value.trim().is_empty()
}

fn invalid_argument(field: &'static str) -> Response {
    (
        StatusCode::BAD_REQUEST,
        Json(json!({
            "error": { "code": "invalid_argument", "message": "invalid request argument", "field": field }
        })),
    )
        .into_response()
}

fn map_upstream_error(error: UpstreamError) -> Response {
    match error {
        UpstreamError::RevisionConflict { current_revision } => (
            StatusCode::CONFLICT,
            Json(json!({"error":{"code":"revision_conflict","message":"memory was modified since it was loaded","details":{"current_revision":current_revision}}})),
        )
            .into_response(),
        UpstreamError::ReplicationConflict => (
            StatusCode::CONFLICT,
            Json(json!({"error":{"code":"replication_conflict","message":"memory has an unresolved replication conflict"}})),
        )
            .into_response(),
        UpstreamError::QuotaExceeded => (
            StatusCode::CONFLICT,
            Json(json!({"error":{"code":"quota_exceeded","message":"memory quota exceeded"}})),
        )
            .into_response(),
        UpstreamError::SemanticUnavailable => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":{"code":"semantic_unavailable","message":"semantic search is currently unavailable"}})),
        )
            .into_response(),
        UpstreamError::InvalidArgument { field } => (
            StatusCode::BAD_REQUEST,
            Json(json!({"error":{"code":"invalid_argument","message":"invalid request argument","field":field}})),
        )
            .into_response(),
        UpstreamError::NotFound => (
            StatusCode::NOT_FOUND,
            Json(json!({"error":{"code":"not_found","message":"requested memory was not found"}})),
        )
            .into_response(),
        UpstreamError::Forbidden | UpstreamError::Unauthorized => (
            StatusCode::FORBIDDEN,
            Json(json!({"error":{"code":"forbidden","message":"operation is not permitted for this namespace"}})),
        )
            .into_response(),
        UpstreamError::RateLimited | UpstreamError::Busy => (
            StatusCode::TOO_MANY_REQUESTS,
            Json(json!({"error":{"code":"rate_limited","message":"too many concurrent requests"}})),
        )
            .into_response(),
        UpstreamError::ReadTimeout => (
            StatusCode::GATEWAY_TIMEOUT,
            Json(json!({"error":{"code":"upstream_timeout","message":"upstream read timed out","details":{"outcome_uncertain":false}}})),
        )
            .into_response(),
        UpstreamError::MutationTimeout {
            operation,
            client_request_id,
        } => {
            let operation = match operation {
                MutationKind::Update => "update",
                MutationKind::Transfer => "transfer",
            };
            (
                StatusCode::GATEWAY_TIMEOUT,
                Json(json!({"error":{"code":"mutation_timeout_uncertain","message":"upstream mutation timed out; commit outcome is uncertain","details":{"outcome_uncertain":true,"operation":operation,"client_request_id":client_request_id}}})),
            )
                .into_response()
        }
        UpstreamError::TemporarilyUnavailable => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":{"code":"temporarily_unavailable","message":"service is temporarily unavailable"}})),
        )
            .into_response(),
        UpstreamError::RedirectRefused { .. }
        | UpstreamError::Transport
        | UpstreamError::InvalidResponse
        | UpstreamError::Rejected { .. }
        | UpstreamError::RequestSerialization
        | UpstreamError::InvalidBaseUrl
        | UpstreamError::InvalidAuthorizationHeader => upstream_unavailable(),
    }
}

async fn namespaces(State(state): State<AppState>, request: Request) -> Response {
    if !optional_get_origin(request.headers(), &state.config) {
        return origin_error();
    }
    if let Err(response) = current_session(request.headers(), &state) {
        return response;
    }
    match state.upstream.namespaces().await {
        Ok(output) => Json(output).into_response(),
        Err(error) => map_upstream_error(error),
    }
}

async fn replication_log(State(state): State<AppState>, request: Request) -> Response {
    if !optional_get_origin(request.headers(), &state.config) {
        return origin_error();
    }
    if let Err(response) = current_session(request.headers(), &state) {
        return response;
    }
    match state.upstream.replication_log().await {
        Ok(output) => Json(output).into_response(),
        Err(error) => map_upstream_error(error),
    }
}

async fn catalog(State(state): State<AppState>, request: Request) -> Response {
    let (bytes, _) = match authorize_post(&state, request, true).await {
        Ok(value) => value,
        Err(response) => return response,
    };
    let input: CatalogInput = match decode_body(&bytes) {
        Ok(input) => input,
        Err(response) => return response,
    };
    match state.upstream.catalog(&input).await {
        Ok(output) => Json(output).into_response(),
        Err(error) => map_upstream_error(error),
    }
}

async fn get_memory(State(state): State<AppState>, request: Request) -> Response {
    let (bytes, _) = match authorize_post(&state, request, true).await {
        Ok(value) => value,
        Err(response) => return response,
    };
    let input: BffGetInput = match decode_body(&bytes) {
        Ok(input) => input,
        Err(response) => return response,
    };
    if !nonempty(&input.namespace) {
        return invalid_argument("namespace");
    }
    if !nonempty(&input.memory_id) {
        return invalid_argument("memory_id");
    }
    let upstream_input = GetInput {
        memory_id: input.memory_id,
        namespace: Some(input.namespace),
    };
    match state.upstream.get(&upstream_input).await {
        Ok(output) => Json(output).into_response(),
        Err(error) => map_upstream_error(error),
    }
}

async fn update(State(state): State<AppState>, request: Request) -> Response {
    let (bytes, _) = match authorize_post(&state, request, true).await {
        Ok(value) => value,
        Err(response) => return response,
    };
    let input: CatalogUpdateInput = match decode_body(&bytes) {
        Ok(input) => input,
        Err(response) => return response,
    };
    match state.upstream.update(&input).await {
        Ok(output) => Json(output).into_response(),
        Err(error) => map_upstream_error(error),
    }
}

async fn search(State(state): State<AppState>, request: Request) -> Response {
    let (bytes, _) = match authorize_post(&state, request, true).await {
        Ok(value) => value,
        Err(response) => return response,
    };
    let input: SearchInput = match decode_body(&bytes) {
        Ok(input) => input,
        Err(response) => return response,
    };
    if !input.namespace.as_deref().is_some_and(nonempty) {
        return invalid_argument("namespace");
    }
    match state.upstream.search(&input).await {
        Ok(output) => Json(output).into_response(),
        Err(error) => map_upstream_error(error),
    }
}

async fn transfer(State(state): State<AppState>, request: Request) -> Response {
    let (bytes, _) = match authorize_post(&state, request, true).await {
        Ok(value) => value,
        Err(response) => return response,
    };
    let input: TransferInput = match decode_body(&bytes) {
        Ok(input) => input,
        Err(response) => return response,
    };
    match state.upstream.transfer(&input).await {
        Ok(output) => Json(output).into_response(),
        Err(error) => map_upstream_error(error),
    }
}

#[cfg(test)]
mod security_tests {
    use super::*;
    use crate::auth::{MAX_CLIENT_ATTEMPTS_PER_WINDOW, SESSION_COOKIE_NAME, SESSION_TTL};
    use crate::config::{CompanionConfig, ConfigInput};
    use axum::body::{Body, to_bytes};
    use axum::http::{Method, Request as HttpRequest};
    use serde_json::Value;
    use std::time::{Duration, Instant};
    use tower::ServiceExt;

    const TEST_SECRET: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
    const ORIGIN: &str = "https://memory.example.test";

    fn test_state() -> AppState {
        let config = CompanionConfig::from_input(ConfigInput {
            bind: None,
            public_origin: Some(ORIGIN.to_owned()),
            dev_insecure_cookie: None,
            login_secret: Some(TEST_SECRET.to_owned()),
            upstream_url: Some("http://127.0.0.1:1".to_owned()),
            upstream_token: Some("synthetic-server-token-value".to_owned()),
            upstream_concurrency: None,
            upstream_timeout: Some("100ms".to_owned()),
        })
        .expect("synthetic companion config");
        let client = UpstreamClient::new(
            config.upstream_base_url.clone(),
            config.upstream_token.clone(),
            config.upstream_concurrency,
            config.upstream_timeout,
        )
        .expect("synthetic upstream client");
        AppState::new(config, client)
    }

    fn app() -> Router {
        build_app(test_state())
    }

    #[allow(clippy::too_many_arguments)]
    async fn send(
        app: &Router,
        method: Method,
        path: &str,
        origin: Option<&str>,
        cookie: Option<&str>,
        csrf: Option<&str>,
        body: Body,
        extra: &[(&str, &str)],
    ) -> Response {
        let mut builder = HttpRequest::builder()
            .method(method)
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(origin) = origin {
            builder = builder.header(header::ORIGIN, origin);
        }
        if let Some(cookie) = cookie {
            builder = builder.header(header::COOKIE, cookie);
        }
        if let Some(csrf) = csrf {
            builder = builder.header("x-csrf-token", csrf);
        }
        for (name, value) in extra {
            builder = builder.header(*name, *value);
        }
        app.clone()
            .oneshot(builder.body(body).expect("build test request"))
            .await
            .expect("route response")
    }

    async fn body_json(response: Response) -> Value {
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("read bounded test response");
        serde_json::from_slice(&bytes).expect("JSON response")
    }

    fn cookie_for(id: &str) -> String {
        format!("{SESSION_COOKIE_NAME}={id}")
    }

    #[tokio::test]
    async fn security_login_enforces_exact_origin_rejects_missing_null_and_foreign_origin_and_sets_scoped_cookie()
     {
        let app = app();
        for origin in [None, Some("null"), Some("https://evil.example.test")] {
            let response = send(
                &app,
                Method::POST,
                LOGIN_PATH,
                origin,
                None,
                None,
                Body::from(format!("{{\"secret\":\"{TEST_SECRET}\"}}")),
                &[],
            )
            .await;
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert_eq!(body_json(response).await["error"]["code"], "forbidden");
        }
        let response = send(
            &app,
            Method::POST,
            LOGIN_PATH,
            Some(ORIGIN),
            None,
            None,
            Body::from(format!("{{\"secret\":\"{TEST_SECRET}\"}}")),
            &[],
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let cookie = response.headers()[header::SET_COOKIE]
            .to_str()
            .expect("set-cookie");
        assert!(cookie.starts_with("braindump_session="));
        assert!(
            cookie.contains("Path=/braindump/; HttpOnly; SameSite=Strict; Max-Age=28800; Secure")
        );
        assert_eq!(body_json(response).await["authenticated"], true);
    }

    #[tokio::test]
    async fn security_authenticated_read_and_write_posts_require_session_exact_origin_and_csrf_token()
     {
        let state = test_state();
        let app = build_app(state.clone());
        let paths = [
            "/braindump/api/catalog",
            "/braindump/api/get",
            "/braindump/api/search",
            "/braindump/api/update",
            "/braindump/api/transfer",
            LOGOUT_PATH,
        ];
        for path in paths {
            let response = send(
                &app,
                Method::POST,
                path,
                Some(ORIGIN),
                None,
                None,
                Body::from("{}"),
                &[],
            )
            .await;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED, "{path}");
        }
        let tokens = state
            .sessions
            .create_session(true)
            .expect("synthetic session");
        let cookie = cookie_for(&tokens.session_id);
        for path in paths {
            let response = send(
                &app,
                Method::POST,
                path,
                Some(ORIGIN),
                Some(&cookie),
                None,
                Body::from("{}"),
                &[],
            )
            .await;
            assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
            assert_eq!(body_json(response).await["error"]["code"], "csrf_invalid");
        }
        let response = send(
            &app,
            Method::POST,
            "/braindump/api/catalog",
            Some("null"),
            Some(&cookie),
            Some(&tokens.csrf_token),
            Body::from("{}"),
            &[],
        )
        .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
        let get = send(
            &app,
            Method::GET,
            SESSION_PATH,
            None,
            Some(&cookie),
            None,
            Body::empty(),
            &[],
        )
        .await;
        assert_eq!(get.status(), StatusCode::OK);
        assert_eq!(body_json(get).await["authenticated"], true);
        let foreign_get = send(
            &app,
            Method::GET,
            SESSION_PATH,
            Some("null"),
            Some(&cookie),
            None,
            Body::empty(),
            &[],
        )
        .await;
        assert_eq!(foreign_get.status(), StatusCode::FORBIDDEN);
    }

    #[tokio::test]
    async fn security_enforces_64kib_actual_body_limit_despite_misleading_content_length() {
        let app = app();
        let builder = HttpRequest::builder()
            .method(Method::POST)
            .uri(LOGIN_PATH)
            .header(header::ORIGIN, ORIGIN)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::CONTENT_LENGTH, "1");
        let body = Body::from(vec![b'x'; MAX_PRIVATE_BODY_BYTES + 1]);
        let response = app
            .clone()
            .oneshot(builder.body(body).expect("oversized request"))
            .await
            .expect("bounded error response");
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        assert_eq!(
            body_json(response).await["error"]["code"],
            "payload_too_large"
        );
    }

    #[tokio::test]
    async fn security_responses_include_no_store_self_only_csp_frame_denial_and_safe_errors() {
        let app = app();
        for (method, path) in [
            (Method::GET, "/healthz"),
            (Method::GET, "/missing"),
            (Method::POST, LOGIN_PATH),
        ] {
            let response = send(
                &app,
                method,
                path,
                if path == LOGIN_PATH {
                    Some(ORIGIN)
                } else {
                    None
                },
                None,
                None,
                Body::from("{}"),
                &[],
            )
            .await;
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert_eq!(response.headers()["x-content-type-options"], "nosniff");
            assert_eq!(response.headers()["x-frame-options"], "DENY");
            assert_eq!(response.headers()["referrer-policy"], "no-referrer");
            assert_eq!(response.headers()["content-security-policy"], CSP);
        }
        let response = send(
            &app,
            Method::GET,
            "/healthz",
            None,
            None,
            None,
            Body::empty(),
            &[],
        )
        .await;
        assert_eq!(body_json(response).await, json!({"status":"ok"}));
    }

    #[tokio::test]
    async fn security_login_rate_limit_cannot_be_bypassed_by_spoofed_or_malformed_proxy_headers() {
        let app = app();
        for index in 0..MAX_CLIENT_ATTEMPTS_PER_WINDOW {
            let spoof = if index % 2 == 0 {
                "192.0.2.10"
            } else {
                "198.51.100.22"
            };
            let response = send(
                &app,
                Method::POST,
                LOGIN_PATH,
                Some(ORIGIN),
                None,
                None,
                Body::from("{\"secret\":\"invalid\"}"),
                &[
                    ("x-forwarded-for", spoof),
                    ("x-real-ip", spoof),
                    ("forwarded", "malformed for=unknown"),
                ],
            )
            .await;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
        let response = send(
            &app,
            Method::POST,
            LOGIN_PATH,
            Some(ORIGIN),
            None,
            None,
            Body::from("{\"secret\":\"invalid\"}"),
            &[("x-forwarded-for", "203.0.113.77")],
        )
        .await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(body_json(response).await["error"]["code"], "rate_limited");
    }

    #[tokio::test]
    async fn security_logout_and_expired_sessions_immediately_block_reads_and_mutations() {
        let state = test_state();
        let app = build_app(state.clone());
        let tokens = state
            .sessions
            .create_session(true)
            .expect("session for logout");
        let cookie = cookie_for(&tokens.session_id);
        let response = send(
            &app,
            Method::POST,
            LOGOUT_PATH,
            Some(ORIGIN),
            Some(&cookie),
            Some(&tokens.csrf_token),
            Body::empty(),
            &[],
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response.headers()[header::SET_COOKIE]
                .to_str()
                .expect("clearing cookie")
                .contains("Max-Age=0")
        );
        let reads = send(
            &app,
            Method::GET,
            "/braindump/api/namespaces",
            None,
            Some(&cookie),
            None,
            Body::empty(),
            &[],
        )
        .await;
        assert_eq!(reads.status(), StatusCode::UNAUTHORIZED);
        let writes = send(
            &app,
            Method::POST,
            "/braindump/api/update",
            Some(ORIGIN),
            Some(&cookie),
            Some(&tokens.csrf_token),
            Body::from("{}"),
            &[],
        )
        .await;
        assert_eq!(writes.status(), StatusCode::UNAUTHORIZED);
        let past = Instant::now() - Duration::from_secs(SESSION_TTL.as_secs() + 1);
        let expired = state
            .sessions
            .create_session_at(past, true)
            .expect("expired synthetic session");
        let response = send(
            &app,
            Method::GET,
            "/braindump/api/namespaces",
            None,
            Some(&cookie_for(&expired.session_id)),
            None,
            Body::empty(),
            &[],
        )
        .await;
        assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    }
}

#[cfg(test)]
mod bff_tests {
    use super::*;
    use crate::auth::SESSION_COOKIE_NAME;
    use crate::config::{CompanionConfig, ConfigInput};
    use crate::upstream::{MutationKind, UpstreamError};
    use axum::body::{Body, to_bytes};
    use axum::extract::State as ExtractState;
    use axum::http::{Method, Request as HttpRequest};
    use http_body_util::BodyExt;
    use serde_json::Value;
    use std::sync::Mutex;
    use tokio::net::TcpListener;
    use tokio::task::JoinHandle;
    use tower::ServiceExt;
    use url::Url;

    const TEST_SECRET: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
    const TEST_ORIGIN: &str = "https://memory.example.test";
    const SERVER_TOKEN: &str = "synthetic-upstream-server-token";

    #[derive(Clone, Debug)]
    struct Captured {
        method: String,
        path: String,
        authorization: Option<String>,
        cookie: Option<String>,
        body: Value,
    }

    #[derive(Clone)]
    struct MockState {
        requests: Arc<Mutex<Vec<Captured>>>,
    }

    fn memory_json() -> Value {
        json!({
            "id": "memory-1",
            "namespace": "personal",
            "content": "synthetic memory",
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

    async fn mock(
        State(state): ExtractState<MockState>,
        request: HttpRequest<Body>,
    ) -> Response<Body> {
        let (parts, body) = request.into_parts();
        let bytes = body
            .collect()
            .await
            .map(|body| body.to_bytes())
            .unwrap_or_default();
        let request_body = if bytes.is_empty() {
            Value::Null
        } else {
            serde_json::from_slice(&bytes).unwrap_or(Value::Null)
        };
        let captured = Captured {
            method: parts.method.to_string(),
            path: parts.uri.path().to_owned(),
            authorization: parts
                .headers
                .get(header::AUTHORIZATION)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned),
            cookie: parts
                .headers
                .get(header::COOKIE)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned),
            body: request_body,
        };
        if let Ok(mut requests) = state.requests.lock() {
            requests.push(captured.clone());
        }
        let memory = memory_json();
        let response_body = match captured.path.as_str() {
            "/_internal/braindump/namespaces" => {
                json!({"namespaces":[{"name":"personal","active_count":1,"conflict_count":0}]})
            }
            "/_internal/braindump/replication" => json!({
                "replica_id":"cloud-a","peer_replica_id":"local-a",
                "last_successful_sync_at":"2026-11-30T13:32:00.000Z",
                "sent_last_24h":5,"received_last_24h":18,"unresolved_conflicts":0,
                "runs":[{
                    "started_at":"2026-11-30T13:32:00.000Z",
                    "finished_at":"2026-11-30T13:32:00.000Z",
                    "peer_replica_id":"local-a","role":"responder","outcome":"completed",
                    "sent_count":5,"received_count":18,"conflict_count":0,
                    "error_kind":null,"repeat_count":1
                }]
            }),
            "/_internal/braindump/catalog" => {
                json!({"items":[],"next_cursor":null,"total_count":0})
            }
            "/_internal/braindump/get" => {
                json!({"memory":memory,"has_unresolved_conflict":false})
            }
            "/_internal/braindump/update" => {
                json!({"memory":memory,"updated":true,"has_unresolved_conflict":false})
            }
            "/_internal/braindump/search" => {
                json!({"results":[],"next_cursor":null,"search_mode":"hybrid","degraded_reason":null})
            }
            "/_internal/braindump/transfer" => {
                json!({"operation":"copy","source_memory_id":"memory-1","source_namespace":"personal","destination_namespace":"archive","memory":memory,"source_deleted_at_commit":false,"replayed":false})
            }
            _ => json!({"error":{"code":"not_found","message":"ignored by wrapper"}}),
        };
        let mut response = Response::new(Body::from(response_body.to_string()));
        *response.status_mut() = StatusCode::OK;
        response.headers_mut().insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        response
    }

    async fn start_mock() -> (Url, JoinHandle<()>, Arc<Mutex<Vec<Captured>>>) {
        let listener = TcpListener::bind(SocketAddr::from(([127, 0, 0, 1], 0)))
            .await
            .expect("bind W05 mock");
        let address = listener.local_addr().expect("mock address");
        let requests = Arc::new(Mutex::new(Vec::new()));
        let router = Router::new().fallback(mock).with_state(MockState {
            requests: requests.clone(),
        });
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, router).await;
        });
        (
            Url::parse(&format!("http://{address}/")).expect("mock URL"),
            task,
            requests,
        )
    }

    fn app_for(base_url: Url) -> (AppState, Router) {
        let config = CompanionConfig::from_input(ConfigInput {
            bind: None,
            public_origin: Some(TEST_ORIGIN.to_owned()),
            dev_insecure_cookie: None,
            login_secret: Some(TEST_SECRET.to_owned()),
            upstream_url: Some(base_url.to_string()),
            upstream_token: Some(SERVER_TOKEN.to_owned()),
            upstream_concurrency: None,
            upstream_timeout: Some("2s".to_owned()),
        })
        .expect("W05 test config");
        let upstream = UpstreamClient::new(
            config.upstream_base_url.clone(),
            config.upstream_token.clone(),
            config.upstream_concurrency,
            config.upstream_timeout,
        )
        .expect("W05 client");
        let state = AppState::new(config, upstream);
        let app = build_app(state.clone());
        (state, app)
    }

    fn cookie(id: &str) -> String {
        format!("{SESSION_COOKIE_NAME}={id}")
    }

    async fn send(
        app: &Router,
        method: Method,
        path: &str,
        cookie: Option<&str>,
        csrf: Option<&str>,
        body: Value,
    ) -> Response {
        let mut request = HttpRequest::builder()
            .method(method)
            .uri(path)
            .header(header::ORIGIN, TEST_ORIGIN)
            .header(header::CONTENT_TYPE, "application/json");
        if let Some(cookie) = cookie {
            request = request.header(header::COOKIE, cookie);
        }
        if let Some(csrf) = csrf {
            request = request.header("x-csrf-token", csrf);
        }
        request = request.header(header::AUTHORIZATION, "Bearer browser-must-not-forward");
        app.clone()
            .oneshot(
                request
                    .body(Body::from(body.to_string()))
                    .expect("BFF request"),
            )
            .await
            .expect("BFF response")
    }

    async fn response_json(response: Response) -> Value {
        let bytes = to_bytes(response.into_body(), usize::MAX)
            .await
            .expect("collect response");
        serde_json::from_slice(&bytes).expect("decode JSON response")
    }

    #[tokio::test]
    async fn bff_replication_log_needs_a_session_and_reads_upstream_with_the_server_bearer() {
        let (base_url, server, requests) = start_mock().await;
        let (state, app) = app_for(base_url);
        let anonymous = send(
            &app,
            Method::GET,
            "/braindump/api/replication",
            None,
            None,
            json!({}),
        )
        .await;
        assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);
        assert!(requests.lock().expect("captured requests").is_empty());

        let tokens = state
            .sessions
            .create_session(true)
            .expect("synthetic session");
        let response = send(
            &app,
            Method::GET,
            "/braindump/api/replication",
            Some(&cookie(&tokens.session_id)),
            None,
            json!({}),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = response_json(response).await;
        assert_eq!(body["peer_replica_id"], "local-a");
        assert_eq!(body["runs"][0]["received_count"], 18);

        let captured = requests.lock().expect("captured requests").clone();
        assert_eq!(captured.len(), 1);
        assert_eq!(captured[0].method, "GET");
        assert_eq!(captured[0].path, "/_internal/braindump/replication");
        assert_eq!(
            captured[0].authorization.as_deref(),
            Some("Bearer synthetic-upstream-server-token")
        );
        assert!(captured[0].cookie.is_none());
        server.abort();
    }

    #[tokio::test]
    async fn bff_routes_forward_all_six_typed_contracts_and_never_forward_browser_cookies_or_bearer()
     {
        let (base_url, server, requests) = start_mock().await;
        let (state, app) = app_for(base_url);
        let tokens = state
            .sessions
            .create_session(true)
            .expect("synthetic session");
        let cookie = cookie(&tokens.session_id);
        let calls = [
            (Method::GET, "/braindump/api/namespaces", json!({})),
            (
                Method::POST,
                "/braindump/api/catalog",
                json!({"namespace":"personal","limit":10}),
            ),
            (
                Method::POST,
                "/braindump/api/get",
                json!({"namespace":"personal","memory_id":"memory-1"}),
            ),
            (
                Method::POST,
                "/braindump/api/update",
                json!({"namespace":"personal","patch":{"memory_id":"memory-1","expected_revision":3}}),
            ),
            (
                Method::POST,
                "/braindump/api/search",
                json!({"namespace":"personal","query":"example"}),
            ),
            (
                Method::POST,
                "/braindump/api/transfer",
                json!({"memory_id":"memory-1","source_namespace":"personal","destination_namespace":"archive","expected_revision":3,"operation":"copy","client_request_id":"bff-request-1"}),
            ),
        ];
        for (method, path, body) in calls {
            let response = send(
                &app,
                method,
                path,
                Some(&cookie),
                Some(&tokens.csrf_token),
                body,
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            let _ = response_json(response).await;
        }
        let captured = requests.lock().expect("captured requests").clone();
        assert_eq!(captured.len(), 6);
        let expected = [
            ("GET", "/_internal/braindump/namespaces"),
            ("POST", "/_internal/braindump/catalog"),
            ("POST", "/_internal/braindump/get"),
            ("POST", "/_internal/braindump/update"),
            ("POST", "/_internal/braindump/search"),
            ("POST", "/_internal/braindump/transfer"),
        ];
        for (request, (method, path)) in captured.iter().zip(expected) {
            assert_eq!(request.method, method);
            assert_eq!(request.path, path);
            assert_eq!(
                request.authorization.as_deref(),
                Some("Bearer synthetic-upstream-server-token")
            );
            assert!(
                request.cookie.is_none(),
                "browser cookie must never reach upstream"
            );
            assert!(
                !request
                    .authorization
                    .as_deref()
                    .unwrap_or_default()
                    .contains("browser-must-not-forward")
            );
        }
        assert_eq!(captured[2].body["namespace"], "personal");
        assert_eq!(captured[2].body["memory_id"], "memory-1");
        assert_eq!(captured[4].body["namespace"], "personal");
        server.abort();
    }

    #[tokio::test]
    async fn bff_update_preserves_three_state_patch_omitted_null_clear_and_set_end_to_end() {
        let (base_url, server, requests) = start_mock().await;
        let (state, app) = app_for(base_url);
        let tokens = state.sessions.create_session(true).expect("session");
        let cookie = cookie(&tokens.session_id);
        for patch in [
            json!({"memory_id":"memory-1","expected_revision":3}),
            json!({"memory_id":"memory-1","expected_revision":3,"title":null,"expires_at":null}),
            json!({"memory_id":"memory-1","expected_revision":3,"title":"Set title","expires_at":"2027-01-01T00:00:00Z"}),
        ] {
            let response = send(
                &app,
                Method::POST,
                "/braindump/api/update",
                Some(&cookie),
                Some(&tokens.csrf_token),
                json!({"namespace":"personal","patch":patch}),
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
        }
        let captured = requests.lock().expect("captured update requests").clone();
        assert_eq!(captured.len(), 3);
        assert!(captured[0].body["patch"].get("title").is_none());
        assert!(captured[0].body["patch"].get("expires_at").is_none());
        assert_eq!(captured[1].body["patch"]["title"], Value::Null);
        assert_eq!(captured[1].body["patch"]["expires_at"], Value::Null);
        assert_eq!(captured[2].body["patch"]["title"], "Set title");
        assert_eq!(
            captured[2].body["patch"]["expires_at"],
            "2027-01-01T00:00:00Z"
        );
        server.abort();
    }

    #[tokio::test]
    async fn bff_rejects_upstream_override_fields_and_unscoped_get_or_search() {
        let (base_url, server, requests) = start_mock().await;
        let (state, app) = app_for(base_url);
        let tokens = state.sessions.create_session(true).expect("session");
        let cookie = cookie(&tokens.session_id);
        let invalid = [
            (
                "/braindump/api/catalog",
                json!({"namespace":"personal","upstream_url":"http://evil"}),
            ),
            (
                "/braindump/api/catalog",
                json!({"namespace":"personal","token":"bad"}),
            ),
            (
                "/braindump/api/catalog",
                json!({"namespace":"personal","owner_id":"other-owner"}),
            ),
            ("/braindump/api/get", json!({"memory_id":"memory-1"})),
            (
                "/braindump/api/get",
                json!({"namespace":" ","memory_id":"memory-1"}),
            ),
            ("/braindump/api/search", json!({"query":"example"})),
            (
                "/braindump/api/search",
                json!({"namespace":" ","query":"example"}),
            ),
        ];
        for (path, body) in invalid {
            let response = send(
                &app,
                Method::POST,
                path,
                Some(&cookie),
                Some(&tokens.csrf_token),
                body,
            )
            .await;
            assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{path}");
            assert_eq!(
                response_json(response).await["error"]["code"],
                "invalid_argument"
            );
        }
        assert!(requests.lock().expect("captured requests").is_empty());
        server.abort();
    }

    #[tokio::test]
    async fn bff_preserves_revision_conflict_replication_conflict_quota_and_semantic_unavailable_semantics()
     {
        let cases = [
            (
                UpstreamError::RevisionConflict {
                    current_revision: Some(9),
                },
                StatusCode::CONFLICT,
                "revision_conflict",
            ),
            (
                UpstreamError::ReplicationConflict,
                StatusCode::CONFLICT,
                "replication_conflict",
            ),
            (
                UpstreamError::QuotaExceeded,
                StatusCode::CONFLICT,
                "quota_exceeded",
            ),
            (
                UpstreamError::SemanticUnavailable,
                StatusCode::SERVICE_UNAVAILABLE,
                "semantic_unavailable",
            ),
            (
                UpstreamError::InvalidArgument {
                    field: Some("namespace".to_owned()),
                },
                StatusCode::BAD_REQUEST,
                "invalid_argument",
            ),
            (UpstreamError::NotFound, StatusCode::NOT_FOUND, "not_found"),
            (UpstreamError::Forbidden, StatusCode::FORBIDDEN, "forbidden"),
        ];
        for (error, status, code) in cases {
            let response = map_upstream_error(error);
            assert_eq!(response.status(), status);
            let body = response_json(response).await;
            assert_eq!(body["error"]["code"], code);
            assert!(!body.to_string().contains("synthetic-upstream-server-token"));
        }
        let conflict = map_upstream_error(UpstreamError::RevisionConflict {
            current_revision: Some(9),
        });
        assert_eq!(
            response_json(conflict).await["error"]["details"]["current_revision"],
            9
        );
    }

    #[tokio::test]
    async fn bff_distinguishes_mutation_timeout_uncertainty_with_retained_transfer_request_id_from_read_timeout()
     {
        let read = map_upstream_error(UpstreamError::ReadTimeout);
        assert_eq!(read.status(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(
            response_json(read).await["error"]["details"]["outcome_uncertain"],
            false
        );
        let mutation = map_upstream_error(UpstreamError::MutationTimeout {
            operation: MutationKind::Transfer,
            client_request_id: Some("client-request-42".to_owned()),
        });
        assert_eq!(mutation.status(), StatusCode::GATEWAY_TIMEOUT);
        let body = response_json(mutation).await;
        assert_eq!(body["error"]["code"], "mutation_timeout_uncertain");
        assert_eq!(body["error"]["details"]["outcome_uncertain"], true);
        assert_eq!(body["error"]["details"]["operation"], "transfer");
        assert_eq!(
            body["error"]["details"]["client_request_id"],
            "client-request-42"
        );
        let update = map_upstream_error(UpstreamError::MutationTimeout {
            operation: MutationKind::Update,
            client_request_id: None,
        });
        assert_eq!(
            response_json(update).await["error"]["details"]["operation"],
            "update"
        );
    }
}

#[cfg(test)]
mod template_tests {
    use super::*;
    use crate::auth::{LoginRateLimiter, SessionStore};
    use crate::config::{CompanionConfig, ConfigInput};
    use axum::body::{Body, to_bytes};
    use axum::http::{Method, Request as HttpRequest};
    use std::sync::Arc;
    use tower::ServiceExt;

    fn template_app() -> Router {
        let config = CompanionConfig::from_input(ConfigInput {
            bind: None,
            public_origin: Some("https://memory.example.test".to_owned()),
            dev_insecure_cookie: None,
            login_secret: Some(
                "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff".to_owned(),
            ),
            upstream_url: Some("http://127.0.0.1:1".to_owned()),
            upstream_token: Some("synthetic-upstream-token-value".to_owned()),
            upstream_concurrency: None,
            upstream_timeout: Some("100ms".to_owned()),
        })
        .expect("template test config");
        let upstream = UpstreamClient::new(
            config.upstream_base_url.clone(),
            config.upstream_token.clone(),
            config.upstream_concurrency,
            config.upstream_timeout,
        )
        .expect("template upstream client");
        build_app(AppState {
            config,
            sessions: Arc::new(SessionStore::new()),
            login_limiter: Arc::new(LoginRateLimiter::new()),
            upstream: Arc::new(upstream),
        })
    }

    async fn get_asset(app: &Router, path: &str) -> Response {
        app.clone()
            .oneshot(
                HttpRequest::builder()
                    .method(Method::GET)
                    .uri(path)
                    .body(Body::empty())
                    .expect("asset request"),
            )
            .await
            .expect("asset response")
    }

    async fn response_bytes(response: Response) -> axum::body::Bytes {
        to_bytes(response.into_body(), 2 * 1024 * 1024)
            .await
            .expect("bounded asset body")
    }

    #[tokio::test]
    async fn template_serves_index_css_fonts_icons_and_licenses_with_self_only_csp_and_no_cdn() {
        let app = template_app();
        let redirect = get_asset(&app, "/braindump").await;
        assert_eq!(redirect.status(), StatusCode::PERMANENT_REDIRECT);
        assert_eq!(redirect.headers()[header::LOCATION], "/braindump/");
        for (path, content_type) in [
            ("/braindump/", "text/html; charset=utf-8"),
            ("/braindump/static/css/app.css", "text/css; charset=utf-8"),
            (
                "/braindump/static/js/app.mjs",
                "text/javascript; charset=utf-8",
            ),
            (
                "/braindump/static/js/state.mjs",
                "text/javascript; charset=utf-8",
            ),
            ("/braindump/static/fonts/Inter.woff2", "font/woff2"),
            (
                "/braindump/static/icons.svg",
                "image/svg+xml; charset=utf-8",
            ),
            (
                "/braindump/static/LICENSES.md",
                "text/markdown; charset=utf-8",
            ),
        ] {
            let response = get_asset(&app, path).await;
            assert_eq!(response.status(), StatusCode::OK, "{path}");
            assert_eq!(
                response.headers()[header::CONTENT_TYPE],
                content_type,
                "{path}"
            );
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert_eq!(response.headers()["x-content-type-options"], "nosniff");
            assert_eq!(response.headers()["x-frame-options"], "DENY");
            assert_eq!(response.headers()["referrer-policy"], "no-referrer");
            assert!(
                response.headers()["content-security-policy"]
                    .to_str()
                    .expect("CSP")
                    .contains("default-src 'none'")
            );
            assert!(!response_bytes(response).await.is_empty(), "{path}");
        }
        assert!(INDEX_HTML.contains("/braindump/static/css/app.css"));
        assert!(INDEX_HTML.contains("/braindump/static/js/app.mjs"));
        assert!(!INDEX_HTML.contains("https://"));
        assert!(!APP_CSS.contains("https://"));
        assert!(!INDEX_HTML.contains("style=\""));
        assert!(!INDEX_HTML.contains("<script>"));
    }

    #[test]
    fn template_contains_labeled_three_pane_controls_dialogs_and_escaped_text_containers() {
        for required in [
            "id=\"login-view\"",
            "id=\"login-form\"",
            "for=\"login-secret-input\"",
            "role=\"alert\"",
            "id=\"workspace-view\"",
            "id=\"sidebar-pane\"",
            "id=\"list-pane\"",
            "id=\"editor-pane\"",
            "id=\"namespace-list\"",
            "id=\"namespace-item-template\"",
            "data-active-count",
            "data-conflict-count",
            "id=\"filter-kinds\"",
            "id=\"filter-tags-input\"",
            "id=\"active-tag-filters\"",
            "id=\"search-form\"",
            "id=\"search-mode-select\"",
            "id=\"search-feedback-banner\"",
            "id=\"memory-list\"",
            "id=\"memory-item-template\"",
            "id=\"pagination-prev\"",
            "id=\"pagination-next\"",
            "id=\"total-count-label\"",
            "id=\"editor-form\"",
            "for=\"editor-title-input\"",
            "for=\"editor-content-input\"",
            "for=\"editor-kind-select\"",
            "for=\"editor-confidence-input\"",
            "for=\"editor-tag-input\"",
            "for=\"editor-importance-input\"",
            "for=\"editor-expires-input\"",
            "id=\"editor-title-clear\"",
            "id=\"editor-expires-clear\"",
            "id=\"editor-metadata\"",
            "id=\"meta-id\"",
            "id=\"meta-conflict-badge\"",
            "id=\"conflict-reload-button\"",
            "id=\"conflict-inspect-button\"",
            "id=\"conflict-cancel-button\"",
            "id=\"save-button\"",
            "id=\"discard-button\"",
            "id=\"duplicate-button\"",
            "id=\"copy-namespace-button\"",
            "id=\"move-namespace-button\"",
            "id=\"dirty-draft-dialog\"",
            "aria-modal=\"true\"",
            "id=\"dirty-save-button\"",
            "id=\"dirty-discard-button\"",
            "id=\"dirty-cancel-button\"",
            "id=\"transfer-dialog\"",
            "id=\"transfer-destination-select\"",
            "id=\"transfer-request-id\"",
            "id=\"transfer-confirm-button\"",
            "id=\"transfer-cancel-button\"",
            "id=\"logout-button\"",
            "href=\"/braindump/static/LICENSES.md\"",
            "aria-live=\"polite\"",
        ] {
            assert!(
                INDEX_HTML.contains(required),
                "missing template control: {required}"
            );
        }
        assert!(!INDEX_HTML.to_ascii_lowercase().contains("innerhtml"));
        assert!(!INDEX_HTML.to_ascii_lowercase().contains("onerror="));
        assert!(!INDEX_HTML.to_ascii_lowercase().contains("onclick="));
    }

    #[test]
    fn template_css_declares_local_inter_cjk_fallbacks_focus_visible_responsive_and_reduced_motion()
    {
        for required in [
            "@font-face",
            "/braindump/static/fonts/Inter.woff2",
            "format(\"woff2\")",
            "-apple-system",
            "PingFang SC",
            "Noto Sans CJK JP",
            "Noto Sans CJK SC",
            "Yu Gothic",
            "Meiryo",
            "--bg-paper: #f7f4ee",
            "--bg-panel: #fdfbf7",
            "--ink-primary: #1c1b18",
            "--accent-teal: #1d6b63",
            "--warn-amber: #9a5b13",
            "--danger-crimson: #9e2a2b",
            "grid-template-columns: 260px minmax(300px, 380px) minmax(420px, 1fr)",
            "@media (max-width: 1024px)",
            "@media (max-width: 720px)",
            ":focus-visible",
            "outline: 2px solid var(--accent-teal)",
            "@media (prefers-reduced-motion: reduce)",
        ] {
            assert!(
                APP_CSS.contains(required),
                "missing CSS requirement: {required}"
            );
        }
        assert!(!APP_CSS.contains("https://"));
        assert!(!APP_CSS.contains("style=\""));
    }
}
