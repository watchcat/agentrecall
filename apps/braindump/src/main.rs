#![forbid(unsafe_code)]

pub mod auth;
pub mod config;
pub mod routes;
pub mod upstream;

use config::{CompanionConfig, ConfigError};
use std::fmt;
use std::net::SocketAddr;
use tokio::net::TcpListener;
use upstream::UpstreamClient;

#[cfg(test)]
use axum::Router;
#[cfg(test)]
use axum::body::Body;
#[cfg(test)]
use axum::http::{HeaderName, HeaderValue, Response, StatusCode, header};
#[cfg(test)]
use axum::routing::get;

#[cfg(test)]
const HEALTH_BODY: &str = r#"{"status":"ok"}"#;
#[cfg(test)]
const NOT_FOUND_BODY: &str = r#"{"error":"not found"}"#;

#[derive(Clone, Copy)]
enum StartupError {
    InvalidBind,
    InvalidConfiguration,
    UpstreamClientFailed,
    BindFailed,
    ServeFailed,
}

impl fmt::Display for StartupError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let message = match self {
            Self::InvalidBind => "startup failed: invalid BRAINDUMP_BIND",
            Self::InvalidConfiguration => "startup failed: invalid companion configuration",
            Self::UpstreamClientFailed => "startup failed: could not initialize upstream client",
            Self::BindFailed => "startup failed: could not bind listener",
            Self::ServeFailed => "startup failed: server stopped with an error",
        };
        formatter.write_str(message)
    }
}

#[cfg(test)]
fn app() -> Router {
    Router::new()
        .route("/healthz", get(health))
        .fallback(not_found)
}

#[cfg(test)]
fn response(status: StatusCode, body: &'static str) -> Response<Body> {
    let mut response = Response::new(Body::from(body));
    *response.status_mut() = status;
    let headers = response.headers_mut();
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json"),
    );
    headers.insert(
        HeaderName::from_static("x-content-type-options"),
        HeaderValue::from_static("nosniff"),
    );
    response
}

#[cfg(test)]
async fn health() -> Response<Body> {
    response(StatusCode::OK, HEALTH_BODY)
}

#[cfg(test)]
async fn not_found() -> Response<Body> {
    response(StatusCode::NOT_FOUND, NOT_FOUND_BODY)
}

async fn shutdown_signal() {
    // Kubernetes stops PID 1 with SIGTERM; Ctrl-C remains supported for local runs.
    let interrupt = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut stream) => {
                stream.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    tokio::select! {
        () = interrupt => {}
        () = terminate => {}
    }
}

async fn run() -> Result<(), StartupError> {
    let config = CompanionConfig::from_env().map_err(|error| match error {
        ConfigError::Invalid("BRAINDUMP_BIND") => StartupError::InvalidBind,
        _ => StartupError::InvalidConfiguration,
    })?;
    let upstream = UpstreamClient::new(
        config.upstream_base_url.clone(),
        config.upstream_token.clone(),
        config.upstream_concurrency,
        config.upstream_timeout,
    )
    .map_err(|_| StartupError::UpstreamClientFailed)?;
    let state = routes::AppState::new(config.clone(), upstream);
    let listener = TcpListener::bind(config.bind)
        .await
        .map_err(|_| StartupError::BindFailed)?;
    axum::serve(
        listener,
        routes::build_app(state).into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown_signal())
    .await
    .map_err(|_| StartupError::ServeFailed)
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            std::process::ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod scaffold_tests {
    use super::{HEALTH_BODY, NOT_FOUND_BODY, StartupError, app};
    use crate::config::{BindConfigError, parse_bind};
    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use http_body_util::BodyExt;
    use tower::ServiceExt;

    #[tokio::test]
    async fn scaffold_health_shape_status_and_headers_are_content_free() {
        let response = app()
            .oneshot(
                Request::builder()
                    .uri("/healthz")
                    .body(Body::empty())
                    .expect("build health request"),
            )
            .await
            .expect("health route responds");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
        assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
        assert_eq!(response.headers()["x-content-type-options"], "nosniff");
        let body = response
            .into_body()
            .collect()
            .await
            .expect("collect health response")
            .to_bytes();
        assert_eq!(body.as_ref(), HEALTH_BODY.as_bytes());
        assert_eq!(HEALTH_BODY, r#"{"status":"ok"}"#);
    }

    #[tokio::test]
    async fn scaffold_private_routes_are_absent_and_errors_are_generic() {
        let routes = [
            (Method::GET, "/braindump/"),
            (Method::GET, "/_internal/braindump/transfer"),
            (Method::GET, "/braindump/api/namespaces"),
            (Method::POST, "/braindump/api/catalog"),
            (Method::POST, "/braindump/api/get"),
            (Method::POST, "/braindump/api/update"),
            (Method::POST, "/braindump/api/search"),
            (Method::POST, "/braindump/api/transfer"),
        ];

        for (method, path) in routes {
            let response = app()
                .oneshot(
                    Request::builder()
                        .method(method)
                        .uri(path)
                        .body(Body::empty())
                        .expect("build absent-route request"),
                )
                .await
                .expect("fallback responds safely");
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
            assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
            assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
            let body = response
                .into_body()
                .collect()
                .await
                .expect("collect generic error response")
                .to_bytes();
            assert_eq!(body.as_ref(), NOT_FOUND_BODY.as_bytes(), "{path}");
            assert!(!String::from_utf8_lossy(&body).contains("memory"));
        }
    }

    #[test]
    fn scaffold_bind_parser_defaults_to_loopback_and_accepts_explicit_addresses() {
        assert_eq!(
            parse_bind(None).expect("loopback default"),
            "127.0.0.1:3000"
                .parse()
                .expect("valid default socket address"),
        );
        assert_eq!(
            parse_bind(Some("127.0.0.1:43127")).expect("valid explicit loopback address"),
            "127.0.0.1:43127"
                .parse()
                .expect("valid test socket address"),
        );
        assert_eq!(
            parse_bind(Some("[::1]:43127")).expect("valid IPv6 loopback address"),
            "[::1]:43127"
                .parse()
                .expect("valid IPv6 test socket address"),
        );
    }

    #[test]
    fn scaffold_bind_errors_are_typed_and_do_not_echo_configuration() {
        for invalid in [
            "",
            "   ",
            "127.0.0.1",
            ":3000",
            "256.0.0.1:3000",
            "\n127.0.0.1:3000",
        ] {
            assert!(parse_bind(Some(invalid)).is_err());
        }
        let supplied = "user:secret@not-a-socket";
        let error = parse_bind(Some(supplied)).expect_err("invalid bind must be rejected");
        assert_eq!(error, BindConfigError::InvalidSocketAddress);
        let message = error.to_string();
        assert_eq!(message, "BRAINDUMP_BIND must be a valid socket address");
        assert!(!message.contains(supplied));
        assert_eq!(
            StartupError::InvalidBind.to_string(),
            "startup failed: invalid BRAINDUMP_BIND",
        );
    }
}
