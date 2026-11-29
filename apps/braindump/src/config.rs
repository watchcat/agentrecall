use std::env;
use std::fmt;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::time::Duration;

use base64::Engine as _;
use sha2::{Digest, Sha256};
use url::{Host, Url};

const BIND_FIELD: &str = "BRAINDUMP_BIND";
const PUBLIC_ORIGIN_FIELD: &str = "BRAINDUMP_PUBLIC_ORIGIN";
const DEV_INSECURE_COOKIE_FIELD: &str = "BRAINDUMP_DEV_INSECURE_COOKIE";
const LOGIN_SECRET_FIELD: &str = "BRAINDUMP_LOGIN_SECRET";
const UPSTREAM_URL_FIELD: &str = "BRAINDUMP_UPSTREAM_URL";
const UPSTREAM_TOKEN_FIELD: &str = "BRAINDUMP_UPSTREAM_TOKEN";
const UPSTREAM_CONCURRENCY_FIELD: &str = "BRAINDUMP_UPSTREAM_CONCURRENCY";
const UPSTREAM_TIMEOUT_FIELD: &str = "BRAINDUMP_UPSTREAM_TIMEOUT";

#[derive(Clone, Default, PartialEq, Eq)]
pub struct ConfigInput {
    pub bind: Option<String>,
    pub public_origin: Option<String>,
    pub dev_insecure_cookie: Option<String>,
    pub login_secret: Option<String>,
    pub upstream_url: Option<String>,
    pub upstream_token: Option<String>,
    pub upstream_concurrency: Option<String>,
    pub upstream_timeout: Option<String>,
}

#[derive(Clone, PartialEq, Eq)]
pub struct LoginSecret(pub(crate) [u8; 32]);

impl fmt::Debug for LoginSecret {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

impl LoginSecret {
    pub fn from_value(value: &str) -> Result<Self, ConfigError> {
        let invalid = || ConfigError::Invalid(LOGIN_SECRET_FIELD);
        let lower = value.to_ascii_lowercase();
        let placeholders = [
            "changeme",
            "placeholder",
            "your-secret",
            "password",
            "secret",
            "token",
            "admin",
            "braindump",
        ];
        if value.is_empty()
            || value
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
            || placeholders.iter().any(|part| lower.contains(part))
        {
            return Err(invalid());
        }
        let has_strong_hex = decode_hex(value).is_some_and(|bytes| strong_bytes(&bytes));
        let has_strong_base64 = [
            &base64::engine::general_purpose::STANDARD,
            &base64::engine::general_purpose::STANDARD_NO_PAD,
            &base64::engine::general_purpose::URL_SAFE,
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        ]
        .iter()
        .find_map(|engine| engine.decode(value).ok())
        .is_some_and(|bytes| strong_bytes(&bytes));
        if !has_strong_hex && !has_strong_base64 && !strong_raw(value) {
            return Err(invalid());
        }
        Ok(Self(Sha256::digest(value.as_bytes()).into()))
    }
}

#[derive(Clone, PartialEq, Eq)]
pub struct SecretToken(String);

impl SecretToken {
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for SecretToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("[REDACTED]")
    }
}

#[derive(Clone, Debug)]
pub struct CompanionConfig {
    pub bind: SocketAddr,
    pub public_origin: String,
    pub cookie_secure: bool,
    pub login_secret: LoginSecret,
    pub upstream_base_url: Url,
    pub upstream_token: SecretToken,
    pub upstream_concurrency: usize,
    pub upstream_timeout: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigError {
    Missing(&'static str),
    Invalid(&'static str),
}

impl fmt::Display for ConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing(field) => write!(formatter, "{field} is required"),
            Self::Invalid(field) => write!(formatter, "{field} is invalid"),
        }
    }
}

impl std::error::Error for ConfigError {}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BindConfigError {
    InvalidSocketAddress,
}

impl fmt::Display for BindConfigError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidSocketAddress => {
                formatter.write_str("BRAINDUMP_BIND must be a valid socket address")
            }
        }
    }
}

impl std::error::Error for BindConfigError {}

pub const DEFAULT_BIND: SocketAddr =
    SocketAddr::new(std::net::IpAddr::V4(Ipv4Addr::LOCALHOST), 3000);
pub const MAX_PRIVATE_BODY_BYTES: usize = 65_536;

pub fn exact_public_origin(configured: &str, candidate: &str) -> bool {
    configured.as_bytes() == candidate.as_bytes()
}

pub fn parse_bind(raw: Option<&str>) -> Result<SocketAddr, BindConfigError> {
    match raw {
        None => Ok(DEFAULT_BIND),
        Some(value) => value
            .parse::<SocketAddr>()
            .map_err(|_| BindConfigError::InvalidSocketAddress),
    }
}

impl CompanionConfig {
    pub fn from_input(input: ConfigInput) -> Result<Self, ConfigError> {
        let bind =
            parse_bind(input.bind.as_deref()).map_err(|_| ConfigError::Invalid(BIND_FIELD))?;

        let insecure_cookie = match input.dev_insecure_cookie.as_deref() {
            None | Some("false") => false,
            Some("true") => true,
            Some(_) => return Err(ConfigError::Invalid(DEV_INSECURE_COOKIE_FIELD)),
        };
        let public_origin_raw = input
            .public_origin
            .as_deref()
            .ok_or(ConfigError::Missing(PUBLIC_ORIGIN_FIELD))?;
        let public_origin = parse_public_origin(public_origin_raw, insecure_cookie)?;
        let cookie_secure = !(insecure_cookie && is_loopback_origin(&public_origin));

        let login_secret_raw = input
            .login_secret
            .as_deref()
            .ok_or(ConfigError::Missing(LOGIN_SECRET_FIELD))?;
        let login_secret = LoginSecret::from_value(login_secret_raw)?;

        let upstream_url_raw = input
            .upstream_url
            .as_deref()
            .ok_or(ConfigError::Missing(UPSTREAM_URL_FIELD))?;
        let upstream_base_url = parse_upstream_url(upstream_url_raw)?;

        let token = input
            .upstream_token
            .ok_or(ConfigError::Missing(UPSTREAM_TOKEN_FIELD))?;
        validate_token(&token)?;
        let upstream_token = SecretToken(token);

        let upstream_concurrency = match input.upstream_concurrency.as_deref() {
            None => 8,
            Some(value) => {
                let parsed = value
                    .parse::<usize>()
                    .map_err(|_| ConfigError::Invalid(UPSTREAM_CONCURRENCY_FIELD))?;
                if !(1..=64).contains(&parsed) {
                    return Err(ConfigError::Invalid(UPSTREAM_CONCURRENCY_FIELD));
                }
                parsed
            }
        };

        let upstream_timeout = match input.upstream_timeout.as_deref() {
            None => Duration::from_secs(20),
            Some(value) => parse_timeout(value)?,
        };

        Ok(Self {
            bind,
            public_origin,
            cookie_secure,
            login_secret,
            upstream_base_url,
            upstream_token,
            upstream_concurrency,
            upstream_timeout,
        })
    }

    pub fn from_env() -> Result<Self, ConfigError> {
        let input = ConfigInput {
            bind: env_value(BIND_FIELD)?,
            public_origin: env_value(PUBLIC_ORIGIN_FIELD)?,
            dev_insecure_cookie: env_value(DEV_INSECURE_COOKIE_FIELD)?,
            login_secret: env_value(LOGIN_SECRET_FIELD)?,
            upstream_url: env_value(UPSTREAM_URL_FIELD)?,
            upstream_token: env_value(UPSTREAM_TOKEN_FIELD)?,
            upstream_concurrency: env_value(UPSTREAM_CONCURRENCY_FIELD)?,
            upstream_timeout: env_value(UPSTREAM_TIMEOUT_FIELD)?,
        };
        Self::from_input(input)
    }
}

fn env_value(name: &'static str) -> Result<Option<String>, ConfigError> {
    match env::var(name) {
        Ok(value) => Ok(Some(value)),
        Err(env::VarError::NotPresent) => Ok(None),
        Err(env::VarError::NotUnicode(_)) => Err(ConfigError::Invalid(name)),
    }
}

fn has_userinfo(value: &str) -> bool {
    let Some((_, remainder)) = value.split_once("://") else {
        return false;
    };
    let authority = remainder.split(['/', '?', '#']).next().unwrap_or_default();
    authority.contains('@')
}

fn parse_public_origin(value: &str, insecure_cookie: bool) -> Result<String, ConfigError> {
    let field = PUBLIC_ORIGIN_FIELD;
    let mut url = Url::parse(value).map_err(|_| ConfigError::Invalid(field))?;
    let scheme = url.scheme();
    if (scheme != "http" && scheme != "https")
        || url.host().is_none()
        || has_userinfo(value)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (url.path() != "" && url.path() != "/")
    {
        return Err(ConfigError::Invalid(field));
    }
    let is_loopback = match url.host() {
        Some(Host::Ipv4(address)) => address == Ipv4Addr::LOCALHOST,
        Some(Host::Ipv6(address)) => address == Ipv6Addr::LOCALHOST,
        Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        None => false,
    };
    if scheme != "https" && !(insecure_cookie && is_loopback) {
        return Err(ConfigError::Invalid(field));
    }
    url.set_path("");
    Ok(url.as_str().trim_end_matches('/').to_owned())
}

fn is_loopback_origin(origin: &str) -> bool {
    let Ok(url) = Url::parse(origin) else {
        return false;
    };
    match url.host() {
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        Some(Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

fn strong_bytes(bytes: &[u8]) -> bool {
    if bytes.len() < 32 {
        return false;
    }
    let mut seen = [false; 256];
    for byte in bytes {
        seen[*byte as usize] = true;
    }
    seen.into_iter().filter(|present| *present).count() >= 16
}

fn decode_hex(value: &str) -> Option<Vec<u8>> {
    if value.len() < 64 || !value.len().is_multiple_of(2) || !value.is_ascii() {
        return None;
    }
    let mut bytes = Vec::with_capacity(value.len() / 2);
    for pair in value.as_bytes().as_chunks::<2>().0 {
        let digit = |byte: u8| match byte {
            b'0'..=b'9' => Some(byte - b'0'),
            b'a'..=b'f' => Some(byte - b'a' + 10),
            b'A'..=b'F' => Some(byte - b'A' + 10),
            _ => None,
        };
        bytes.push((digit(pair[0])? << 4) | digit(pair[1])?);
    }
    Some(bytes)
}

fn strong_raw(value: &str) -> bool {
    let bytes = value.as_bytes();
    if bytes.len() < 43 || !value.is_ascii() {
        return false;
    }
    let mut seen = [false; 128];
    for byte in bytes {
        if (*byte as usize) < seen.len() {
            seen[*byte as usize] = true;
        }
    }
    if seen.into_iter().filter(|present| *present).count() < 20 {
        return false;
    }
    !(1..bytes.len()).any(|period| {
        bytes.len().is_multiple_of(period)
            && bytes
                .chunks_exact(period)
                .all(|chunk| chunk == &bytes[..period])
    })
}

fn parse_upstream_url(value: &str) -> Result<Url, ConfigError> {
    let field = UPSTREAM_URL_FIELD;
    let mut url = Url::parse(value).map_err(|_| ConfigError::Invalid(field))?;
    if (url.scheme() != "http" && url.scheme() != "https")
        || url.host().is_none()
        || has_userinfo(value)
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || (url.path() != "" && url.path() != "/")
    {
        return Err(ConfigError::Invalid(field));
    }
    url.set_path("");
    Ok(url)
}

fn validate_token(token: &str) -> Result<(), ConfigError> {
    let invalid = token.is_empty()
        || token.len() < 16
        || token
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        || [
            "changeme",
            "placeholder",
            "your-token-here",
            "secret",
            "token",
        ]
        .iter()
        .any(|placeholder| token.eq_ignore_ascii_case(placeholder));
    if invalid {
        return Err(ConfigError::Invalid(UPSTREAM_TOKEN_FIELD));
    }
    Ok(())
}

fn parse_timeout(value: &str) -> Result<Duration, ConfigError> {
    let invalid = || ConfigError::Invalid(UPSTREAM_TIMEOUT_FIELD);
    let (digits, multiplier) = if let Some(digits) = value.strip_suffix("ms") {
        (digits, 1_u64)
    } else if let Some(digits) = value.strip_suffix('s') {
        (digits, 1_000_u64)
    } else {
        return Err(invalid());
    };
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(invalid());
    }
    let amount = digits.parse::<u64>().map_err(|_| invalid())?;
    let millis = amount.checked_mul(multiplier).ok_or_else(invalid)?;
    if !(50..=25_000).contains(&millis) {
        return Err(invalid());
    }
    Ok(Duration::from_millis(millis))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn valid_input() -> ConfigInput {
        ConfigInput {
            bind: None,
            public_origin: Some("https://memory.example.test/".to_owned()),
            dev_insecure_cookie: None,
            login_secret: Some(
                "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff".to_owned(),
            ),
            upstream_url: Some("http://agentrecall:8789".to_owned()),
            upstream_token: Some("a-valid-server-token-value".to_owned()),
            upstream_concurrency: None,
            upstream_timeout: None,
        }
    }

    #[test]
    fn upstream_config_validates_origin_loopback_rule_clusterip_url_and_redacts_secret() {
        let mut input = valid_input();
        input.public_origin = Some("http://127.0.0.1:3000/".to_owned());
        input.dev_insecure_cookie = Some("true".to_owned());
        input.upstream_url = Some("http://agentrecall.namespace.svc:8789/".to_owned());
        input.upstream_token = Some("sensitive-server-token-value".to_owned());
        let config =
            CompanionConfig::from_input(input).expect("valid loopback and ClusterIP config");
        assert_eq!(config.public_origin, "http://127.0.0.1:3000");
        assert_eq!(
            config.upstream_base_url.host_str(),
            Some("agentrecall.namespace.svc")
        );
        assert!(!format!("{config:?}").contains("sensitive-server-token-value"));
        assert!(format!("{:?}", config.upstream_token).contains("[REDACTED]"));

        let mut input = valid_input();
        input.public_origin = Some("http://127.0.0.2:3000".to_owned());
        input.dev_insecure_cookie = Some("true".to_owned());
        assert!(CompanionConfig::from_input(input).is_err());

        let mut input = valid_input();
        input.public_origin = Some("http://example.test".to_owned());
        input.dev_insecure_cookie = Some("true".to_owned());
        assert!(CompanionConfig::from_input(input).is_err());

        let mut input = valid_input();
        input.upstream_url = Some("http://user:password@agentrecall:8789".to_owned());
        assert!(CompanionConfig::from_input(input).is_err());

        let mut input = valid_input();
        input.upstream_url = Some("http://agentrecall:8789/internal".to_owned());
        assert!(CompanionConfig::from_input(input).is_err());

        let mut input = valid_input();
        input.dev_insecure_cookie = Some("TRUE".to_owned());
        let error = CompanionConfig::from_input(input).expect_err("switch is case-sensitive");
        assert!(!error.to_string().contains("TRUE"));
    }

    #[test]
    fn upstream_config_applies_defaults_and_timeout_bounds() {
        let config = CompanionConfig::from_input(valid_input()).expect("valid config");
        assert_eq!(config.bind, DEFAULT_BIND);
        assert_eq!(config.upstream_concurrency, 8);
        assert_eq!(config.upstream_timeout, Duration::from_secs(20));
        assert_eq!(config.public_origin, "https://memory.example.test");

        for (value, expected_ms) in [("50ms", 50), ("20s", 20_000), ("25000ms", 25_000)] {
            let mut input = valid_input();
            input.upstream_timeout = Some(value.to_owned());
            assert_eq!(
                CompanionConfig::from_input(input)
                    .expect("valid timeout")
                    .upstream_timeout,
                Duration::from_millis(expected_ms)
            );
        }
        let mut input = valid_input();
        input.upstream_timeout = Some("49ms".to_owned());
        assert!(CompanionConfig::from_input(input).is_err());
    }

    #[test]
    fn upstream_config_rejects_bad_tokens_without_echoing_them() {
        for token in ["short", "contains spaces and token", "your-token-here"] {
            let mut input = valid_input();
            input.upstream_token = Some(token.to_owned());
            let error = CompanionConfig::from_input(input).expect_err("invalid token");
            assert!(!error.to_string().contains(token));
        }
    }

    #[test]
    fn session_config_requires_generated_entropy_and_redacts_secret() {
        let value = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";
        let secret = LoginSecret::from_value(value).expect("256-bit generated secret");
        assert!(!format!("{secret:?}").contains(value));
        for bad in [
            "",
            "short",
            "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "placeholder-generated-entropy-value-which-is-long",
            "x y z",
        ] {
            let error = LoginSecret::from_value(bad).expect_err("reject weak login secret");
            assert!(!error.to_string().contains(bad) || bad.is_empty());
        }
    }

    #[test]
    fn session_config_sets_secure_cookie_unless_loopback_dev_override() {
        let mut input = valid_input();
        let secure = CompanionConfig::from_input(input.clone()).expect("https config");
        assert!(secure.cookie_secure);
        input.public_origin = Some("http://127.0.0.1:3000/".to_owned());
        input.dev_insecure_cookie = Some("true".to_owned());
        assert!(
            !CompanionConfig::from_input(input)
                .expect("loopback dev config")
                .cookie_secure
        );
    }

    #[test]
    fn security_origin_match_is_byte_exact() {
        assert!(exact_public_origin(
            "https://memory.example.test",
            "https://memory.example.test"
        ));
        for candidate in [
            "null",
            "https://memory.example.test/",
            "https://memory.example.test:443",
            "https://Memory.example.test",
        ] {
            assert!(!exact_public_origin(
                "https://memory.example.test",
                candidate
            ));
        }
    }
}
