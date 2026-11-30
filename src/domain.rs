use chrono::{DateTime, SecondsFormat, Utc};
use rmcp::schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use thiserror::Error;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq, Hash, Default)]
#[serde(rename_all = "kebab-case")]
pub enum MemoryKind {
    #[default]
    Fact,
    Preference,
    Goal,
    Project,
    Procedure,
    Event,
    Other,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq, Hash, Default)]
#[serde(rename_all = "kebab-case")]
pub enum Provenance {
    #[default]
    UserStated,
    AgentInferred,
    Imported,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
#[serde(deny_unknown_fields)]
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
    #[serde(skip, default)]
    #[schemars(skip)]
    pub version_event_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NamespaceSummary {
    pub name: String,
    pub active_count: u64,
    pub conflict_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct NamespacesOutput {
    pub namespaces: Vec<NamespaceSummary>,
}

/// One replication log row, from this replica's point of view. A completed row is an exchange
/// that moved data; a failed row stands for `repeat_count` consecutive identical failures
/// between `started_at` and `finished_at`.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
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

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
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

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CatalogInput {
    pub namespace: String,
    pub limit: Option<u8>,
    pub cursor: Option<String>,
    pub kinds: Option<Vec<MemoryKind>>,
    pub tags_any: Option<Vec<String>>,
}

#[derive(Debug, Clone)]
pub struct NormalizedCatalogInput {
    pub namespace: String,
    pub limit: usize,
    pub cursor: Option<String>,
    pub kinds: Option<Vec<MemoryKind>>,
    pub tags_any: Option<Vec<String>>,
}

impl CatalogInput {
    pub fn normalize(self) -> Result<NormalizedCatalogInput, AppError> {
        let Self {
            namespace,
            limit,
            cursor,
            mut kinds,
            tags_any,
        } = self;
        let namespace = normalize_namespace(Some(&namespace))?;
        let limit = limit.unwrap_or(50);
        if !(1..=100).contains(&limit) {
            return Err(invalid("limit", "limit must be between 1 and 100"));
        }

        if kinds.as_ref().is_some_and(|values| values.len() > 7) {
            return Err(invalid("kinds", "at most 7 kinds are allowed"));
        }
        if let Some(values) = kinds.as_mut() {
            values.sort_by_key(|kind| catalog_kind_order(*kind));
            values.dedup();
        }
        if kinds.as_ref().is_some_and(Vec::is_empty) {
            kinds = None;
        }

        let tags_any = match tags_any {
            None => None,
            Some(values) if values.is_empty() => {
                return Err(invalid(
                    "tags_any",
                    "tags_any must contain at least one tag when supplied",
                ));
            }
            Some(values) if values.len() > 20 => {
                return Err(invalid("tags_any", "at most 20 tags are allowed"));
            }
            Some(values) => {
                let mut normalized = normalize_tags(Some(&values))?;
                normalized.sort();
                normalized.dedup();
                Some(normalized)
            }
        };

        Ok(NormalizedCatalogInput {
            namespace,
            limit: usize::from(limit),
            cursor,
            kinds,
            tags_any,
        })
    }
}

fn catalog_kind_order(kind: MemoryKind) -> u8 {
    match kind {
        MemoryKind::Fact => 0,
        MemoryKind::Preference => 1,
        MemoryKind::Goal => 2,
        MemoryKind::Project => 3,
        MemoryKind::Procedure => 4,
        MemoryKind::Event => 5,
        MemoryKind::Other => 6,
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CatalogItem {
    pub memory: Memory,
    pub has_unresolved_conflict: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CatalogOutput {
    pub items: Vec<CatalogItem>,
    pub next_cursor: Option<String>,
    pub total_count: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CatalogGetOutput {
    pub memory: Option<Memory>,
    pub has_unresolved_conflict: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CatalogUpdateInput {
    pub namespace: String,
    #[serde(serialize_with = "serialize_catalog_update_patch")]
    pub patch: UpdateInput,
}

impl CatalogUpdateInput {
    pub fn normalized_namespace(&self) -> Result<String, AppError> {
        normalize_namespace(Some(&self.namespace))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct CatalogUpdateOutput {
    pub memory: Memory,
    pub updated: bool,
    pub has_unresolved_conflict: bool,
}

// Keep the legacy UpdateInput untouched while preserving omission versus explicit
// null when the new wrapper is serialized for forwarding by the companion.
fn serialize_catalog_update_patch<S>(patch: &UpdateInput, serializer: S) -> Result<S::Ok, S::Error>
where
    S: serde::Serializer,
{
    use serde::ser::SerializeMap;
    let mut map = serializer.serialize_map(None)?;
    map.serialize_entry("memory_id", &patch.memory_id)?;
    map.serialize_entry("expected_revision", &patch.expected_revision)?;
    if let Some(value) = &patch.content {
        map.serialize_entry("content", value)?;
    }
    if let Some(value) = &patch.title {
        map.serialize_entry("title", value)?;
    }
    if let Some(value) = &patch.kind {
        map.serialize_entry("kind", value)?;
    }
    if let Some(value) = &patch.tags {
        map.serialize_entry("tags", value)?;
    }
    if let Some(value) = &patch.confidence {
        map.serialize_entry("confidence", value)?;
    }
    if let Some(value) = &patch.importance {
        map.serialize_entry("importance", value)?;
    }
    if let Some(value) = &patch.expires_at {
        map.serialize_entry("expires_at", value)?;
    }
    map.end()
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SearchInput {
    /// Natural-language or keyword query (1–2,000 characters).
    pub query: String,
    pub namespace: Option<String>,
    pub limit: Option<u8>,
    pub kinds: Option<Vec<MemoryKind>>,
    pub tags_any: Option<Vec<String>>,
    pub include_expired: Option<bool>,
    pub cursor: Option<String>,
    /// Optional retrieval strategy; omission preserves automatic legacy behavior.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub mode: Option<SearchMode>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct GetInput {
    pub memory_id: String,
    pub namespace: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SaveInput {
    pub content: String,
    pub namespace: Option<String>,
    pub title: Option<String>,
    pub kind: Option<MemoryKind>,
    pub tags: Option<Vec<String>>,
    pub confidence: Option<f32>,
    pub importance: Option<f32>,
    pub provenance: Option<Provenance>,
    pub expires_at: Option<String>,
    pub client_request_id: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct UpdateInput {
    pub memory_id: String,
    pub expected_revision: i64,
    pub content: Option<String>,
    #[serde(default, deserialize_with = "deserialize_nullable")]
    pub title: Option<Option<String>>,
    pub kind: Option<MemoryKind>,
    pub tags: Option<Vec<String>>,
    pub confidence: Option<f32>,
    pub importance: Option<f32>,
    #[serde(default, deserialize_with = "deserialize_nullable")]
    pub expires_at: Option<Option<String>>,
}

fn deserialize_nullable<'de, D, T>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DeleteInput {
    pub memory_id: String,
    pub expected_revision: i64,
    pub namespace: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SearchOutput {
    pub results: Vec<MemoryResult>,
    pub next_cursor: Option<String>,
    pub search_mode: SearchMode,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub degraded_reason: Option<String>,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum SearchMode {
    Hybrid,
    Lexical,
    Semantic,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct MemoryResult {
    #[serde(flatten)]
    pub memory: Memory,
    pub relevance: f32,
    pub match_reason: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct GetOutput {
    pub memory: Option<Memory>,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct SaveOutput {
    pub memory: Memory,
    pub created: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct UpdateOutput {
    pub memory: Memory,
    pub updated: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct DeleteOutput {
    pub memory_id: String,
    pub deleted: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Tombstone {
    pub memory_id: String,
    pub namespace: String,
    pub revision: i64,
    pub deleted_at: String,
    pub version_event_id: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum MutationOperation {
    Save,
    Update,
    Delete,
    Resolve,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "type", content = "value", rename_all = "kebab-case")]
pub enum MutationPayload {
    Record(Memory),
    Tombstone(Tombstone),
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IdempotencyEntry {
    pub client_id: String,
    pub client_request_id: String,
    pub request_fingerprint: String,
    pub result_json: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct MutationEvent {
    pub event_id: String,
    pub origin_replica_id: String,
    pub origin_seq: i64,
    pub owner_id: String,
    pub client_id: String,
    pub memory_id: String,
    pub namespace: String,
    pub operation: MutationOperation,
    pub base_event_id: Option<String>,
    pub payload: MutationPayload,
    pub created_at: String,
    pub idempotency: Option<IdempotencyEntry>,
}

#[derive(Debug, Clone, Error)]
pub enum AppError {
    #[error("invalid argument")]
    InvalidArgument { field: String, message: String },
    #[error("forbidden")]
    Forbidden,
    #[error("not found")]
    NotFound,
    #[error("revision conflict")]
    RevisionConflict { current_revision: i64 },
    #[error("replication conflict")]
    ReplicationConflict,
    #[error("quota exceeded")]
    QuotaExceeded,
    #[error("semantic search unavailable")]
    SemanticUnavailable,
    #[error("temporarily unavailable")]
    TemporarilyUnavailable,
    #[error("idempotency key already used with different request")]
    IdempotencyConflict,
}

impl AppError {
    pub fn code(&self) -> &'static str {
        match self {
            Self::InvalidArgument { .. } => "invalid_argument",
            Self::Forbidden => "forbidden",
            Self::NotFound => "not_found",
            Self::RevisionConflict { .. } => "revision_conflict",
            Self::ReplicationConflict => "replication_conflict",
            Self::QuotaExceeded => "quota_exceeded",
            Self::SemanticUnavailable => "semantic_unavailable",
            Self::TemporarilyUnavailable => "temporarily_unavailable",
            Self::IdempotencyConflict => "invalid_argument",
        }
    }

    pub fn safe_message(&self) -> String {
        match self {
            Self::InvalidArgument { message, .. } => message.clone(),
            Self::Forbidden => "The operation is not permitted for this credential.".into(),
            Self::NotFound => "The requested memory was not found.".into(),
            Self::RevisionConflict { .. } => "The memory changed since the supplied revision.".into(),
            Self::ReplicationConflict => "This memory has an unresolved replication conflict.".into(),
            Self::QuotaExceeded => "The owner's memory quota has been reached.".into(),
            Self::SemanticUnavailable => "Semantic search is unavailable.".into(),
            Self::TemporarilyUnavailable => "The service is temporarily unavailable; retry on the same route with the same idempotency key.".into(),
            Self::IdempotencyConflict => "client_request_id was already used for a different request.".into(),
        }
    }
}

pub fn invalid(field: &str, message: &str) -> AppError {
    AppError::InvalidArgument {
        field: field.to_owned(),
        message: message.to_owned(),
    }
}

pub fn normalize_namespace(value: Option<&str>) -> Result<String, AppError> {
    let namespace = value.unwrap_or("shared").trim();
    let length = namespace.chars().count();
    if !(1..=80).contains(&length) {
        return Err(invalid(
            "namespace",
            "namespace must contain 1 to 80 characters",
        ));
    }
    if namespace.chars().any(char::is_control) {
        return Err(invalid(
            "namespace",
            "namespace contains a control character",
        ));
    }
    Ok(namespace.to_owned())
}

pub fn validate_content(content: &str) -> Result<String, AppError> {
    let trimmed = content.trim();
    let length = trimmed.chars().count();
    if length == 0 {
        return Err(invalid("content", "content must not be empty"));
    }
    if length > 8000 {
        return Err(invalid(
            "content",
            "content must not exceed 8,000 characters",
        ));
    }
    Ok(trimmed.to_owned())
}

pub fn validate_title(title: Option<&str>) -> Result<Option<String>, AppError> {
    let Some(title) = title else {
        return Ok(None);
    };
    let title = title.trim();
    if title.chars().count() > 200 {
        return Err(invalid("title", "title must not exceed 200 characters"));
    }
    if title.is_empty() {
        return Ok(None);
    }
    Ok(Some(title.to_owned()))
}

pub fn normalize_tags(tags: Option<&[String]>) -> Result<Vec<String>, AppError> {
    let Some(tags) = tags else {
        return Ok(Vec::new());
    };
    if tags.len() > 20 {
        return Err(invalid("tags", "at most 20 tags are allowed"));
    }
    let mut normalized = Vec::new();
    for tag in tags {
        let value = normalize_tag(tag);
        let length = value.chars().count();
        if !(1..=64).contains(&length) {
            return Err(invalid(
                "tags",
                "each tag must normalize to 1 to 64 characters",
            ));
        }
        if !normalized.contains(&value) {
            normalized.push(value);
        }
    }
    Ok(normalized)
}

pub fn normalize_tag(tag: &str) -> String {
    let mut out = String::new();
    let mut separator = false;
    for ch in tag.trim().chars().flat_map(char::to_lowercase) {
        if ch.is_alphanumeric() {
            if separator && !out.is_empty() {
                out.push('-');
            }
            out.push(ch);
            separator = false;
        } else {
            separator = true;
        }
    }
    out
}

pub fn validate_confidence(value: Option<f32>, default: f32, field: &str) -> Result<f32, AppError> {
    let value = value.unwrap_or(default);
    if !value.is_finite() || !(0.0..=1.0).contains(&value) {
        return Err(invalid(field, "value must be between 0 and 1"));
    }
    Ok(value)
}

pub fn parse_expiry(value: Option<&str>) -> Result<Option<String>, AppError> {
    value
        .map(|raw| {
            let parsed = DateTime::parse_from_rfc3339(raw)
                .map_err(|_| invalid("expires_at", "expires_at must be an RFC 3339 timestamp"))?;
            Ok(parsed
                .with_timezone(&Utc)
                .to_rfc3339_opts(SecondsFormat::Millis, true))
        })
        .transpose()
}

pub fn validate_uuid(value: &str, field: &str) -> Result<String, AppError> {
    uuid::Uuid::parse_str(value)
        .map(|uuid| uuid.to_string())
        .map_err(|_| invalid(field, "must be a valid UUID"))
}

pub fn validate_revision(revision: i64) -> Result<i64, AppError> {
    if revision < 1 {
        return Err(invalid(
            "expected_revision",
            "expected_revision must be a positive integer",
        ));
    }
    Ok(revision)
}

pub fn validate_request_id(value: Option<&str>) -> Result<Option<String>, AppError> {
    let Some(value) = value else {
        return Ok(None);
    };
    let value = value.trim();
    if value.is_empty() || value.chars().count() > 128 || value.chars().any(char::is_control) {
        return Err(invalid(
            "client_request_id",
            "client_request_id must contain 1 to 128 non-control characters",
        ));
    }
    Ok(Some(value.to_owned()))
}

pub fn now_rfc3339() -> String {
    Utc::now().to_rfc3339_opts(SecondsFormat::Millis, true)
}

/// The operation requested by a memory transfer.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, JsonSchema, PartialEq, Eq, Hash)]
#[serde(rename_all = "lowercase")]
pub enum TransferOperation {
    Copy,
    Move,
}

/// Strict request body for a single-memory namespace transfer.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct TransferInput {
    pub memory_id: String,
    pub source_namespace: String,
    pub destination_namespace: String,
    pub expected_revision: i64,
    pub operation: TransferOperation,
    pub client_request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub confirm_move: Option<bool>,
}

/// Historical result of the original committed transfer.
#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema, PartialEq)]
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

/// Validated transfer input passed from the service boundary to the Store.
/// Identity for the owner and client remains in AuthContext, not in the body.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct NormalizedTransferInput {
    pub(crate) source_memory_id: String,
    pub(crate) source_namespace: String,
    pub(crate) destination_namespace: String,
    pub(crate) expected_revision: i64,
    pub(crate) operation: TransferOperation,
    pub(crate) client_request_id: String,
    /// Preserved so the transaction boundary can defensively recheck moves.
    pub(crate) confirm_move: Option<bool>,
    /// Fingerprint of the normalized transfer semantics, excluding ledger key fields.
    pub(crate) request_fingerprint: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_mode_contract_accepts_lowercase_values_and_rejects_unknown_modes_and_fields() {
        for (wire, expected) in [
            ("lexical", SearchMode::Lexical),
            ("semantic", SearchMode::Semantic),
            ("hybrid", SearchMode::Hybrid),
        ] {
            let json = format!(r#"{{"query":"q","mode":"{wire}"}}"#);
            let input: SearchInput =
                serde_json::from_str(&json).expect("accept lowercase search mode");
            assert_eq!(input.mode, Some(expected));
        }

        assert!(
            serde_json::from_str::<SearchInput>(r#"{"query":"q","mode":"automatic"}"#).is_err()
        );
        assert!(serde_json::from_str::<SearchInput>(r#"{"query":"q","mode":"Semantic"}"#).is_err());
        assert!(
            serde_json::from_str::<SearchInput>(r#"{"query":"q","future_field":true}"#).is_err()
        );
    }

    #[test]
    fn search_mode_contract_omitted_mode_is_absent_and_old_input_fields_remain() {
        let input: SearchInput =
            serde_json::from_str(r#"{"query":"legacy query","namespace":"shared","limit":8}"#)
                .expect("deserialize legacy input without mode");
        assert_eq!(input.mode, None);

        let value = serde_json::to_value(&input).expect("serialize legacy input");
        let object = value.as_object().expect("input object");
        assert!(!object.contains_key("mode"));
        assert_eq!(
            object.get("query").and_then(serde_json::Value::as_str),
            Some("legacy query")
        );
        assert_eq!(
            object.get("namespace").and_then(serde_json::Value::as_str),
            Some("shared")
        );
        assert_eq!(
            object.get("limit").and_then(serde_json::Value::as_u64),
            Some(8)
        );
        for key in ["kinds", "tags_any", "include_expired", "cursor"] {
            assert_eq!(object.get(key), Some(&serde_json::Value::Null));
        }
    }

    #[test]
    fn search_mode_contract_degraded_reason_is_omitted_unless_supplied() {
        let legacy = SearchOutput {
            results: Vec::new(),
            next_cursor: None,
            search_mode: SearchMode::Lexical,
            degraded_reason: None,
        };
        let value = serde_json::to_value(&legacy).expect("serialize legacy output");
        let object = value.as_object().expect("output object");
        let mut keys = object.keys().map(String::as_str).collect::<Vec<_>>();
        keys.sort_unstable();
        assert_eq!(keys, vec!["next_cursor", "results", "search_mode"]);
        assert_eq!(object.get("next_cursor"), Some(&serde_json::Value::Null));
        assert!(!object.contains_key("degraded_reason"));

        let degraded = SearchOutput {
            degraded_reason: Some("semantic search unavailable; returned lexical results".into()),
            ..legacy
        };
        let degraded_value = serde_json::to_value(&degraded).expect("serialize degraded output");
        assert_eq!(
            degraded_value
                .get("degraded_reason")
                .and_then(serde_json::Value::as_str),
            Some("semantic search unavailable; returned lexical results")
        );
    }

    #[test]
    fn search_mode_contract_semantic_roundtrip_keeps_results_flattened() {
        let input: SearchInput = serde_json::from_str(r#"{"query":"q","mode":"semantic"}"#)
            .expect("deserialize semantic mode");
        assert_eq!(input.mode, Some(SearchMode::Semantic));
        let input_value = serde_json::to_value(&input).expect("serialize semantic input");
        assert_eq!(
            input_value.get("mode").and_then(serde_json::Value::as_str),
            Some("semantic")
        );

        let output = SearchOutput {
            results: vec![MemoryResult {
                memory: Memory {
                    id: "00000000-0000-4000-8000-000000000001".into(),
                    namespace: "shared".into(),
                    content: "synthetic memory".into(),
                    title: None,
                    kind: MemoryKind::Fact,
                    tags: Vec::new(),
                    confidence: 0.9,
                    importance: 0.5,
                    provenance: Provenance::UserStated,
                    source_client: "test".into(),
                    created_at: "2026-11-28T00:00:00Z".into(),
                    updated_at: "2026-11-28T00:00:00Z".into(),
                    expires_at: None,
                    revision: 1,
                    deleted_at: None,
                    version_event_id: None,
                },
                relevance: 0.7,
                match_reason: Some("semantic vector similarity".into()),
            }],
            next_cursor: None,
            search_mode: SearchMode::Semantic,
            degraded_reason: None,
        };
        let value = serde_json::to_value(&output).expect("serialize semantic output");
        assert_eq!(
            value.get("search_mode").and_then(serde_json::Value::as_str),
            Some("semantic")
        );
        let result = value
            .get("results")
            .and_then(serde_json::Value::as_array)
            .and_then(|results| results.first())
            .and_then(serde_json::Value::as_object)
            .expect("flattened result object");
        assert_eq!(
            result.get("id").and_then(serde_json::Value::as_str),
            Some("00000000-0000-4000-8000-000000000001")
        );
        assert!(!result.contains_key("memory"));

        let decoded: SearchOutput = serde_json::from_value(value).expect("roundtrip output");
        assert_eq!(decoded.search_mode, SearchMode::Semantic);
        assert_eq!(
            decoded.results[0].memory.id,
            "00000000-0000-4000-8000-000000000001"
        );
    }
    #[test]
    fn search_mode_contract_schema_and_invalid_types_are_strict() {
        for raw in [
            r#"{"query":"q","mode":"SEMANTIC"}"#,
            r#"{"query":"q","mode":""}"#,
            r#"{"query":"q","mode":false}"#,
            r#"{"query":"q","mode":3}"#,
            r#"{"query":"q","mode":[]}"#,
            r#"{"query":"q","mode":{"mode":"lexical"}}"#,
        ] {
            assert!(serde_json::from_str::<SearchInput>(raw).is_err());
        }
        let null_mode: SearchInput =
            serde_json::from_str(r#"{"query":"q","mode":null}"#).expect("optional null mode");
        assert!(null_mode.mode.is_none());
        assert!(
            serde_json::to_value(null_mode)
                .expect("serialize optional input")
                .get("mode")
                .is_none()
        );
        let schema = serde_json::to_value(schemars::schema_for!(SearchInput))
            .expect("search MCP input schema");
        assert!(schema["properties"].get("mode").is_some());
        assert!(
            !schema["required"]
                .as_array()
                .expect("required input fields")
                .iter()
                .any(|value| value == "mode")
        );
        assert_eq!(
            schema["$defs"]["SearchMode"]["enum"],
            serde_json::json!(["hybrid", "lexical", "semantic"])
        );
    }

    fn catalog_contract_input(namespace: &str) -> CatalogInput {
        CatalogInput {
            namespace: namespace.to_owned(),
            limit: None,
            cursor: None,
            kinds: None,
            tags_any: None,
        }
    }

    fn catalog_contract_keys(value: &serde_json::Value) -> Vec<String> {
        let mut keys = value
            .as_object()
            .expect("JSON object")
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        keys.sort();
        keys
    }

    fn catalog_contract_memory() -> Memory {
        serde_json::from_value(serde_json::json!({
            "id": "00000000-0000-4000-8000-000000000000",
            "namespace": "shared",
            "content": "synthetic catalog fixture",
            "title": null,
            "kind": "fact",
            "tags": [],
            "confidence": 1.0,
            "importance": 0.5,
            "provenance": "user-stated",
            "source_client": "catalog-test",
            "created_at": "2026-11-28T12:00:00Z",
            "updated_at": "2026-11-28T12:00:00Z",
            "expires_at": null,
            "revision": 1,
            "deleted_at": null
        }))
        .expect("synthetic catalog memory")
    }

    #[test]
    fn catalog_contract_requires_explicit_normalized_namespace() {
        assert!(serde_json::from_str::<CatalogInput>(r#"{"limit":50}"#).is_err());
        assert!(
            serde_json::from_value::<CatalogInput>(serde_json::json!({"namespace": null})).is_err()
        );
        assert!(catalog_contract_input("  ").normalize().is_err());

        let exact = "界".repeat(80);
        let normalized = CatalogInput {
            namespace: exact.clone(),
            ..catalog_contract_input("shared")
        }
        .normalize()
        .expect("80 Unicode namespace characters are allowed");
        assert_eq!(normalized.namespace, exact);
        let too_long = CatalogInput {
            namespace: "界".repeat(81),
            ..catalog_contract_input("shared")
        };
        assert!(too_long.normalize().is_err());
        let control = CatalogInput {
            namespace: format!("a{}b", char::from(0x7f)),
            ..catalog_contract_input("shared")
        };
        assert!(control.normalize().is_err());
    }

    #[test]
    fn catalog_contract_optional_fields_and_limits_normalize_consistently() {
        let omitted: CatalogInput =
            serde_json::from_value(serde_json::json!({"namespace": " shared "}))
                .expect("optional fields may be omitted");
        let explicit_null: CatalogInput = serde_json::from_value(serde_json::json!({
            "namespace": " shared ", "limit": null, "cursor": null,
            "kinds": null, "tags_any": null
        }))
        .expect("optional fields may be null");
        let omitted = omitted.normalize().expect("default catalog input");
        let explicit_null = explicit_null.normalize().expect("null catalog input");
        assert_eq!(omitted.namespace, "shared");
        assert_eq!(omitted.limit, 50);
        assert_eq!(omitted.kinds, None);
        assert_eq!(omitted.tags_any, None);
        assert_eq!(explicit_null.namespace, omitted.namespace);
        assert_eq!(explicit_null.limit, omitted.limit);
        assert_eq!(explicit_null.kinds, None);
        assert_eq!(explicit_null.tags_any, None);
        assert_eq!(explicit_null.cursor, None);

        for limit in [1, 100] {
            let input = CatalogInput {
                limit: Some(limit),
                ..catalog_contract_input("shared")
            };
            assert_eq!(
                input.normalize().expect("limit boundary").limit,
                usize::from(limit)
            );
        }
        for limit in [0, 101, u8::MAX] {
            let input = CatalogInput {
                limit: Some(limit),
                ..catalog_contract_input("shared")
            };
            assert!(input.normalize().is_err());
        }

        let cursor = CatalogInput {
            cursor: Some("  opaque bytes  ".to_owned()),
            ..catalog_contract_input("shared")
        }
        .normalize()
        .expect("cursor is preserved");
        assert_eq!(cursor.cursor.as_deref(), Some("  opaque bytes  "));
    }

    #[test]
    fn catalog_contract_rejects_unknown_fields_and_invalid_filter_shapes() {
        for value in [
            serde_json::json!({"namespace": "shared", "owner_id": "other"}),
            serde_json::json!({"namespace": "shared", "upstream_url": "not accepted"}),
            serde_json::json!({"namespace": "shared", "kinds": "fact"}),
            serde_json::json!({"namespace": "shared", "kinds": ["unknown-kind"]}),
            serde_json::json!({"namespace": "shared", "tags_any": "tag"}),
            serde_json::json!({"namespace": "shared", "limit": "50"}),
        ] {
            assert!(serde_json::from_value::<CatalogInput>(value).is_err());
        }

        let mut too_many_kinds = catalog_contract_input("shared");
        too_many_kinds.kinds = Some(vec![MemoryKind::Fact; 8]);
        assert!(too_many_kinds.normalize().is_err());

        let mut empty_kinds = catalog_contract_input("shared");
        empty_kinds.kinds = Some(Vec::new());
        assert_eq!(
            empty_kinds
                .normalize()
                .expect("empty kinds mean no filter")
                .kinds,
            None
        );

        let mut empty_tags = catalog_contract_input("shared");
        empty_tags.tags_any = Some(Vec::new());
        assert!(empty_tags.normalize().is_err());
        let mut too_many_tags = catalog_contract_input("shared");
        too_many_tags.tags_any = Some(vec!["same".to_owned(); 21]);
        assert!(too_many_tags.normalize().is_err());
    }

    #[test]
    fn catalog_contract_normalizes_kind_and_tag_sets_with_or_tags() {
        let input = CatalogInput {
            kinds: Some(vec![
                MemoryKind::Procedure,
                MemoryKind::Fact,
                MemoryKind::Fact,
            ]),
            tags_any: Some(vec![
                "Learning App".into(),
                "cantonese".into(),
                "learning-app".into(),
            ]),
            ..catalog_contract_input("shared")
        };
        let normalized = input.normalize().expect("normalized catalog filters");
        assert_eq!(
            normalized.kinds,
            Some(vec![MemoryKind::Fact, MemoryKind::Procedure])
        );
        // tags_any remains an OR-set: either canonical tag makes a record eligible.
        assert_eq!(
            normalized.tags_any,
            Some(vec!["cantonese".to_owned(), "learning-app".to_owned()])
        );

        let mut unicode_tag = catalog_contract_input("shared");
        unicode_tag.tags_any = Some(vec!["界".repeat(64)]);
        assert_eq!(
            unicode_tag
                .normalize()
                .expect("64 Unicode tag characters")
                .tags_any,
            Some(vec!["界".repeat(64)])
        );
        let mut long_unicode_tag = catalog_contract_input("shared");
        long_unicode_tag.tags_any = Some(vec!["界".repeat(65)]);
        assert!(long_unicode_tag.normalize().is_err());
    }

    #[test]
    fn catalog_contract_update_preserves_patch_nulls_and_rejects_identity_fields() {
        let omitted: CatalogUpdateInput = serde_json::from_value(serde_json::json!({
            "namespace": " shared ",
            "patch": {"memory_id": "00000000-0000-4000-8000-000000000000", "expected_revision": 1}
        }))
        .expect("catalog update input");
        assert_eq!(
            omitted.normalized_namespace().expect("selected namespace"),
            "shared"
        );
        assert_eq!(omitted.patch.title, None);
        assert_eq!(omitted.patch.expires_at, None);
        assert_eq!(omitted.patch.tags, None);

        let cleared: CatalogUpdateInput = serde_json::from_value(serde_json::json!({
            "namespace": "shared",
            "patch": {
                "memory_id": "00000000-0000-4000-8000-000000000000",
                "expected_revision": 1, "title": null, "expires_at": null, "tags": []
            }
        }))
        .expect("explicit clears and empty tag patch");
        assert_eq!(cleared.patch.title, Some(None));
        assert_eq!(cleared.patch.expires_at, Some(None));
        assert_eq!(cleared.patch.tags, Some(Vec::new()));

        for value in [
            serde_json::json!({"namespace": "shared", "owner_id": "other", "patch": {"memory_id": "00000000-0000-4000-8000-000000000000", "expected_revision": 1}}),
            serde_json::json!({"namespace": "shared", "patch": {"memory_id": "00000000-0000-4000-8000-000000000000", "expected_revision": 1, "namespace": "other"}}),
            serde_json::json!({"namespace": "shared", "patch": {"memory_id": "00000000-0000-4000-8000-000000000000", "expected_revision": 1, "owner_id": "other"}}),
            serde_json::json!({"namespace": "shared", "patch": {"memory_id": "00000000-0000-4000-8000-000000000000", "expected_revision": 1, "upstream_url": "not accepted"}}),
        ] {
            assert!(serde_json::from_value::<CatalogUpdateInput>(value).is_err());
        }
    }

    #[test]
    fn catalog_contract_outputs_have_exact_wrappers_and_null_detail() {
        let namespaces = serde_json::to_value(NamespacesOutput {
            namespaces: vec![NamespaceSummary {
                name: "shared".into(),
                active_count: 2,
                conflict_count: 1,
            }],
        })
        .expect("serialize namespaces");
        assert_eq!(catalog_contract_keys(&namespaces), vec!["namespaces"]);
        assert_eq!(
            catalog_contract_keys(&namespaces["namespaces"][0]),
            vec!["active_count", "conflict_count", "name"]
        );

        let memory = catalog_contract_memory();
        let catalog = serde_json::to_value(CatalogOutput {
            items: vec![CatalogItem {
                memory: memory.clone(),
                has_unresolved_conflict: true,
            }],
            next_cursor: None,
            total_count: 1,
        })
        .expect("serialize catalog");
        assert_eq!(
            catalog_contract_keys(&catalog),
            vec!["items", "next_cursor", "total_count"]
        );
        assert_eq!(
            catalog_contract_keys(&catalog["items"][0]),
            vec!["has_unresolved_conflict", "memory"]
        );
        let memory_json = catalog["items"][0]["memory"]
            .as_object()
            .expect("memory object");
        assert!(!memory_json.contains_key("version_event_id"));
        assert!(!memory_json.contains_key("owner_id"));

        let detail = serde_json::to_value(CatalogGetOutput {
            memory: None,
            has_unresolved_conflict: false,
        })
        .expect("serialize empty detail");
        assert_eq!(
            catalog_contract_keys(&detail),
            vec!["has_unresolved_conflict", "memory"]
        );
        assert!(detail["memory"].is_null());

        let updated = serde_json::to_value(CatalogUpdateOutput {
            memory,
            updated: true,
            has_unresolved_conflict: false,
        })
        .expect("serialize catalog update");
        assert_eq!(
            catalog_contract_keys(&updated),
            vec!["has_unresolved_conflict", "memory", "updated"]
        );
    }

    #[test]
    fn catalog_contract_update_serialization_preserves_omission_clear_and_values() {
        let identity = serde_json::json!({
            "memory_id": "00000000-0000-4000-8000-000000000000", "expected_revision": 1
        });
        let mut clear = identity.clone();
        clear["title"] = serde_json::Value::Null;
        clear["expires_at"] = serde_json::Value::Null;
        clear["tags"] = serde_json::json!([]);
        let mut values = identity.clone();
        values["content"] = serde_json::json!("synthetic revised content");
        values["title"] = serde_json::json!("synthetic title");
        values["kind"] = serde_json::json!("goal");
        values["tags"] = serde_json::json!(["synthetic"]);
        values["confidence"] = serde_json::json!(0.75);
        values["importance"] = serde_json::json!(0.25);
        values["expires_at"] = serde_json::json!("2099-01-01T00:00:00Z");
        for patch in [identity, clear, values] {
            let wire = serde_json::json!({"namespace": "shared", "patch": patch});
            let input: CatalogUpdateInput =
                serde_json::from_value(wire.clone()).expect("valid synthetic update wrapper");
            let encoded = serde_json::to_value(&input).expect("serialize update wrapper");
            assert_eq!(
                encoded, wire,
                "forwarding must not turn omitted fields into clears"
            );
            let resumed: CatalogUpdateInput =
                serde_json::from_value(encoded).expect("deserialize forwarded wrapper");
            assert_eq!(resumed.patch.title, input.patch.title);
            assert_eq!(resumed.patch.expires_at, input.patch.expires_at);
            assert_eq!(resumed.patch.tags, input.patch.tags);
        }
    }

    #[test]
    fn catalog_contract_bounds_raw_sets_and_rejects_invalid_wire_values() {
        for value in [
            serde_json::json!({"namespace": 4}),
            serde_json::json!({"namespace": "shared", "limit": -1}),
            serde_json::json!({"namespace": "shared", "limit": 256}),
            serde_json::json!({"namespace": "shared", "limit": 1.5}),
            serde_json::json!({"namespace": "shared", "cursor": 4}),
            serde_json::json!({"namespace": "shared", "kinds": [4]}),
            serde_json::json!({"namespace": "shared", "tags_any": [4]}),
        ] {
            assert!(serde_json::from_value::<CatalogInput>(value).is_err());
        }
        let input: CatalogInput = serde_json::from_value(serde_json::json!({
            "namespace": "shared", "kinds": ["other", "event", "procedure", "project", "goal", "preference", "fact"],
            "tags_any": vec!["same"; 20]
        })).expect("all seven kinds and twenty supplied tags");
        let normalized = input.normalize().expect("valid raw set bounds");
        assert_eq!(
            normalized.kinds,
            Some(vec![
                MemoryKind::Fact,
                MemoryKind::Preference,
                MemoryKind::Goal,
                MemoryKind::Project,
                MemoryKind::Procedure,
                MemoryKind::Event,
                MemoryKind::Other
            ])
        );
        assert_eq!(normalized.tags_any, Some(vec!["same".to_owned()]));
        for tag in ["", "  ", "---"] {
            let input = CatalogInput {
                tags_any: Some(vec![tag.into()]),
                ..catalog_contract_input("shared")
            };
            assert!(input.normalize().is_err());
        }
        for namespace in ["", " ", "a\nb", "a\u{0000}b", &"界".repeat(81)] {
            let input: CatalogUpdateInput = serde_json::from_value(serde_json::json!({
                "namespace": namespace,
                "patch": {"memory_id": "00000000-0000-4000-8000-000000000000", "expected_revision": 1}
            })).expect("typed namespace wrapper");
            assert!(input.normalized_namespace().is_err());
        }
        for value in [
            serde_json::json!({"patch": {"memory_id": "synthetic", "expected_revision": 1}}),
            serde_json::json!({"namespace": null, "patch": {"memory_id": "synthetic", "expected_revision": 1}}),
            serde_json::json!({"namespace": "shared"}),
            serde_json::json!({"namespace": "shared", "patch": null}),
        ] {
            assert!(serde_json::from_value::<CatalogUpdateInput>(value).is_err());
        }
    }

    #[test]
    fn catalog_contract_wire_types_roundtrip_and_deny_extra_response_fields() {
        let input = catalog_contract_input("shared");
        let input_json = serde_json::to_value(&input).expect("serialize catalog input");
        assert_eq!(
            catalog_contract_keys(&input_json),
            vec!["cursor", "kinds", "limit", "namespace", "tags_any"]
        );
        let decoded: CatalogInput =
            serde_json::from_value(input_json).expect("catalog input roundtrip");
        assert_eq!(decoded.normalize().expect("normalize roundtrip").limit, 50);
        let memory = catalog_contract_memory();
        let namespaces = serde_json::to_value(NamespacesOutput { namespaces: vec![] })
            .expect("empty namespaces");
        assert!(
            serde_json::from_value::<NamespacesOutput>(namespaces)
                .expect("namespace roundtrip")
                .namespaces
                .is_empty()
        );
        let catalog = serde_json::to_value(CatalogOutput {
            items: vec![CatalogItem {
                memory: memory.clone(),
                has_unresolved_conflict: true,
            }],
            next_cursor: Some("opaque".into()),
            total_count: 1,
        })
        .expect("catalog output");
        let catalog: CatalogOutput =
            serde_json::from_value(catalog).expect("catalog output roundtrip");
        assert_eq!(catalog.next_cursor.as_deref(), Some("opaque"));
        assert_eq!(catalog.items[0].memory, memory);
        assert!(catalog.items[0].has_unresolved_conflict);
        let detail = serde_json::to_value(CatalogGetOutput {
            memory: Some(memory.clone()),
            has_unresolved_conflict: true,
        })
        .expect("present detail");
        assert_eq!(
            serde_json::from_value::<CatalogGetOutput>(detail)
                .expect("detail roundtrip")
                .memory,
            Some(memory.clone())
        );
        let updated = serde_json::to_value(CatalogUpdateOutput {
            memory: memory.clone(),
            updated: true,
            has_unresolved_conflict: false,
        })
        .expect("updated output");
        assert_eq!(
            serde_json::from_value::<CatalogUpdateOutput>(updated)
                .expect("update output roundtrip")
                .memory,
            memory
        );
        assert!(
            serde_json::from_value::<NamespaceSummary>(
                serde_json::json!({"name": "shared", "active_count": -1, "conflict_count": 0})
            )
            .is_err()
        );
        assert!(
            serde_json::from_value::<NamespacesOutput>(
                serde_json::json!({"namespaces": [], "owner_id": "other"})
            )
            .is_err()
        );
        assert!(serde_json::from_value::<CatalogGetOutput>(serde_json::json!({"memory": null, "has_unresolved_conflict": false, "upstream_url": "denied"})).is_err());
    }

    #[test]
    fn limits_and_tag_normalization_are_enforced() {
        assert_eq!(
            normalize_tag(" Learning App / Voice "),
            "learning-app-voice"
        );
        assert_eq!(normalize_namespace(None).expect("default"), "shared");
        assert!(validate_content("  \n ").is_err());
        assert!(validate_content(&"x".repeat(8001)).is_err());
        assert_eq!(
            normalize_tags(Some(&["Topic A".into(), "topic-a".into()])).expect("tags"),
            vec!["topic-a"]
        );
    }

    #[test]
    fn update_null_distinguishes_omission_from_clear() {
        let omitted: UpdateInput = serde_json::from_str(r#"{"memory_id":"00000000-0000-4000-8000-000000000000","expected_revision":1,"content":"new"}"#).expect("parse omitted");
        let cleared: UpdateInput = serde_json::from_str(r#"{"memory_id":"00000000-0000-4000-8000-000000000000","expected_revision":1,"title":null}"#).expect("parse clear");
        assert_eq!(omitted.title, None);
        assert_eq!(cleared.title, Some(None));
    }

    #[test]
    fn transfer_contract_input_is_strict_and_requires_approved_fields() {
        let valid = serde_json::json!({
            "memory_id": "11111111-1111-4111-8111-111111111111",
            "source_namespace": "shared",
            "destination_namespace": "archive",
            "expected_revision": 1,
            "operation": "copy",
            "client_request_id": "request-1"
        });
        assert!(serde_json::from_value::<TransferInput>(valid.clone()).is_ok());

        let mut with_extra = valid.clone();
        with_extra["owner_id"] = serde_json::json!("body-supplied-owner");
        assert!(serde_json::from_value::<TransferInput>(with_extra).is_err());

        let mut missing_required = valid.clone();
        missing_required
            .as_object_mut()
            .unwrap()
            .remove("client_request_id");
        assert!(serde_json::from_value::<TransferInput>(missing_required).is_err());

        let mut wrong_case = valid.clone();
        wrong_case["operation"] = serde_json::json!("COPY");
        assert!(serde_json::from_value::<TransferInput>(wrong_case).is_err());

        for field in [
            "memory_id",
            "source_namespace",
            "destination_namespace",
            "expected_revision",
            "operation",
            "client_request_id",
        ] {
            let mut missing = valid.clone();
            missing.as_object_mut().unwrap().remove(field);
            assert!(
                serde_json::from_value::<TransferInput>(missing).is_err(),
                "missing {field}"
            );
            let mut null = valid.clone();
            null[field] = serde_json::Value::Null;
            assert!(
                serde_json::from_value::<TransferInput>(null).is_err(),
                "null {field}"
            );
        }
        for field in [
            "client_id",
            "url",
            "destination_credentials",
            "permission_grants",
        ] {
            let mut extra = valid.clone();
            extra[field] = serde_json::json!("unapproved");
            assert!(
                serde_json::from_value::<TransferInput>(extra).is_err(),
                "extra {field}"
            );
        }
        for confirmation in [
            serde_json::json!("true"),
            serde_json::json!(1),
            serde_json::json!({}),
        ] {
            let mut extra = valid.clone();
            extra["confirm_move"] = confirmation;
            assert!(serde_json::from_value::<TransferInput>(extra).is_err());
        }
        let mut fractional_revision = valid.clone();
        fractional_revision["expected_revision"] = serde_json::json!(1.5);
        assert!(serde_json::from_value::<TransferInput>(fractional_revision).is_err());
        let mut wrong_type = valid;
        wrong_type["operation"] = serde_json::json!(1);
        assert!(serde_json::from_value::<TransferInput>(wrong_type).is_err());
    }

    #[test]
    fn transfer_contract_output_has_only_the_approved_receipt_shape() {
        let memory = Memory {
            id: "22222222-2222-4222-8222-222222222222".into(),
            namespace: "archive".into(),
            content: "synthetic content".into(),
            title: None,
            kind: MemoryKind::Fact,
            tags: Vec::new(),
            confidence: 1.0,
            importance: 0.5,
            provenance: Provenance::UserStated,
            source_client: "operator".into(),
            created_at: "2026-01-01T00:00:00Z".into(),
            updated_at: "2026-01-01T00:00:00Z".into(),
            expires_at: None,
            revision: 1,
            deleted_at: None,
            version_event_id: None,
        };
        let output = TransferOutput {
            operation: TransferOperation::Copy,
            source_memory_id: "11111111-1111-4111-8111-111111111111".into(),
            source_namespace: "shared".into(),
            destination_namespace: "archive".into(),
            memory,
            source_deleted_at_commit: false,
            replayed: true,
        };
        let encoded = serde_json::to_value(&output).unwrap();
        assert_eq!(encoded.as_object().unwrap().len(), 7);
        assert_eq!(encoded["operation"], "copy");
        assert_eq!(encoded["source_deleted_at_commit"], false);
        assert_eq!(encoded["replayed"], true);
        assert_eq!(
            serde_json::from_value::<TransferOutput>(encoded.clone()).unwrap(),
            output
        );
        let memory_json = serde_json::to_value(&output.memory).unwrap();
        assert!(!memory_json.as_object().unwrap().contains_key("operation"));
        assert!(!memory_json.as_object().unwrap().contains_key("replayed"));
        assert!(
            !memory_json
                .as_object()
                .unwrap()
                .contains_key("version_event_id")
        );
        assert_eq!(
            serde_json::from_value::<Memory>(memory_json).unwrap(),
            output.memory
        );

        let mut with_extra = encoded;
        with_extra["receipt_id"] = serde_json::json!("not-an-approved-field");
        assert!(serde_json::from_value::<TransferOutput>(with_extra).is_err());
    }
}
