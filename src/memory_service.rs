use std::sync::Arc;

use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::Utc;
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    auth::AuthContext,
    domain::{
        AppError, DeleteInput, DeleteOutput, GetInput, GetOutput, Memory, SaveInput, SaveOutput,
        SearchInput, SearchOutput, UpdateInput, UpdateOutput, invalid, normalize_namespace,
        normalize_tags, now_rfc3339, parse_expiry, validate_confidence, validate_content,
        validate_request_id, validate_revision, validate_title, validate_uuid,
    },
    embedding::EmbeddingProvider,
    store::{SearchPage, SearchRequest, Store, UpdatePatch},
};

use crate::domain::{CatalogInput, CatalogOutput, NamespacesOutput};
use crate::store::{CatalogAnchor, CatalogRequest};

use crate::domain::{CatalogGetOutput, CatalogUpdateInput, CatalogUpdateOutput};

type HmacSha256 = Hmac<Sha256>;

#[derive(Clone)]
pub struct CursorSigningKeys {
    current: Vec<u8>,
    previous: Option<PreviousCursorKey>,
}

#[derive(Clone)]
struct PreviousCursorKey {
    secret: Vec<u8>,
    valid_until: i64,
}

impl CursorSigningKeys {
    pub fn current_only(current: Vec<u8>) -> Self {
        Self {
            current,
            previous: None,
        }
    }

    pub fn with_previous(current: Vec<u8>, previous: Vec<u8>, valid_until: i64) -> Self {
        Self {
            current,
            previous: Some(PreviousCursorKey {
                secret: previous,
                valid_until,
            }),
        }
    }
}

impl std::fmt::Debug for CursorSigningKeys {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("CursorSigningKeys")
            .field("current", &"[REDACTED]")
            .field("previous_configured", &self.previous.is_some())
            .finish()
    }
}

impl From<Vec<u8>> for CursorSigningKeys {
    fn from(current: Vec<u8>) -> Self {
        Self::current_only(current)
    }
}

#[derive(Clone)]
pub struct MemoryService {
    store: Store,
    cursor_keys: CursorSigningKeys,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CursorPayload {
    owner_id: String,
    client_id: String,
    namespace: String,
    filter_digest: String,
    offset: usize,
    expires_at: i64,
}

const EXPLICIT_SEARCH_CURSOR_DOMAIN: &str = "agentrecall.braindump.search.cursor";
const EXPLICIT_SEARCH_CURSOR_VERSION: u8 = 1;

const CATALOG_CURSOR_DOMAIN: &str = "agentrecall.braindump.catalog.cursor";
const CATALOG_CURSOR_VERSION: u8 = 1;
const CATALOG_CURSOR_SORT: &str = "updated_at-desc,memory_id-asc";
const CATALOG_CURSOR_TTL_SECONDS: i64 = 60 * 60;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogCursorPayload {
    domain: String,
    version: u8,
    owner_id: String,
    client_id: String,
    namespace: String,
    binding_digest: String,
    updated_at: String,
    memory_id: String,
    expires_at: i64,
}

impl MemoryService {
    pub fn new(store: Store, cursor_keys: impl Into<CursorSigningKeys>) -> Self {
        Self {
            store,
            cursor_keys: cursor_keys.into(),
        }
    }

    pub fn store(&self) -> &Store {
        &self.store
    }

    /// Configure a service with an explicitly selected local/in-process embedding provider.
    pub fn with_embedding_provider(
        store: Store,
        cursor_keys: impl Into<CursorSigningKeys>,
        provider: Arc<dyn EmbeddingProvider>,
    ) -> Result<Self, AppError> {
        store.configure_embeddings(provider)?;
        Ok(Self::new(store, cursor_keys))
    }

    pub fn namespaces(&self, auth: &AuthContext) -> Result<NamespacesOutput, AppError> {
        require_scope(auth, "memory:read")?;
        Ok(NamespacesOutput {
            namespaces: self.store.namespace_counts(auth)?,
        })
    }

    /// Replication history for the operator's log window. It carries counts and replica IDs
    /// only, never memory content.
    pub fn replication_log(
        &self,
        auth: &AuthContext,
    ) -> Result<crate::domain::ReplicationLogOutput, AppError> {
        require_scope(auth, "memory:read")?;
        self.store.replication_log(100)
    }

    pub fn catalog(
        &self,
        auth: &AuthContext,
        input: CatalogInput,
    ) -> Result<CatalogOutput, AppError> {
        require_scope(auth, "memory:read")?;
        let normalized = input.normalize()?;
        authorize_namespace(auth, &normalized.namespace)?;
        let now = Utc::now().timestamp();
        let binding_digest = catalog_cursor_binding_digest(&normalized);
        let after = match normalized.cursor.as_deref() {
            Some(token) => {
                let payload = self.decode_catalog_cursor_at(token, now)?;
                if payload.owner_id != auth.owner_id
                    || payload.client_id != auth.client_id
                    || payload.namespace != normalized.namespace
                    || payload.binding_digest != binding_digest
                {
                    return Err(invalid(
                        "cursor",
                        "cursor does not match this catalog request",
                    ));
                }
                Some(CatalogAnchor {
                    updated_at: payload.updated_at,
                    memory_id: payload.memory_id,
                })
            }
            None => None,
        };
        let page = self.store.catalog_page(CatalogRequest {
            auth,
            namespace: &normalized.namespace,
            limit: normalized.limit,
            kinds: normalized.kinds.as_deref(),
            tags_any: normalized.tags_any.as_deref(),
            after: after.as_ref(),
        })?;
        let next_cursor = match page.next_anchor {
            Some(anchor) => Some(self.encode_catalog_cursor(CatalogCursorPayload {
                domain: CATALOG_CURSOR_DOMAIN.to_owned(),
                version: CATALOG_CURSOR_VERSION,
                owner_id: auth.owner_id.clone(),
                client_id: auth.client_id.clone(),
                namespace: normalized.namespace,
                binding_digest,
                updated_at: anchor.updated_at,
                memory_id: anchor.memory_id,
                expires_at: now.saturating_add(CATALOG_CURSOR_TTL_SECONDS),
            })?),
            None => None,
        };
        Ok(CatalogOutput {
            items: page.items,
            next_cursor,
            total_count: page.total_count,
        })
    }

    pub fn catalog_get(
        &self,
        auth: &AuthContext,
        input: GetInput,
    ) -> Result<CatalogGetOutput, AppError> {
        require_scope(auth, "memory:read")?;
        let namespace_value = input
            .namespace
            .as_deref()
            .ok_or_else(|| invalid("namespace", "namespace is required for catalog detail"))?;
        let namespace = normalize_namespace(Some(namespace_value))?;
        let id = validate_uuid(&input.memory_id, "memory_id")?;
        authorize_namespace(auth, &namespace)?;
        let (memory, has_unresolved_conflict) =
            self.store.catalog_get_record(auth, &id, &namespace)?;
        Ok(CatalogGetOutput {
            memory,
            has_unresolved_conflict,
        })
    }

    pub fn catalog_update(
        &self,
        auth: &AuthContext,
        input: CatalogUpdateInput,
    ) -> Result<CatalogUpdateOutput, AppError> {
        require_scope(auth, "memory:write")?;
        let namespace = input.normalized_namespace()?;
        authorize_namespace(auth, &namespace)?;
        let patch_input = input.patch;
        let id = validate_uuid(&patch_input.memory_id, "memory_id")?;
        validate_revision(patch_input.expected_revision)?;
        if patch_input.content.is_none()
            && patch_input.title.is_none()
            && patch_input.kind.is_none()
            && patch_input.tags.is_none()
            && patch_input.confidence.is_none()
            && patch_input.importance.is_none()
            && patch_input.expires_at.is_none()
        {
            return Err(invalid(
                "update",
                "at least one mutable field must be supplied",
            ));
        }
        let content = patch_input
            .content
            .as_deref()
            .map(validate_content)
            .transpose()?;
        let title = patch_input
            .title
            .as_ref()
            .map(|value| validate_title(value.as_deref()))
            .transpose()?;
        let tags = patch_input
            .tags
            .as_deref()
            .map(|value| normalize_tags(Some(value)))
            .transpose()?;
        let confidence = patch_input
            .confidence
            .map(|value| validate_confidence(Some(value), 0.5, "confidence"))
            .transpose()?;
        let importance = patch_input
            .importance
            .map(|value| validate_confidence(Some(value), 0.5, "importance"))
            .transpose()?;
        let expires_at = match patch_input.expires_at.as_ref() {
            Some(Some(value)) => Some(Some(
                parse_expiry(Some(value))?
                    .ok_or_else(|| invalid("expires_at", "invalid expiry"))?,
            )),
            Some(None) => Some(None),
            None => None,
        };
        if expires_at
            .as_ref()
            .and_then(|value| value.as_deref())
            .is_some_and(is_expiry_in_past)
        {
            return Err(invalid("expires_at", "expires_at must be in the future"));
        }
        let patch = UpdatePatch {
            content,
            title,
            kind: patch_input.kind,
            tags,
            confidence,
            importance,
            expires_at,
        };
        let result = self.store.catalog_update_record(
            auth,
            &id,
            &namespace,
            patch_input.expected_revision,
            patch,
        )?;
        Ok(CatalogUpdateOutput {
            memory: result.memory,
            updated: result.updated,
            has_unresolved_conflict: false,
        })
    }

    pub fn search(&self, auth: &AuthContext, input: SearchInput) -> Result<SearchOutput, AppError> {
        require_scope(auth, "memory:read")?;
        let query = input.query.trim();
        let query_length = query.chars().count();
        if !(1..=2000).contains(&query_length) {
            return Err(invalid("query", "query must contain 1 to 2,000 characters"));
        }
        let namespace = normalize_namespace(input.namespace.as_deref())?;
        authorize_namespace(auth, &namespace)?;
        let limit = usize::from(input.limit.unwrap_or(8));
        if !(1..=20).contains(&limit) {
            return Err(invalid("limit", "limit must be between 1 and 20"));
        }
        if input.include_expired.unwrap_or(false) {
            return Err(AppError::Forbidden);
        }
        if input.kinds.as_ref().is_some_and(|items| items.len() > 7) {
            return Err(invalid("kinds", "at most 7 kinds may be supplied"));
        }
        let normalized_tags = match input.tags_any.as_deref() {
            Some(tags) => {
                if tags.is_empty() {
                    return Err(invalid(
                        "tags_any",
                        "tags_any must contain at least one tag when supplied",
                    ));
                }
                Some(normalize_tags(Some(tags))?)
            }
            None => None,
        };
        let filter_digest = match input.mode {
            None => digest_json(&(
                query.to_lowercase(),
                &namespace,
                limit,
                &input.kinds,
                &normalized_tags,
                input.include_expired.unwrap_or(false),
            )),
            Some(mode) => {
                let requested_mode = match mode {
                    crate::domain::SearchMode::Lexical => "lexical",
                    crate::domain::SearchMode::Semantic => "semantic",
                    crate::domain::SearchMode::Hybrid => "hybrid",
                };
                digest_json(&(
                    EXPLICIT_SEARCH_CURSOR_DOMAIN,
                    EXPLICIT_SEARCH_CURSOR_VERSION,
                    requested_mode,
                    query.to_lowercase(),
                    &namespace,
                    limit,
                    &input.kinds,
                    &normalized_tags,
                    input.include_expired.unwrap_or(false),
                ))
            }
        };
        let offset = if let Some(token) = input.cursor.as_deref() {
            let payload = self.decode_cursor(token)?;
            if payload.owner_id != auth.owner_id
                || payload.client_id != auth.client_id
                || payload.namespace != namespace
                || payload.filter_digest != filter_digest
            {
                return Err(invalid(
                    "cursor",
                    "cursor does not match this search request",
                ));
            }
            if payload.expires_at < Utc::now().timestamp() {
                return Err(invalid("cursor", "cursor has expired"));
            }
            payload.offset
        } else {
            0
        };
        let mut output = match input.mode {
            Some(mode) => self.store.search_records_mode(
                SearchRequest {
                    auth,
                    namespace: &namespace,
                    query,
                    kinds: input.kinds.as_deref(),
                    tags_any: normalized_tags.as_deref(),
                    query_embedding: None,
                    page: SearchPage { offset, limit },
                },
                mode,
            )?,
            None => {
                let query_embedding = self.store.embed_query(query);
                self.store.search_records_semantic(SearchRequest {
                    auth,
                    namespace: &namespace,
                    query,
                    kinds: input.kinds.as_deref(),
                    tags_any: normalized_tags.as_deref(),
                    query_embedding: query_embedding.as_deref(),
                    page: SearchPage { offset, limit },
                })?
            }
        };
        if output.next_cursor.is_some() {
            output.next_cursor = Some(self.encode_cursor(CursorPayload {
                owner_id: auth.owner_id.clone(),
                client_id: auth.client_id.clone(),
                namespace,
                filter_digest,
                offset: offset.saturating_add(output.results.len()),
                expires_at: Utc::now().timestamp() + 3600,
            })?);
        }
        Ok(output)
    }

    pub fn get(&self, auth: &AuthContext, input: GetInput) -> Result<GetOutput, AppError> {
        require_scope(auth, "memory:read")?;
        let id = validate_uuid(&input.memory_id, "memory_id")?;
        let namespace = normalize_namespace(input.namespace.as_deref())?;
        if !auth.allows_namespace(&namespace) {
            return Ok(GetOutput { memory: None });
        }
        Ok(GetOutput {
            memory: self.store.get_record(auth, &id, &namespace)?,
        })
    }

    pub fn save(&self, auth: &AuthContext, input: SaveInput) -> Result<SaveOutput, AppError> {
        require_scope(auth, "memory:write")?;
        let namespace = normalize_namespace(input.namespace.as_deref())?;
        authorize_namespace(auth, &namespace)?;
        let content = validate_content(&input.content)?;
        let title = validate_title(input.title.as_deref())?;
        let tags = normalize_tags(input.tags.as_deref())?;
        let confidence = validate_confidence(input.confidence, 1.0, "confidence")?;
        let importance = validate_confidence(input.importance, 0.5, "importance")?;
        let expires_at = parse_expiry(input.expires_at.as_deref())?;
        if expires_at.as_deref().is_some_and(is_expiry_in_past) {
            return Err(invalid("expires_at", "expires_at must be in the future"));
        }
        let request_id = validate_request_id(input.client_request_id.as_deref())?;
        let kind = input.kind.unwrap_or_default();
        let provenance = input.provenance.unwrap_or_default();
        let normalized_request = (
            &namespace,
            &content,
            &title,
            kind,
            &tags,
            confidence,
            importance,
            provenance,
            &expires_at,
        );
        let fingerprint = digest_json(&normalized_request);
        let now = now_rfc3339();
        let memory = Memory {
            id: Uuid::now_v7().to_string(),
            namespace,
            content,
            title,
            kind,
            tags,
            confidence,
            importance,
            provenance,
            source_client: auth.client_id.clone(),
            created_at: now.clone(),
            updated_at: now,
            expires_at,
            revision: 1,
            deleted_at: None,
            version_event_id: None,
        };
        let (memory, created) =
            self.store
                .save_record(auth, memory, request_id.as_deref(), &fingerprint)?;
        Ok(SaveOutput { memory, created })
    }

    pub fn update(&self, auth: &AuthContext, input: UpdateInput) -> Result<UpdateOutput, AppError> {
        require_scope(auth, "memory:write")?;
        let id = validate_uuid(&input.memory_id, "memory_id")?;
        validate_revision(input.expected_revision)?;
        let namespace = self
            .store
            .namespace_for_record(auth, &id)?
            .ok_or(AppError::NotFound)?;
        if !auth.allows_namespace(&namespace) {
            return Err(AppError::NotFound);
        }
        if input.content.is_none()
            && input.title.is_none()
            && input.kind.is_none()
            && input.tags.is_none()
            && input.confidence.is_none()
            && input.importance.is_none()
            && input.expires_at.is_none()
        {
            return Err(invalid(
                "update",
                "at least one mutable field must be supplied",
            ));
        }
        let content = input.content.as_deref().map(validate_content).transpose()?;
        let title = input
            .title
            .as_ref()
            .map(|value| validate_title(value.as_deref()))
            .transpose()?;
        let tags = input
            .tags
            .as_deref()
            .map(|value| normalize_tags(Some(value)))
            .transpose()?;
        let confidence = input
            .confidence
            .map(|value| validate_confidence(Some(value), 0.5, "confidence"))
            .transpose()?;
        let importance = input
            .importance
            .map(|value| validate_confidence(Some(value), 0.5, "importance"))
            .transpose()?;
        let expires_at = match input.expires_at.as_ref() {
            Some(Some(value)) => Some(Some(
                parse_expiry(Some(value))?
                    .ok_or_else(|| invalid("expires_at", "invalid expiry"))?,
            )),
            Some(None) => Some(None),
            None => None,
        };
        if expires_at
            .as_ref()
            .and_then(|value| value.as_deref())
            .is_some_and(is_expiry_in_past)
        {
            return Err(invalid("expires_at", "expires_at must be in the future"));
        }
        let patch = UpdatePatch {
            content,
            title,
            kind: input.kind,
            tags,
            confidence,
            importance,
            expires_at,
        };
        self.store
            .update_record(auth, &id, &namespace, input.expected_revision, patch)
    }

    pub fn delete(&self, auth: &AuthContext, input: DeleteInput) -> Result<DeleteOutput, AppError> {
        require_scope(auth, "memory:delete")?;
        let id = validate_uuid(&input.memory_id, "memory_id")?;
        validate_revision(input.expected_revision)?;
        let namespace = normalize_namespace(input.namespace.as_deref())?;
        if !auth.allows_namespace(&namespace) {
            return Err(AppError::NotFound);
        }
        self.store
            .delete_record(auth, &id, &namespace, input.expected_revision)
    }

    fn encode_cursor(&self, payload: CursorPayload) -> Result<String, AppError> {
        let json = serde_json::to_vec(&payload).map_err(|_| AppError::TemporarilyUnavailable)?;
        let mut mac = HmacSha256::new_from_slice(&self.cursor_keys.current)
            .map_err(|_| AppError::TemporarilyUnavailable)?;
        mac.update(&json);
        let signature = mac.finalize().into_bytes();
        Ok(format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(json),
            URL_SAFE_NO_PAD.encode(signature)
        ))
    }

    fn decode_cursor(&self, cursor: &str) -> Result<CursorPayload, AppError> {
        self.decode_cursor_at(cursor, Utc::now().timestamp())
    }

    fn decode_cursor_at(&self, cursor: &str, now: i64) -> Result<CursorPayload, AppError> {
        let (encoded, signature) = cursor
            .split_once('.')
            .ok_or_else(|| invalid("cursor", "cursor is malformed"))?;
        let json = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| invalid("cursor", "cursor is malformed"))?;
        let signature = URL_SAFE_NO_PAD
            .decode(signature)
            .map_err(|_| invalid("cursor", "cursor is malformed"))?;
        let current_valid = verify_cursor_signature(&self.cursor_keys.current, &json, &signature)?;
        let previous_valid = if current_valid {
            false
        } else if let Some(previous) = self
            .cursor_keys
            .previous
            .as_ref()
            .filter(|previous| now < previous.valid_until)
        {
            verify_cursor_signature(&previous.secret, &json, &signature)?
        } else {
            false
        };
        if !current_valid && !previous_valid {
            return Err(invalid("cursor", "cursor signature is invalid"));
        }
        serde_json::from_slice(&json).map_err(|_| invalid("cursor", "cursor is malformed"))
    }
}

fn catalog_cursor_binding_digest(input: &crate::domain::NormalizedCatalogInput) -> String {
    digest_json(&(
        CATALOG_CURSOR_DOMAIN,
        CATALOG_CURSOR_VERSION,
        &input.namespace,
        input.limit,
        &input.kinds,
        &input.tags_any,
        CATALOG_CURSOR_SORT,
    ))
}

fn validate_catalog_cursor_anchor(updated_at: &str, memory_id: &str) -> Result<String, AppError> {
    chrono::DateTime::parse_from_rfc3339(updated_at)
        .map_err(|_| invalid("cursor", "cursor anchor is invalid"))?;
    // Preserve the exact canonical ordering key; UUID normalization can skip ties.
    Uuid::parse_str(memory_id).map_err(|_| invalid("cursor", "cursor anchor is invalid"))?;
    Ok(memory_id.to_owned())
}

impl MemoryService {
    fn encode_catalog_cursor(&self, mut payload: CatalogCursorPayload) -> Result<String, AppError> {
        if self.cursor_keys.current.is_empty()
            || payload.domain != CATALOG_CURSOR_DOMAIN
            || payload.version != CATALOG_CURSOR_VERSION
        {
            return Err(invalid("cursor", "catalog cursor is invalid"));
        }
        payload.memory_id =
            validate_catalog_cursor_anchor(&payload.updated_at, &payload.memory_id)?;
        let json = serde_json::to_vec(&payload).map_err(|_| AppError::TemporarilyUnavailable)?;
        let mut mac = HmacSha256::new_from_slice(&self.cursor_keys.current)
            .map_err(|_| invalid("cursor", "catalog cursor signing key is invalid"))?;
        mac.update(&json);
        Ok(format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(json),
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        ))
    }

    fn decode_catalog_cursor_at(
        &self,
        cursor: &str,
        now: i64,
    ) -> Result<CatalogCursorPayload, AppError> {
        if self.cursor_keys.current.is_empty() {
            return Err(invalid("cursor", "catalog cursor signing key is invalid"));
        }
        let (encoded, encoded_signature) = cursor
            .split_once('.')
            .ok_or_else(|| invalid("cursor", "cursor is malformed"))?;
        let json = URL_SAFE_NO_PAD
            .decode(encoded)
            .map_err(|_| invalid("cursor", "cursor is malformed"))?;
        let signature = URL_SAFE_NO_PAD
            .decode(encoded_signature)
            .map_err(|_| invalid("cursor", "cursor is malformed"))?;
        let current_valid = verify_cursor_signature(&self.cursor_keys.current, &json, &signature)
            .map_err(|_| invalid("cursor", "cursor signature is invalid"))?;
        let previous_valid = if current_valid {
            false
        } else if let Some(previous) = self
            .cursor_keys
            .previous
            .as_ref()
            .filter(|previous| now < previous.valid_until && !previous.secret.is_empty())
        {
            verify_cursor_signature(&previous.secret, &json, &signature)
                .map_err(|_| invalid("cursor", "cursor signature is invalid"))?
        } else {
            false
        };
        if !current_valid && !previous_valid {
            return Err(invalid("cursor", "cursor signature is invalid"));
        }
        let mut payload: CatalogCursorPayload =
            serde_json::from_slice(&json).map_err(|_| invalid("cursor", "cursor is malformed"))?;
        if payload.domain != CATALOG_CURSOR_DOMAIN || payload.version != CATALOG_CURSOR_VERSION {
            return Err(invalid("cursor", "cursor domain is invalid"));
        }
        if payload.expires_at <= now {
            return Err(invalid("cursor", "cursor has expired"));
        }
        payload.memory_id =
            validate_catalog_cursor_anchor(&payload.updated_at, &payload.memory_id)?;
        Ok(payload)
    }
}

fn verify_cursor_signature(secret: &[u8], json: &[u8], signature: &[u8]) -> Result<bool, AppError> {
    let mut mac =
        HmacSha256::new_from_slice(secret).map_err(|_| AppError::TemporarilyUnavailable)?;
    mac.update(json);
    Ok(mac.verify_slice(signature).is_ok())
}

fn require_scope(auth: &AuthContext, scope: &str) -> Result<(), AppError> {
    if auth.has_scope(scope) {
        Ok(())
    } else {
        Err(AppError::Forbidden)
    }
}

fn authorize_namespace(auth: &AuthContext, namespace: &str) -> Result<(), AppError> {
    if auth.allows_namespace(namespace) {
        Ok(())
    } else {
        Err(AppError::Forbidden)
    }
}

fn digest_json<T: Serialize>(value: &T) -> String {
    let serialized = serde_json::to_vec(value).unwrap_or_default();
    hex::encode(Sha256::digest(serialized))
}

fn is_expiry_in_past(value: &str) -> bool {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|time| time <= Utc::now())
        .unwrap_or(true)
}

/// Prepare and authorize a transfer before any ledger replay lookup.
pub(crate) fn prepare_transfer(
    auth: &AuthContext,
    input: crate::domain::TransferInput,
) -> Result<crate::domain::NormalizedTransferInput, crate::domain::AppError> {
    let source_memory_id = crate::domain::validate_uuid(&input.memory_id, "memory_id")?;
    let expected_revision = crate::domain::validate_revision(input.expected_revision)?;
    let source_namespace = transfer_namespace(&input.source_namespace, "source_namespace")?;
    let destination_namespace =
        transfer_namespace(&input.destination_namespace, "destination_namespace")?;
    let client_request_id = crate::domain::validate_request_id(Some(
        input.client_request_id.as_str(),
    ))?
    .ok_or_else(|| crate::domain::invalid("client_request_id", "client_request_id is required"))?;

    if input.operation == crate::domain::TransferOperation::Move {
        if input.confirm_move != Some(true) {
            return Err(crate::domain::invalid(
                "confirm_move",
                "confirm_move must be true for a move",
            ));
        }
        if source_namespace == destination_namespace {
            return Err(crate::domain::invalid(
                "destination_namespace",
                "move requires distinct source and destination namespaces",
            ));
        }
    }

    require_scope(auth, "memory:read")?;
    require_scope(auth, "memory:write")?;
    if input.operation == crate::domain::TransferOperation::Move {
        require_scope(auth, "memory:delete")?;
    }
    authorize_namespace(auth, &source_namespace)?;
    authorize_namespace(auth, &destination_namespace)?;

    let mut normalized = crate::domain::NormalizedTransferInput {
        source_memory_id,
        source_namespace,
        destination_namespace,
        expected_revision,
        operation: input.operation,
        client_request_id,
        confirm_move: input.confirm_move,
        request_fingerprint: String::new(),
    };
    normalized.request_fingerprint = transfer_fingerprint(&normalized);
    Ok(normalized)
}

fn transfer_namespace(value: &str, field: &str) -> Result<String, crate::domain::AppError> {
    crate::domain::normalize_namespace(Some(value)).map_err(|error| match error {
        crate::domain::AppError::InvalidArgument { message, .. } => {
            crate::domain::invalid(field, &message)
        }
        other => other,
    })
}

pub(crate) fn transfer_fingerprint(request: &crate::domain::NormalizedTransferInput) -> String {
    #[derive(Serialize)]
    struct TransferFingerprint<'a> {
        domain: &'static str,
        operation: crate::domain::TransferOperation,
        source_memory_id: &'a str,
        source_namespace: &'a str,
        destination_namespace: &'a str,
        expected_revision: i64,
    }

    digest_json(&TransferFingerprint {
        domain: "memory-transfer:v1",
        operation: request.operation,
        source_memory_id: &request.source_memory_id,
        source_namespace: &request.source_namespace,
        destination_namespace: &request.destination_namespace,
        expected_revision: request.expected_revision,
    })
}

/// Reconstruct the original committed receipt without consulting current state.
pub(crate) fn transfer_result(
    request: &crate::domain::NormalizedTransferInput,
    historical_memory: crate::domain::Memory,
    replayed: bool,
) -> Result<crate::domain::TransferOutput, crate::domain::AppError> {
    let source_id = crate::domain::validate_uuid(&request.source_memory_id, "memory_id")
        .map_err(|_| crate::domain::AppError::TemporarilyUnavailable)?;
    let destination_id = crate::domain::validate_uuid(&historical_memory.id, "memory.id")
        .map_err(|_| crate::domain::AppError::TemporarilyUnavailable)?;
    // Historical expiry may now be past, but malformed original timestamps are not receipts.
    for timestamp in [&historical_memory.created_at, &historical_memory.updated_at]
        .into_iter()
        .chain(historical_memory.expires_at.as_ref())
    {
        chrono::DateTime::parse_from_rfc3339(timestamp)
            .map_err(|_| crate::domain::AppError::TemporarilyUnavailable)?;
    }
    if historical_memory.namespace != request.destination_namespace
        || destination_id == source_id
        || historical_memory.revision != 1
        || historical_memory.deleted_at.is_some()
    {
        return Err(crate::domain::AppError::TemporarilyUnavailable);
    }

    Ok(crate::domain::TransferOutput {
        operation: request.operation,
        source_memory_id: request.source_memory_id.clone(),
        source_namespace: request.source_namespace.clone(),
        destination_namespace: request.destination_namespace.clone(),
        memory: historical_memory,
        source_deleted_at_commit: request.operation == crate::domain::TransferOperation::Move,
        replayed,
    })
}

impl MemoryService {
    pub fn transfer(
        &self,
        auth: &AuthContext,
        input: crate::domain::TransferInput,
    ) -> Result<crate::domain::TransferOutput, AppError> {
        let request = prepare_transfer(auth, input)?;
        self.store.transfer(auth, request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::SearchMode;
    use std::collections::HashSet;
    use tempfile::tempdir;

    fn catalog_cursor_service(
        directory: &tempfile::TempDir,
        keys: impl Into<CursorSigningKeys>,
    ) -> MemoryService {
        let path = directory.path().join("catalog-cursor.duckdb");
        let db_path = path.display().to_string();
        let store = Store::open(&path, "catalog-cursor-test-replica", 100)
            .unwrap_or_else(|error| panic!("open catalog cursor test database {db_path}: {error}"));
        MemoryService::new(store, keys)
    }

    fn catalog_cursor_input(
        namespace: &str,
        limit: Option<u8>,
        cursor: Option<String>,
        kinds: Option<Vec<crate::domain::MemoryKind>>,
        tags_any: Option<Vec<String>>,
    ) -> CatalogInput {
        CatalogInput {
            namespace: namespace.into(),
            limit,
            cursor,
            kinds,
            tags_any,
        }
    }

    fn catalog_cursor_save(service: &MemoryService, owner: &AuthContext, content: &str) -> Memory {
        service
            .save(
                owner,
                crate::domain::SaveInput {
                    content: content.into(),
                    namespace: Some("shared".into()),
                    title: None,
                    kind: Some(crate::domain::MemoryKind::Fact),
                    tags: Some(vec!["BLUE".into()]),
                    confidence: None,
                    importance: None,
                    provenance: None,
                    expires_at: None,
                    client_request_id: None,
                },
            )
            .expect("save synthetic catalog cursor memory")
            .memory
    }

    fn catalog_cursor_payload(
        auth: &AuthContext,
        input: &crate::domain::NormalizedCatalogInput,
        anchor: &Memory,
    ) -> CatalogCursorPayload {
        CatalogCursorPayload {
            domain: CATALOG_CURSOR_DOMAIN.into(),
            version: CATALOG_CURSOR_VERSION,
            owner_id: auth.owner_id.clone(),
            client_id: auth.client_id.clone(),
            namespace: input.namespace.clone(),
            binding_digest: catalog_cursor_binding_digest(input),
            updated_at: anchor.updated_at.clone(),
            memory_id: anchor.id.clone(),
            expires_at: Utc::now().timestamp() + CATALOG_CURSOR_TTL_SECONDS,
        }
    }

    fn catalog_cursor_sign_with(secret: &[u8], payload: &CatalogCursorPayload) -> String {
        let json = serde_json::to_vec(payload).expect("serialize synthetic signed catalog cursor");
        let mut mac =
            HmacSha256::new_from_slice(secret).expect("initialize synthetic cursor signing key");
        mac.update(&json);
        format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(json),
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        )
    }

    use crate::embedding::{EmbeddingModel, EmbeddingProvider};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    struct S03cFailingEmbeddingProvider {
        calls: AtomicUsize,
    }

    impl EmbeddingProvider for S03cFailingEmbeddingProvider {
        fn model(&self) -> EmbeddingModel {
            EmbeddingModel {
                name: "s03c-test".into(),
                version: "1".into(),
                dimension: 3,
            }
        }

        fn embed(&self, _text: &str) -> Result<Vec<f32>, String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            Err("provider-private-test-detail".into())
        }
    }

    fn s03c_test_service(
        directory: &tempfile::TempDir,
    ) -> (MemoryService, Arc<S03cFailingEmbeddingProvider>) {
        let store = Store::open(
            &directory.path().join("s03c-service.duckdb"),
            "s03c-service-test-replica",
            1_000_000,
        )
        .expect("open temporary S03C DuckDB file");
        let provider = Arc::new(S03cFailingEmbeddingProvider {
            calls: AtomicUsize::new(0),
        });
        let service =
            MemoryService::with_embedding_provider(store, vec![0x53; 32], provider.clone())
                .expect("configure synthetic S03C provider");
        (service, provider)
    }

    fn s03c_search_input(mode: Option<SearchMode>) -> SearchInput {
        SearchInput {
            query: "test query".into(),
            namespace: Some("shared".into()),
            limit: Some(8),
            kinds: None,
            tags_any: None,
            include_expired: None,
            cursor: None,
            mode,
        }
    }

    struct S04SearchCursorEmbeddingProvider {
        calls: AtomicUsize,
        fail: std::sync::atomic::AtomicBool,
    }

    impl EmbeddingProvider for S04SearchCursorEmbeddingProvider {
        fn model(&self) -> EmbeddingModel {
            EmbeddingModel {
                name: "s04-search-cursor-test".into(),
                version: "1".into(),
                dimension: 3,
            }
        }

        fn embed(&self, _text: &str) -> Result<Vec<f32>, String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                Err("synthetic S04 embedding failure".into())
            } else {
                Ok(vec![1.0, 0.0, 0.0])
            }
        }
    }

    fn s04_search_cursor_service(
        directory: &tempfile::TempDir,
        key: Vec<u8>,
    ) -> (MemoryService, Arc<S04SearchCursorEmbeddingProvider>) {
        let path = directory.path().join("s04-search-cursor.duckdb");
        let store = Store::open(&path, "s04-search-cursor-test-replica", 1_000_000)
            .unwrap_or_else(|error| panic!("open temporary S04 search cursor store: {error}"));
        let provider = Arc::new(S04SearchCursorEmbeddingProvider {
            calls: AtomicUsize::new(0),
            fail: std::sync::atomic::AtomicBool::new(false),
        });
        let service = MemoryService::with_embedding_provider(store, key, provider.clone())
            .expect("configure deterministic synthetic S04 embeddings");
        (service, provider)
    }

    fn s04_search_cursor_input(mode: Option<SearchMode>, cursor: Option<String>) -> SearchInput {
        SearchInput {
            query: "cursor".into(),
            namespace: Some("shared".into()),
            limit: Some(1),
            kinds: None,
            tags_any: None,
            include_expired: None,
            cursor,
            mode,
        }
    }

    fn s04_search_cursor_modes() -> [Option<SearchMode>; 4] {
        [
            None,
            Some(SearchMode::Lexical),
            Some(SearchMode::Semantic),
            Some(SearchMode::Hybrid),
        ]
    }

    fn s04_tamper_search_cursor_signature(token: &str) -> String {
        let (payload, signature) = token
            .split_once('.')
            .expect("signed cursor contains a separator");
        let first = signature
            .as_bytes()
            .first()
            .copied()
            .expect("signed cursor has a signature");
        let replacement = if first == b'A' { 'B' } else { 'A' };
        format!("{payload}.{replacement}{}", &signature[1..])
    }

    use std::sync::atomic::AtomicBool;

    fn search_test_service(
        directory: &tempfile::TempDir,
        label: &str,
        provider: Arc<dyn EmbeddingProvider>,
    ) -> MemoryService {
        let path = directory.path().join(format!("{label}.duckdb"));
        let store = Store::open(&path, &format!("search-mode-{label}"), 100)
            .unwrap_or_else(|error| panic!("open search test database: {error}"));
        MemoryService::with_embedding_provider(store, vec![0x53; 32], provider)
            .expect("configure deterministic search test embeddings")
    }

    fn save_search_memory(
        service: &MemoryService,
        auth: &AuthContext,
        namespace: &str,
        content: &str,
        title: Option<&str>,
        tags: &[&str],
        kind: Option<crate::domain::MemoryKind>,
    ) -> Memory {
        service
            .save(
                auth,
                SaveInput {
                    content: content.to_owned(),
                    namespace: Some(namespace.to_owned()),
                    title: title.map(str::to_owned),
                    kind,
                    tags: Some(tags.iter().map(|tag| (*tag).to_owned()).collect()),
                    confidence: None,
                    importance: None,
                    provenance: None,
                    expires_at: None,
                    client_request_id: None,
                },
            )
            .expect("save search fixture")
            .memory
    }

    fn update_search_memory(
        service: &MemoryService,
        auth: &AuthContext,
        namespace: &str,
        memory: &Memory,
        content: Option<String>,
        title: Option<Option<String>>,
        tags: Option<Vec<String>>,
    ) -> Memory {
        service
            .catalog_update(
                auth,
                CatalogUpdateInput {
                    namespace: namespace.to_owned(),
                    patch: UpdateInput {
                        memory_id: memory.id.clone(),
                        expected_revision: memory.revision,
                        content,
                        title,
                        kind: None,
                        tags,
                        confidence: None,
                        importance: None,
                        expires_at: None,
                    },
                },
            )
            .expect("catalog-update search fixture")
            .memory
    }

    fn search_input(
        namespace: &str,
        query: &str,
        mode: SearchMode,
        kinds: Option<Vec<crate::domain::MemoryKind>>,
        tags_any: Option<Vec<String>>,
    ) -> SearchInput {
        SearchInput {
            query: query.to_owned(),
            namespace: Some(namespace.to_owned()),
            limit: Some(20),
            kinds,
            tags_any,
            include_expired: None,
            cursor: None,
            mode: Some(mode),
        }
    }

    fn search_projection(
        service: &MemoryService,
        auth: &AuthContext,
        namespace: &str,
        query: &str,
        mode: SearchMode,
        kinds: Option<Vec<crate::domain::MemoryKind>>,
        tags_any: Option<Vec<String>>,
    ) -> SearchOutput {
        let output = service
            .search(auth, search_input(namespace, query, mode, kinds, tags_any))
            .expect("search projection fixture");
        for result in &output.results {
            let canonical = service
                .catalog_get(
                    auth,
                    GetInput {
                        memory_id: result.memory.id.clone(),
                        namespace: Some(namespace.to_owned()),
                    },
                )
                .expect("fetch canonical catalog record")
                .memory
                .expect("search result has canonical record");
            assert_eq!(result.memory.id, canonical.id);
            assert_eq!(result.memory.revision, canonical.revision);
            assert_eq!(result.memory.content, canonical.content);
            assert_eq!(result.memory.title, canonical.title);
            assert_eq!(result.memory.tags, canonical.tags);
        }
        output
    }

    fn search_result_ids(output: &SearchOutput) -> HashSet<String> {
        output
            .results
            .iter()
            .map(|result| result.memory.id.clone())
            .collect()
    }

    fn assert_only_search_result(output: &SearchOutput, expected_id: &str) {
        assert_eq!(
            search_result_ids(output),
            HashSet::from([expected_id.to_owned()])
        );
    }

    fn different_memory_kind(except: &crate::domain::MemoryKind) -> crate::domain::MemoryKind {
        match except {
            crate::domain::MemoryKind::Fact => crate::domain::MemoryKind::Preference,
            _ => crate::domain::MemoryKind::Fact,
        }
    }

    #[test]
    fn search_mode_projection_updates_filters_and_isolation() {
        let directory = tempdir().expect("temporary search database directory");
        let service =
            search_test_service(&directory, "projection", Arc::new(TestEmbeddingProvider));
        let owner = auth();

        let content_memory = save_search_memory(
            &service,
            &owner,
            "shared",
            "cobalt oldcontent car",
            Some("content fixture title"),
            &["contenttag"],
            None,
        );
        let title_memory = save_search_memory(
            &service,
            &owner,
            "shared",
            "ordinary title fixture body",
            Some("oldtitle car"),
            &["titletag"],
            None,
        );
        let tags_memory = save_search_memory(
            &service,
            &owner,
            "shared",
            "ordinary tag fixture body",
            Some("tag fixture title"),
            &["oldtag", "car"],
            None,
        );

        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let created = search_projection(&service, &owner, "shared", "car", mode, None, None);
            assert_eq!(
                search_result_ids(&created),
                HashSet::from([
                    content_memory.id.clone(),
                    title_memory.id.clone(),
                    tags_memory.id.clone()
                ])
            );
        }

        let content_current = update_search_memory(
            &service,
            &owner,
            "shared",
            &content_memory,
            Some("cobalt newcontent cantonese".to_owned()),
            None,
            None,
        );
        let title_current = update_search_memory(
            &service,
            &owner,
            "shared",
            &title_memory,
            None,
            Some(Some("newtitle cantonese".to_owned())),
            None,
        );
        let tags_current = update_search_memory(
            &service,
            &owner,
            "shared",
            &tags_memory,
            None,
            None,
            Some(vec!["newtag".to_owned(), "cantonese".to_owned()]),
        );
        assert_eq!(content_current.revision, content_memory.revision + 1);
        assert_eq!(title_current.revision, title_memory.revision + 1);
        assert_eq!(tags_current.revision, tags_memory.revision + 1);
        assert_eq!(title_current.title.as_deref(), Some("newtitle cantonese"));
        assert_eq!(
            tags_current.tags,
            vec!["newtag".to_owned(), "cantonese".to_owned()]
        );

        let edited_ids = [
            content_current.id.as_str(),
            title_current.id.as_str(),
            tags_current.id.as_str(),
        ];
        let modes = [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ];
        for mode in modes {
            let current =
                search_projection(&service, &owner, "shared", "cantonese", mode, None, None);
            let current_ids = search_result_ids(&current);
            for id in edited_ids {
                assert!(
                    current_ids.contains(id),
                    "{mode:?} omitted current record {id}"
                );
            }
        }

        for (old_term, id) in [
            ("oldcontent", content_current.id.as_str()),
            ("oldtitle", title_current.id.as_str()),
            ("oldtag", tags_current.id.as_str()),
        ] {
            let lexical = search_projection(
                &service,
                &owner,
                "shared",
                old_term,
                SearchMode::Lexical,
                None,
                None,
            );
            assert!(!search_result_ids(&lexical).contains(id));
        }
        for (new_term, id) in [
            ("newcontent", content_current.id.as_str()),
            ("newtitle", title_current.id.as_str()),
            ("newtag", tags_current.id.as_str()),
        ] {
            let lexical = search_projection(
                &service,
                &owner,
                "shared",
                new_term,
                SearchMode::Lexical,
                None,
                None,
            );
            assert!(search_result_ids(&lexical).contains(id));
        }
        let old_domain = search_projection(
            &service,
            &owner,
            "shared",
            "car",
            SearchMode::Semantic,
            None,
            None,
        );
        for id in edited_ids {
            assert!(!search_result_ids(&old_domain).contains(id));
        }
        for (query, id) in [
            ("newcontent", content_current.id.as_str()),
            ("newtitle", title_current.id.as_str()),
            ("newtag", tags_current.id.as_str()),
        ] {
            let hybrid = search_projection(
                &service,
                &owner,
                "shared",
                query,
                SearchMode::Hybrid,
                None,
                None,
            );
            assert!(search_result_ids(&hybrid).contains(id));
        }

        let filtered_kind_memory = save_search_memory(
            &service,
            &owner,
            "shared",
            "filtermarker neutral fixture",
            None,
            &["selectedtag"],
            None,
        );
        let other_kind = different_memory_kind(&filtered_kind_memory.kind);
        let other_filter_memory = save_search_memory(
            &service,
            &owner,
            "shared",
            "filtermarker neutral fixture",
            None,
            &["othertag"],
            Some(other_kind),
        );
        for mode in modes {
            assert_only_search_result(
                &search_projection(
                    &service,
                    &owner,
                    "shared",
                    "filtermarker",
                    mode,
                    Some(vec![filtered_kind_memory.kind]),
                    None,
                ),
                &filtered_kind_memory.id,
            );
            assert_only_search_result(
                &search_projection(
                    &service,
                    &owner,
                    "shared",
                    "filtermarker",
                    mode,
                    None,
                    Some(vec!["selectedtag".to_owned()]),
                ),
                &filtered_kind_memory.id,
            );
            assert_ne!(filtered_kind_memory.id, other_filter_memory.id);
        }

        let mut other_owner = owner.clone();
        other_owner.owner_id = "owner-two".to_owned();
        other_owner.client_id = "cue-two".to_owned();
        let mut other_namespace = owner.clone();
        other_namespace
            .allowed_namespaces
            .insert("secondary".to_owned());
        let owner_record = save_search_memory(
            &service,
            &owner,
            "shared",
            "isolationmarker car",
            None,
            &["isolationtag"],
            None,
        );
        let namespace_record = save_search_memory(
            &service,
            &other_namespace,
            "secondary",
            "isolationmarker car",
            None,
            &["isolationtag"],
            None,
        );
        let other_owner_record = save_search_memory(
            &service,
            &other_owner,
            "shared",
            "isolationmarker car",
            None,
            &["isolationtag"],
            None,
        );
        for mode in modes {
            assert_only_search_result(
                &search_projection(
                    &service,
                    &owner,
                    "shared",
                    "isolationmarker car",
                    mode,
                    None,
                    None,
                ),
                &owner_record.id,
            );
            assert_only_search_result(
                &search_projection(
                    &service,
                    &other_namespace,
                    "secondary",
                    "isolationmarker car",
                    mode,
                    None,
                    None,
                ),
                &namespace_record.id,
            );
            assert_only_search_result(
                &search_projection(
                    &service,
                    &other_owner,
                    "shared",
                    "isolationmarker car",
                    mode,
                    None,
                    None,
                ),
                &other_owner_record.id,
            );
        }
    }

    #[derive(Clone)]
    struct SwitchableSearchEmbeddingProvider {
        fail: Arc<AtomicBool>,
        calls: Arc<AtomicUsize>,
    }

    impl EmbeddingProvider for SwitchableSearchEmbeddingProvider {
        fn model(&self) -> crate::embedding::EmbeddingModel {
            crate::embedding::EmbeddingModel {
                name: "switchable-search-test".to_owned(),
                version: "1".to_owned(),
                dimension: 3,
            }
        }

        fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if self.fail.load(Ordering::SeqCst) {
                return Err("private test-only embedding failure".to_owned());
            }
            TestEmbeddingProvider.embed(text)
        }
    }

    #[test]
    fn search_mode_projection_committed_edit_failure_and_recovery() {
        let directory = tempdir().expect("temporary search database directory");
        let fail = Arc::new(AtomicBool::new(false));
        let calls = Arc::new(AtomicUsize::new(0));
        let provider = Arc::new(SwitchableSearchEmbeddingProvider {
            fail: fail.clone(),
            calls: calls.clone(),
        });
        let service = search_test_service(&directory, "recovery", provider.clone());
        let owner = auth();
        let original = save_search_memory(
            &service,
            &owner,
            "shared",
            "recoverymarker car",
            Some("recovery fixture"),
            &["recoverytag"],
            None,
        );

        calls.store(0, Ordering::SeqCst);
        fail.store(true, Ordering::SeqCst);
        let current = update_search_memory(
            &service,
            &owner,
            "shared",
            &original,
            Some("editedrecovery cantonese".to_owned()),
            None,
            Some(vec!["editedtag".to_owned()]),
        );
        assert_eq!(current.revision, original.revision + 1);
        assert!(calls.load(Ordering::SeqCst) > 0);
        let canonical = service
            .catalog_get(
                &owner,
                GetInput {
                    memory_id: current.id.clone(),
                    namespace: Some("shared".to_owned()),
                },
            )
            .expect("canonical edit remains fetchable")
            .memory
            .expect("edited record exists");
        assert_eq!(canonical.revision, current.revision);
        assert_eq!(canonical.content, "editedrecovery cantonese");
        assert_eq!(canonical.tags, vec!["editedtag".to_owned()]);

        let lexical = search_projection(
            &service,
            &owner,
            "shared",
            "editedrecovery",
            SearchMode::Lexical,
            None,
            None,
        );
        assert!(search_result_ids(&lexical).contains(&current.id));
        let old_lexical = search_projection(
            &service,
            &owner,
            "shared",
            "recoverymarker",
            SearchMode::Lexical,
            None,
            None,
        );
        assert!(!search_result_ids(&old_lexical).contains(&current.id));

        let unavailable = service
            .search(
                &owner,
                search_input("shared", "cantonese", SearchMode::Semantic, None, None),
            )
            .expect_err("semantic mode fails explicitly while projection is disabled");
        assert!(matches!(unavailable, AppError::SemanticUnavailable));
        let hybrid = search_projection(
            &service,
            &owner,
            "shared",
            "editedrecovery",
            SearchMode::Hybrid,
            None,
            None,
        );
        assert!(search_result_ids(&hybrid).contains(&current.id));
        assert_eq!(hybrid.search_mode, SearchMode::Lexical);
        let degradation = hybrid
            .degraded_reason
            .as_deref()
            .expect("hybrid reports safe degradation");
        assert!(!degradation.contains("private test-only embedding failure"));

        fail.store(false, Ordering::SeqCst);
        service
            .store()
            .configure_embeddings(provider.clone())
            .expect("rebuild semantic projection from canonical records");
        let recovered = search_projection(
            &service,
            &owner,
            "shared",
            "cantonese",
            SearchMode::Semantic,
            None,
            None,
        );
        assert!(search_result_ids(&recovered).contains(&current.id));
        let old_domain = search_projection(
            &service,
            &owner,
            "shared",
            "car",
            SearchMode::Semantic,
            None,
            None,
        );
        assert!(!search_result_ids(&old_domain).contains(&current.id));
        let recovered_old_term = search_projection(
            &service,
            &owner,
            "shared",
            "recoverymarker",
            SearchMode::Lexical,
            None,
            None,
        );
        assert!(!search_result_ids(&recovered_old_term).contains(&current.id));
    }

    #[test]
    fn search_mode_projection_expiry_tombstone_and_past_expiry_validation() {
        let directory = tempdir().expect("temporary search database directory");
        let service = search_test_service(&directory, "lifecycle", Arc::new(TestEmbeddingProvider));
        let owner = auth();
        let past = "2000-01-01T00:00:00.000Z".to_owned();

        let rejected_save = service.save(
            &owner,
            SaveInput {
                content: "rejectedpast marker".to_owned(),
                namespace: Some("shared".to_owned()),
                title: None,
                kind: None,
                tags: None,
                confidence: None,
                importance: None,
                provenance: None,
                expires_at: Some(past.clone()),
                client_request_id: None,
            },
        );
        assert!(
            matches!(rejected_save, Err(AppError::InvalidArgument { field, .. }) if field == "expires_at")
        );

        let live = save_search_memory(
            &service,
            &owner,
            "shared",
            "expirymarker car",
            Some("expiry fixture"),
            &["expirytest"],
            None,
        );
        let rejected_catalog_update = service.catalog_update(
            &owner,
            CatalogUpdateInput {
                namespace: "shared".into(),
                patch: UpdateInput {
                    memory_id: live.id.clone(),
                    expected_revision: live.revision,
                    content: None,
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: Some(Some(past.clone())),
                },
            },
        );
        assert!(
            matches!(rejected_catalog_update, Err(AppError::InvalidArgument { field, .. }) if field == "expires_at")
        );
        let rejected_ordinary_update = service.update(
            &owner,
            UpdateInput {
                memory_id: live.id.clone(),
                expected_revision: live.revision,
                content: None,
                title: None,
                kind: None,
                tags: None,
                confidence: None,
                importance: None,
                expires_at: Some(Some(past.clone())),
            },
        );
        assert!(
            matches!(rejected_ordinary_update, Err(AppError::InvalidArgument { field, .. }) if field == "expires_at")
        );

        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let before = search_projection(&service, &owner, "shared", "car", mode, None, None);
            assert!(search_result_ids(&before).contains(&live.id));
        }

        service
            .store()
            .update_record(
                &owner,
                &live.id,
                "shared",
                live.revision,
                UpdatePatch {
                    content: None,
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: Some(Some(past)),
                },
            )
            .expect("test-only Store seam commits an expired canonical record");
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let query = if mode == SearchMode::Semantic {
                "car"
            } else {
                "expirymarker"
            };
            let output = search_projection(&service, &owner, "shared", query, mode, None, None);
            assert!(!search_result_ids(&output).contains(&live.id));
        }

        let tombstone = save_search_memory(
            &service,
            &owner,
            "shared",
            "tombstonemarker car",
            None,
            &["tombstonetag"],
            None,
        );
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let before = search_projection(&service, &owner, "shared", "car", mode, None, None);
            assert!(search_result_ids(&before).contains(&tombstone.id));
        }

        service
            .delete(
                &owner,
                DeleteInput {
                    memory_id: tombstone.id.clone(),
                    expected_revision: tombstone.revision,
                    namespace: Some("shared".to_owned()),
                },
            )
            .expect("delete through the memory:delete service API");
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let query = if mode == SearchMode::Semantic {
                "car"
            } else {
                "tombstonemarker"
            };
            let output = search_projection(&service, &owner, "shared", query, mode, None, None);
            assert!(!search_result_ids(&output).contains(&tombstone.id));
        }
    }

    #[test]
    fn search_mode_cursor_pages_stable_synthetic_set_for_each_explicit_mode() {
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let directory = tempdir().expect("create temporary search cursor directory");
            let (service, _) = s04_search_cursor_service(&directory, vec![7; 32]);
            let owner = auth();
            for content in [
                "cursor page alpha",
                "cursor page bravo",
                "cursor page charlie",
            ] {
                catalog_cursor_save(&service, &owner, content);
            }

            let mut cursor = None;
            let mut seen = HashSet::new();
            let mut page_count = 0;
            loop {
                assert!(
                    page_count < 4,
                    "cursor paging did not terminate for {mode:?}"
                );
                let output = service
                    .search(&owner, s04_search_cursor_input(Some(mode), cursor.clone()))
                    .expect("continue explicit-mode search page");
                page_count += 1;
                for result in output.results {
                    assert!(
                        seen.insert(result.memory.id),
                        "a memory was repeated while paging {mode:?}"
                    );
                }
                match output.next_cursor {
                    Some(next) => cursor = Some(next),
                    None => break,
                }
            }
            assert_eq!(
                seen.len(),
                3,
                "all synthetic records should page for {mode:?}"
            );
            assert_eq!(
                page_count, 3,
                "one record should appear on each page for {mode:?}"
            );
        }
    }

    #[test]
    fn search_mode_cursor_rejects_every_cross_mode_and_omitted_mode_pair() {
        let directory = tempdir().expect("create temporary search cursor directory");
        let (service, provider) = s04_search_cursor_service(&directory, vec![7; 32]);
        let owner = auth();
        catalog_cursor_save(&service, &owner, "cursor first record");
        catalog_cursor_save(&service, &owner, "cursor second record");

        let modes = s04_search_cursor_modes();
        for source in modes {
            provider.fail.store(false, Ordering::SeqCst);
            let token = service
                .search(&owner, s04_search_cursor_input(source, None))
                .expect("create source-mode cursor")
                .next_cursor
                .expect("two records require a second page");
            provider.fail.store(true, Ordering::SeqCst);
            let calls = provider.calls.load(Ordering::SeqCst);
            for target in modes {
                if source == target {
                    continue;
                }
                let input = s04_search_cursor_input(target, Some(token.clone()));
                assert!(
                    service.search(&owner, input).is_err_and(|error| matches!(error, AppError::InvalidArgument { field, .. } if field == "cursor")),
                    "cursor from {source:?} must not be accepted by {target:?}"
                );
                assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
            }
        }
    }

    #[test]
    fn search_mode_cursor_binds_identity_namespace_and_normalized_filters() {
        let directory = tempdir().expect("create temporary search cursor directory");
        let (service, _) = s04_search_cursor_service(&directory, vec![7; 32]);
        let owner = auth();
        catalog_cursor_save(&service, &owner, "cursor first record");
        catalog_cursor_save(&service, &owner, "cursor second record");
        let token = service
            .search(
                &owner,
                s04_search_cursor_input(Some(SearchMode::Hybrid), None),
            )
            .expect("create explicit Hybrid cursor")
            .next_cursor
            .expect("two records require a second page");

        let mut other_owner = owner.clone();
        other_owner.owner_id = "different-owner".into();
        assert!(service
            .search(
                &other_owner,
                s04_search_cursor_input(Some(SearchMode::Hybrid), Some(token.clone()))
            )
            .is_err_and(|error| matches!(error, AppError::InvalidArgument { field, .. } if field == "cursor")));

        let mut other_client = owner.clone();
        other_client.client_id = "different-client".into();
        assert!(service
            .search(
                &other_client,
                s04_search_cursor_input(Some(SearchMode::Hybrid), Some(token.clone()))
            )
            .is_err_and(|error| matches!(error, AppError::InvalidArgument { field, .. } if field == "cursor")));

        let mut private_owner = owner.clone();
        private_owner.allowed_namespaces.insert("private".into());
        let mut different_namespace =
            s04_search_cursor_input(Some(SearchMode::Hybrid), Some(token.clone()));
        different_namespace.namespace = Some("private".into());
        assert!(service.search(&private_owner, different_namespace).is_err_and(|error| matches!(error, AppError::InvalidArgument { field, .. } if field == "cursor")));

        let mut different_query =
            s04_search_cursor_input(Some(SearchMode::Hybrid), Some(token.clone()));
        different_query.query = "another query".into();
        assert!(service.search(&owner, different_query).is_err_and(
            |error| matches!(error, AppError::InvalidArgument { field, .. } if field == "cursor")
        ));

        let mut different_limit =
            s04_search_cursor_input(Some(SearchMode::Hybrid), Some(token.clone()));
        different_limit.limit = Some(2);
        assert!(service.search(&owner, different_limit).is_err_and(
            |error| matches!(error, AppError::InvalidArgument { field, .. } if field == "cursor")
        ));

        let mut different_kind =
            s04_search_cursor_input(Some(SearchMode::Hybrid), Some(token.clone()));
        different_kind.kinds = Some(vec![crate::domain::MemoryKind::Preference]);
        assert!(service.search(&owner, different_kind).is_err_and(
            |error| matches!(error, AppError::InvalidArgument { field, .. } if field == "cursor")
        ));

        let mut different_tag = s04_search_cursor_input(Some(SearchMode::Hybrid), Some(token));
        different_tag.tags_any = Some(vec!["other-tag".into()]);
        assert!(service.search(&owner, different_tag).is_err_and(
            |error| matches!(error, AppError::InvalidArgument { field, .. } if field == "cursor")
        ));
    }

    #[test]
    fn search_mode_cursor_hybrid_continues_across_lexical_degradation_only_as_hybrid() {
        let directory = tempdir().expect("create temporary search cursor directory");
        let (service, provider) = s04_search_cursor_service(&directory, vec![7; 32]);
        let owner = auth();
        catalog_cursor_save(&service, &owner, "cursor first record");
        catalog_cursor_save(&service, &owner, "cursor second record");
        catalog_cursor_save(&service, &owner, "cursor third record");
        provider.fail.store(true, Ordering::SeqCst);

        let first = service
            .search(
                &owner,
                s04_search_cursor_input(Some(SearchMode::Hybrid), None),
            )
            .expect("Hybrid request should degrade to lexical search");
        assert_eq!(first.search_mode, SearchMode::Lexical);
        let hybrid_cursor = first.next_cursor.expect("three records require more pages");

        assert!(first.degraded_reason.is_some());
        provider.fail.store(false, Ordering::SeqCst);

        let second = service
            .search(
                &owner,
                s04_search_cursor_input(Some(SearchMode::Hybrid), Some(hybrid_cursor.clone())),
            )
            .expect("requested Hybrid mode must continue after lexical degradation");
        assert_eq!(second.search_mode, SearchMode::Hybrid);
        assert!(second.degraded_reason.is_none());
        assert_ne!(first.results[0].memory.id, second.results[0].memory.id);
        assert_eq!(second.results.len(), 1);

        assert!(service
            .search(
                &owner,
                s04_search_cursor_input(Some(SearchMode::Lexical), Some(hybrid_cursor))
            )
            .is_err_and(|error| matches!(error, AppError::InvalidArgument { field, .. } if field == "cursor")), "a degraded Hybrid cursor must not become a Lexical cursor");
    }

    #[test]
    fn search_mode_cursor_rejects_malformed_tampered_and_expired_before_embedding() {
        let directory = tempdir().expect("create temporary search cursor directory");
        let (service, provider) = s04_search_cursor_service(&directory, vec![7; 32]);
        let owner = auth();
        catalog_cursor_save(&service, &owner, "cursor first record");
        catalog_cursor_save(&service, &owner, "cursor second record");
        let valid_token = service
            .search(
                &owner,
                s04_search_cursor_input(Some(SearchMode::Semantic), None),
            )
            .expect("create valid semantic cursor before backend degradation")
            .next_cursor
            .expect("two records require a second page");
        let mut expired_payload = service
            .decode_cursor(&valid_token)
            .expect("decode generated cursor for expiry fixture");
        expired_payload.expires_at = 0;
        let expired_token = service
            .encode_cursor(expired_payload)
            .expect("sign synthetic expired cursor");
        let tampered_token = s04_tamper_search_cursor_signature(&valid_token);

        provider.fail.store(true, Ordering::SeqCst);
        let calls_before_invalid_searches = provider.calls.load(Ordering::SeqCst);
        for cursor in ["not-a-cursor".to_owned(), tampered_token, expired_token] {
            assert!(service
                .search(
                    &owner,
                    s04_search_cursor_input(Some(SearchMode::Semantic), Some(cursor))
                )
                .is_err_and(|error| matches!(error, AppError::InvalidArgument { field, .. } if field == "cursor")));
            assert_eq!(
                provider.calls.load(Ordering::SeqCst),
                calls_before_invalid_searches,
                "invalid or expired cursors must be rejected before embedding"
            );
        }
    }

    #[test]
    fn search_mode_cursor_previous_key_grace_is_accepted_through_service_search() {
        let directory = tempdir().expect("create temporary search cursor directory");
        let (original, _) = s04_search_cursor_service(&directory, vec![7; 32]);
        let owner = auth();
        catalog_cursor_save(&original, &owner, "cursor first record");
        catalog_cursor_save(&original, &owner, "cursor second record");
        catalog_cursor_save(&original, &owner, "cursor third record");
        let old_key_cursor = original
            .search(
                &owner,
                s04_search_cursor_input(Some(SearchMode::Lexical), None),
            )
            .expect("create cursor signed by previous key")
            .next_cursor
            .expect("three records require another page");

        let grace_deadline = chrono::Utc::now().timestamp() + 3600;
        let rotated = MemoryService::new(
            original.store().clone(),
            CursorSigningKeys::with_previous(vec![8; 32], vec![7; 32], grace_deadline),
        );
        let second = rotated
            .search(
                &owner,
                s04_search_cursor_input(Some(SearchMode::Lexical), Some(old_key_cursor.clone())),
            )
            .expect("service.search must accept previous-key cursor during grace");
        assert_eq!(second.results.len(), 1);
        let current_key_cursor = second
            .next_cursor
            .expect("remaining synthetic record requires another page");
        let after_grace = MemoryService::new(
            original.store().clone(),
            CursorSigningKeys::with_previous(vec![8; 32], vec![7; 32], 0),
        );
        assert!(
            matches!(after_grace.search(&owner, s04_search_cursor_input(Some(SearchMode::Lexical), Some(old_key_cursor))), Err(AppError::InvalidArgument { field, .. }) if field == "cursor")
        );
        let third = after_grace
            .search(
                &owner,
                s04_search_cursor_input(Some(SearchMode::Lexical), Some(current_key_cursor)),
            )
            .expect("continuation cursor should be signed by the current key");
        assert_eq!(third.results.len(), 1);
        assert!(third.next_cursor.is_none());
    }

    #[test]
    fn search_mode_cursor_accepts_frozen_literal_legacy_token_when_mode_is_omitted() {
        const LEGACY_CURSOR: &str = "eyJvd25lcl9pZCI6Im93bmVyIiwiY2xpZW50X2lkIjoiY3VlIiwibmFtZXNwYWNlIjoic2hhcmVkIiwiZmlsdGVyX2RpZ2VzdCI6IjYyNWY2YzczZDRmMzgyMmQ1ODFmOWYxNjFiODM0YjQ0YWU3YzIwNGNmZDFlYzRkNjZmZTYzYWU4MTk2MDc0OGQiLCJvZmZzZXQiOjEsImV4cGlyZXNfYXQiOjkyMjMzNzIwMzY4NTQ3NzU4MDd9.OgTOhNBzi4dtuQl3sGJNnt5EuP6HMfACw1FpXM_q_tE";
        let directory = tempdir().expect("create temporary legacy service directory");
        let store = Store::open(
            &directory.path().join("s04-legacy-search-cursor.duckdb"),
            "s04-legacy-search-cursor-replica",
            100,
        )
        .expect("open temporary legacy service store");
        let service = MemoryService::new(store, CursorSigningKeys::current_only(vec![7; 32]));
        let owner = auth();
        for content in ["voice practice alpha", "voice practice bravo"] {
            service
                .save(
                    &owner,
                    SaveInput {
                        content: content.into(),
                        namespace: Some("shared".into()),
                        title: None,
                        kind: Some(crate::domain::MemoryKind::Preference),
                        tags: Some(vec!["learning-app".into()]),
                        confidence: None,
                        importance: None,
                        provenance: None,
                        expires_at: None,
                        client_request_id: None,
                    },
                )
                .expect("save synthetic legacy-cursor preference memory");
        }
        let first_page = service
            .search(
                &owner,
                SearchInput {
                    query: "voice practice".into(),
                    namespace: Some("shared".into()),
                    limit: Some(1),
                    kinds: Some(vec![crate::domain::MemoryKind::Preference]),
                    tags_any: Some(vec!["learning-app".into()]),
                    include_expired: None,
                    cursor: None,
                    mode: None,
                },
            )
            .expect("recreate the exact frozen legacy-filter request");
        assert_eq!(first_page.results.len(), 1);

        let resumed_page = service
            .search(
                &owner,
                SearchInput {
                    query: "voice practice".into(),
                    namespace: Some("shared".into()),
                    limit: Some(1),
                    kinds: Some(vec![crate::domain::MemoryKind::Preference]),
                    tags_any: Some(vec!["learning-app".into()]),
                    include_expired: None,
                    cursor: Some(LEGACY_CURSOR.into()),
                    mode: None,
                },
            )
            .expect("frozen pre-feature literal token must resume through service.search");
        assert_eq!(resumed_page.results.len(), 1);
        assert_ne!(
            first_page.results[0].memory.id, resumed_page.results[0].memory.id,
            "legacy offset one must resume after the first page"
        );
        assert_eq!(
            resumed_page.results[0].memory.kind,
            crate::domain::MemoryKind::Preference
        );
        assert!(
            resumed_page.results[0]
                .memory
                .tags
                .iter()
                .any(|tag| tag == "learning-app")
        );
        assert!(resumed_page.next_cursor.is_none());
    }
    #[test]
    fn search_mode_cursor_review_equivalent_normalized_filters_continue() {
        let directory = tempdir().expect("temporary directory");
        let (service, _) = s04_search_cursor_service(&directory, vec![7; 32]);
        let owner = auth();
        for content in ["cursor alpha", "cursor bravo", "cursor charlie"] {
            catalog_cursor_save(&service, &owner, content);
        }
        let mut input = s04_search_cursor_input(Some(SearchMode::Hybrid), None);
        input.query = "  CURSOR  ".into();
        input.namespace = Some(" shared ".into());
        input.tags_any = Some(vec!["BLUE".into()]);
        input.kinds = Some(vec![crate::domain::MemoryKind::Fact]);
        let first = service
            .search(&owner, input)
            .expect("normalized first page");
        let token = first.next_cursor.expect("more pages");
        let mut equivalent = s04_search_cursor_input(Some(SearchMode::Hybrid), Some(token.clone()));
        equivalent.tags_any = Some(vec![" blue ".into()]);
        equivalent.kinds = Some(vec![crate::domain::MemoryKind::Fact]);
        let second = service
            .search(&owner, equivalent.clone())
            .expect("same normalized bindings");
        assert_eq!(second.results.len(), 1);
        assert_ne!(first.results[0].memory.id, second.results[0].memory.id);
        for changed in [vec!["blue".into(), "other".into()], vec!["other".into()]] {
            equivalent.tags_any = Some(changed);
            assert!(
                matches!(service.search(&owner, equivalent.clone()), Err(AppError::InvalidArgument { field, .. }) if field == "cursor")
            );
        }
    }

    #[test]
    fn search_mode_cursor_review_signed_wrong_domain_or_version_fails_before_embedding() {
        let directory = tempdir().expect("temporary directory");
        let (service, provider) = s04_search_cursor_service(&directory, vec![7; 32]);
        let owner = auth();
        catalog_cursor_save(&service, &owner, "cursor alpha");
        catalog_cursor_save(&service, &owner, "cursor bravo");
        let token = service
            .search(
                &owner,
                s04_search_cursor_input(Some(SearchMode::Semantic), None),
            )
            .expect("first semantic page")
            .next_cursor
            .expect("more pages");
        let payload = service.decode_cursor(&token).expect("valid signed payload");
        provider.fail.store(true, Ordering::SeqCst);
        let calls = provider.calls.load(Ordering::SeqCst);
        for (domain, version) in [
            ("wrong.search.domain", EXPLICIT_SEARCH_CURSOR_VERSION),
            (
                EXPLICIT_SEARCH_CURSOR_DOMAIN,
                EXPLICIT_SEARCH_CURSOR_VERSION + 1,
            ),
        ] {
            let mut changed = payload.clone();
            changed.filter_digest = digest_json(&(
                domain,
                version,
                "semantic",
                "cursor",
                "shared",
                1_usize,
                Option::<Vec<crate::domain::MemoryKind>>::None,
                Option::<Vec<String>>::None,
                false,
            ));
            let signed = service
                .encode_cursor(changed)
                .expect("synthetic authenticated bad binding");
            service
                .decode_cursor(&signed)
                .expect("signature itself remains valid");
            assert!(
                matches!(service.search(&owner, s04_search_cursor_input(Some(SearchMode::Semantic), Some(signed))), Err(AppError::InvalidArgument { field, .. }) if field == "cursor")
            );
            assert_eq!(provider.calls.load(Ordering::SeqCst), calls);
        }
    }

    #[test]
    fn search_mode_channels_service_dispatches_and_preserves_legacy_none() {
        let directory = tempdir().expect("temporary S03C directory");
        let (service, provider) = s03c_test_service(&directory);

        let lexical = service
            .search(&auth(), s03c_search_input(Some(SearchMode::Lexical)))
            .expect("explicit lexical search");
        assert_eq!(lexical.search_mode, SearchMode::Lexical);
        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);

        let semantic = service.search(&auth(), s03c_search_input(Some(SearchMode::Semantic)));
        assert!(matches!(semantic, Err(AppError::SemanticUnavailable)));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 1);

        let hybrid = service
            .search(&auth(), s03c_search_input(Some(SearchMode::Hybrid)))
            .expect("hybrid falls back to lexical results");
        assert_eq!(hybrid.search_mode, SearchMode::Lexical);
        let degraded_reason = hybrid
            .degraded_reason
            .as_deref()
            .expect("hybrid has a degradation reason");
        assert!(!degraded_reason.contains("provider-private-test-detail"));
        assert_eq!(provider.calls.load(Ordering::SeqCst), 2);

        let legacy = service
            .search(&auth(), s03c_search_input(None))
            .expect("omitted mode preserves automatic behavior");
        assert_eq!(legacy.search_mode, SearchMode::Lexical);
        assert!(legacy.degraded_reason.is_none());
        assert_eq!(provider.calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn search_mode_channels_service_rejects_invalid_requests_before_embedding() {
        let directory = tempdir().expect("temporary S03C directory");
        let (service, provider) = s03c_test_service(&directory);

        let mut no_scope = auth();
        no_scope.scopes.remove("memory:read");
        assert!(matches!(
            service.search(&no_scope, s03c_search_input(Some(SearchMode::Semantic))),
            Err(AppError::Forbidden)
        ));

        let mut forbidden_namespace = s03c_search_input(Some(SearchMode::Semantic));
        forbidden_namespace.namespace = Some("private".into());
        assert!(matches!(
            service.search(&auth(), forbidden_namespace),
            Err(AppError::Forbidden)
        ));

        let mut invalid_query = s03c_search_input(Some(SearchMode::Semantic));
        invalid_query.query = "   ".into();
        assert!(
            matches!(service.search(&auth(), invalid_query), Err(AppError::InvalidArgument { field, .. }) if field == "query")
        );

        let mut invalid_filter = s03c_search_input(Some(SearchMode::Semantic));
        invalid_filter.include_expired = Some(true);
        assert!(matches!(
            service.search(&auth(), invalid_filter),
            Err(AppError::Forbidden)
        ));

        let mut invalid_cursor = s03c_search_input(Some(SearchMode::Semantic));
        invalid_cursor.cursor = Some("!".into());
        assert!(
            matches!(service.search(&auth(), invalid_cursor), Err(AppError::InvalidArgument { field, .. }) if field == "cursor")
        );

        assert_eq!(provider.calls.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn catalog_cursor_namespaces_and_catalog_enforce_scope_and_allowlist() {
        let directory = tempdir().expect("create catalog cursor test directory");
        let service = catalog_cursor_service(&directory, b"current-catalog-key".to_vec());
        let owner = auth();
        let namespaces = service
            .namespaces(&owner)
            .expect("discover authorized empty namespace");
        assert_eq!(namespaces.namespaces.len(), 1);
        assert_eq!(namespaces.namespaces[0].name, "shared");
        assert_eq!(
            (
                namespaces.namespaces[0].active_count,
                namespaces.namespaces[0].conflict_count
            ),
            (0, 0)
        );
        let mut no_read = owner.clone();
        no_read.scopes.remove("memory:read");
        assert!(matches!(
            service.namespaces(&no_read),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            service.catalog(
                &no_read,
                catalog_cursor_input("shared", None, None, None, None)
            ),
            Err(AppError::Forbidden)
        ));
        let mut denied = owner;
        denied.allowed_namespaces.clear();
        assert!(matches!(
            service.catalog(
                &denied,
                catalog_cursor_input("shared", None, None, None, None)
            ),
            Err(AppError::Forbidden)
        ));
    }

    #[test]
    fn catalog_cursor_resumes_equivalent_normalized_filters_and_preserves_count() {
        let directory = tempdir().expect("create catalog cursor test directory");
        let service = catalog_cursor_service(&directory, b"current-catalog-key".to_vec());
        let owner = auth();
        catalog_cursor_save(&service, &owner, "first synthetic memory");
        catalog_cursor_save(&service, &owner, "second synthetic memory");
        let first = service
            .catalog(
                &owner,
                catalog_cursor_input(
                    "shared",
                    Some(1),
                    None,
                    Some(vec![
                        crate::domain::MemoryKind::Fact,
                        crate::domain::MemoryKind::Fact,
                    ]),
                    Some(vec![" BLUE ".into(), "blue".into()]),
                ),
            )
            .expect("read first page with duplicate unnormalized filters");
        assert_eq!(first.total_count, 2);
        let token = first
            .next_cursor
            .expect("emit cursor when another eligible item follows");
        let repeated = service
            .catalog(
                &owner,
                catalog_cursor_input(
                    "shared",
                    Some(1),
                    None,
                    Some(vec![crate::domain::MemoryKind::Fact]),
                    Some(vec!["blue".into()]),
                ),
            )
            .expect("repeat first page deterministically");
        assert_eq!(first.items[0].memory.id, repeated.items[0].memory.id);
        let second = service
            .catalog(
                &owner,
                catalog_cursor_input(
                    "shared",
                    Some(1),
                    Some(token),
                    Some(vec![
                        crate::domain::MemoryKind::Fact,
                        crate::domain::MemoryKind::Fact,
                    ]),
                    Some(vec!["blue".into(), " BLUE ".into()]),
                ),
            )
            .expect("resume with equivalent normalized kind and tag sets");
        assert_eq!(second.total_count, first.total_count);
        assert_eq!(second.items.len(), 1);
        assert_ne!(second.items[0].memory.id, first.items[0].memory.id);
        assert!(second.next_cursor.is_none());
    }

    #[test]
    fn catalog_cursor_binds_owner_client_namespace_filters_limit_and_sort() {
        let directory = tempdir().expect("create catalog cursor test directory");
        let service = catalog_cursor_service(&directory, b"current-catalog-key".to_vec());
        let owner = auth();
        catalog_cursor_save(&service, &owner, "first synthetic memory");
        catalog_cursor_save(&service, &owner, "second synthetic memory");
        let first = service
            .catalog(
                &owner,
                catalog_cursor_input("shared", Some(1), None, None, None),
            )
            .expect("create a signed catalog cursor for binding tests");
        let token = first.next_cursor.expect("emit binding-test cursor");
        let mut other_owner = owner.clone();
        other_owner.owner_id = "different-owner".into();
        let mut other_client = owner.clone();
        other_client.client_id = "different-client".into();
        let mut other_namespace = owner.clone();
        other_namespace.allowed_namespaces.insert("other".into());
        for (auth_context, namespace, limit, kinds, tags) in [
            (&other_owner, "shared", Some(1), None, None),
            (&other_client, "shared", Some(1), None, None),
            (&other_namespace, "other", Some(1), None, None),
            (
                &owner,
                "shared",
                Some(1),
                Some(vec![crate::domain::MemoryKind::Goal]),
                None,
            ),
            (
                &owner,
                "shared",
                Some(1),
                None,
                Some(vec!["different-tag".into()]),
            ),
            (&owner, "shared", Some(2), None, None),
        ] {
            assert!(matches!(
                service.catalog(
                    auth_context,
                    catalog_cursor_input(namespace, limit, Some(token.clone()), kinds, tags)
                ),
                Err(AppError::InvalidArgument { .. })
            ));
        }
        let normalized = catalog_cursor_input("shared", Some(1), None, None, None)
            .normalize()
            .expect("normalize sort-binding fixture");
        let memory = first.items[0].memory.clone();
        let mut payload = catalog_cursor_payload(&owner, &normalized, &memory);
        payload.binding_digest = digest_json(&(
            CATALOG_CURSOR_DOMAIN,
            CATALOG_CURSOR_VERSION,
            &normalized.namespace,
            normalized.limit,
            &normalized.kinds,
            &normalized.tags_any,
            "updated_at-asc,memory_id-asc",
        ));
        let wrong_sort = service
            .encode_catalog_cursor(payload)
            .expect("sign cursor with different sort binding");
        assert!(matches!(
            service.catalog(
                &owner,
                catalog_cursor_input("shared", Some(1), Some(wrong_sort), None, None)
            ),
            Err(AppError::InvalidArgument { .. })
        ));
    }

    #[test]
    fn catalog_cursor_rejects_malformed_tampered_expired_domain_and_legacy_tokens() {
        let directory = tempdir().expect("create catalog cursor test directory");
        let service = catalog_cursor_service(&directory, b"current-catalog-key".to_vec());
        assert!(matches!(
            service.decode_catalog_cursor_at("no-separator", 100),
            Err(AppError::InvalidArgument { .. })
        ));
        assert!(matches!(
            service.decode_catalog_cursor_at("%%%.%%%", 100),
            Err(AppError::InvalidArgument { .. })
        ));
        let owner = auth();
        let normalized = catalog_cursor_input("shared", Some(1), None, None, None)
            .normalize()
            .expect("normalize malformed-token fixture");
        let memory = catalog_cursor_save(&service, &owner, "synthetic memory");
        let valid = catalog_cursor_payload(&owner, &normalized, &memory);
        let token = service
            .encode_catalog_cursor(valid.clone())
            .expect("encode valid catalog cursor");
        let (body, signature) = token.split_once('.').expect("split valid catalog cursor");
        assert!(matches!(
            service.decode_catalog_cursor_at(&format!("{body}.{signature}A"), 100),
            Err(AppError::InvalidArgument { .. })
        ));
        let bad_json = URL_SAFE_NO_PAD.encode(b"not-json");
        let mut bad_json_mac = HmacSha256::new_from_slice(&service.cursor_keys.current)
            .expect("initialize malformed JSON test key");
        bad_json_mac.update(b"not-json");
        let signed_bad_json = format!(
            "{bad_json}.{}",
            URL_SAFE_NO_PAD.encode(bad_json_mac.finalize().into_bytes())
        );
        assert!(matches!(
            service.decode_catalog_cursor_at(&signed_bad_json, 100),
            Err(AppError::InvalidArgument { .. })
        ));
        let mut expired = valid.clone();
        expired.expires_at = 100;
        let expired_token = service
            .encode_catalog_cursor(expired)
            .expect("sign expired synthetic cursor");
        assert!(matches!(
            service.decode_catalog_cursor_at(&expired_token, 100),
            Err(AppError::InvalidArgument { .. })
        ));
        let mut wrong_domain = valid.clone();
        wrong_domain.domain = "agentrecall.search.cursor".into();
        let domain_token = catalog_cursor_sign_with(&service.cursor_keys.current, &wrong_domain);
        assert!(matches!(
            service.decode_catalog_cursor_at(&domain_token, 100),
            Err(AppError::InvalidArgument { .. })
        ));
        let mut bad_time = valid.clone();
        bad_time.updated_at = "not-rfc3339".into();
        let bad_time_token = catalog_cursor_sign_with(&service.cursor_keys.current, &bad_time);
        assert!(matches!(
            service.decode_catalog_cursor_at(&bad_time_token, 100),
            Err(AppError::InvalidArgument { .. })
        ));
        let mut bad_id = valid.clone();
        bad_id.memory_id = "not-a-uuid".into();
        let bad_id_token = catalog_cursor_sign_with(&service.cursor_keys.current, &bad_id);
        assert!(matches!(
            service.decode_catalog_cursor_at(&bad_id_token, 100),
            Err(AppError::InvalidArgument { .. })
        ));
        let mut uppercase_id = valid.clone();
        uppercase_id.memory_id = valid.memory_id.to_uppercase();
        let uppercase_id_token =
            catalog_cursor_sign_with(&service.cursor_keys.current, &uppercase_id);
        assert_eq!(
            service
                .decode_catalog_cursor_at(&uppercase_id_token, 100)
                .expect("preserve the exact valid UUID anchor spelling")
                .memory_id,
            uppercase_id.memory_id
        );
        let legacy = service
            .encode_cursor(CursorPayload {
                owner_id: owner.owner_id.clone(),
                client_id: owner.client_id.clone(),
                namespace: "shared".into(),
                filter_digest: "legacy".into(),
                offset: 1,
                expires_at: Utc::now().timestamp() + 3600,
            })
            .expect("encode frozen legacy search cursor fixture");
        assert!(matches!(
            service.decode_catalog_cursor_at(&legacy, Utc::now().timestamp()),
            Err(AppError::InvalidArgument { .. })
        ));
        let empty_directory = tempdir().expect("create empty-key catalog cursor test directory");
        let empty_key_service = catalog_cursor_service(&empty_directory, Vec::<u8>::new());
        assert!(matches!(
            empty_key_service.decode_catalog_cursor_at(&token, 100),
            Err(AppError::InvalidArgument { .. })
        ));
        assert!(matches!(
            empty_key_service.encode_catalog_cursor(valid),
            Err(AppError::InvalidArgument { .. })
        ));
    }

    #[test]
    fn catalog_cursor_previous_key_is_accepted_only_before_grace_boundary() {
        let directory = tempdir().expect("create catalog cursor key-rotation test directory");
        let service = catalog_cursor_service(
            &directory,
            CursorSigningKeys::with_previous(
                b"new-catalog-key".to_vec(),
                b"old-catalog-key".to_vec(),
                200,
            ),
        );
        let owner = auth();
        let normalized = catalog_cursor_input("shared", Some(1), None, None, None)
            .normalize()
            .expect("normalize key-rotation fixture");
        let memory = catalog_cursor_save(&service, &owner, "synthetic rotation memory");
        let mut payload = catalog_cursor_payload(&owner, &normalized, &memory);
        payload.expires_at = 500;
        let previous_signed = catalog_cursor_sign_with(b"old-catalog-key", &payload);
        assert!(
            service
                .decode_catalog_cursor_at(&previous_signed, 199)
                .is_ok()
        );
        assert!(matches!(
            service.decode_catalog_cursor_at(&previous_signed, 200),
            Err(AppError::InvalidArgument { .. })
        ));
        assert!(matches!(
            service.decode_catalog_cursor_at(&previous_signed, 201),
            Err(AppError::InvalidArgument { .. })
        ));
        let empty_previous_directory =
            tempdir().expect("create empty-previous-key cursor test directory");
        let empty_previous = catalog_cursor_service(
            &empty_previous_directory,
            CursorSigningKeys::with_previous(b"new-key".to_vec(), Vec::new(), 300),
        );
        assert!(matches!(
            empty_previous.decode_catalog_cursor_at(&previous_signed, 199),
            Err(AppError::InvalidArgument { .. })
        ));
    }

    #[test]
    fn catalog_cursor_preserves_stored_uuid_ordering_keys_and_one_hour_ttl() {
        let directory = tempdir().expect("create exact cursor ordering test directory");
        let service = catalog_cursor_service(&directory, vec![7; 32]);
        let owner = auth();
        let template = catalog_cursor_save(&service, &owner, "temporary synthetic template");
        service
            .delete(
                &owner,
                DeleteInput {
                    memory_id: template.id.clone(),
                    namespace: Some("shared".into()),
                    expected_revision: 1,
                },
            )
            .expect("tombstone the run-owned template before paging fixed IDs");
        for id in [
            "00000000-0000-0000-0000-00000000000A",
            "00000000-0000-0000-0000-00000000000B",
        ] {
            let mut memory = template.clone();
            memory.id = id.into();
            memory.created_at = "2026-11-28T10:00:00Z".into();
            memory.updated_at = memory.created_at.clone();
            service
                .store()
                .save_record(&owner, memory, None, "fixed-cursor-ordering-fixture")
                .expect("save a canonical synthetic record with its exact UUID spelling");
        }
        let before = Utc::now().timestamp();
        let first = service
            .catalog(
                &owner,
                catalog_cursor_input("shared", Some(1), None, None, None),
            )
            .expect("page equal-timestamp records by their stored ID strings");
        let after = Utc::now().timestamp();
        assert_eq!(first.total_count, 2);
        assert_eq!(
            first.items[0].memory.id,
            "00000000-0000-0000-0000-00000000000A"
        );
        let token = first
            .next_cursor
            .expect("emit the exact stored first-record anchor");
        let payload = service
            .decode_catalog_cursor_at(&token, before)
            .expect("decode the newly signed exact ordering anchor");
        assert_eq!(payload.memory_id, "00000000-0000-0000-0000-00000000000A");
        assert!((before + 3600..=after + 3600).contains(&payload.expires_at));
        let second = service
            .catalog(
                &owner,
                catalog_cursor_input("shared", Some(1), Some(token), None, None),
            )
            .expect("do not skip uppercase B by normalizing uppercase A to lowercase a");
        assert_eq!(second.total_count, 2);
        assert_eq!(second.items.len(), 1);
        assert_eq!(
            second.items[0].memory.id,
            "00000000-0000-0000-0000-00000000000B"
        );
        assert!(second.next_cursor.is_none());
    }

    #[test]
    fn catalog_cursor_rejects_unknown_versions_fields_and_authenticated_body_tampering() {
        let directory = tempdir().expect("create strict cursor payload test directory");
        let service = catalog_cursor_service(&directory, vec![7; 32]);
        let owner = auth();
        let normalized = catalog_cursor_input("shared", Some(1), None, None, None)
            .normalize()
            .expect("normalize strict cursor payload fixture");
        let memory = catalog_cursor_save(&service, &owner, "synthetic strict payload memory");
        let payload = catalog_cursor_payload(&owner, &normalized, &memory);
        let mut wrong_version = payload.clone();
        wrong_version.version = 2;
        let token = catalog_cursor_sign_with(&service.cursor_keys.current, &wrong_version);
        assert!(matches!(
            service.decode_catalog_cursor_at(&token, 100),
            Err(AppError::InvalidArgument { .. })
        ));
        let mut value = serde_json::to_value(&payload).expect("serialize typed payload fixture");
        value
            .as_object_mut()
            .expect("cursor payload is an object")
            .insert("offset".into(), serde_json::json!(0));
        let json = serde_json::to_vec(&value).expect("serialize payload with extra legacy field");
        let mut mac = HmacSha256::new_from_slice(&service.cursor_keys.current)
            .expect("initialize fixture key");
        mac.update(&json);
        let extra = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(&json),
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        );
        assert!(matches!(
            service.decode_catalog_cursor_at(&extra, 100),
            Err(AppError::InvalidArgument { .. })
        ));
        let valid = service
            .encode_catalog_cursor(payload)
            .expect("encode valid strict cursor");
        let (_, signature) = valid.split_once('.').expect("split signed fixture");
        let changed_body = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(b"{\"domain\":\"changed\"}"),
            signature
        );
        assert!(matches!(
            service.decode_catalog_cursor_at(&changed_body, 100),
            Err(AppError::InvalidArgument { .. })
        ));
    }

    fn catalog_edit_update_input(
        memory_id: &str,
        expected_revision: i64,
        patch: UpdatePatch,
    ) -> CatalogUpdateInput {
        let UpdatePatch {
            content,
            title,
            kind,
            tags,
            confidence,
            importance,
            expires_at,
        } = patch;
        CatalogUpdateInput {
            namespace: "shared".into(),
            patch: UpdateInput {
                memory_id: memory_id.into(),
                expected_revision,
                content,
                title,
                kind,
                tags,
                confidence,
                importance,
                expires_at,
            },
        }
    }

    #[test]
    fn catalog_edit_service_requires_explicit_scope_and_normalizes_selected_namespace() {
        let directory = tempdir().expect("create scoped catalog service test directory");
        let service = catalog_cursor_service(&directory, b"catalog-edit-test-key".to_vec());
        let owner = auth();
        let memory = catalog_cursor_save(&service, &owner, "original service memory");
        let missing_namespace = GetInput {
            memory_id: memory.id.clone(),
            namespace: None,
        };
        assert!(matches!(
            service.catalog_get(&owner, missing_namespace),
            Err(AppError::InvalidArgument { .. })
        ));
        let mut no_read = owner.clone();
        no_read.scopes.remove("memory:read");
        assert!(matches!(
            service.catalog_get(
                &no_read,
                GetInput {
                    memory_id: memory.id.clone(),
                    namespace: Some("shared".into())
                }
            ),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            service.catalog_get(
                &owner,
                GetInput {
                    memory_id: memory.id.clone(),
                    namespace: Some("other".into())
                }
            ),
            Err(AppError::Forbidden)
        ));
        let mut other_allowed = owner.clone();
        other_allowed.allowed_namespaces.insert("other".into());
        let wrong_selected = service
            .catalog_get(
                &other_allowed,
                GetInput {
                    memory_id: memory.id.clone(),
                    namespace: Some("other".into()),
                },
            )
            .expect("hide detail for a different authorized selection");
        assert!(wrong_selected.memory.is_none());
        assert!(!wrong_selected.has_unresolved_conflict);
        let mut no_write = owner.clone();
        no_write.scopes.remove("memory:write");
        assert!(matches!(
            service.catalog_update(
                &no_write,
                catalog_edit_update_input(
                    &memory.id,
                    1,
                    UpdatePatch {
                        content: Some("changed".into()),
                        title: None,
                        kind: None,
                        tags: None,
                        confidence: None,
                        importance: None,
                        expires_at: None
                    }
                )
            ),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            service.catalog_update(
                &owner,
                catalog_edit_update_input(
                    &memory.id,
                    1,
                    UpdatePatch {
                        content: None,
                        title: None,
                        kind: None,
                        tags: None,
                        confidence: None,
                        importance: None,
                        expires_at: None
                    }
                )
            ),
            Err(AppError::InvalidArgument { .. })
        ));
        let mut forbidden = catalog_edit_update_input(
            &memory.id,
            1,
            UpdatePatch {
                content: Some("changed".into()),
                title: None,
                kind: None,
                tags: None,
                confidence: None,
                importance: None,
                expires_at: None,
            },
        );
        forbidden.namespace = "other".into();
        assert!(matches!(
            service.catalog_update(&owner, forbidden),
            Err(AppError::Forbidden)
        ));
        let unchanged = service
            .catalog_get(
                &owner,
                GetInput {
                    memory_id: memory.id.clone(),
                    namespace: Some("shared".into()),
                },
            )
            .expect("check canonical row after rejected service updates")
            .memory
            .expect("row remains after rejected service updates");
        assert_eq!(
            (unchanged.content.as_str(), unchanged.revision),
            ("original service memory", 1)
        );
        let mut normalized = catalog_edit_update_input(
            &memory.id,
            1,
            UpdatePatch {
                content: Some("  trimmed update  ".into()),
                title: None,
                kind: None,
                tags: None,
                confidence: None,
                importance: None,
                expires_at: None,
            },
        );
        normalized.namespace = " shared ".into();
        let updated = service
            .catalog_update(&owner, normalized)
            .expect("update using normalized selected namespace");
        assert_eq!(updated.memory.content, "trimmed update");
        assert_eq!(updated.memory.revision, 2);
        assert!(updated.updated);
        assert!(!updated.has_unresolved_conflict);
        assert_eq!(updated.memory.namespace, "shared");
    }

    #[test]
    fn catalog_edit_service_preserves_omissions_applies_clears_and_rejects_invalid_patches() {
        let directory = tempdir().expect("create catalog edit service test directory");
        let service = catalog_cursor_service(&directory, b"catalog-edit-test-key".to_vec());
        let owner = auth();
        let memory = catalog_cursor_save(&service, &owner, "original edit content");
        let future = "2099-01-02T03:04:05Z";
        let changed = service
            .catalog_update(
                &owner,
                catalog_edit_update_input(
                    &memory.id,
                    1,
                    UpdatePatch {
                        content: Some("  revised content  ".into()),
                        title: Some(Some("  title  ".into())),
                        kind: Some(crate::domain::MemoryKind::Preference),
                        tags: Some(vec!["New Tag".into()]),
                        confidence: Some(0.7),
                        importance: Some(0.8),
                        expires_at: Some(Some(future.into())),
                    },
                ),
            )
            .expect("apply and normalize selected-namespace catalog patch");
        assert_eq!(changed.memory.content, "revised content");
        assert_eq!(changed.memory.title.as_deref(), Some("title"));
        assert_eq!(changed.memory.kind, crate::domain::MemoryKind::Preference);
        assert_eq!(changed.memory.tags, vec!["new-tag"]);
        assert_eq!(changed.memory.confidence, 0.7);
        assert_eq!(changed.memory.importance, 0.8);
        assert_eq!(
            changed.memory.expires_at.as_deref(),
            Some("2099-01-02T03:04:05.000Z")
        );
        assert_eq!(changed.memory.id, memory.id);
        assert_eq!(changed.memory.created_at, memory.created_at);
        assert_eq!(changed.memory.source_client, memory.source_client);
        assert_eq!(changed.memory.provenance, memory.provenance);
        assert_eq!(changed.memory.revision, 2);
        let cleared = service
            .catalog_update(
                &owner,
                catalog_edit_update_input(
                    &memory.id,
                    2,
                    UpdatePatch {
                        content: None,
                        title: Some(None),
                        kind: None,
                        tags: Some(Vec::new()),
                        confidence: None,
                        importance: None,
                        expires_at: Some(None),
                    },
                ),
            )
            .expect("clear nullable fields and tags while preserving omitted values");
        assert_eq!(cleared.memory.content, "revised content");
        assert_eq!(cleared.memory.title, None);
        assert_eq!(cleared.memory.kind, crate::domain::MemoryKind::Preference);
        assert!(cleared.memory.tags.is_empty());
        assert_eq!(cleared.memory.confidence, 0.7);
        assert_eq!(cleared.memory.importance, 0.8);
        assert_eq!(cleared.memory.expires_at, None);
        assert_eq!(cleared.memory.revision, 3);
        for bad in [
            catalog_edit_update_input(
                &memory.id,
                3,
                UpdatePatch {
                    content: Some("   ".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            ),
            catalog_edit_update_input(
                &memory.id,
                3,
                UpdatePatch {
                    content: None,
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: Some(f32::NAN),
                    importance: None,
                    expires_at: None,
                },
            ),
            catalog_edit_update_input(
                &memory.id,
                3,
                UpdatePatch {
                    content: None,
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: Some(Some("not-rfc3339".into())),
                },
            ),
            catalog_edit_update_input(
                &memory.id,
                3,
                UpdatePatch {
                    content: None,
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: Some(Some("2000-01-01T00:00:00Z".into())),
                },
            ),
        ] {
            assert!(matches!(
                service.catalog_update(&owner, bad),
                Err(AppError::InvalidArgument { .. })
            ));
        }
        let current = service
            .catalog_get(
                &owner,
                GetInput {
                    memory_id: memory.id,
                    namespace: Some("shared".into()),
                },
            )
            .expect("read canonical memory after rejected patches");
        assert_eq!(
            current
                .memory
                .expect("memory remains after invalid patches")
                .revision,
            3
        );
    }

    #[test]
    fn catalog_edit_service_reports_missing_and_invalid_identity_safely() {
        let directory = tempdir().expect("create missing catalog edit test directory");
        let service = catalog_cursor_service(&directory, b"catalog-edit-test-key".to_vec());
        let owner = auth();
        let missing = service
            .catalog_get(
                &owner,
                GetInput {
                    memory_id: "00000000-0000-0000-0000-000000000099".into(),
                    namespace: Some("shared".into()),
                },
            )
            .expect("read scoped missing detail");
        assert!(missing.memory.is_none());
        assert!(!missing.has_unresolved_conflict);
        assert!(matches!(
            service.catalog_get(
                &owner,
                GetInput {
                    memory_id: "invalid".into(),
                    namespace: Some("shared".into())
                }
            ),
            Err(AppError::InvalidArgument { .. })
        ));
        assert!(matches!(
            service.catalog_update(
                &owner,
                catalog_edit_update_input(
                    "invalid",
                    1,
                    UpdatePatch {
                        content: Some("x".into()),
                        title: None,
                        kind: None,
                        tags: None,
                        confidence: None,
                        importance: None,
                        expires_at: None
                    }
                )
            ),
            Err(AppError::InvalidArgument { .. })
        ));
        assert!(matches!(
            service.catalog_update(
                &owner,
                catalog_edit_update_input(
                    "00000000-0000-0000-0000-000000000099",
                    1,
                    UpdatePatch {
                        content: Some("x".into()),
                        title: None,
                        kind: None,
                        tags: None,
                        confidence: None,
                        importance: None,
                        expires_at: None
                    }
                )
            ),
            Err(AppError::NotFound)
        ));
        assert!(matches!(
            service.catalog_update(
                &owner,
                catalog_edit_update_input(
                    "00000000-0000-0000-0000-000000000099",
                    0,
                    UpdatePatch {
                        content: Some("x".into()),
                        title: None,
                        kind: None,
                        tags: None,
                        confidence: None,
                        importance: None,
                        expires_at: None
                    }
                )
            ),
            Err(AppError::InvalidArgument { .. })
        ));
    }

    fn auth() -> AuthContext {
        AuthContext {
            owner_id: "owner".into(),
            client_id: "cue".into(),
            scopes: HashSet::from([
                "memory:read".into(),
                "memory:write".into(),
                "memory:delete".into(),
            ]),
            allowed_namespaces: HashSet::from(["shared".into()]),
            token_fingerprint: "hash".into(),
        }
    }

    #[test]
    fn search_mode_legacy_cursor_contract_is_frozen() {
        const FILTER_DIGEST: &str =
            "625f6c73d4f3822d581f9f161b834b44ae7c204cfd1ec4d66fe63ae81960748d";
        const PAYLOAD_JSON: &str = r#"{"owner_id":"owner","client_id":"cue","namespace":"shared","filter_digest":"625f6c73d4f3822d581f9f161b834b44ae7c204cfd1ec4d66fe63ae81960748d","offset":1,"expires_at":9223372036854775807}"#;
        const CURSOR_TOKEN: &str = "eyJvd25lcl9pZCI6Im93bmVyIiwiY2xpZW50X2lkIjoiY3VlIiwibmFtZXNwYWNlIjoic2hhcmVkIiwiZmlsdGVyX2RpZ2VzdCI6IjYyNWY2YzczZDRmMzgyMmQ1ODFmOWYxNjFiODM0YjQ0YWU3YzIwNGNmZDFlYzRkNjZmZTYzYWU4MTk2MDc0OGQiLCJvZmZzZXQiOjEsImV4cGlyZXNfYXQiOjkyMjMzNzIwMzY4NTQ3NzU4MDd9.OgTOhNBzi4dtuQl3sGJNnt5EuP6HMfACw1FpXM_q_tE";

        let payload = CursorPayload {
            owner_id: "owner".into(),
            client_id: "cue".into(),
            namespace: "shared".into(),
            filter_digest: FILTER_DIGEST.into(),
            offset: 1,
            expires_at: 9223372036854775807,
        };

        let temporary = tempdir().expect("create temporary store directory");
        let temporary_path = temporary.path().join("legacy.duckdb");
        let store = Store::open(&temporary_path, "replica", 100).expect("open temporary store");
        let service = MemoryService::new(store, CursorSigningKeys::current_only(vec![7; 32]));

        let token = service
            .encode_cursor(payload.clone())
            .expect("encode frozen cursor");
        assert_eq!(
            token, CURSOR_TOKEN,
            "cursor token and signature must remain frozen"
        );

        let payload_bytes = serde_json::to_vec(&payload).expect("serialize frozen cursor payload");
        assert_eq!(
            payload_bytes.as_slice(),
            PAYLOAD_JSON.as_bytes(),
            "cursor payload JSON must remain frozen"
        );
        let (encoded, _) = token
            .split_once('.')
            .expect("frozen cursor must contain payload and signature");
        let raw =
            base64::Engine::decode(&base64::engine::general_purpose::URL_SAFE_NO_PAD, encoded)
                .expect("decode frozen cursor payload");
        assert_eq!(
            raw.as_slice(),
            PAYLOAD_JSON.as_bytes(),
            "encoded cursor payload bytes must remain frozen"
        );

        let decoded = service
            .decode_cursor_at(&token, 0)
            .expect("decode frozen cursor at fixed time");
        assert_eq!(
            (
                decoded.owner_id.as_str(),
                decoded.client_id.as_str(),
                decoded.namespace.as_str(),
                decoded.filter_digest.as_str(),
                decoded.offset,
                decoded.expires_at,
            ),
            (
                "owner",
                "cue",
                "shared",
                FILTER_DIGEST,
                1,
                9223372036854775807,
            ),
            "decoded cursor fields must remain frozen",
        );

        let grace_deadline = 1_700_000_000_i64;
        let rotated_temporary = tempdir().expect("create rotated-key temporary store directory");
        let rotated_path = rotated_temporary.path().join("legacy.duckdb");
        let rotated_store =
            Store::open(&rotated_path, "replica", 100).expect("open rotated-key store");
        let rotated = MemoryService::new(
            rotated_store,
            CursorSigningKeys::with_previous(vec![8; 32], vec![7; 32], grace_deadline),
        );
        rotated
            .decode_cursor_at(CURSOR_TOKEN, grace_deadline - 1)
            .expect("previous key must remain valid during grace");
        rotated
            .decode_cursor_at(CURSOR_TOKEN, grace_deadline)
            .expect_err("previous key must expire at the grace deadline");
        let current_token = rotated
            .encode_cursor(payload)
            .expect("encode cursor with current key");
        rotated
            .decode_cursor_at(&current_token, grace_deadline)
            .expect("current key must remain valid after previous-key grace");
    }

    #[test]
    fn search_mode_legacy_search_shape_and_cursor_resume_are_stable() {
        const FILTER_JSON: &str =
            r#"["voice practice","shared",1,["preference"],["learning-app"],false]"#;
        const FILTER_DIGEST: &str =
            "625f6c73d4f3822d581f9f161b834b44ae7c204cfd1ec4d66fe63ae81960748d";
        const CURSOR_TOKEN: &str = "eyJvd25lcl9pZCI6Im93bmVyIiwiY2xpZW50X2lkIjoiY3VlIiwibmFtZXNwYWNlIjoic2hhcmVkIiwiZmlsdGVyX2RpZ2VzdCI6IjYyNWY2YzczZDRmMzgyMmQ1ODFmOWYxNjFiODM0YjQ0YWU3YzIwNGNmZDFlYzRkNjZmZTYzYWU4MTk2MDc0OGQiLCJvZmZzZXQiOjEsImV4cGlyZXNfYXQiOjkyMjMzNzIwMzY4NTQ3NzU4MDd9.OgTOhNBzi4dtuQl3sGJNnt5EuP6HMfACw1FpXM_q_tE";

        let temporary = tempdir().expect("create temporary search store directory");
        let temporary_path = temporary.path().join("legacy.duckdb");
        let store =
            Store::open(&temporary_path, "replica", 100).expect("open temporary search store");
        let service = MemoryService::new(store, CursorSigningKeys::current_only(vec![7; 32]));

        let save = |content: &str, title: &str| {
            service
                .save(
                    &auth(),
                    SaveInput {
                        content: content.to_owned(),
                        namespace: Some("shared".to_owned()),
                        title: Some(title.to_owned()),
                        kind: Some(crate::domain::MemoryKind::Preference),
                        tags: Some(vec!["learning-app".to_owned()]),
                        confidence: Some(0.9),
                        importance: Some(0.8),
                        provenance: Some(crate::domain::Provenance::UserStated),
                        expires_at: None,
                        client_request_id: None,
                    },
                )
                .expect("save synthetic preference memory")
        };
        let _ = save("Voice practice lesson one", "Voice practice one");
        let _ = save("Voice practice lesson two", "Voice practice two");

        let input: SearchInput = serde_json::from_str(
            r#"{"query":"  VoIcE PrAcTiCe  ","namespace":" shared ","limit":1,"kinds":["preference"],"tags_any":[" Learning App "]}"#,
        )
        .expect("deserialize omitted-mode legacy search input");

        let normalized_namespace =
            normalize_namespace(input.namespace.as_deref()).expect("normalize explicit namespace");
        let normalized_tags =
            normalize_tags(input.tags_any.as_deref()).expect("normalize learning-app tag filter");
        let filter_tuple = (
            input.query.trim().to_lowercase(),
            normalized_namespace,
            usize::from(input.limit.unwrap_or(8)),
            input.kinds.clone(),
            Some(normalized_tags),
            input.include_expired.unwrap_or(false),
        );
        assert_eq!(
            serde_json::to_string(&filter_tuple).expect("serialize legacy filter tuple"),
            FILTER_JSON
        );
        assert_eq!(digest_json(&filter_tuple), FILTER_DIGEST);

        let output = service
            .search(&auth(), input.clone())
            .expect("run omitted-mode legacy search");
        assert_eq!(output.search_mode, SearchMode::Lexical);
        let output_value = serde_json::to_value(&output).expect("serialize legacy search output");
        let output_object = output_value
            .as_object()
            .expect("legacy output must be an object");
        let mut output_keys = output_object
            .keys()
            .map(|key| key.as_str())
            .collect::<Vec<_>>();
        output_keys.sort_unstable();
        assert_eq!(output_keys, vec!["next_cursor", "results", "search_mode"]);
        assert!(!output_object.contains_key("degraded_reason"));
        assert!(!output_object.contains_key("mode"));
        assert_eq!(output.results.len(), 1);

        for result in &output.results {
            let result_value =
                serde_json::to_value(result).expect("serialize legacy search result");
            let result_object = result_value
                .as_object()
                .expect("legacy result must be an object");
            let mut result_keys = result_object
                .keys()
                .map(|key| key.as_str())
                .collect::<Vec<_>>();
            result_keys.sort_unstable();
            assert_eq!(
                result_keys,
                vec![
                    "confidence",
                    "content",
                    "created_at",
                    "deleted_at",
                    "expires_at",
                    "id",
                    "importance",
                    "kind",
                    "match_reason",
                    "namespace",
                    "provenance",
                    "relevance",
                    "revision",
                    "source_client",
                    "tags",
                    "title",
                    "updated_at",
                ],
            );
            assert!(!result_object.contains_key("memory"));
            assert!(!result_object.contains_key("version_event_id"));
            assert_eq!(
                result_object
                    .get("namespace")
                    .expect("result namespace")
                    .as_str(),
                Some("shared")
            );
            assert_eq!(
                result_object.get("kind").expect("result kind").as_str(),
                Some("preference")
            );
            assert_eq!(
                result_object
                    .get("source_client")
                    .expect("result client")
                    .as_str(),
                Some("cue")
            );
            let tags = result_object
                .get("tags")
                .and_then(|value| value.as_array())
                .expect("result tags");
            assert!(tags.iter().any(|tag| tag.as_str() == Some("learning-app")));
            let content = result_object
                .get("content")
                .and_then(|value| value.as_str())
                .expect("result content")
                .to_lowercase();
            assert!(content.contains("voice") && content.contains("practice"));
            assert!(
                result_object
                    .get("relevance")
                    .expect("result relevance")
                    .is_number()
            );
            let match_reason = result_object
                .get("match_reason")
                .expect("result match reason");
            assert!(match_reason.is_string() || match_reason.is_null());
        }

        let next_cursor = output
            .next_cursor
            .as_deref()
            .expect("legacy search must emit a cursor");
        let cursor_payload = service
            .decode_cursor(next_cursor)
            .expect("decode emitted legacy cursor");
        assert_eq!(cursor_payload.owner_id.as_str(), "owner");
        assert_eq!(cursor_payload.client_id.as_str(), "cue");
        assert_eq!(cursor_payload.namespace.as_str(), "shared");
        assert_eq!(cursor_payload.filter_digest, FILTER_DIGEST);
        assert_eq!(cursor_payload.offset, 1);

        let mut resumed_input = input.clone();
        resumed_input.cursor = Some(CURSOR_TOKEN.to_owned());
        let resumed = service
            .search(&auth(), resumed_input)
            .expect("resume with independently frozen legacy cursor");
        assert_eq!(resumed.results.len(), 1);
        assert_ne!(
            output.results[0].memory.id.as_str(),
            resumed.results[0].memory.id.as_str(),
            "resumed page must not repeat the first-page record",
        );
    }

    #[test]
    fn search_mode_legacy_hybrid_embedding_shape_is_stable() {
        let temporary = tempdir().expect("create temporary embedding store directory");
        let temporary_path = temporary.path().join("legacy.duckdb");
        let store =
            Store::open(&temporary_path, "replica", 100).expect("open temporary embedding store");
        let service = MemoryService::with_embedding_provider(
            store,
            CursorSigningKeys::current_only(vec![7; 32]),
            std::sync::Arc::new(TestEmbeddingProvider),
        )
        .expect("configure synthetic embedding provider");

        let save = |content: &str, title: &str| {
            service
                .save(
                    &auth(),
                    SaveInput {
                        content: content.to_owned(),
                        namespace: Some("shared".to_owned()),
                        title: Some(title.to_owned()),
                        kind: Some(crate::domain::MemoryKind::Fact),
                        tags: None,
                        confidence: Some(0.9),
                        importance: Some(0.8),
                        provenance: Some(crate::domain::Provenance::UserStated),
                        expires_at: None,
                        client_request_id: None,
                    },
                )
                .expect("save synthetic embedding memory")
        };
        let vehicle = save("Vehicle family road trips", "Vehicle notes");
        let _ = save("Cantonese tone drills", "Tone notes");

        let input: SearchInput =
            serde_json::from_str(r#"{"query":"automobile","namespace":"shared","limit":1}"#)
                .expect("deserialize omitted-mode embedding search input");
        let output = service
            .search(&auth(), input)
            .expect("run omitted-mode embedding search");
        assert_eq!(output.search_mode, SearchMode::Hybrid);

        let output_value = serde_json::to_value(&output).expect("serialize hybrid search output");
        let output_object = output_value
            .as_object()
            .expect("hybrid output must be an object");
        let mut output_keys = output_object
            .keys()
            .map(|key| key.as_str())
            .collect::<Vec<_>>();
        output_keys.sort_unstable();
        assert_eq!(output_keys, vec!["next_cursor", "results", "search_mode"]);
        assert!(!output_object.contains_key("degraded_reason"));
        assert_eq!(output.results.len(), 1);
        assert_eq!(output.results[0].memory.id, vehicle.memory.id);
        assert_eq!(
            output.results[0].match_reason.as_deref(),
            Some("semantic vector similarity")
        );

        let result_value =
            serde_json::to_value(&output.results[0]).expect("serialize hybrid result");
        let result_object = result_value
            .as_object()
            .expect("hybrid result must be an object");
        let mut result_keys = result_object
            .keys()
            .map(|key| key.as_str())
            .collect::<Vec<_>>();
        result_keys.sort_unstable();
        assert_eq!(
            result_keys,
            vec![
                "confidence",
                "content",
                "created_at",
                "deleted_at",
                "expires_at",
                "id",
                "importance",
                "kind",
                "match_reason",
                "namespace",
                "provenance",
                "relevance",
                "revision",
                "source_client",
                "tags",
                "title",
                "updated_at",
            ],
        );
        assert!(!result_object.contains_key("memory"));
        assert!(!result_object.contains_key("version_event_id"));
        let content = result_object
            .get("content")
            .and_then(|value| value.as_str())
            .expect("hybrid result content")
            .to_lowercase();
        assert!(content.contains("vehicle"));
        assert!(!content.contains("automobile"));
        assert!(
            result_object
                .get("relevance")
                .expect("hybrid result relevance")
                .is_number()
        );
        let match_reason = result_object
            .get("match_reason")
            .expect("hybrid result match reason");
        assert!(match_reason.is_string() || match_reason.is_null());
    }

    fn cursor_payload() -> CursorPayload {
        CursorPayload {
            owner_id: "owner".into(),
            client_id: "cue".into(),
            namespace: "shared".into(),
            filter_digest: "filter".into(),
            offset: 8,
            expires_at: i64::MAX,
        }
    }

    #[test]
    fn cursor_rotation_accepts_old_and_new_signatures_during_grace() {
        let dir = tempdir().expect("temp dir");
        let store = Store::open(&dir.path().join("db.duckdb"), "replica", 100).expect("store");
        let old_service = MemoryService::new(store.clone(), vec![1; 32]);
        let deadline = Utc::now().timestamp() + 3600;
        let rotating_service = MemoryService::new(
            store,
            CursorSigningKeys::with_previous(vec![2; 32], vec![1; 32], deadline),
        );
        let old_cursor = old_service
            .encode_cursor(cursor_payload())
            .expect("old cursor");
        let new_cursor = rotating_service
            .encode_cursor(cursor_payload())
            .expect("new cursor");

        assert!(
            rotating_service
                .decode_cursor_at(&old_cursor, deadline - 1)
                .is_ok()
        );
        assert!(
            rotating_service
                .decode_cursor_at(&new_cursor, deadline - 1)
                .is_ok()
        );
    }

    #[test]
    fn previous_cursor_key_expires_and_is_removed_without_affecting_current_key() {
        let dir = tempdir().expect("temp dir");
        let store = Store::open(&dir.path().join("db.duckdb"), "replica", 100).expect("store");
        let old_service = MemoryService::new(store.clone(), vec![1; 32]);
        let deadline = Utc::now().timestamp() + 3600;
        let rotating_service = MemoryService::new(
            store.clone(),
            CursorSigningKeys::with_previous(vec![2; 32], vec![1; 32], deadline),
        );
        let old_cursor = old_service
            .encode_cursor(cursor_payload())
            .expect("old cursor");
        let new_cursor = rotating_service
            .encode_cursor(cursor_payload())
            .expect("new cursor");

        assert!(
            rotating_service
                .decode_cursor_at(&old_cursor, deadline)
                .is_err()
        );
        assert!(
            rotating_service
                .decode_cursor_at(&new_cursor, deadline)
                .is_ok()
        );

        let after_removal = MemoryService::new(store, vec![2; 32]);
        assert!(
            after_removal
                .decode_cursor_at(&old_cursor, deadline - 1)
                .is_err()
        );
        assert!(
            after_removal
                .decode_cursor_at(&new_cursor, deadline - 1)
                .is_ok()
        );
    }

    #[test]
    fn save_search_and_signed_cursor_work() {
        let dir = tempdir().expect("temp dir");
        let store = Store::open(&dir.path().join("db.duckdb"), "replica", 100).expect("store");
        let service = MemoryService::new(store, vec![7; 32]);
        service
            .save(
                &auth(),
                SaveInput {
                    content: "Cantonese voice practice preference".into(),
                    namespace: None,
                    title: None,
                    kind: None,
                    tags: Some(vec!["learning app".into()]),
                    confidence: None,
                    importance: None,
                    provenance: None,
                    expires_at: None,
                    client_request_id: None,
                },
            )
            .expect("save");
        let result = service
            .search(
                &auth(),
                SearchInput {
                    mode: None,
                    query: "voice practice".into(),
                    namespace: None,
                    limit: Some(1),
                    kinds: None,
                    tags_any: Some(vec!["learning-app".into()]),
                    include_expired: None,
                    cursor: None,
                },
            )
            .expect("search");
        assert_eq!(result.results.len(), 1);
        assert_eq!(result.search_mode, SearchMode::Lexical);
    }

    struct TestEmbeddingProvider;

    impl EmbeddingProvider for TestEmbeddingProvider {
        fn model(&self) -> crate::embedding::EmbeddingModel {
            crate::embedding::EmbeddingModel {
                name: "local-semantic-test".into(),
                version: "1".into(),
                dimension: 3,
            }
        }

        fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
            let text = text.to_lowercase();
            if ["automobile", "vehicle", "toyota", "mercedes", "car"]
                .iter()
                .any(|term| text.contains(term))
            {
                Ok(vec![1.0, 0.0, 0.0])
            } else if ["cantonese", "tone", "pitch"]
                .iter()
                .any(|term| text.contains(term))
            {
                Ok(vec![0.0, 1.0, 0.0])
            } else {
                Ok(vec![0.0, 0.0, 1.0])
            }
        }
    }

    fn search_for_vehicle_in(
        service: &MemoryService,
        auth: &AuthContext,
        namespace: Option<&str>,
    ) -> SearchOutput {
        service
            .search(
                auth,
                SearchInput {
                    mode: None,
                    query: "Find the automobile owned by this person".into(),
                    namespace: namespace.map(str::to_owned),
                    limit: Some(8),
                    kinds: None,
                    tags_any: None,
                    include_expired: None,
                    cursor: None,
                },
            )
            .expect("semantic search")
    }

    fn search_for_vehicle(service: &MemoryService) -> SearchOutput {
        search_for_vehicle_in(service, &auth(), None)
    }

    #[test]
    fn semantic_search_rebuilds_after_restart_and_tracks_update_delete() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("semantic.duckdb");
        let store = Store::open(&path, "replica-semantic", 100).expect("store");
        let vss_loaded = store.vss_available();
        let service = MemoryService::with_embedding_provider(
            store,
            vec![7; 32],
            Arc::new(TestEmbeddingProvider),
        )
        .expect("configure local test embeddings");
        let saved = service
            .save(
                &auth(),
                SaveInput {
                    content: "Iakov owns a Toyota station wagon.".into(),
                    namespace: None,
                    title: None,
                    kind: None,
                    tags: Some(vec!["vehicle".into()]),
                    confidence: None,
                    importance: None,
                    provenance: None,
                    expires_at: None,
                    client_request_id: Some("semantic-save-1".into()),
                },
            )
            .expect("save vehicle memory");
        let mut other_owner = auth();
        other_owner.owner_id = "different-owner".into();
        let other_owner_memory = service
            .save(
                &other_owner,
                SaveInput {
                    content: "Maria owns a Mercedes-Benz.".into(),
                    namespace: None,
                    title: None,
                    kind: None,
                    tags: Some(vec!["vehicle".into()]),
                    confidence: None,
                    importance: None,
                    provenance: None,
                    expires_at: None,
                    client_request_id: Some("semantic-save-other-owner".into()),
                },
            )
            .expect("save another owner's memory");
        let mut private_auth = auth();
        private_auth.allowed_namespaces.insert("private".into());
        let private_memory = service
            .save(
                &private_auth,
                SaveInput {
                    content: "Private note: another Mercedes is present.".into(),
                    namespace: Some("private".into()),
                    title: None,
                    kind: None,
                    tags: Some(vec!["vehicle".into()]),
                    confidence: None,
                    importance: None,
                    provenance: None,
                    expires_at: None,
                    client_request_id: Some("semantic-save-private".into()),
                },
            )
            .expect("save private namespace memory");
        service
            .save(
                &auth(),
                SaveInput {
                    content: "Cantonese tone and pitch practice.".into(),
                    namespace: None,
                    title: None,
                    kind: None,
                    tags: Some(vec!["cantonese".into()]),
                    confidence: None,
                    importance: None,
                    provenance: None,
                    expires_at: None,
                    client_request_id: Some("semantic-save-2".into()),
                },
            )
            .expect("save unrelated memory");

        let found = search_for_vehicle(&service);
        assert_eq!(found.search_mode, SearchMode::Hybrid);
        assert_eq!(
            found.results.len(),
            1,
            "unexpected candidates: {:?}",
            found
                .results
                .iter()
                .map(|result| (
                    result.memory.id.as_str(),
                    result.memory.content.as_str(),
                    result.relevance,
                    result.match_reason.as_deref(),
                ))
                .collect::<Vec<_>>()
        );
        assert_eq!(found.results[0].memory.id, saved.memory.id);
        assert_eq!(
            found.results[0].match_reason.as_deref(),
            Some("semantic vector similarity")
        );

        let other_owner_found = search_for_vehicle_in(&service, &other_owner, None);
        assert_eq!(other_owner_found.results.len(), 1);
        assert_eq!(
            other_owner_found.results[0].memory.id,
            other_owner_memory.memory.id
        );
        let private_hidden = search_for_vehicle(&service);
        assert!(
            private_hidden
                .results
                .iter()
                .all(|result| result.memory.id != private_memory.memory.id)
        );
        let private_found = search_for_vehicle_in(&service, &private_auth, Some("private"));
        assert_eq!(private_found.results.len(), 1);
        assert_eq!(private_found.results[0].memory.id, private_memory.memory.id);

        let engine = service.store().search_engine();
        if vss_loaded {
            assert_eq!(engine, "duckdb_vss_hnsw");
        } else {
            assert_eq!(engine, "exact_scoped_vector_scan");
        }
        drop(service);

        let reopened = Store::open(&path, "replica-semantic", 100).expect("reopen store");
        let reopened_vss_loaded = reopened.vss_available();
        let service = MemoryService::with_embedding_provider(
            reopened,
            vec![7; 32],
            Arc::new(TestEmbeddingProvider),
        )
        .expect("rebuild persisted local embeddings");
        assert_eq!(
            search_for_vehicle(&service).results[0].memory.id,
            saved.memory.id
        );
        assert_eq!(
            service.store().search_engine(),
            if reopened_vss_loaded {
                "duckdb_vss_hnsw"
            } else {
                "exact_scoped_vector_scan"
            }
        );

        let updated = service
            .update(
                &auth(),
                UpdateInput {
                    memory_id: saved.memory.id.clone(),
                    expected_revision: 1,
                    content: Some("Cantonese practice follows a high-tone melody.".into()),
                    title: None,
                    kind: None,
                    tags: Some(vec!["cantonese".into()]),
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("update vehicle memory");
        assert_eq!(updated.memory.revision, 2);
        let after_update = search_for_vehicle(&service);
        assert!(
            after_update.results.is_empty(),
            "stale candidate in {}: {:?}",
            service.store().search_engine(),
            after_update
                .results
                .iter()
                .map(|result| (
                    result.memory.content.as_str(),
                    result.relevance,
                    result.match_reason.as_deref(),
                ))
                .collect::<Vec<_>>()
        );

        service
            .delete(
                &auth(),
                crate::domain::DeleteInput {
                    memory_id: saved.memory.id,
                    expected_revision: 2,
                    namespace: None,
                },
            )
            .expect("delete vehicle memory");
        assert!(search_for_vehicle(&service).results.is_empty());
    }

    #[test]
    fn update_uses_record_namespace_without_leaking_disallowed_records() {
        let dir = tempdir().expect("temp dir");
        let store = Store::open(&dir.path().join("db.duckdb"), "replica", 100).expect("store");
        let service = MemoryService::new(store, vec![7; 32]);
        let mut allowed = auth();
        allowed.allowed_namespaces.insert("private".into());
        let saved = service
            .save(
                &allowed,
                SaveInput {
                    content: "private project note".into(),
                    namespace: Some("private".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    provenance: None,
                    expires_at: None,
                    client_request_id: None,
                },
            )
            .expect("save private memory");

        let updated = service
            .update(
                &allowed,
                UpdateInput {
                    memory_id: saved.memory.id.clone(),
                    expected_revision: 1,
                    content: Some("updated private project note".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("update private memory");
        assert_eq!(updated.memory.namespace, "private");
        assert_eq!(updated.memory.revision, 2);

        assert!(matches!(
            service.update(
                &auth(),
                UpdateInput {
                    memory_id: saved.memory.id.clone(),
                    expected_revision: 2,
                    content: Some("attempted disclosure".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                }
            ),
            Err(AppError::NotFound)
        ));
        assert!(
            service
                .get(
                    &auth(),
                    GetInput {
                        memory_id: saved.memory.id,
                        namespace: Some("private".into()),
                    },
                )
                .expect("private get response")
                .memory
                .is_none()
        );
    }

    fn transfer_test_input() -> crate::domain::TransferInput {
        crate::domain::TransferInput {
            memory_id: "11111111-1111-4111-8111-111111111111".into(),
            source_namespace: "shared".into(),
            destination_namespace: "shared".into(),
            expected_revision: 7,
            operation: crate::domain::TransferOperation::Copy,
            client_request_id: "request-1".into(),
            confirm_move: None,
        }
    }

    fn transfer_test_auth(namespaces: &[&str]) -> AuthContext {
        let mut context = auth();
        context.allowed_namespaces = namespaces
            .iter()
            .map(|namespace| (*namespace).to_owned())
            .collect();
        context
    }

    fn transfer_test_memory(id: &str, namespace: &str) -> crate::domain::Memory {
        crate::domain::Memory {
            id: id.into(),
            namespace: namespace.into(),
            content: "synthetic historical content".into(),
            title: Some("synthetic".into()),
            kind: crate::domain::MemoryKind::Fact,
            tags: vec!["test".into()],
            confidence: 0.9,
            importance: 0.4,
            provenance: crate::domain::Provenance::UserStated,
            source_client: "operator".into(),
            created_at: "2020-01-01T00:00:00Z".into(),
            updated_at: "2020-01-01T00:00:00Z".into(),
            expires_at: None,
            revision: 1,
            deleted_at: None,
            version_event_id: None,
        }
    }

    #[test]
    fn transfer_contract_normalizes_and_fingerprints_every_semantic_field() {
        let auth = transfer_test_auth(&["shared", "other", "alternate"]);
        let mut raw = transfer_test_input();
        raw.memory_id = "AAAAAAAA-AAAA-4AAA-8AAA-AAAAAAAAAAAA".into();
        raw.source_namespace = " shared ".into();
        raw.destination_namespace = " other ".into();
        raw.client_request_id = " request-1 ".into();
        let normalized = prepare_transfer(&auth, raw.clone()).unwrap();
        assert_eq!(
            normalized.source_memory_id,
            "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
        );
        assert_eq!(normalized.source_namespace, "shared");
        assert_eq!(normalized.destination_namespace, "other");
        assert_eq!(normalized.client_request_id, "request-1");
        assert_eq!(
            normalized.request_fingerprint,
            transfer_fingerprint(&normalized)
        );
        // Independently frozen compact JSON/SHA-256, not a second call to the implementation.
        assert_eq!(
            normalized.request_fingerprint,
            "f7a90298d550752a3490d750c33d73c8547263159ab5da1973df4f6d013ad15c"
        );
        let mut canonical = raw.clone();
        canonical.memory_id = normalized.source_memory_id.clone();
        canonical.source_namespace = normalized.source_namespace.clone();
        canonical.destination_namespace = normalized.destination_namespace.clone();
        canonical.client_request_id = normalized.client_request_id.clone();
        assert_eq!(normalized, prepare_transfer(&auth, canonical).unwrap());
        let mut other_identity = auth.clone();
        other_identity.owner_id = "another-owner".into();
        other_identity.client_id = "another-client".into();
        assert_eq!(
            normalized.request_fingerprint,
            prepare_transfer(&other_identity, raw.clone())
                .unwrap()
                .request_fingerprint
        );

        let mut changed = raw.clone();
        changed.memory_id = "22222222-2222-4222-8222-222222222222".into();
        assert_ne!(
            normalized.request_fingerprint,
            prepare_transfer(&auth, changed)
                .unwrap()
                .request_fingerprint
        );

        let mut changed = raw.clone();
        changed.source_namespace = "alternate".into();
        assert_ne!(
            normalized.request_fingerprint,
            prepare_transfer(&auth, changed)
                .unwrap()
                .request_fingerprint
        );

        let mut changed = raw.clone();
        changed.destination_namespace = "alternate".into();
        assert_ne!(
            normalized.request_fingerprint,
            prepare_transfer(&auth, changed)
                .unwrap()
                .request_fingerprint
        );

        let mut changed = raw.clone();
        changed.expected_revision += 1;
        assert_ne!(
            normalized.request_fingerprint,
            prepare_transfer(&auth, changed)
                .unwrap()
                .request_fingerprint
        );

        let mut changed = raw.clone();
        changed.operation = crate::domain::TransferOperation::Move;
        changed.confirm_move = Some(true);
        assert_ne!(
            normalized.request_fingerprint,
            prepare_transfer(&auth, changed)
                .unwrap()
                .request_fingerprint
        );

        let mut ledger_key_change = raw.clone();
        ledger_key_change.client_request_id = "different-key".into();
        assert_eq!(
            normalized.request_fingerprint,
            prepare_transfer(&auth, ledger_key_change)
                .unwrap()
                .request_fingerprint
        );

        let legacy_shape = (
            normalized.operation,
            normalized.source_memory_id.as_str(),
            normalized.source_namespace.as_str(),
            normalized.destination_namespace.as_str(),
            normalized.expected_revision,
        );
        assert_ne!(normalized.request_fingerprint, digest_json(&legacy_shape));
        let legacy_save = (
            "other",
            "synthetic content",
            None::<String>,
            crate::domain::MemoryKind::Fact,
            vec!["test".to_owned()],
            1.0_f32,
            0.5_f32,
            crate::domain::Provenance::UserStated,
            None::<String>,
        );
        assert_ne!(normalized.request_fingerprint, digest_json(&legacy_save));
    }

    #[test]
    fn transfer_contract_copy_and_move_preconditions_use_normalized_namespaces() {
        let auth = transfer_test_auth(&["shared", "archive"]);
        let mut copy = transfer_test_input();
        copy.source_namespace = " shared ".into();
        copy.destination_namespace = "shared".into();
        let normalized_copy = prepare_transfer(&auth, copy).unwrap();
        assert_eq!(
            normalized_copy.source_namespace,
            normalized_copy.destination_namespace
        );

        let mut same_namespace_move = transfer_test_input();
        same_namespace_move.source_namespace = " shared ".into();
        same_namespace_move.destination_namespace = "shared".into();
        same_namespace_move.operation = crate::domain::TransferOperation::Move;
        same_namespace_move.confirm_move = Some(true);
        assert!(
            matches!(prepare_transfer(&auth, same_namespace_move), Err(crate::domain::AppError::InvalidArgument { field, .. }) if field == "destination_namespace")
        );

        let mut unconfirmed_move = transfer_test_input();
        unconfirmed_move.destination_namespace = "archive".into();
        unconfirmed_move.operation = crate::domain::TransferOperation::Move;
        for confirmation in [None, Some(false)] {
            unconfirmed_move.confirm_move = confirmation;
            assert!(
                matches!(prepare_transfer(&auth, unconfirmed_move.clone()), Err(crate::domain::AppError::InvalidArgument { field, .. }) if field == "confirm_move")
            );
        }

        let mut confirmed_move = transfer_test_input();
        confirmed_move.destination_namespace = " archive ".into();
        confirmed_move.operation = crate::domain::TransferOperation::Move;
        confirmed_move.confirm_move = Some(true);
        let normalized_move = prepare_transfer(&auth, confirmed_move).unwrap();
        assert_eq!(normalized_move.confirm_move, Some(true));
        assert_ne!(
            normalized_move.source_namespace,
            normalized_move.destination_namespace
        );
    }

    #[test]
    fn transfer_contract_enforces_scopes_and_exact_allowlists_before_replay() {
        let auth = transfer_test_auth(&["shared", "archive"]);
        let mut copy = transfer_test_input();
        copy.destination_namespace = "archive".into();
        let normalized_copy = prepare_transfer(&auth, copy.clone()).unwrap();
        assert_eq!(normalized_copy.destination_namespace, "archive");

        for scope in ["memory:read", "memory:write"] {
            let mut missing = transfer_test_auth(&["shared", "archive"]);
            missing.scopes.remove(scope);
            assert!(matches!(
                prepare_transfer(&missing, copy.clone()),
                Err(crate::domain::AppError::Forbidden)
            ));
        }

        let mut move_input = copy.clone();
        move_input.operation = crate::domain::TransferOperation::Move;
        move_input.confirm_move = Some(true);
        for scope in ["memory:read", "memory:write", "memory:delete"] {
            let mut missing = auth.clone();
            missing.scopes.remove(scope);
            assert!(matches!(
                prepare_transfer(&missing, move_input.clone()),
                Err(crate::domain::AppError::Forbidden)
            ));
        }
        let mut copy_without_delete = auth.clone();
        copy_without_delete.scopes.remove("memory:delete");
        assert!(prepare_transfer(&copy_without_delete, copy.clone()).is_ok());
        let mut missing_delete = transfer_test_auth(&["shared", "archive"]);
        missing_delete.scopes.remove("memory:delete");
        assert!(matches!(
            prepare_transfer(&missing_delete, move_input),
            Err(crate::domain::AppError::Forbidden)
        ));

        let source_only = transfer_test_auth(&["shared"]);
        assert!(matches!(
            prepare_transfer(&source_only, copy.clone()),
            Err(crate::domain::AppError::Forbidden)
        ));
        let destination_only = transfer_test_auth(&["archive"]);
        assert!(matches!(
            prepare_transfer(&destination_only, copy.clone()),
            Err(crate::domain::AppError::Forbidden)
        ));

        let mut prefixed_source = copy.clone();
        prefixed_source.source_namespace = "shared-extra".into();
        assert!(matches!(
            prepare_transfer(&auth, prefixed_source),
            Err(crate::domain::AppError::Forbidden)
        ));
        let mut prefixed_destination = copy;
        prefixed_destination.destination_namespace = "archive-extra".into();
        assert!(matches!(
            prepare_transfer(&auth, prefixed_destination),
            Err(crate::domain::AppError::Forbidden)
        ));
    }

    #[test]
    fn transfer_contract_validates_boundaries_without_rejecting_positive_revision_maximum() {
        let auth = transfer_test_auth(&["shared"]);
        let mut maximum_request_id = transfer_test_input();
        maximum_request_id.client_request_id = "x".repeat(128);
        maximum_request_id.expected_revision = i64::MAX;
        assert!(prepare_transfer(&auth, maximum_request_id).is_ok());

        let mut overlong_request_id = transfer_test_input();
        overlong_request_id.client_request_id = "x".repeat(129);
        assert!(prepare_transfer(&auth, overlong_request_id).is_err());
        let mut control_request_id = transfer_test_input();
        control_request_id.client_request_id = "bad\u{7}id".into();
        assert!(prepare_transfer(&auth, control_request_id).is_err());
        let mut nonpositive_revision = transfer_test_input();
        nonpositive_revision.expected_revision = 0;
        assert!(prepare_transfer(&auth, nonpositive_revision).is_err());

        let namespace = "n".repeat(80);
        let mut exact_namespace_limit = transfer_test_input();
        exact_namespace_limit.source_namespace = namespace.clone();
        exact_namespace_limit.destination_namespace = namespace.clone();
        let mut namespace_auth = transfer_test_auth(&["shared"]);
        namespace_auth.allowed_namespaces.insert(namespace);
        assert!(prepare_transfer(&namespace_auth, exact_namespace_limit).is_ok());

        let mut overlong_namespace = transfer_test_input();
        overlong_namespace.source_namespace = "n".repeat(81);
        assert!(prepare_transfer(&auth, overlong_namespace).is_err());
        let mut control_namespace = transfer_test_input();
        control_namespace.source_namespace = "sha\nred".into();
        assert!(prepare_transfer(&auth, control_namespace).is_err());
    }

    #[test]
    fn transfer_contract_reconstructs_historical_replay_after_expiry_without_current_lookup() {
        let auth = transfer_test_auth(&["shared", "archive"]);
        let mut input = transfer_test_input();
        input.destination_namespace = "archive".into();
        input.operation = crate::domain::TransferOperation::Move;
        input.confirm_move = Some(true);
        let normalized = prepare_transfer(&auth, input).unwrap();

        let mut historical =
            transfer_test_memory("22222222-2222-4222-8222-222222222222", "archive");
        historical.expires_at = Some("2000-01-01T00:00:00Z".into());
        let result = transfer_result(&normalized, historical, true).unwrap();
        assert!(result.replayed);
        assert!(result.source_deleted_at_commit);
        assert_eq!(result.operation, crate::domain::TransferOperation::Move);
        assert_eq!(
            result.memory.expires_at.as_deref(),
            Some("2000-01-01T00:00:00Z")
        );
    }

    #[test]
    fn transfer_contract_fails_closed_on_corrupt_historical_destination_memory() {
        let auth = transfer_test_auth(&["shared", "archive"]);
        let mut input = transfer_test_input();
        input.destination_namespace = "archive".into();
        let normalized = prepare_transfer(&auth, input).unwrap();

        let wrong_namespace =
            transfer_test_memory("22222222-2222-4222-8222-222222222222", "shared");
        assert!(matches!(
            transfer_result(&normalized, wrong_namespace, true),
            Err(crate::domain::AppError::TemporarilyUnavailable)
        ));

        let reused_source_id = transfer_test_memory(&normalized.source_memory_id, "archive");
        assert!(matches!(
            transfer_result(&normalized, reused_source_id, true),
            Err(crate::domain::AppError::TemporarilyUnavailable)
        ));

        let malformed_id = transfer_test_memory("not-a-uuid", "archive");
        assert!(matches!(
            transfer_result(&normalized, malformed_id, true),
            Err(crate::domain::AppError::TemporarilyUnavailable)
        ));

        let mut wrong_revision =
            transfer_test_memory("22222222-2222-4222-8222-222222222222", "archive");
        wrong_revision.revision = 2;
        assert!(matches!(
            transfer_result(&normalized, wrong_revision, true),
            Err(crate::domain::AppError::TemporarilyUnavailable)
        ));

        let mut tombstoned =
            transfer_test_memory("22222222-2222-4222-8222-222222222222", "archive");
        tombstoned.deleted_at = Some("2026-01-01T00:00:00Z".into());
        assert!(matches!(
            transfer_result(&normalized, tombstoned, true),
            Err(crate::domain::AppError::TemporarilyUnavailable)
        ));
    }

    #[test]
    fn transfer_contract_precise_field_errors_and_unicode_trim_boundaries() {
        let auth = transfer_test_auth(&["shared"]);
        for (field, value) in [
            ("source_namespace", ""),
            ("destination_namespace", " "),
            ("source_namespace", "sha\nred"),
            ("destination_namespace", "bad\u{7}scope"),
        ] {
            let mut input = transfer_test_input();
            let value = value.replace("\\n", "\n").replace("\\u{7}", "\u{7}");
            if field == "source_namespace" {
                input.source_namespace = value;
            } else {
                input.destination_namespace = value;
            }
            assert!(
                matches!(prepare_transfer(&auth, input), Err(crate::domain::AppError::InvalidArgument { field: actual, .. }) if actual == field)
            );
        }
        for value in ["", " ", "bad\u{7}key", &"x".repeat(129)] {
            let mut input = transfer_test_input();
            input.client_request_id = value.into();
            assert!(
                matches!(prepare_transfer(&auth, input), Err(crate::domain::AppError::InvalidArgument { field, .. }) if field == "client_request_id")
            );
        }
        for revision in [0, -1, i64::MIN] {
            let mut input = transfer_test_input();
            input.expected_revision = revision;
            assert!(
                matches!(prepare_transfer(&auth, input), Err(crate::domain::AppError::InvalidArgument { field, .. }) if field == "expected_revision")
            );
        }
        let mut invalid_id = transfer_test_input();
        invalid_id.memory_id = "not-a-uuid".into();
        assert!(
            matches!(prepare_transfer(&auth, invalid_id), Err(crate::domain::AppError::InvalidArgument { field, .. }) if field == "memory_id")
        );
        let mut trimmed = transfer_test_input();
        trimmed.source_namespace = " shared\n".into();
        trimmed.client_request_id = " request-1\t".into();
        assert_eq!(
            prepare_transfer(&auth, trimmed).unwrap(),
            prepare_transfer(&auth, transfer_test_input()).unwrap()
        );
        let unicode = "界".repeat(80);
        let mut context = auth.clone();
        context.allowed_namespaces.insert(unicode.clone());
        let mut input = transfer_test_input();
        input.source_namespace = unicode.clone();
        input.destination_namespace = unicode;
        assert!(prepare_transfer(&context, input).is_ok());
    }

    #[test]
    fn transfer_contract_historical_copy_receipt_is_not_current_state_and_rejects_bad_timestamps() {
        let auth = transfer_test_auth(&["shared"]);
        let normalized = prepare_transfer(&auth, transfer_test_input()).unwrap();
        let mut memory = transfer_test_memory("22222222-2222-4222-8222-222222222222", "shared");
        memory.expires_at = Some("2000-01-01T00:00:00Z".into());
        let receipt = transfer_result(&normalized, memory.clone(), false).unwrap();
        assert_eq!(receipt.memory, memory);
        assert!(!receipt.source_deleted_at_commit);
        assert!(!receipt.replayed);
        let replay = transfer_result(&normalized, memory.clone(), true).unwrap();
        assert_eq!(replay.memory, receipt.memory);
        assert!(!replay.source_deleted_at_commit);
        assert!(replay.replayed);
        for field in ["created_at", "updated_at", "expires_at"] {
            let mut corrupt = memory.clone();
            match field {
                "created_at" => corrupt.created_at = "invalid".into(),
                "updated_at" => corrupt.updated_at = "invalid".into(),
                _ => corrupt.expires_at = Some("invalid".into()),
            }
            assert!(matches!(
                transfer_result(&normalized, corrupt, true),
                Err(crate::domain::AppError::TemporarilyUnavailable)
            ));
        }
    }

    fn transfer_projection_input(
        source: &Memory,
        source_namespace: &str,
        destination_namespace: &str,
        operation: crate::domain::TransferOperation,
        request_id: &str,
    ) -> crate::domain::TransferInput {
        crate::domain::TransferInput {
            memory_id: source.id.clone(),
            source_namespace: source_namespace.to_owned(),
            destination_namespace: destination_namespace.to_owned(),
            expected_revision: source.revision,
            operation,
            client_request_id: request_id.to_owned(),
            confirm_move: (operation == crate::domain::TransferOperation::Move).then_some(true),
        }
    }

    fn transfer_projection_assert_modes(
        service: &MemoryService,
        owner: &AuthContext,
        namespace: &str,
        query: &str,
        expected_id: &str,
    ) {
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let output = search_projection(service, owner, namespace, query, mode, None, None);
            assert!(
                search_result_ids(&output).contains(expected_id),
                "{mode:?} search in {namespace} should include {expected_id}"
            );
        }
    }

    fn transfer_projection_provider_failure_case(
        operation: crate::domain::TransferOperation,
        suffix: &str,
    ) {
        let directory = tempdir().expect("temporary transfer projection directory");
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let provider = Arc::new(SwitchableSearchEmbeddingProvider {
            fail: fail.clone(),
            calls: calls.clone(),
        });
        let service = search_test_service(&directory, suffix, provider.clone());
        let mut owner = auth();
        owner.allowed_namespaces.insert("archive".into());
        let marker = format!("providerfailure{suffix}");
        let search_query = format!("{marker} automobile");
        let source = save_search_memory(
            &service,
            &owner,
            "shared",
            &format!("{marker} automobile source"),
            Some("provider failure source"),
            &["provider-source"],
            Some(crate::domain::MemoryKind::Fact),
        );
        calls.store(0, std::sync::atomic::Ordering::SeqCst);
        fail.store(true, std::sync::atomic::Ordering::SeqCst);

        let before = service
            .store()
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot before failed projection transfer");
        let request_id = format!("transfer-projection-provider-{suffix}");
        let receipt = service
            .transfer(
                &owner,
                transfer_projection_input(&source, "shared", "archive", operation, &request_id),
            )
            .expect("provider failure is postcommit and cannot fail transfer");
        assert!(!receipt.replayed);
        assert_eq!(
            receipt.source_deleted_at_commit,
            operation == crate::domain::TransferOperation::Move
        );
        assert_eq!(receipt.memory.content, source.content);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let committed = service
            .store()
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot after committed transfer");
        assert_eq!(committed.0, before.0 + 1);
        assert_eq!(
            committed.1,
            before.1
                + if operation == crate::domain::TransferOperation::Move {
                    1
                } else {
                    0
                }
        );
        assert_eq!(committed.2, before.2 + 1);
        let event_delta = if operation == crate::domain::TransferOperation::Move {
            2
        } else {
            1
        };
        assert_eq!(committed.3, before.3 + event_delta);
        assert_eq!(committed.4, before.4 + event_delta);

        let destination = service
            .catalog_get(
                &owner,
                GetInput {
                    memory_id: receipt.memory.id.clone(),
                    namespace: Some("archive".into()),
                },
            )
            .expect("destination catalog lookup after projection failure")
            .memory
            .expect("committed destination is canonical");
        assert_eq!(destination.id, receipt.memory.id);
        assert_eq!(destination.revision, 1);
        let source_detail = service
            .catalog_get(
                &owner,
                GetInput {
                    memory_id: source.id.clone(),
                    namespace: Some("shared".into()),
                },
            )
            .expect("source catalog lookup after transfer");
        assert_eq!(
            source_detail.memory.is_none(),
            operation == crate::domain::TransferOperation::Move
        );

        let replay = service
            .transfer(
                &owner,
                transfer_projection_input(&source, "shared", "archive", operation, &request_id),
            )
            .expect("historical transfer replay does not consult projections");
        assert!(replay.replayed);
        assert_eq!(replay.memory, receipt.memory);
        assert_eq!(
            replay.source_deleted_at_commit,
            receipt.source_deleted_at_commit
        );
        assert_eq!(
            service
                .store()
                .transfer_test_snapshot(&owner.owner_id)
                .expect("snapshot after no-write replay"),
            committed
        );
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);

        let lexical = search_projection(
            &service,
            &owner,
            "archive",
            &search_query,
            SearchMode::Lexical,
            None,
            None,
        );
        assert!(search_result_ids(&lexical).contains(&receipt.memory.id));
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "lexical recovery path performs no inference"
        );
        let unavailable = service
            .search(
                &owner,
                search_input("archive", &search_query, SearchMode::Semantic, None, None),
            )
            .expect_err("semantic mode is explicitly unavailable after provider failure");
        assert!(matches!(unavailable, AppError::SemanticUnavailable));
        let hybrid = search_projection(
            &service,
            &owner,
            "archive",
            &search_query,
            SearchMode::Hybrid,
            None,
            None,
        );
        assert!(search_result_ids(&hybrid).contains(&receipt.memory.id));
        assert_eq!(hybrid.search_mode, SearchMode::Lexical);
        let diagnostic = hybrid
            .degraded_reason
            .as_deref()
            .expect("hybrid reports lexical degradation");
        assert!(!diagnostic.contains("private test-only embedding failure"));
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "disabled semantic/hybrid path does not re-infer after failed postcommit sync"
        );

        fail.store(false, std::sync::atomic::Ordering::SeqCst);
        service
            .store()
            .configure_embeddings(provider.clone())
            .expect("rebuild embeddings from canonical live records");
        transfer_projection_assert_modes(
            &service,
            &owner,
            "archive",
            &search_query,
            &receipt.memory.id,
        );
        let source_after_recovery = search_projection(
            &service,
            &owner,
            "shared",
            &search_query,
            SearchMode::Lexical,
            None,
            None,
        );
        assert_eq!(
            search_result_ids(&source_after_recovery).contains(&source.id),
            operation == crate::domain::TransferOperation::Copy
        );
        if operation == crate::domain::TransferOperation::Copy {
            transfer_projection_assert_modes(&service, &owner, "shared", &search_query, &source.id);
        }
        if operation == crate::domain::TransferOperation::Move {
            for mode in [SearchMode::Semantic, SearchMode::Hybrid] {
                let output =
                    search_projection(&service, &owner, "shared", &search_query, mode, None, None);
                assert!(!search_result_ids(&output).contains(&source.id));
            }
        }
    }

    #[test]
    fn transfer_projection_success_copies_and_move_rebuild_all_search_modes() {
        let directory = tempdir().expect("temporary transfer projection directory");
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let provider = Arc::new(SwitchableSearchEmbeddingProvider {
            fail: fail.clone(),
            calls: calls.clone(),
        });
        let service = search_test_service(&directory, "success", provider.clone());
        let mut owner = auth();
        owner
            .allowed_namespaces
            .extend(["archive".into(), "moved".into(), "outside".into()]);

        let same_source = save_search_memory(
            &service,
            &owner,
            "shared",
            "samecopy automobile seedword",
            Some("cloned title"),
            &["cloned-tag"],
            Some(crate::domain::MemoryKind::Preference),
        );
        let distinct_source = save_search_memory(
            &service,
            &owner,
            "shared",
            "distinctcopy mercedes archive-marker",
            Some("distinct source title"),
            &["distinct-tag"],
            Some(crate::domain::MemoryKind::Fact),
        );
        let move_source = save_search_memory(
            &service,
            &owner,
            "shared",
            "movecopy cantonese move-marker",
            Some("move source title"),
            &["move-tag"],
            Some(crate::domain::MemoryKind::Fact),
        );

        let mut other_owner = owner.clone();
        other_owner.owner_id = "other-owner".into();
        let other_owner_record = save_search_memory(
            &service,
            &other_owner,
            "archive",
            "distinctcopy mercedes archive-marker foreign-owner",
            None,
            &["foreign"],
            Some(crate::domain::MemoryKind::Fact),
        );
        let outside_record = save_search_memory(
            &service,
            &owner,
            "outside",
            "distinctcopy mercedes archive-marker other-namespace",
            None,
            &["outside"],
            Some(crate::domain::MemoryKind::Fact),
        );

        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            assert_only_search_result(
                &search_projection(
                    &service,
                    &other_owner,
                    "archive",
                    "distinctcopy mercedes",
                    mode,
                    None,
                    None,
                ),
                &other_owner_record.id,
            );
            assert_only_search_result(
                &search_projection(
                    &service,
                    &owner,
                    "outside",
                    "distinctcopy mercedes",
                    mode,
                    None,
                    None,
                ),
                &outside_record.id,
            );
        }
        let same_before = service
            .store()
            .transfer_test_snapshot(&owner.owner_id)
            .expect("same-scope snapshot before copy");
        calls.store(0, std::sync::atomic::Ordering::SeqCst);
        let same_receipt = service
            .transfer(
                &owner,
                transfer_projection_input(
                    &same_source,
                    "shared",
                    "shared",
                    crate::domain::TransferOperation::Copy,
                    "transfer-projection-same-copy",
                ),
            )
            .expect("same-namespace copy");
        assert!(!same_receipt.source_deleted_at_commit);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let same_committed = service
            .store()
            .transfer_test_snapshot(&owner.owner_id)
            .expect("same-scope snapshot after copy");
        assert_eq!(same_committed.0, same_before.0 + 1);
        assert_eq!(same_committed.1, same_before.1);
        assert_eq!(same_committed.2, same_before.2 + 1);
        assert_eq!(same_committed.3, same_before.3 + 1);
        assert_eq!(same_committed.4, same_before.4 + 1);
        transfer_projection_assert_modes(
            &service,
            &owner,
            "shared",
            "samecopy automobile",
            &same_receipt.memory.id,
        );
        transfer_projection_assert_modes(
            &service,
            &owner,
            "shared",
            "samecopy automobile",
            &same_source.id,
        );
        let same_source_current = service
            .catalog_get(
                &owner,
                GetInput {
                    memory_id: same_source.id.clone(),
                    namespace: Some("shared".into()),
                },
            )
            .expect("same-scope source catalog");
        assert!(
            same_source_current.memory.is_some(),
            "copy retains its source"
        );
        let same_destination = service
            .catalog_get(
                &owner,
                GetInput {
                    memory_id: same_receipt.memory.id.clone(),
                    namespace: Some("shared".into()),
                },
            )
            .expect("same-scope destination catalog")
            .memory
            .expect("same-scope destination exists");
        assert_eq!(same_destination.title.as_deref(), Some("cloned title"));
        assert_eq!(same_destination.tags, vec!["cloned-tag".to_owned()]);
        assert_eq!(same_destination.kind, crate::domain::MemoryKind::Preference);
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let filtered = search_projection(
                &service,
                &owner,
                "shared",
                "samecopy automobile",
                mode,
                Some(vec![crate::domain::MemoryKind::Preference]),
                Some(vec!["cloned-tag".into()]),
            );
            assert!(search_result_ids(&filtered).contains(&same_receipt.memory.id));
        }

        let distinct_before = service
            .store()
            .transfer_test_snapshot(&owner.owner_id)
            .expect("distinct-scope snapshot before copy");
        calls.store(0, std::sync::atomic::Ordering::SeqCst);
        let distinct_receipt = service
            .transfer(
                &owner,
                transfer_projection_input(
                    &distinct_source,
                    "shared",
                    "archive",
                    crate::domain::TransferOperation::Copy,
                    "transfer-projection-distinct-copy",
                ),
            )
            .expect("distinct-namespace copy");
        assert!(!distinct_receipt.source_deleted_at_commit);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let distinct_committed = service
            .store()
            .transfer_test_snapshot(&owner.owner_id)
            .expect("distinct-scope snapshot after copy");
        assert_eq!(distinct_committed.0, distinct_before.0 + 1);
        assert_eq!(distinct_committed.1, distinct_before.1);
        assert_eq!(distinct_committed.2, distinct_before.2 + 1);
        assert_eq!(distinct_committed.3, distinct_before.3 + 1);
        assert_eq!(distinct_committed.4, distinct_before.4 + 1);
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let output = search_projection(
                &service,
                &owner,
                "archive",
                "distinctcopy mercedes",
                mode,
                None,
                None,
            );
            assert_only_search_result(&output, &distinct_receipt.memory.id);
        }
        let distinct_source_current = service
            .catalog_get(
                &owner,
                GetInput {
                    memory_id: distinct_source.id.clone(),
                    namespace: Some("shared".into()),
                },
            )
            .expect("distinct-copy source catalog");
        assert!(distinct_source_current.memory.is_some());
        transfer_projection_assert_modes(
            &service,
            &owner,
            "shared",
            "distinctcopy mercedes",
            &distinct_source.id,
        );

        let move_before = service
            .store()
            .transfer_test_snapshot(&owner.owner_id)
            .expect("move snapshot before commit");
        calls.store(0, std::sync::atomic::Ordering::SeqCst);
        let move_receipt = service
            .transfer(
                &owner,
                transfer_projection_input(
                    &move_source,
                    "shared",
                    "moved",
                    crate::domain::TransferOperation::Move,
                    "transfer-projection-cross-namespace-move",
                ),
            )
            .expect("cross-namespace move");
        assert!(move_receipt.source_deleted_at_commit);
        assert_eq!(calls.load(std::sync::atomic::Ordering::SeqCst), 1);
        let move_committed = service
            .store()
            .transfer_test_snapshot(&owner.owner_id)
            .expect("move snapshot after commit");
        assert_eq!(move_committed.0, move_before.0 + 1);
        assert_eq!(move_committed.1, move_before.1 + 1);
        assert_eq!(move_committed.2, move_before.2 + 1);
        assert_eq!(move_committed.3, move_before.3 + 2);
        assert_eq!(move_committed.4, move_before.4 + 2);
        transfer_projection_assert_modes(
            &service,
            &owner,
            "moved",
            "movecopy cantonese",
            &move_receipt.memory.id,
        );
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let source_scope = search_projection(
                &service,
                &owner,
                "shared",
                "movecopy cantonese",
                mode,
                None,
                None,
            );
            assert!(!search_result_ids(&source_scope).contains(&move_source.id));
        }
        assert!(
            service
                .catalog_get(
                    &owner,
                    GetInput {
                        memory_id: move_source.id.clone(),
                        namespace: Some("shared".into()),
                    },
                )
                .expect("moved source catalog lookup")
                .memory
                .is_none()
        );

        let edited = update_search_memory(
            &service,
            &owner,
            "shared",
            &same_destination,
            Some("editedcopy cantonese newdomain".into()),
            Some(Some("updated cloned title".into())),
            Some(vec!["new-cloned-tag".into()]),
        );
        assert_eq!(edited.revision, same_destination.revision + 1);
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let old = search_projection(
                &service,
                &owner,
                "shared",
                "samecopy automobile",
                mode,
                None,
                None,
            );
            assert!(!search_result_ids(&old).contains(&same_receipt.memory.id));
            let old_domain =
                search_projection(&service, &owner, "shared", "automobile", mode, None, None);
            assert!(!search_result_ids(&old_domain).contains(&same_receipt.memory.id));
            let new = search_projection(
                &service,
                &owner,
                "shared",
                "editedcopy cantonese",
                mode,
                None,
                None,
            );
            assert!(search_result_ids(&new).contains(&same_receipt.memory.id));
            let new_filtered = search_projection(
                &service,
                &owner,
                "shared",
                "editedcopy cantonese",
                mode,
                Some(vec![crate::domain::MemoryKind::Preference]),
                Some(vec!["new-cloned-tag".into()]),
            );
            assert!(search_result_ids(&new_filtered).contains(&same_receipt.memory.id));
            let old_tag = search_projection(
                &service,
                &owner,
                "shared",
                "cantonese",
                mode,
                None,
                Some(vec!["cloned-tag".into()]),
            );
            assert!(!search_result_ids(&old_tag).contains(&same_receipt.memory.id));
        }
        assert_eq!(same_receipt.memory.content, "samecopy automobile seedword");
        assert_eq!(same_receipt.memory.tags, vec!["cloned-tag".to_owned()]);
        let current_destination = service
            .catalog_get(
                &owner,
                GetInput {
                    memory_id: same_receipt.memory.id.clone(),
                    namespace: Some("shared".into()),
                },
            )
            .expect("read edited current destination")
            .memory
            .expect("edited destination remains canonical");
        assert_eq!(
            current_destination.content,
            "editedcopy cantonese newdomain"
        );
        assert_eq!(current_destination.tags, vec!["new-cloned-tag".to_owned()]);

        let before_replay_calls = calls.load(std::sync::atomic::Ordering::SeqCst);
        let before_replay_snapshot = service
            .store()
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot before historical replay");
        let replay = service
            .transfer(
                &owner,
                transfer_projection_input(
                    &same_source,
                    "shared",
                    "shared",
                    crate::domain::TransferOperation::Copy,
                    "transfer-projection-same-copy",
                ),
            )
            .expect("replay original receipt after destination edit");
        assert!(replay.replayed);
        assert_eq!(replay.memory, same_receipt.memory);
        assert_eq!(replay.memory.content, "samecopy automobile seedword");
        assert_eq!(
            service
                .store()
                .transfer_test_snapshot(&owner.owner_id)
                .expect("snapshot after historical replay"),
            before_replay_snapshot
        );
        assert_eq!(
            calls.load(std::sync::atomic::Ordering::SeqCst),
            before_replay_calls
        );
    }

    #[test]
    fn transfer_projection_provider_failure_after_copy_is_replay_safe_and_recovers() {
        transfer_projection_provider_failure_case(crate::domain::TransferOperation::Copy, "copy");
    }

    #[test]
    fn transfer_projection_provider_failure_after_move_is_replay_safe_and_recovers() {
        transfer_projection_provider_failure_case(crate::domain::TransferOperation::Move, "move");
    }
}
