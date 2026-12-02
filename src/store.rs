use std::{
    collections::{HashMap, VecDeque},
    fs,
    path::Path,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use anyhow::Context;
use chrono::{DateTime, Utc};
use duckdb::{Connection, OptionalExt, Transaction, params};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::{
    auth::AuthContext,
    domain::{
        AppError, DeleteOutput, IdempotencyEntry, Memory, MemoryKind, MemoryResult, MutationEvent,
        MutationOperation, MutationPayload, SearchMode, SearchOutput, Tombstone, UpdateInput,
        UpdateOutput, now_rfc3339,
    },
    embedding::{
        EmbeddingModel, EmbeddingProvider, cosine_similarity, embedding_text, validate_model,
        validate_vector, vector_literal,
    },
};

use crate::domain::{
    CatalogItem, NamespaceSummary, ReplicationLogOutput, ReplicationRun, invalid,
    normalize_namespace,
};

// No additional imports are needed for the scoped Store methods or their tests.

#[derive(Clone, Copy)]
pub(crate) struct SqlMigration {
    pub(crate) version: i64,
    pub(crate) sql: &'static str,
}

pub(crate) const MIGRATIONS: &[SqlMigration] = &[
    SqlMigration {
        version: 1,
        sql: include_str!("../migrations/001_init.sql"),
    },
    SqlMigration {
        version: 2,
        sql: include_str!("../migrations/002_retention.sql"),
    },
    SqlMigration {
        version: 3,
        sql: include_str!("../migrations/003_current_version_snapshot.sql"),
    },
    SqlMigration {
        version: 4,
        sql: include_str!("../migrations/004_replication_runs.sql"),
    },
];

/// Upper bound on persisted replication log rows; older rows are pruned on insert.
const REPLICATION_RUN_RETENTION: i64 = 500;

pub(crate) fn migration_checksum(sql: &str) -> String {
    hex::encode(Sha256::digest(sql.as_bytes()))
}

pub(crate) fn apply_migrations(
    connection: &mut Connection,
    migrations: &[SqlMigration],
) -> anyhow::Result<()> {
    for (index, migration) in migrations.iter().enumerate() {
        let expected = i64::try_from(index + 1)?;
        anyhow::ensure!(
            migration.version == expected,
            "migration list must be contiguous from version 1"
        );
    }

    connection.execute_batch(
        "CREATE TABLE IF NOT EXISTS schema_migrations (
            version BIGINT PRIMARY KEY,
            applied_at VARCHAR NOT NULL,
            checksum VARCHAR NOT NULL
        );",
    )?;

    let mut statement =
        connection.prepare("SELECT version, checksum FROM schema_migrations ORDER BY version")?;
    let rows = statement.query_map([], |row| {
        Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
    })?;
    let mut applied = Vec::new();
    for row in rows {
        applied.push(row?);
    }
    drop(statement);

    anyhow::ensure!(
        applied.len() <= migrations.len(),
        "database contains unknown migration history"
    );
    for (index, (version, checksum)) in applied.iter().enumerate() {
        let migration = migrations[index];
        anyhow::ensure!(
            *version == migration.version,
            "database migration history is unknown or noncontiguous"
        );
        anyhow::ensure!(
            *checksum == migration_checksum(migration.sql),
            "checksum mismatch for applied migration {}",
            migration.version
        );
    }

    for migration in migrations.iter().skip(applied.len()) {
        let transaction = connection.transaction()?;
        transaction.execute_batch(migration.sql)?;
        transaction.execute(
            "INSERT INTO schema_migrations(version, applied_at, checksum) VALUES (?, ?, ?)",
            params![
                migration.version,
                Utc::now().to_rfc3339(),
                migration_checksum(migration.sql)
            ],
        )?;
        transaction.commit()?;
    }
    Ok(())
}

#[derive(Clone)]
pub struct Store {
    connection: Arc<Mutex<Connection>>,
    vector_connection: Arc<Mutex<Connection>>,
    replica_id: Arc<String>,
    fts_available: Arc<AtomicBool>,
    vss_available: Arc<AtomicBool>,
    semantic_ready: Arc<AtomicBool>,
    embedding_provider: Arc<Mutex<Option<Arc<dyn EmbeddingProvider>>>>,
    embedding_model: Arc<Mutex<Option<EmbeddingModel>>>,
    operational_metrics: Arc<OperationalMetrics>,
    quota_per_owner: i64,
}

#[derive(Debug, Clone)]
pub(crate) struct CatalogAnchor {
    pub(crate) updated_at: String,
    pub(crate) memory_id: String,
}

#[derive(Debug, Clone)]
pub(crate) struct CatalogRequest<'a> {
    pub(crate) auth: &'a AuthContext,
    pub(crate) namespace: &'a str,
    pub(crate) limit: usize,
    pub(crate) kinds: Option<&'a [MemoryKind]>,
    pub(crate) tags_any: Option<&'a [String]>,
    pub(crate) after: Option<&'a CatalogAnchor>,
}

#[derive(Debug, Clone)]
pub(crate) struct CatalogPage {
    pub(crate) items: Vec<CatalogItem>,
    pub(crate) total_count: u64,
    pub(crate) next_anchor: Option<CatalogAnchor>,
}

#[derive(Debug, Clone)]
struct CatalogCandidate {
    item: CatalogItem,
    updated_at: DateTime<Utc>,
}

const SEMANTIC_INDEX_MEMORY_BUDGET: usize = 128 * 1024 * 1024;
const VSS_CANDIDATE_LIMIT: usize = 256;
const MIN_SEMANTIC_COSINE_SIMILARITY: f32 = 0.15;
const SEARCH_LATENCY_WINDOW: Duration = Duration::from_secs(300);
const SEARCH_LATENCY_MAX_SAMPLES: usize = 2048;

#[derive(Default)]
struct OperationalMetrics {
    search_latencies_ns: Mutex<VecDeque<(Instant, u64)>>,
    hnsw_search_attempts: AtomicU64,
    hnsw_exact_fallbacks: AtomicU64,
    owner_quota_rejections: AtomicU64,
    replication_failures: AtomicU64,
}

impl OperationalMetrics {
    fn record_search_latency(&self, elapsed: Duration) {
        let Ok(mut samples) = self.search_latencies_ns.lock() else {
            return;
        };
        let now = Instant::now();
        samples.retain(|(recorded_at, _)| now.duration_since(*recorded_at) < SEARCH_LATENCY_WINDOW);
        samples.push_back((now, elapsed.as_nanos().min(u64::MAX as u128) as u64));
        while samples.len() > SEARCH_LATENCY_MAX_SAMPLES {
            samples.pop_front();
        }
    }

    fn search_latency_p95_seconds(&self) -> Option<f64> {
        let Ok(mut samples) = self.search_latencies_ns.lock() else {
            return None;
        };
        let now = Instant::now();
        samples.retain(|(recorded_at, _)| now.duration_since(*recorded_at) < SEARCH_LATENCY_WINDOW);
        let mut latencies = samples.iter().map(|(_, value)| *value).collect::<Vec<_>>();
        if latencies.is_empty() {
            return None;
        }
        latencies.sort_unstable();
        let index = (latencies.len() * 95).div_ceil(100).saturating_sub(1);
        Some(latencies[index] as f64 / 1_000_000_000.0)
    }

    fn search_latency_sample_count(&self) -> usize {
        let Ok(mut samples) = self.search_latencies_ns.lock() else {
            return 0;
        };
        let now = Instant::now();
        samples.retain(|(recorded_at, _)| now.duration_since(*recorded_at) < SEARCH_LATENCY_WINDOW);
        samples.len()
    }

    fn hnsw_fallback_rate(&self) -> f64 {
        let attempts = self.hnsw_search_attempts.load(Ordering::Relaxed);
        if attempts == 0 {
            0.0
        } else {
            self.hnsw_exact_fallbacks
                .load(Ordering::Relaxed)
                .min(attempts) as f64
                / attempts as f64
        }
    }
}

struct SearchLatencyGuard {
    metrics: Arc<OperationalMetrics>,
    started_at: Instant,
}

impl Drop for SearchLatencyGuard {
    fn drop(&mut self) {
        self.metrics
            .record_search_latency(self.started_at.elapsed());
    }
}

#[derive(Debug, Clone)]
pub struct OperationalSnapshot {
    pub search_p95_latency_seconds: f64,
    pub search_latency_samples: usize,
    pub hnsw_search_attempts: u64,
    pub hnsw_exact_fallbacks: u64,
    pub hnsw_exact_fallback_rate: f64,
    pub hnsw_index_estimated_bytes: usize,
    pub hnsw_index_budget_bytes: usize,
    pub hnsw_active: bool,
    pub owner_quota_rejections_total: u64,
    pub replication_failures_total: u64,
    pub replication_queue_depth: i64,
    pub replication_lag_events: i64,
    pub replication_lag_seconds: i64,
    pub last_successful_sync_at: Option<String>,
    pub unresolved_conflicts: i64,
}

#[derive(Debug, Clone, Copy)]
pub struct SearchPage {
    pub offset: usize,
    pub limit: usize,
}

pub const EVENT_LOG_RETENTION_DAYS: i64 = 90;
pub const EVENT_LOG_MAX_EVENTS_PER_ORIGIN: i64 = 100_000;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CollectionSummary {
    pub expired_records: usize,
    pub purged_mutation_events: usize,
    pub purged_applied_events: usize,
}

pub struct SearchRequest<'a> {
    pub auth: &'a AuthContext,
    pub namespace: &'a str,
    pub query: &'a str,
    pub kinds: Option<&'a [MemoryKind]>,
    pub tags_any: Option<&'a [String]>,
    pub query_embedding: Option<&'a [f32]>,
    pub page: SearchPage,
}

#[derive(Debug, Clone)]
pub struct UpdatePatch {
    pub content: Option<String>,
    pub title: Option<Option<String>>,
    pub kind: Option<MemoryKind>,
    pub tags: Option<Vec<String>>,
    pub confidence: Option<f32>,
    pub importance: Option<f32>,
    pub expires_at: Option<Option<String>>,
}

impl From<&UpdateInput> for UpdatePatch {
    fn from(input: &UpdateInput) -> Self {
        Self {
            content: input.content.clone(),
            title: input.title.clone(),
            kind: input.kind,
            tags: input.tags.clone(),
            confidence: input.confidence,
            importance: input.importance,
            expires_at: input.expires_at.clone(),
        }
    }
}

impl Store {
    pub fn open(
        path: &Path,
        configured_replica_id: &str,
        quota_per_owner: i64,
    ) -> anyhow::Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let mut connection = Connection::open(path)?;
        apply_migrations(&mut connection, MIGRATIONS).context("apply database migrations")?;
        let stored_id = connection
            .query_row(
                "SELECT value FROM service_meta WHERE key='replica_id'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()?;
        let replica_id = match stored_id {
            Some(existing)
                if !configured_replica_id.is_empty() && configured_replica_id != existing =>
            {
                anyhow::bail!(
                    "configured replica ID does not match the ID persisted in this database"
                )
            }
            Some(existing) => existing,
            None => {
                let id = if configured_replica_id.is_empty() {
                    Uuid::new_v4().to_string()
                } else {
                    configured_replica_id.to_owned()
                };
                connection.execute(
                    "INSERT INTO service_meta(key,value) VALUES ('replica_id', ?)",
                    params![id],
                )?;
                connection.execute(
                    "INSERT INTO service_meta(key,value) VALUES ('local_sequence','0')",
                    [],
                )?;
                id
            }
        };
        // Explicitly provision extensions with `install-fts`; startup must never autoinstall.
        connection
            .execute_batch("SET autoinstall_known_extensions=false;")
            .context("disable implicit DuckDB extension downloads")?;
        let fts_available = connection.execute_batch("LOAD fts;").is_ok();
        let vector_connection = Connection::open_in_memory()?;
        vector_connection.execute_batch("SET autoinstall_known_extensions=false;")?;
        let vss_available = vector_connection.execute_batch("LOAD vss;").is_ok();
        let store = Self {
            connection: Arc::new(Mutex::new(connection)),
            vector_connection: Arc::new(Mutex::new(vector_connection)),
            replica_id: Arc::new(replica_id),
            fts_available: Arc::new(AtomicBool::new(fts_available)),
            vss_available: Arc::new(AtomicBool::new(vss_available)),
            semantic_ready: Arc::new(AtomicBool::new(false)),
            embedding_provider: Arc::new(Mutex::new(None)),
            embedding_model: Arc::new(Mutex::new(None)),
            operational_metrics: Arc::new(OperationalMetrics::default()),
            quota_per_owner,
        };
        if fts_available {
            if let Err(error) = store.rebuild_all_fts() {
                tracing::warn!(%error, "DuckDB FTS rebuild failed; using canonical lexical search");
                store.fts_available.store(false, Ordering::Relaxed);
            }
        } else {
            tracing::info!("DuckDB FTS extension is not installed; using canonical lexical search");
        }
        if !vss_available {
            tracing::info!(
                "DuckDB VSS is not installed; semantic embeddings use an exact scoped vector scan when configured"
            );
        }
        Ok(store)
    }

    pub fn replica_id(&self) -> &str {
        self.replica_id.as_str()
    }

    pub fn fts_available(&self) -> bool {
        self.fts_available.load(Ordering::Relaxed)
    }

    pub fn vss_available(&self) -> bool {
        self.vss_available.load(Ordering::Relaxed)
    }

    pub fn semantic_ready(&self) -> bool {
        self.semantic_ready.load(Ordering::Relaxed)
    }

    pub fn search_engine(&self) -> &'static str {
        if !self.semantic_ready() {
            if self.fts_available() {
                "duckdb_fts_bm25"
            } else {
                "canonical_lexical_fallback"
            }
        } else if self.vss_available() {
            "duckdb_vss_hnsw"
        } else {
            "exact_scoped_vector_scan"
        }
    }

    /// Directional pending-event snapshot for one peer direction. Callers pass
    /// the effective peer: the outbound peer when one is configured, otherwise
    /// the trusted inbound peer on a receiver-only node. The queue/lag counts
    /// retained events originated here that this peer has not yet acknowledged
    /// (durable `outbound_ack` state), so duplicates never double count and
    /// only evidence-backed acknowledgement drains them. `None` means no peer
    /// direction is configured and reports zero queue/lag.
    ///
    /// Blocking variant for diagnostic and off-probe callers that can afford
    /// to wait on the single-writer guard (also exercised by the replication
    /// worker tests). Probe paths must use [`Store::try_operational_snapshot`]
    /// instead so bulk semantic work cannot stall health past the timeout.
    #[allow(dead_code)]
    pub fn operational_snapshot(
        &self,
        peer_replica_id: Option<&str>,
    ) -> Result<OperationalSnapshot, AppError> {
        self.snapshot_inner(peer_replica_id, true)
    }

    /// Non-blocking variant of [`Store::operational_snapshot`] for the
    /// health/readiness path. It never waits for the single-writer database
    /// lock: while a bulk save, backfill, or replication exchange holds the
    /// lock (including synchronous embedding inference under the guard), this
    /// returns [`AppError::TemporarilyUnavailable`] immediately so probes fail
    /// fast with an explicit 503 instead of queueing past the probe timeout.
    pub fn try_operational_snapshot(
        &self,
        peer_replica_id: Option<&str>,
    ) -> Result<OperationalSnapshot, AppError> {
        self.snapshot_inner(peer_replica_id, false)
    }

    fn snapshot_inner(
        &self,
        peer_replica_id: Option<&str>,
        blocking: bool,
    ) -> Result<OperationalSnapshot, AppError> {
        let connection = if blocking {
            self.lock()?
        } else {
            self.try_lock()?
        };
        let unresolved_conflicts = connection
            .query_row("SELECT COUNT(*) FROM replication_conflicts", [], |row| {
                row.get(0)
            })
            .map_err(storage_error)?;
        let last_successful_sync_at = connection
            .query_row(
                "SELECT value FROM service_meta WHERE key='last_successful_sync_at'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(storage_error)?;
        let (replication_queue_depth, replication_lag_events, replication_lag_seconds) =
            if let Some(peer_replica_id) = peer_replica_id {
                let acknowledged = connection
                    .query_row(
                        "SELECT outbound_ack FROM replica_state WHERE peer_replica_id=?",
                        params![peer_replica_id],
                        |row| row.get::<_, i64>(0),
                    )
                    .optional()
                    .map_err(storage_error)?
                    .unwrap_or(0);
                let queue_depth = connection
                    .query_row(
                        "SELECT COUNT(*) FROM mutation_log WHERE origin_replica_id=? AND origin_seq>?",
                        params![self.replica_id(), acknowledged],
                        |row| row.get::<_, i64>(0),
                    )
                    .map_err(storage_error)?;
                let local_sequence = connection
                    .query_row(
                        "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
                        [],
                        |row| row.get::<_, i64>(0),
                    )
                    .optional()
                    .map_err(storage_error)?
                    .unwrap_or(0);
                let oldest_unacknowledged = connection
                    .query_row(
                        "SELECT created_at FROM mutation_log WHERE origin_replica_id=? AND origin_seq>? ORDER BY origin_seq LIMIT 1",
                        params![self.replica_id(), acknowledged],
                        |row| row.get::<_, String>(0),
                    )
                    .optional()
                    .map_err(storage_error)?;
                let lag_seconds = oldest_unacknowledged
                    .and_then(|timestamp| DateTime::parse_from_rfc3339(&timestamp).ok())
                    .map(|timestamp| {
                        Utc::now()
                            .signed_duration_since(timestamp.with_timezone(&Utc))
                            .num_seconds()
                            .max(0)
                    })
                    .unwrap_or(0);
                (
                    queue_depth,
                    local_sequence.saturating_sub(acknowledged).max(0),
                    lag_seconds,
                )
            } else {
                (0, 0, 0)
            };
        drop(connection);

        let hnsw_active = self.semantic_ready() && self.vss_available();
        let hnsw_index_estimated_bytes = if blocking {
            self.estimate_hnsw_index_bytes()?
        } else {
            self.try_estimate_hnsw_index_bytes()?
        };
        let search_p95_latency_seconds = self
            .operational_metrics
            .search_latency_p95_seconds()
            .unwrap_or(0.0);
        let search_latency_samples = self.operational_metrics.search_latency_sample_count();
        Ok(OperationalSnapshot {
            search_p95_latency_seconds,
            search_latency_samples,
            hnsw_search_attempts: self
                .operational_metrics
                .hnsw_search_attempts
                .load(Ordering::Relaxed),
            hnsw_exact_fallbacks: self
                .operational_metrics
                .hnsw_exact_fallbacks
                .load(Ordering::Relaxed),
            hnsw_exact_fallback_rate: self.operational_metrics.hnsw_fallback_rate(),
            hnsw_index_estimated_bytes,
            hnsw_index_budget_bytes: SEMANTIC_INDEX_MEMORY_BUDGET,
            hnsw_active,
            owner_quota_rejections_total: self
                .operational_metrics
                .owner_quota_rejections
                .load(Ordering::Relaxed),
            replication_failures_total: self
                .operational_metrics
                .replication_failures
                .load(Ordering::Relaxed),
            replication_queue_depth,
            replication_lag_events,
            replication_lag_seconds,
            last_successful_sync_at,
            unresolved_conflicts,
        })
    }

    fn estimate_hnsw_index_bytes(&self) -> Result<usize, AppError> {
        self.hnsw_index_bytes_inner(true)
    }

    fn try_estimate_hnsw_index_bytes(&self) -> Result<usize, AppError> {
        self.hnsw_index_bytes_inner(false)
    }

    fn hnsw_index_bytes_inner(&self, blocking: bool) -> Result<usize, AppError> {
        let model_slot = if blocking {
            self.embedding_model
                .lock()
                .map_err(|_| AppError::TemporarilyUnavailable)?
        } else {
            self.embedding_model
                .try_lock()
                .map_err(|_| AppError::TemporarilyUnavailable)?
        };
        let dimension = model_slot
            .as_ref()
            .map(|model| model.dimension)
            .unwrap_or(0);
        drop(model_slot);
        if dimension == 0 {
            return Ok(0);
        }
        let vector_connection = if blocking {
            self.vector_connection
                .lock()
                .map_err(|_| AppError::TemporarilyUnavailable)?
        } else {
            self.vector_connection
                .try_lock()
                .map_err(|_| AppError::TemporarilyUnavailable)?
        };
        let mut statement = vector_connection
            .prepare("SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'vss_scope_%'")
            .map_err(storage_error)?;
        let tables = statement
            .query_map([], |row| row.get::<_, String>(0))
            .map_err(storage_error)?
            .collect::<duckdb::Result<Vec<_>>>()
            .map_err(storage_error)?;
        drop(statement);
        let mut vector_count = 0usize;
        for table in tables {
            let Some(suffix) = table.strip_prefix("vss_scope_") else {
                continue;
            };
            if suffix.len() != 64 || !suffix.bytes().all(|byte| byte.is_ascii_hexdigit()) {
                continue;
            }
            let count = vector_connection
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(storage_error)?;
            vector_count = vector_count.saturating_add(usize::try_from(count).unwrap_or(0));
        }
        Ok(vector_count.saturating_mul(dimension).saturating_mul(12))
    }

    pub fn record_successful_sync(&self) -> Result<(), AppError> {
        let connection = self.lock()?;
        connection
            .execute(
                "INSERT INTO service_meta(key,value) VALUES ('last_successful_sync_at',?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                params![now_rfc3339()],
            )
            .map_err(storage_error)?;
        Ok(())
    }

    pub(crate) fn record_replication_failure(&self) {
        self.operational_metrics
            .replication_failures
            .fetch_add(1, Ordering::Relaxed);
    }

    /// Count a failed exchange and keep it in the replication log. Consecutive failures of the
    /// same kind against the same peer collapse into one row so an outage cannot flood the log.
    pub(crate) fn record_replication_failure_run(&self, peer_replica_id: &str, error_kind: &str) {
        self.record_replication_failure();
        let Ok(mut connection) = self.lock() else {
            return;
        };
        let result = (|| -> duckdb::Result<()> {
            let tx = connection.transaction()?;
            let latest = tx
                .query_row(
                    "SELECT run_seq,outcome,peer_replica_id,error_kind FROM replication_runs
                     ORDER BY run_seq DESC LIMIT 1",
                    [],
                    |row| {
                        Ok((
                            row.get::<_, i64>(0)?,
                            row.get::<_, String>(1)?,
                            row.get::<_, String>(2)?,
                            row.get::<_, Option<String>>(3)?,
                        ))
                    },
                )
                .optional()?;
            let now = now_rfc3339();
            match latest {
                Some((run_seq, outcome, peer, kind))
                    if outcome == "failed"
                        && peer == peer_replica_id
                        && kind.as_deref() == Some(error_kind) =>
                {
                    tx.execute(
                        "UPDATE replication_runs SET finished_at=?, repeat_count=repeat_count+1
                         WHERE run_seq=?",
                        params![now, run_seq],
                    )?;
                }
                _ => {
                    insert_replication_run(
                        &tx,
                        &now,
                        peer_replica_id,
                        "initiator",
                        "failed",
                        (0, 0, 0),
                        Some(error_kind),
                    )?;
                }
            }
            tx.commit()
        })();
        if result.is_err() {
            tracing::warn!("persisting the failed replication exchange in the log failed");
        }
    }

    /// Newest replication log rows plus the totals the BrainDump log window shows.
    pub fn replication_log(&self, limit: usize) -> Result<ReplicationLogOutput, AppError> {
        let connection = self.lock()?;
        let last_successful_sync_at = connection
            .query_row(
                "SELECT value FROM service_meta WHERE key='last_successful_sync_at'",
                [],
                |row| row.get::<_, String>(0),
            )
            .optional()
            .map_err(storage_error)?;
        let unresolved_conflicts: i64 = connection
            .query_row("SELECT COUNT(*) FROM replication_conflicts", [], |row| {
                row.get(0)
            })
            .map_err(storage_error)?;
        let mut statement = connection
            .prepare(
                "SELECT started_at,finished_at,peer_replica_id,role,outcome,sent_count,
                        received_count,conflict_count,error_kind,repeat_count
                 FROM replication_runs ORDER BY run_seq DESC",
            )
            .map_err(storage_error)?;
        let rows = statement
            .query_map([], |row| {
                Ok(ReplicationRun {
                    started_at: row.get(0)?,
                    finished_at: row.get(1)?,
                    peer_replica_id: row.get(2)?,
                    role: row.get(3)?,
                    outcome: row.get(4)?,
                    sent_count: u64::try_from(row.get::<_, i64>(5)?).unwrap_or(0),
                    received_count: u64::try_from(row.get::<_, i64>(6)?).unwrap_or(0),
                    conflict_count: u64::try_from(row.get::<_, i64>(7)?).unwrap_or(0),
                    error_kind: row.get(8)?,
                    repeat_count: u64::try_from(row.get::<_, i64>(9)?).unwrap_or(1),
                })
            })
            .map_err(storage_error)?;
        let day_ago = Utc::now() - chrono::Duration::hours(24);
        let mut sent_last_24h = 0_u64;
        let mut received_last_24h = 0_u64;
        let mut runs = Vec::new();
        for row in rows {
            let run = row.map_err(storage_error)?;
            let recent = DateTime::parse_from_rfc3339(&run.finished_at)
                .is_ok_and(|finished| finished.with_timezone(&Utc) >= day_ago);
            if recent {
                sent_last_24h = sent_last_24h.saturating_add(run.sent_count);
                received_last_24h = received_last_24h.saturating_add(run.received_count);
            }
            if runs.len() < limit {
                runs.push(run);
            }
        }
        Ok(ReplicationLogOutput {
            replica_id: self.replica_id().to_owned(),
            peer_replica_id: None,
            last_successful_sync_at,
            sent_last_24h,
            received_last_24h,
            unresolved_conflicts: u64::try_from(unresolved_conflicts).unwrap_or(0),
            runs,
        })
    }

    /// Turn expired live records into replicated tombstones and compact safe event-log prefixes.
    pub fn collect_expired_and_compact(&self) -> Result<CollectionSummary, AppError> {
        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;
        let expired = {
            let mut statement = tx
                .prepare(
                    "SELECT m.owner_id,m.memory_id,m.namespace,m.revision,m.version_event_id,m.expires_at
                     FROM memories m
                     WHERE m.deleted_at IS NULL AND m.memory_json IS NOT NULL
                       AND m.expires_at IS NOT NULL
                       AND TRY_CAST(m.expires_at AS TIMESTAMPTZ) <= CURRENT_TIMESTAMP
                       AND NOT EXISTS (
                           SELECT 1 FROM replication_conflicts c
                           WHERE c.owner_id=m.owner_id AND c.memory_id=m.memory_id
                       )
                     ORDER BY m.owner_id,m.namespace,m.memory_id",
                )
                .map_err(storage_error)?;
            let rows = statement
                .query_map([], |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, i64>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        row.get::<_, String>(5)?,
                    ))
                })
                .map_err(storage_error)?;
            rows.collect::<duckdb::Result<Vec<_>>>()
                .map_err(storage_error)?
        };
        let collected_at = now_rfc3339();
        let mut affected_scopes = Vec::new();
        for (owner_id, memory_id, namespace, revision, base_event_id, expires_at) in &expired {
            let revision = revision
                .checked_add(1)
                .ok_or(AppError::TemporarilyUnavailable)?;
            let event_id = Uuid::now_v7().to_string();
            let sequence = next_sequence(&tx).map_err(storage_error)?;
            let tombstone = Tombstone {
                memory_id: memory_id.clone(),
                namespace: namespace.clone(),
                revision,
                deleted_at: expires_at.clone(),
                version_event_id: event_id.clone(),
            };
            // Persist the latest event envelope with canonical state before history compaction.
            let event = MutationEvent {
                event_id,
                origin_replica_id: self.replica_id().to_owned(),
                origin_seq: sequence,
                owner_id: owner_id.clone(),
                client_id: "agentrecall-retention-collector".to_owned(),
                memory_id: memory_id.clone(),
                namespace: namespace.clone(),
                operation: MutationOperation::Delete,
                base_event_id: base_event_id.clone(),
                payload: MutationPayload::Tombstone(tombstone),
                created_at: collected_at.clone(),
                idempotency: None,
            };
            write_current_version(&tx, &event).map_err(storage_error)?;
            append_event(&tx, &event).map_err(storage_error)?;
            tx.execute(
                "DELETE FROM memory_embeddings WHERE owner_id=? AND namespace=? AND memory_id=?",
                params![owner_id, namespace, memory_id],
            )
            .map_err(storage_error)?;
            let scope = (owner_id.clone(), namespace.clone());
            if !affected_scopes.contains(&scope) {
                affected_scopes.push(scope);
            }
        }
        let (purged_mutation_events, purged_applied_events) =
            compact_event_log(&tx, self.replica_id()).map_err(storage_error)?;
        tx.commit().map_err(storage_error)?;
        for (owner_id, namespace) in affected_scopes {
            self.refresh_fts_scope(&mut connection, &owner_id, &namespace);
            self.refresh_embeddings_scope(&connection, &owner_id, &namespace);
        }
        Ok(CollectionSummary {
            expired_records: expired.len(),
            purged_mutation_events,
            purged_applied_events,
        })
    }

    /// Enable semantic search with an explicitly supplied local/in-process adapter.
    /// Embeddings are derived rows and the HNSW projection always lives in memory.
    pub fn configure_embeddings(
        &self,
        provider: Arc<dyn EmbeddingProvider>,
    ) -> Result<(), AppError> {
        self.semantic_ready.store(false, Ordering::Relaxed);
        let model = provider.model();
        if !validate_model(&model) {
            return Err(crate::domain::invalid(
                "embedding_model",
                "embedding model identity or dimension is invalid",
            ));
        }

        let connection = self.lock()?;
        let mut statement = connection
            .prepare("SELECT owner_id,namespace,memory_json FROM memories WHERE deleted_at IS NULL AND memory_json IS NOT NULL AND (expires_at IS NULL OR TRY_CAST(expires_at AS TIMESTAMPTZ) > CURRENT_TIMESTAMP)")
            .map_err(storage_error)?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                ))
            })
            .map_err(storage_error)?;
        let mut memories = Vec::new();
        for row in rows {
            let (owner, namespace, json) = row.map_err(storage_error)?;
            let memory = serde_json::from_str::<Memory>(&json)
                .map_err(|_| AppError::TemporarilyUnavailable)?;
            memories.push((owner, namespace, memory));
        }
        drop(statement);

        let mut vectors = Vec::with_capacity(memories.len());
        for (owner, namespace, memory) in memories {
            let cached = load_persisted_embedding(&connection, &owner, &namespace, &memory, &model)
                .ok()
                .flatten();
            let vector = if let Some(vector) = cached {
                vector
            } else {
                let vector = match provider.embed(&embedding_text(
                    memory.title.as_deref(),
                    &memory.content,
                    &memory.tags,
                )) {
                    Ok(vector) if validate_vector(&vector, model.dimension) => vector,
                    _ => {
                        tracing::warn!(
                            "local embedding failed validation; semantic search remains disabled"
                        );
                        return Ok(());
                    }
                };
                if upsert_persisted_embedding(
                    &connection,
                    &owner,
                    &namespace,
                    &memory.id,
                    memory.revision,
                    &model,
                    &vector,
                )
                .is_err()
                {
                    tracing::warn!(
                        "embedding persistence failed; semantic search remains disabled"
                    );
                    return Ok(());
                }
                vector
            };
            vectors.push((owner, namespace, memory.id, vector));
        }

        if let Ok(mut provider_slot) = self.embedding_provider.lock() {
            *provider_slot = Some(provider);
        } else {
            return Err(AppError::TemporarilyUnavailable);
        }
        if let Ok(mut model_slot) = self.embedding_model.lock() {
            *model_slot = Some(model.clone());
        } else {
            return Err(AppError::TemporarilyUnavailable);
        }

        let vector_connection = self
            .vector_connection
            .lock()
            .map_err(|_| AppError::TemporarilyUnavailable)?;
        clear_vector_projection(&vector_connection).map_err(storage_error)?;
        let index_budget = vectors
            .len()
            .saturating_mul(model.dimension)
            .saturating_mul(12);
        let allow_hnsw = self.vss_available() && index_budget <= SEMANTIC_INDEX_MEMORY_BUDGET;
        if index_budget > SEMANTIC_INDEX_MEMORY_BUDGET {
            tracing::info!(
                "VSS index exceeds the configured memory budget; using exact scoped vector scan"
            );
            self.vss_available.store(false, Ordering::Relaxed);
        }
        for (owner, namespace, memory_id, vector) in vectors {
            if project_vector(
                &vector_connection,
                &owner,
                &namespace,
                &memory_id,
                &vector,
                model.dimension,
                false,
            )
            .is_err()
            {
                tracing::warn!(
                    "in-memory vector projection failed; using exact scoped vector scan"
                );
                self.vss_available.store(false, Ordering::Relaxed);
                clear_vector_projection(&vector_connection).map_err(storage_error)?;
                break;
            }
        }
        if allow_hnsw
            && self.vss_available()
            && build_all_hnsw_indexes(&vector_connection, model.dimension).is_err()
        {
            tracing::info!("DuckDB VSS index rebuild failed; using exact scoped vector scan");
            self.vss_available.store(false, Ordering::Relaxed);
        }
        self.semantic_ready.store(true, Ordering::Relaxed);
        Ok(())
    }

    pub fn embed_query(&self, query: &str) -> Option<Vec<f32>> {
        if !self.semantic_ready() {
            return None;
        }
        let provider = self.embedding_provider.lock().ok()?.clone()?;
        let model = self.embedding_model.lock().ok()?.clone()?;
        match provider.embed(query) {
            Ok(vector) if validate_vector(&vector, model.dimension) => Some(vector),
            _ => {
                tracing::warn!(
                    "local query embedding failed; using lexical search for this request"
                );
                None
            }
        }
    }

    fn sync_record_embedding(&self, connection: &Connection, owner_id: &str, memory: &Memory) {
        if !self.semantic_ready() {
            return;
        }
        let Some(provider) = self
            .embedding_provider
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
        else {
            self.semantic_ready.store(false, Ordering::Relaxed);
            return;
        };
        let Some(model) = self
            .embedding_model
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
        else {
            self.semantic_ready.store(false, Ordering::Relaxed);
            return;
        };
        let text = embedding_text(memory.title.as_deref(), &memory.content, &memory.tags);
        let vector = match provider.embed(&text) {
            Ok(vector) if validate_vector(&vector, model.dimension) => vector,
            _ => {
                tracing::warn!(
                    "local memory embedding failed; semantic search disabled until rebuild"
                );
                self.semantic_ready.store(false, Ordering::Relaxed);
                return;
            }
        };
        if upsert_persisted_embedding(
            connection,
            owner_id,
            &memory.namespace,
            &memory.id,
            memory.revision,
            &model,
            &vector,
        )
        .is_err()
        {
            tracing::warn!("embedding persistence failed; semantic search disabled until rebuild");
            self.semantic_ready.store(false, Ordering::Relaxed);
            return;
        }
        let Ok(vector_connection) = self.vector_connection.lock() else {
            self.vss_available.store(false, Ordering::Relaxed);
            return;
        };
        if project_vector(
            &vector_connection,
            owner_id,
            &memory.namespace,
            &memory.id,
            &vector,
            model.dimension,
            true,
        )
        .is_err()
        {
            tracing::warn!(
                "in-memory VSS projection refresh failed; using exact scoped vector scan"
            );
            self.vss_available.store(false, Ordering::Relaxed);
            return;
        }
        if self.vss_available()
            && rebuild_hnsw_for_scope(
                &vector_connection,
                owner_id,
                &memory.namespace,
                model.dimension,
            )
            .is_err()
        {
            tracing::warn!("HNSW scope refresh failed; using exact scoped vector scan");
            self.vss_available.store(false, Ordering::Relaxed);
        }
    }

    fn remove_record_embedding(
        &self,
        connection: &Connection,
        owner_id: &str,
        namespace: &str,
        memory_id: &str,
    ) {
        let result = connection.execute(
            "DELETE FROM memory_embeddings WHERE owner_id=? AND namespace=? AND memory_id=?",
            params![owner_id, namespace, memory_id],
        );
        if result.is_err() {
            self.semantic_ready.store(false, Ordering::Relaxed);
        }
        if !self.semantic_ready() {
            return;
        }
        let Ok(model_slot) = self.embedding_model.lock() else {
            self.semantic_ready.store(false, Ordering::Relaxed);
            return;
        };
        let Some(model) = model_slot.clone() else {
            return;
        };
        let Ok(vector_connection) = self.vector_connection.lock() else {
            self.vss_available.store(false, Ordering::Relaxed);
            return;
        };
        if delete_projected_vector(
            &vector_connection,
            owner_id,
            namespace,
            memory_id,
            model.dimension,
        )
        .is_err()
        {
            self.vss_available.store(false, Ordering::Relaxed);
        }
        if rebuild_hnsw_for_scope(&vector_connection, owner_id, namespace, model.dimension).is_err()
        {
            self.vss_available.store(false, Ordering::Relaxed);
        }
    }

    fn refresh_embeddings_scope(&self, connection: &Connection, owner_id: &str, namespace: &str) {
        if !self.semantic_ready() {
            return;
        }
        let mut statement = match connection.prepare(
            "SELECT memory_json FROM memories WHERE owner_id=? AND namespace=? AND deleted_at IS NULL AND memory_json IS NOT NULL AND (expires_at IS NULL OR TRY_CAST(expires_at AS TIMESTAMPTZ) > CURRENT_TIMESTAMP)",
        ) {
            Ok(statement) => statement,
            Err(_) => {
                self.semantic_ready.store(false, Ordering::Relaxed);
                return;
            }
        };
        let rows = match statement
            .query_map(params![owner_id, namespace], |row| row.get::<_, String>(0))
        {
            Ok(rows) => rows,
            Err(_) => {
                self.semantic_ready.store(false, Ordering::Relaxed);
                return;
            }
        };
        let mut records = Vec::new();
        for row in rows {
            let Ok(json) = row else {
                self.semantic_ready.store(false, Ordering::Relaxed);
                return;
            };
            let Ok(memory) = serde_json::from_str::<Memory>(&json) else {
                self.semantic_ready.store(false, Ordering::Relaxed);
                return;
            };
            records.push(memory);
        }
        drop(statement);

        for memory in &records {
            let cached = self
                .embedding_model
                .lock()
                .ok()
                .and_then(|slot| slot.clone())
                .and_then(|model| {
                    load_persisted_embedding(connection, owner_id, namespace, memory, &model)
                        .ok()
                        .flatten()
                });
            if let Some(vector) = cached {
                let model = self
                    .embedding_model
                    .lock()
                    .ok()
                    .and_then(|slot| slot.clone());
                if let Some(model) = model
                    && let Ok(vector_connection) = self.vector_connection.lock()
                    && project_vector(
                        &vector_connection,
                        owner_id,
                        namespace,
                        &memory.id,
                        &vector,
                        model.dimension,
                        true,
                    )
                    .is_err()
                {
                    self.vss_available.store(false, Ordering::Relaxed);
                }
            } else {
                self.sync_record_embedding(connection, owner_id, memory);
                if !self.semantic_ready() {
                    return;
                }
            }
        }
        if connection.execute(
            "DELETE FROM memory_embeddings WHERE owner_id=? AND namespace=? AND NOT EXISTS (SELECT 1 FROM memories WHERE memories.owner_id=memory_embeddings.owner_id AND memories.namespace=memory_embeddings.namespace AND memories.memory_id=memory_embeddings.memory_id AND memories.deleted_at IS NULL AND memories.memory_json IS NOT NULL AND (memories.expires_at IS NULL OR TRY_CAST(memories.expires_at AS TIMESTAMPTZ) > CURRENT_TIMESTAMP))",
            params![owner_id, namespace],
        ).is_err() {
            self.semantic_ready.store(false, Ordering::Relaxed);
            return;
        }
        if let Some(model) = self
            .embedding_model
            .lock()
            .ok()
            .and_then(|slot| slot.clone())
            && let Ok(vector_connection) = self.vector_connection.lock()
            && rebuild_vector_scope(&vector_connection, connection, owner_id, namespace, &model)
                .is_err()
        {
            self.vss_available.store(false, Ordering::Relaxed);
        }
    }

    fn purge_expired_search_data(
        &self,
        connection: &mut Connection,
        owner_id: &str,
        namespace: &str,
    ) {
        let expired_ids = (|| -> duckdb::Result<Vec<String>> {
            let mut statement = connection.prepare(
                "SELECT memory_id FROM memories WHERE owner_id=? AND namespace=? AND deleted_at IS NULL AND expires_at IS NOT NULL AND TRY_CAST(expires_at AS TIMESTAMPTZ) <= CURRENT_TIMESTAMP",
            )?;
            let rows = statement.query_map(params![owner_id, namespace], |row| row.get(0))?;
            rows.collect()
        })();
        let Ok(expired_ids) = expired_ids else {
            self.fts_available.store(false, Ordering::Relaxed);
            self.semantic_ready.store(false, Ordering::Relaxed);
            self.vss_available.store(false, Ordering::Relaxed);
            return;
        };
        if expired_ids.is_empty() {
            return;
        }

        for memory_id in &expired_ids {
            if connection
                .execute(
                    "DELETE FROM memory_embeddings WHERE owner_id=? AND namespace=? AND memory_id=?",
                    params![owner_id, namespace, memory_id],
                )
                .is_err()
            {
                self.semantic_ready.store(false, Ordering::Relaxed);
            }
        }
        self.refresh_fts_scope(connection, owner_id, namespace);

        let Ok(vector_connection) = self.vector_connection.lock() else {
            self.vss_available.store(false, Ordering::Relaxed);
            return;
        };
        for memory_id in &expired_ids {
            if delete_projected_vector(&vector_connection, owner_id, namespace, memory_id, 0)
                .is_err()
            {
                self.vss_available.store(false, Ordering::Relaxed);
                return;
            }
        }
        if rebuild_hnsw_for_scope(&vector_connection, owner_id, namespace, 0).is_err() {
            self.vss_available.store(false, Ordering::Relaxed);
        }
    }

    fn refresh_fts_scope(&self, connection: &mut Connection, owner_id: &str, namespace: &str) {
        if !self.fts_available() {
            return;
        }
        let result = (|| -> duckdb::Result<()> {
            let tx = connection.transaction()?;
            rebuild_fts_scope(&tx, owner_id, namespace)?;
            tx.commit()
        })();
        if let Err(error) = result {
            tracing::warn!(%error, "DuckDB FTS scope refresh failed; using canonical lexical search");
            self.fts_available.store(false, Ordering::Relaxed);
        }
    }

    fn rebuild_all_fts(&self) -> anyhow::Result<()> {
        let mut connection = self
            .lock()
            .map_err(|_| anyhow::anyhow!("storage lock poisoned"))?;
        let mut statement = connection.prepare(
            "SELECT DISTINCT owner_id, namespace FROM memories WHERE deleted_at IS NULL",
        )?;
        let scopes = statement
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<duckdb::Result<Vec<_>>>()?;
        drop(statement);
        for (owner_id, namespace) in scopes {
            let tx = connection.transaction()?;
            rebuild_fts_scope(&tx, &owner_id, &namespace)?;
            tx.commit()?;
        }
        Ok(())
    }

    fn lock(&self) -> Result<MutexGuard<'_, Connection>, AppError> {
        self.connection
            .lock()
            .map_err(|_| AppError::TemporarilyUnavailable)
    }

    /// Non-blocking lock acquisition for the health path. A contended or
    /// poisoned mutex surfaces as [`AppError::TemporarilyUnavailable`] without
    /// parking the caller, so probes fail fast instead of queueing behind a
    /// bulk write that holds the single-writer guard across inference.
    fn try_lock(&self) -> Result<MutexGuard<'_, Connection>, AppError> {
        self.connection
            .try_lock()
            .map_err(|_| AppError::TemporarilyUnavailable)
    }

    pub fn save_record(
        &self,
        auth: &AuthContext,
        mut memory: Memory,
        request_id: Option<&str>,
        fingerprint: &str,
    ) -> Result<(Memory, bool), AppError> {
        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;
        if let Some(saved) = load_save_ledger_replay(
            &tx,
            &auth.owner_id,
            &auth.client_id,
            request_id,
            fingerprint,
        )? {
            return Ok((saved, false));
        }
        let count = count_owner_non_tombstoned_memories(&tx, &auth.owner_id)?;
        if count >= self.quota_per_owner {
            self.operational_metrics
                .owner_quota_rejections
                .fetch_add(1, Ordering::Relaxed);
            return Err(AppError::QuotaExceeded);
        }

        memory.revision = 1;
        memory.deleted_at = None;
        memory.source_client = auth.client_id.clone();
        let event_id = Uuid::now_v7().to_string();
        let sequence = next_sequence(&tx).map_err(storage_error)?;
        let idempotency = request_id.map(|request_id| IdempotencyEntry {
            client_id: auth.client_id.clone(),
            client_request_id: request_id.to_owned(),
            request_fingerprint: fingerprint.to_owned(),
            result_json: serde_json::to_string(&memory).unwrap_or_default(),
        });
        let event = MutationEvent {
            event_id: event_id.clone(),
            origin_replica_id: self.replica_id().to_owned(),
            origin_seq: sequence,
            owner_id: auth.owner_id.clone(),
            client_id: auth.client_id.clone(),
            memory_id: memory.id.clone(),
            namespace: memory.namespace.clone(),
            operation: MutationOperation::Save,
            base_event_id: None,
            payload: MutationPayload::Record(memory.clone()),
            created_at: now_rfc3339(),
            idempotency,
        };
        write_current_version(&tx, &event).map_err(storage_error)?;
        append_event(&tx, &event).map_err(storage_error)?;
        if let Some(entry) = &event.idempotency {
            tx.execute(
                "INSERT INTO idempotency_ledger(owner_id,client_id,client_request_id,request_fingerprint,result_json,event_id) VALUES (?,?,?,?,?,?)",
                params![auth.owner_id, auth.client_id, entry.client_request_id, entry.request_fingerprint, entry.result_json, event_id],
            ).map_err(storage_error)?;
        }
        tx.commit().map_err(storage_error)?;
        self.refresh_fts_scope(&mut connection, &auth.owner_id, &memory.namespace);
        self.sync_record_embedding(&connection, &auth.owner_id, &memory);
        Ok((memory, true))
    }

    pub(crate) fn namespace_counts(
        &self,
        auth: &AuthContext,
    ) -> Result<Vec<NamespaceSummary>, AppError> {
        ensure_catalog_read(auth)?;
        let mut namespaces = auth.allowed_namespaces.iter().collect::<Vec<_>>();
        namespaces.sort_unstable();
        let now = Utc::now();
        let connection = self.lock()?;
        let mut summaries = Vec::with_capacity(namespaces.len());
        for namespace in namespaces {
            let candidates = read_catalog_candidates(&connection, &auth.owner_id, namespace, &now)?;
            let conflicts: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM replication_conflicts WHERE owner_id=? AND namespace=?",
                    params![auth.owner_id, namespace],
                    |row| row.get(0),
                )
                .map_err(storage_error)?;
            summaries.push(NamespaceSummary {
                name: (*namespace).clone(),
                active_count: u64::try_from(candidates.len())
                    .map_err(|_| AppError::TemporarilyUnavailable)?,
                conflict_count: u64::try_from(conflicts)
                    .map_err(|_| AppError::TemporarilyUnavailable)?,
            });
        }
        Ok(summaries)
    }

    pub(crate) fn catalog_page(
        &self,
        request: CatalogRequest<'_>,
    ) -> Result<CatalogPage, AppError> {
        ensure_catalog_read(request.auth)?;
        if !(1..=100).contains(&request.limit) {
            return Err(invalid("limit", "limit must be between 1 and 100"));
        }
        let namespace = normalize_namespace(Some(request.namespace))?;
        if namespace != request.namespace {
            return Err(invalid("namespace", "namespace must be normalized"));
        }
        if !request.auth.allows_namespace(request.namespace) {
            return Err(AppError::Forbidden);
        }
        if request
            .tags_any
            .is_some_and(|tags| tags.is_empty() || tags.iter().any(String::is_empty))
        {
            return Err(invalid("tags_any", "tags_any must contain non-empty tags"));
        }
        let after = request.after.map(parse_catalog_anchor).transpose()?;
        let now = Utc::now();
        let connection = self.lock()?;
        let mut candidates =
            read_catalog_candidates(&connection, &request.auth.owner_id, request.namespace, &now)?;
        candidates.retain(|candidate| {
            let kind_ok = request.kinds.is_none_or(|kinds| {
                kinds.is_empty() || kinds.contains(&candidate.item.memory.kind)
            });
            let tag_ok = request.tags_any.is_none_or(|tags| {
                tags.iter()
                    .any(|wanted| candidate.item.memory.tags.iter().any(|tag| tag == wanted))
            });
            kind_ok && tag_ok
        });
        let total_count =
            u64::try_from(candidates.len()).map_err(|_| AppError::TemporarilyUnavailable)?;
        candidates.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.item.memory.id.cmp(&b.item.memory.id))
        });
        if let Some((time, id)) = after.as_ref() {
            candidates.retain(|candidate| {
                let ordering = candidate.updated_at.cmp(time);
                ordering.is_lt()
                    || (ordering.is_eq() && candidate.item.memory.id.as_str() > id.as_str())
            });
        }
        let has_more = candidates.len() > request.limit;
        let items = candidates
            .into_iter()
            .take(request.limit)
            .map(|candidate| candidate.item)
            .collect::<Vec<_>>();
        let next_anchor = if has_more {
            items.last().map(|item| CatalogAnchor {
                updated_at: item.memory.updated_at.clone(),
                memory_id: item.memory.id.clone(),
            })
        } else {
            None
        };
        Ok(CatalogPage {
            items,
            total_count,
            next_anchor,
        })
    }

    pub(crate) fn catalog_get_record(
        &self,
        auth: &AuthContext,
        memory_id: &str,
        namespace: &str,
    ) -> Result<(Option<Memory>, bool), AppError> {
        ensure_catalog_read(auth)?;
        ensure_catalog_selected_namespace(auth, namespace)?;
        let connection = self.lock()?;
        let now = Utc::now();
        let row = connection.query_row(
            "SELECT memory_id,namespace,memory_json FROM memories WHERE owner_id=? AND memory_id=? AND namespace=? AND deleted_at IS NULL AND memory_json IS NOT NULL",
            params![auth.owner_id, memory_id, namespace],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?, row.get::<_, Option<String>>(2)?)),
        ).optional().map_err(storage_error)?;
        let Some((stored_id, stored_namespace, json)) = row else {
            return Ok((None, false));
        };
        let json = json.ok_or(AppError::TemporarilyUnavailable)?;
        let memory: Memory =
            serde_json::from_str(&json).map_err(|_| AppError::TemporarilyUnavailable)?;
        if memory.id != stored_id
            || stored_id != memory_id
            || memory.namespace != stored_namespace
            || stored_namespace != namespace
            || memory.deleted_at.is_some()
        {
            return Err(AppError::TemporarilyUnavailable);
        }
        parse_catalog_timestamp(&memory.created_at)?;
        parse_catalog_timestamp(&memory.updated_at)?;
        let expiry = memory
            .expires_at
            .as_deref()
            .map(parse_catalog_timestamp)
            .transpose()?;
        if expiry.as_ref().is_some_and(|value| value <= &now) {
            return Ok((None, false));
        }
        let conflicted = connection
            .query_row(
                "SELECT 1 FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
                params![auth.owner_id, memory_id],
                |_| Ok(()),
            )
            .optional()
            .map_err(storage_error)?
            .is_some();
        Ok((Some(memory), conflicted))
    }

    pub(crate) fn catalog_update_record(
        &self,
        auth: &AuthContext,
        memory_id: &str,
        namespace: &str,
        expected_revision: i64,
        patch: UpdatePatch,
    ) -> Result<UpdateOutput, AppError> {
        if !auth.has_scope("memory:write") {
            return Err(AppError::Forbidden);
        }
        ensure_catalog_selected_namespace(auth, namespace)?;
        crate::domain::validate_revision(expected_revision)?;
        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;
        let now = Utc::now();
        let stored = load_catalog_live_memory(&tx, &auth.owner_id, memory_id, namespace)?;
        let Some((mut memory, base_event_id)) = stored else {
            return Err(AppError::NotFound);
        };
        if memory.id != memory_id || memory.namespace != namespace || memory.deleted_at.is_some() {
            return Err(AppError::TemporarilyUnavailable);
        }
        parse_catalog_timestamp(&memory.created_at)?;
        parse_catalog_timestamp(&memory.updated_at)?;
        let expiry = memory
            .expires_at
            .as_deref()
            .map(parse_catalog_timestamp)
            .transpose()?;
        if expiry.as_ref().is_some_and(|value| value <= &now) {
            return Err(AppError::NotFound);
        }
        // Check conflicts only after owner, ID, selected namespace, and live eligibility match.
        ensure_not_conflicted(&tx, &auth.owner_id, memory_id)?;
        if memory.revision != expected_revision {
            return Err(AppError::RevisionConflict {
                current_revision: memory.revision,
            });
        }
        if let Some(content) = patch.content {
            memory.content = content;
        }
        if let Some(title) = patch.title {
            memory.title = title;
        }
        if let Some(kind) = patch.kind {
            memory.kind = kind;
        }
        if let Some(tags) = patch.tags {
            memory.tags = tags;
        }
        if let Some(confidence) = patch.confidence {
            memory.confidence = confidence;
        }
        if let Some(importance) = patch.importance {
            memory.importance = importance;
        }
        if let Some(expiry) = patch.expires_at {
            memory.expires_at = expiry;
        }
        let changed_at = now_rfc3339();
        memory.updated_at = changed_at.clone();
        memory.revision = memory
            .revision
            .checked_add(1)
            .ok_or(AppError::TemporarilyUnavailable)?;
        let event_id = Uuid::now_v7().to_string();
        let sequence = next_sequence(&tx).map_err(storage_error)?;
        let event = MutationEvent {
            event_id: event_id.clone(),
            origin_replica_id: self.replica_id().to_owned(),
            origin_seq: sequence,
            owner_id: auth.owner_id.clone(),
            client_id: auth.client_id.clone(),
            memory_id: memory.id.clone(),
            namespace: memory.namespace.clone(),
            operation: MutationOperation::Update,
            base_event_id,
            payload: MutationPayload::Record(memory.clone()),
            created_at: changed_at,
            idempotency: None,
        };
        write_current_version(&tx, &event).map_err(storage_error)?;
        append_event(&tx, &event).map_err(storage_error)?;
        tx.commit().map_err(storage_error)?;
        self.refresh_fts_scope(&mut connection, &auth.owner_id, &memory.namespace);
        self.sync_record_embedding(&connection, &auth.owner_id, &memory);
        Ok(UpdateOutput {
            memory,
            updated: true,
        })
    }

    pub fn get_record(
        &self,
        auth: &AuthContext,
        memory_id: &str,
        namespace: &str,
    ) -> Result<Option<Memory>, AppError> {
        let connection = self.lock()?;
        let result = connection.query_row(
            "SELECT memory_json, expires_at FROM memories WHERE owner_id=? AND memory_id=? AND namespace=? AND deleted_at IS NULL",
            params![auth.owner_id, memory_id, namespace],
            |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Option<String>>(1)?)),
        ).optional().map_err(storage_error)?;
        let Some((record_json, expires_at)) = result else {
            return Ok(None);
        };
        if is_expired(expires_at.as_deref()) {
            return Ok(None);
        }
        record_json
            .map(|json| serde_json::from_str(&json).map_err(|_| AppError::TemporarilyUnavailable))
            .transpose()
    }

    pub fn namespace_for_record(
        &self,
        auth: &AuthContext,
        memory_id: &str,
    ) -> Result<Option<String>, AppError> {
        let connection = self.lock()?;
        connection
            .query_row(
                "SELECT namespace FROM memories WHERE owner_id=? AND memory_id=?",
                params![auth.owner_id, memory_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(storage_error)
    }

    #[cfg(test)]
    fn search_records(
        &self,
        auth: &AuthContext,
        namespace: &str,
        query: &str,
        kinds: Option<&[MemoryKind]>,
        tags_any: Option<&[String]>,
        page: SearchPage,
    ) -> Result<SearchOutput, AppError> {
        self.search_records_semantic(SearchRequest {
            auth,
            namespace,
            query,
            kinds,
            tags_any,
            query_embedding: None,
            page,
        })
    }

    pub fn search_records_mode(
        &self,
        request: SearchRequest<'_>,
        requested_mode: SearchMode,
    ) -> Result<SearchOutput, AppError> {
        let _latency_guard = SearchLatencyGuard {
            metrics: self.operational_metrics.clone(),
            started_at: Instant::now(),
        };
        let SearchRequest {
            auth,
            namespace,
            query,
            kinds,
            tags_any,
            query_embedding: _,
            page,
        } = request;

        ensure_catalog_read(auth)?;
        ensure_catalog_selected_namespace(auth, namespace)?;
        let connection = self.lock()?;
        let now = Utc::now();
        let mut candidates = read_catalog_candidates(&connection, &auth.owner_id, namespace, &now)?;
        for candidate in &candidates {
            ensure_search_mode_canonical_revision(
                &connection,
                &auth.owner_id,
                namespace,
                &candidate.item.memory,
            )?;
        }
        candidates.retain(|candidate| {
            let memory = &candidate.item.memory;
            if kinds.is_some_and(|values| !values.contains(&memory.kind)) {
                return false;
            }
            if let Some(filter_tags) = tags_any
                && !memory.tags.iter().any(|tag| filter_tags.contains(tag))
            {
                return false;
            }
            true
        });

        let fts_scores = if requested_mode != SearchMode::Semantic && self.fts_available() {
            match query_fts_scores(&connection, &auth.owner_id, namespace, query) {
                Ok(scores) => Some(scores),
                Err(_) => {
                    self.fts_available.store(false, Ordering::Relaxed);
                    None
                }
            }
        } else {
            None
        };

        let mut degraded_reason = None;
        let semantic_scores = if requested_mode != SearchMode::Lexical {
            match self.search_mode_semantic_scores(&connection, auth, namespace, query, &candidates)
            {
                Ok(scores) => Some(scores),
                Err(AppError::SemanticUnavailable) if requested_mode == SearchMode::Hybrid => {
                    degraded_reason = Some(SEARCH_MODE_SEMANTIC_DEGRADED_REASON.to_owned());
                    None
                }
                Err(error) => return Err(error),
            }
        } else {
            None
        };

        let min_fts = fts_scores
            .as_ref()
            .and_then(|scores| scores.values().copied().min_by(f32::total_cmp));
        let max_fts = fts_scores
            .as_ref()
            .and_then(|scores| scores.values().copied().max_by(f32::total_cmp));
        let query_lower = query.to_lowercase();
        let terms: Vec<&str> = query_lower.split_whitespace().collect();
        let mut ranked = Vec::new();

        for candidate in candidates {
            let memory = candidate.item.memory;
            let content_lower = memory.content.to_lowercase();
            let title_lower = memory.title.as_deref().unwrap_or_default().to_lowercase();
            let lexical_relevance = if requested_mode == SearchMode::Semantic {
                None
            } else {
                let searchable = format!("{title_lower} {content_lower} {}", memory.tags.join(" "));
                let matches = terms
                    .iter()
                    .filter(|term| searchable.contains(**term))
                    .count();
                if matches == 0 {
                    None
                } else {
                    let coverage = matches as f32 / terms.len().max(1) as f32;
                    let phrase_bonus = if content_lower.contains(&query_lower)
                        || title_lower.contains(&query_lower)
                    {
                        0.18
                    } else {
                        0.0
                    };
                    let title_matches = terms
                        .iter()
                        .filter(|term| title_lower.contains(**term))
                        .count() as f32;
                    let title_bonus = (title_matches / terms.len().max(1) as f32) * 0.12;
                    let fallback_relevance =
                        (coverage * 0.68 + phrase_bonus + title_bonus).clamp(0.0, 1.0);
                    let fts_relevance = fts_scores
                        .as_ref()
                        .and_then(|scores| scores.get(&memory.id))
                        .and_then(|score| {
                            let (min, max) = (min_fts?, max_fts?);
                            Some(if (max - min).abs() < f32::EPSILON {
                                1.0
                            } else {
                                ((*score - min) / (max - min)).clamp(0.0, 1.0)
                            })
                        });
                    Some(fts_relevance.map_or(fallback_relevance, |score| {
                        (score * 0.98 + phrase_bonus * 0.02).clamp(0.0, 1.0)
                    }))
                }
            };
            let semantic_relevance = semantic_scores
                .as_ref()
                .and_then(|scores| scores.get(&memory.id))
                .copied();
            let Some(relevance) = combine_relevance(lexical_relevance, semantic_relevance) else {
                continue;
            };
            let reason = match (lexical_relevance.is_some(), semantic_relevance.is_some()) {
                (true, true) => Some("semantic vector and lexical match".to_owned()),
                (false, true) => Some("semantic vector similarity".to_owned()),
                (true, false)
                    if fts_scores
                        .as_ref()
                        .is_some_and(|scores| scores.contains_key(&memory.id)) =>
                {
                    Some("DuckDB FTS BM25 lexical match".to_owned())
                }
                (true, false)
                    if content_lower.contains(&query_lower)
                        || title_lower.contains(&query_lower) =>
                {
                    Some("exact phrase match".to_owned())
                }
                (true, false) => Some("canonical lexical term match".to_owned()),
                (false, false) => None,
            };
            ranked.push(MemoryResult {
                memory,
                relevance,
                match_reason: reason,
            });
        }

        ranked.sort_by(|left, right| {
            right
                .relevance
                .total_cmp(&left.relevance)
                .then_with(|| right.memory.importance.total_cmp(&left.memory.importance))
                .then_with(|| right.memory.updated_at.cmp(&left.memory.updated_at))
                .then_with(|| left.memory.id.cmp(&right.memory.id))
        });
        let has_more = ranked.len() > page.offset.saturating_add(page.limit);
        let results = ranked
            .into_iter()
            .skip(page.offset)
            .take(page.limit)
            .collect::<Vec<_>>();
        let search_mode = if degraded_reason.is_some() {
            SearchMode::Lexical
        } else {
            requested_mode
        };
        Ok(SearchOutput {
            degraded_reason,
            results,
            next_cursor: if has_more {
                Some("more".to_owned())
            } else {
                None
            },
            search_mode,
        })
    }

    fn search_mode_semantic_scores(
        &self,
        connection: &Connection,
        auth: &AuthContext,
        namespace: &str,
        query: &str,
        candidates: &[CatalogCandidate],
    ) -> Result<HashMap<String, f32>, AppError> {
        if !self.semantic_ready() {
            return Err(AppError::SemanticUnavailable);
        }
        let provider = self
            .embedding_provider
            .lock()
            .map_err(|_| AppError::SemanticUnavailable)?
            .clone()
            .ok_or(AppError::SemanticUnavailable)?;
        let model = self
            .embedding_model
            .lock()
            .map_err(|_| AppError::SemanticUnavailable)?
            .clone()
            .ok_or(AppError::SemanticUnavailable)?;
        if !validate_model(&model) || provider.model() != model {
            return Err(AppError::SemanticUnavailable);
        }
        let query_vector = provider
            .embed(query)
            .map_err(|_| AppError::SemanticUnavailable)?;
        if !validate_vector(&query_vector, model.dimension) {
            return Err(AppError::SemanticUnavailable);
        }

        // Prove complete, current exact-vector coverage before considering the optional index.
        let mut exact_scores = HashMap::new();
        for candidate in candidates {
            let memory = &candidate.item.memory;
            let persisted = load_search_mode_current_embedding(
                connection,
                &auth.owner_id,
                namespace,
                memory,
                &model,
            )?;
            let cosine = cosine_similarity(&query_vector, &persisted)
                .filter(|score| score.is_finite())
                .ok_or(AppError::SemanticUnavailable)?;
            if cosine > MIN_SEMANTIC_COSINE_SIMILARITY {
                exact_scores.insert(memory.id.clone(), ((cosine + 1.0) * 0.5).clamp(0.0, 1.0));
            }
        }

        if self.vss_available() {
            self.operational_metrics
                .hnsw_search_attempts
                .fetch_add(1, Ordering::Relaxed);
            let hnsw_scores = self
                .vector_connection
                .lock()
                .ok()
                .and_then(|vector_connection| {
                    query_hnsw_scope(
                        &vector_connection,
                        &auth.owner_id,
                        namespace,
                        &query_vector,
                        model.dimension,
                    )
                });
            if let Some(scores) = hnsw_scores
                && search_mode_scores_match(&scores, &exact_scores, candidates)
            {
                return Ok(scores);
            }
            // Missing, failed, stale, or incomplete HNSW results never degrade semantic
            // availability: exact scores above are current and complete for eligible records.
            self.operational_metrics
                .hnsw_exact_fallbacks
                .fetch_add(1, Ordering::Relaxed);
        }
        Ok(exact_scores)
    }

    pub fn search_records_semantic(
        &self,
        request: SearchRequest<'_>,
    ) -> Result<SearchOutput, AppError> {
        let _latency_guard = SearchLatencyGuard {
            metrics: self.operational_metrics.clone(),
            started_at: Instant::now(),
        };
        let SearchRequest {
            auth,
            namespace,
            query,
            kinds,
            tags_any,
            query_embedding,
            page,
        } = request;
        let mut connection = self.lock()?;
        self.purge_expired_search_data(&mut connection, &auth.owner_id, namespace);
        let semantic_scores = if self.semantic_ready() {
            query_embedding.and_then(|vector| {
                self.query_vector_scores(&connection, &auth.owner_id, namespace, vector)
            })
        } else {
            None
        };
        let fts_scores = if self.fts_available() {
            match query_fts_scores(&connection, &auth.owner_id, namespace, query) {
                Ok(scores) => Some(scores),
                Err(_) => {
                    self.fts_available.store(false, Ordering::Relaxed);
                    None
                }
            }
        } else {
            None
        };
        let min_fts = fts_scores
            .as_ref()
            .and_then(|scores| scores.values().copied().min_by(f32::total_cmp));
        let max_fts = fts_scores
            .as_ref()
            .and_then(|scores| scores.values().copied().max_by(f32::total_cmp));
        let mut statement = connection.prepare(
            "SELECT memory_json, expires_at FROM memories WHERE owner_id=? AND namespace=? AND deleted_at IS NULL AND memory_json IS NOT NULL",
        ).map_err(storage_error)?;
        let rows = statement
            .query_map(params![auth.owner_id, namespace], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, Option<String>>(1)?))
            })
            .map_err(storage_error)?;
        let query_lower = query.to_lowercase();
        let terms: Vec<&str> = query_lower.split_whitespace().collect();
        let mut ranked = Vec::new();
        for row in rows {
            let (json, expiry) = row.map_err(storage_error)?;
            if is_expired(expiry.as_deref()) {
                continue;
            }
            let memory: Memory =
                serde_json::from_str(&json).map_err(|_| AppError::TemporarilyUnavailable)?;
            if kinds.is_some_and(|values| !values.contains(&memory.kind)) {
                continue;
            }
            if let Some(filter_tags) = tags_any
                && !memory.tags.iter().any(|tag| filter_tags.contains(tag))
            {
                continue;
            }
            let content_lower = memory.content.to_lowercase();
            let title_lower = memory.title.as_deref().unwrap_or_default().to_lowercase();
            let tags_text = memory.tags.join(" ");
            let searchable = format!("{title_lower} {content_lower} {tags_text}");
            let matches = terms
                .iter()
                .filter(|term| searchable.contains(**term))
                .count();
            let lexical_relevance = if matches == 0 {
                None
            } else {
                let coverage = matches as f32 / terms.len().max(1) as f32;
                let phrase_bonus =
                    if content_lower.contains(&query_lower) || title_lower.contains(&query_lower) {
                        0.18
                    } else {
                        0.0
                    };
                let title_matches = terms
                    .iter()
                    .filter(|term| title_lower.contains(**term))
                    .count() as f32;
                let title_bonus = (title_matches / terms.len().max(1) as f32) * 0.12;
                let fallback_relevance =
                    (coverage * 0.68 + phrase_bonus + title_bonus).clamp(0.0, 1.0);
                let fts_relevance = fts_scores
                    .as_ref()
                    .and_then(|scores| scores.get(&memory.id))
                    .and_then(|score| {
                        let (min, max) = (min_fts?, max_fts?);
                        Some(if (max - min).abs() < f32::EPSILON {
                            1.0
                        } else {
                            ((score - min) / (max - min)).clamp(0.0, 1.0)
                        })
                    });
                Some(fts_relevance.map_or(fallback_relevance, |score| {
                    (score * 0.98 + phrase_bonus * 0.02).clamp(0.0, 1.0)
                }))
            };
            let semantic_relevance = semantic_scores
                .as_ref()
                .and_then(|scores| scores.get(&memory.id))
                .copied();
            let Some(relevance) = combine_relevance(lexical_relevance, semantic_relevance) else {
                continue;
            };
            let reason = match (lexical_relevance.is_some(), semantic_relevance.is_some()) {
                (true, true) => Some("semantic vector and lexical match".to_owned()),
                (false, true) => Some("semantic vector similarity".to_owned()),
                (true, false)
                    if fts_scores
                        .as_ref()
                        .is_some_and(|scores| scores.contains_key(&memory.id)) =>
                {
                    Some("DuckDB FTS BM25 lexical match".to_owned())
                }
                (true, false)
                    if content_lower.contains(&query_lower)
                        || title_lower.contains(&query_lower) =>
                {
                    Some("exact phrase match".to_owned())
                }
                (true, false) => Some("canonical lexical term match".to_owned()),
                (false, false) => None,
            };
            ranked.push(MemoryResult {
                memory,
                relevance,
                match_reason: reason,
            });
        }
        ranked.sort_by(|left, right| {
            right
                .relevance
                .total_cmp(&left.relevance)
                .then_with(|| right.memory.importance.total_cmp(&left.memory.importance))
                .then_with(|| right.memory.updated_at.cmp(&left.memory.updated_at))
                .then_with(|| left.memory.id.cmp(&right.memory.id))
        });
        let has_more = ranked.len() > page.offset.saturating_add(page.limit);
        let results = ranked
            .into_iter()
            .skip(page.offset)
            .take(page.limit)
            .collect::<Vec<_>>();
        Ok(SearchOutput {
            degraded_reason: None,
            results,
            next_cursor: if has_more {
                Some("more".to_owned())
            } else {
                None
            },
            search_mode: if semantic_scores.is_some() {
                SearchMode::Hybrid
            } else {
                SearchMode::Lexical
            },
        })
    }

    fn query_vector_scores(
        &self,
        connection: &Connection,
        owner_id: &str,
        namespace: &str,
        query_vector: &[f32],
    ) -> Option<HashMap<String, f32>> {
        let model = self.embedding_model.lock().ok()?.clone()?;
        if !validate_vector(query_vector, model.dimension) {
            return None;
        }
        let live_count = connection
            .query_row(
                "SELECT COUNT(*) FROM memories WHERE owner_id=? AND namespace=? AND deleted_at IS NULL AND memory_json IS NOT NULL AND (expires_at IS NULL OR TRY_CAST(expires_at AS TIMESTAMPTZ) > CURRENT_TIMESTAMP)",
                params![owner_id, namespace],
                |row| row.get::<_, i64>(0),
            )
            .ok()?;
        if self.vss_available() {
            self.operational_metrics
                .hnsw_search_attempts
                .fetch_add(1, Ordering::Relaxed);
            let table = vector_scope_table(owner_id, namespace);
            if let Ok(vector_connection) = self.vector_connection.lock() {
                let projection_count = vector_connection
                    .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                        row.get::<_, i64>(0)
                    })
                    .ok();
                if projection_count == Some(live_count) {
                    if let Some(scores) = query_hnsw_scope(
                        &vector_connection,
                        owner_id,
                        namespace,
                        query_vector,
                        model.dimension,
                    ) {
                        return Some(scores);
                    }
                    self.vss_available.store(false, Ordering::Relaxed);
                }
            }
            self.operational_metrics
                .hnsw_exact_fallbacks
                .fetch_add(1, Ordering::Relaxed);
        }
        exact_vector_scores(connection, owner_id, namespace, &model, query_vector).ok()
    }

    pub fn update_record(
        &self,
        auth: &AuthContext,
        memory_id: &str,
        namespace: &str,
        expected_revision: i64,
        patch: UpdatePatch,
    ) -> Result<UpdateOutput, AppError> {
        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;
        ensure_not_conflicted(&tx, &auth.owner_id, memory_id)?;
        let stored =
            load_live_memory(&tx, &auth.owner_id, memory_id, namespace).map_err(storage_error)?;
        let Some((mut memory, base_event_id)) = stored else {
            return Err(AppError::NotFound);
        };
        if memory
            .expires_at
            .as_deref()
            .is_some_and(|value| is_expired(Some(value)))
        {
            return Err(AppError::NotFound);
        }
        if memory.revision != expected_revision {
            return Err(AppError::RevisionConflict {
                current_revision: memory.revision,
            });
        }
        if let Some(content) = patch.content {
            memory.content = content;
        }
        if let Some(title) = patch.title {
            memory.title = title;
        }
        if let Some(kind) = patch.kind {
            memory.kind = kind;
        }
        if let Some(tags) = patch.tags {
            memory.tags = tags;
        }
        if let Some(confidence) = patch.confidence {
            memory.confidence = confidence;
        }
        if let Some(importance) = patch.importance {
            memory.importance = importance;
        }
        if let Some(expiry) = patch.expires_at {
            memory.expires_at = expiry;
        }
        memory.updated_at = now_rfc3339();
        memory.revision += 1;
        let event_id = Uuid::now_v7().to_string();
        let sequence = next_sequence(&tx).map_err(storage_error)?;
        let event = MutationEvent {
            event_id: event_id.clone(),
            origin_replica_id: self.replica_id().to_owned(),
            origin_seq: sequence,
            owner_id: auth.owner_id.clone(),
            client_id: auth.client_id.clone(),
            memory_id: memory.id.clone(),
            namespace: memory.namespace.clone(),
            operation: MutationOperation::Update,
            base_event_id,
            payload: MutationPayload::Record(memory.clone()),
            created_at: now_rfc3339(),
            idempotency: None,
        };
        write_current_version(&tx, &event).map_err(storage_error)?;
        append_event(&tx, &event).map_err(storage_error)?;
        tx.commit().map_err(storage_error)?;
        self.refresh_fts_scope(&mut connection, &auth.owner_id, &memory.namespace);
        self.sync_record_embedding(&connection, &auth.owner_id, &memory);
        Ok(UpdateOutput {
            memory,
            updated: true,
        })
    }

    pub fn delete_record(
        &self,
        auth: &AuthContext,
        memory_id: &str,
        namespace: &str,
        expected_revision: i64,
    ) -> Result<DeleteOutput, AppError> {
        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;
        ensure_not_conflicted(&tx, &auth.owner_id, memory_id)?;
        let tomb = tx.query_row(
            "SELECT revision, deleted_at, version_event_id FROM memories WHERE owner_id=? AND memory_id=? AND namespace=?",
            params![auth.owner_id, memory_id, namespace],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, Option<String>>(1)?, row.get::<_, Option<String>>(2)?)),
        ).optional().map_err(storage_error)?;
        let Some((revision, deleted_at, base_event_id)) = tomb else {
            return Err(AppError::NotFound);
        };
        if deleted_at.is_some() {
            return Ok(DeleteOutput {
                memory_id: memory_id.to_owned(),
                deleted: true,
            });
        }
        if revision != expected_revision {
            return Err(AppError::RevisionConflict {
                current_revision: revision,
            });
        }
        let event_id = Uuid::now_v7().to_string();
        let deleted_at = now_rfc3339();
        let next_revision = revision + 1;
        let sequence = next_sequence(&tx).map_err(storage_error)?;
        let tombstone = Tombstone {
            memory_id: memory_id.to_owned(),
            namespace: namespace.to_owned(),
            revision: next_revision,
            deleted_at: deleted_at.clone(),
            version_event_id: event_id.clone(),
        };
        let event = MutationEvent {
            event_id: event_id.clone(),
            origin_replica_id: self.replica_id().to_owned(),
            origin_seq: sequence,
            owner_id: auth.owner_id.clone(),
            client_id: auth.client_id.clone(),
            memory_id: memory_id.to_owned(),
            namespace: namespace.to_owned(),
            operation: MutationOperation::Delete,
            base_event_id,
            payload: MutationPayload::Tombstone(tombstone),
            created_at: deleted_at,
            idempotency: None,
        };
        write_current_version(&tx, &event).map_err(storage_error)?;
        append_event(&tx, &event).map_err(storage_error)?;
        tx.commit().map_err(storage_error)?;
        self.refresh_fts_scope(&mut connection, &auth.owner_id, namespace);
        self.remove_record_embedding(&connection, &auth.owner_id, namespace, memory_id);
        Ok(DeleteOutput {
            memory_id: memory_id.to_owned(),
            deleted: true,
        })
    }

    pub fn inbound_cursor(&self, peer_replica_id: &str) -> Result<i64, AppError> {
        let connection = self.lock()?;
        connection
            .query_row(
                "SELECT inbound_cursor FROM replica_state WHERE peer_replica_id=?",
                params![peer_replica_id],
                |row| row.get(0),
            )
            .optional()
            .map(|v| v.unwrap_or(0))
            .map_err(storage_error)
    }

    pub fn pending_events(
        &self,
        peer_replica_id: &str,
        limit: usize,
    ) -> Result<Vec<MutationEvent>, AppError> {
        let connection = self.lock()?;
        let ack = connection
            .query_row(
                "SELECT outbound_ack FROM replica_state WHERE peer_replica_id=?",
                params![peer_replica_id],
                |row| row.get::<_, i64>(0),
            )
            .optional()
            .map_err(storage_error)?
            .unwrap_or(0);
        let pruned_through =
            event_log_watermark(&connection, self.replica_id()).map_err(storage_error)?;
        if ack < pruned_through {
            return Err(AppError::TemporarilyUnavailable);
        }
        let mut statement = connection.prepare("SELECT event_json FROM mutation_log WHERE origin_replica_id=? AND origin_seq>? ORDER BY origin_seq LIMIT ?").map_err(storage_error)?;
        let rows = statement
            .query_map(params![self.replica_id(), ack, limit as i64], |row| {
                row.get::<_, String>(0)
            })
            .map_err(storage_error)?;
        rows.map(|row| {
            row.map_err(storage_error).and_then(|json| {
                serde_json::from_str(&json).map_err(|_| AppError::TemporarilyUnavailable)
            })
        })
        .collect()
    }

    #[cfg(test)]
    pub fn events_after(&self, cursor: i64, limit: usize) -> Result<Vec<MutationEvent>, AppError> {
        let connection = self.lock()?;
        let pruned_through =
            event_log_watermark(&connection, self.replica_id()).map_err(storage_error)?;
        if cursor < pruned_through || cursor < 0 {
            return Err(AppError::TemporarilyUnavailable);
        }
        let mut statement = connection.prepare("SELECT event_json FROM mutation_log WHERE origin_replica_id=? AND origin_seq>? ORDER BY origin_seq LIMIT ?").map_err(storage_error)?;
        let rows = statement
            .query_map(params![self.replica_id(), cursor, limit as i64], |row| {
                row.get::<_, String>(0)
            })
            .map_err(storage_error)?;
        rows.map(|row| {
            row.map_err(storage_error).and_then(|json| {
                serde_json::from_str(&json).map_err(|_| AppError::TemporarilyUnavailable)
            })
        })
        .collect()
    }

    #[cfg(test)]
    pub fn acknowledge_outbound(
        &self,
        peer_replica_id: &str,
        accepted_through: i64,
    ) -> Result<(), AppError> {
        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;
        let local_max: i64 = tx
            .query_row(
                "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
                [],
                |row| row.get(0),
            )
            .map_err(storage_error)?;
        if accepted_through < 0 || accepted_through > local_max {
            return Err(AppError::TemporarilyUnavailable);
        }
        tx.execute(
            "INSERT INTO replica_state(peer_replica_id,inbound_cursor,outbound_ack) VALUES (?,0,?) ON CONFLICT(peer_replica_id) DO UPDATE SET outbound_ack=GREATEST(replica_state.outbound_ack, excluded.outbound_ack)",
            params![peer_replica_id, accepted_through],
        ).map_err(storage_error)?;
        tx.commit().map_err(storage_error)
    }

    /// Apply one inbound exchange atomically, after validating every relevant history watermark.
    pub fn receive_replication_exchange(
        &self,
        peer_replica_id: &str,
        remote_cursor: i64,
        events: &[MutationEvent],
        event_limit: usize,
    ) -> Result<(i64, Vec<MutationEvent>), AppError> {
        if remote_cursor < 0 {
            return Err(AppError::TemporarilyUnavailable);
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;
        let local_sequence: i64 = tx
            .query_row(
                "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
                [],
                |row| row.get(0),
            )
            .map_err(storage_error)?;
        let local_watermark = event_log_watermark(&tx, self.replica_id()).map_err(storage_error)?;
        if remote_cursor < local_watermark || remote_cursor > local_sequence {
            return Err(AppError::TemporarilyUnavailable);
        }
        let current_inbound = inbound_cursor_in_transaction(&tx, peer_replica_id)?;
        let peer_watermark = event_log_watermark(&tx, peer_replica_id).map_err(storage_error)?;
        if current_inbound < peer_watermark {
            return Err(AppError::TemporarilyUnavailable);
        }

        let before = replication_progress_in_transaction(&tx, peer_replica_id)?;
        let (accepted_through, touched_scopes) =
            apply_remote_events_in_transaction(&tx, peer_replica_id, events)?;
        tx.execute(
            "INSERT INTO replica_state(peer_replica_id,inbound_cursor,outbound_ack) VALUES (?,0,?)
             ON CONFLICT(peer_replica_id) DO UPDATE SET
                 outbound_ack=GREATEST(replica_state.outbound_ack,excluded.outbound_ack)",
            params![peer_replica_id, remote_cursor],
        )
        .map_err(storage_error)?;
        let response_events =
            events_after_in_transaction(&tx, self.replica_id(), remote_cursor, event_limit)?;
        record_replication_run_in_transaction(&tx, peer_replica_id, "responder", before)?;
        tx.commit().map_err(storage_error)?;
        refresh_remote_scopes(self, &mut connection, touched_scopes);
        Ok((accepted_through, response_events))
    }

    /// Apply a peer response atomically so an invalid/stale response cannot advance only one cursor.
    pub fn apply_replication_response(
        &self,
        peer_replica_id: &str,
        accepted_through: i64,
        events: &[MutationEvent],
    ) -> Result<(), AppError> {
        if accepted_through < 0 {
            return Err(AppError::TemporarilyUnavailable);
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;
        let local_sequence: i64 = tx
            .query_row(
                "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
                [],
                |row| row.get(0),
            )
            .map_err(storage_error)?;
        let local_watermark = event_log_watermark(&tx, self.replica_id()).map_err(storage_error)?;
        if accepted_through < local_watermark || accepted_through > local_sequence {
            return Err(AppError::TemporarilyUnavailable);
        }
        let current_inbound = inbound_cursor_in_transaction(&tx, peer_replica_id)?;
        let peer_watermark = event_log_watermark(&tx, peer_replica_id).map_err(storage_error)?;
        if current_inbound < peer_watermark {
            return Err(AppError::TemporarilyUnavailable);
        }

        let before = replication_progress_in_transaction(&tx, peer_replica_id)?;
        let (_, touched_scopes) = apply_remote_events_in_transaction(&tx, peer_replica_id, events)?;
        tx.execute(
            "INSERT INTO replica_state(peer_replica_id,inbound_cursor,outbound_ack) VALUES (?,0,?)
             ON CONFLICT(peer_replica_id) DO UPDATE SET
                 outbound_ack=GREATEST(replica_state.outbound_ack,excluded.outbound_ack)",
            params![peer_replica_id, accepted_through],
        )
        .map_err(storage_error)?;
        record_replication_run_in_transaction(&tx, peer_replica_id, "initiator", before)?;
        tx.commit().map_err(storage_error)?;
        refresh_remote_scopes(self, &mut connection, touched_scopes);
        Ok(())
    }

    #[cfg(test)]
    pub fn apply_remote_events(
        &self,
        peer_replica_id: &str,
        events: &[MutationEvent],
    ) -> Result<i64, AppError> {
        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;
        let (cursor, touched_scopes) =
            apply_remote_events_in_transaction(&tx, peer_replica_id, events)?;
        tx.commit().map_err(storage_error)?;
        refresh_remote_scopes(self, &mut connection, touched_scopes);
        Ok(cursor)
    }

    #[cfg(test)]
    pub fn conflict_count(&self) -> Result<i64, AppError> {
        let connection = self.lock()?;
        connection
            .query_row("SELECT COUNT(*) FROM replication_conflicts", [], |row| {
                row.get(0)
            })
            .map_err(storage_error)
    }

    pub fn list_conflicts(&self) -> Result<Vec<serde_json::Value>, AppError> {
        let connection = self.lock()?;
        let mut statement = connection.prepare("SELECT owner_id,memory_id,namespace,branches_json,created_at FROM replication_conflicts ORDER BY created_at,owner_id,memory_id").map_err(storage_error)?;
        let rows = statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, String>(4)?,
                ))
            })
            .map_err(storage_error)?;
        let mut output = Vec::new();
        for row in rows {
            let (owner_id, memory_id, namespace, branches_json, created_at) =
                row.map_err(storage_error)?;
            let branches: Vec<MutationEvent> = serde_json::from_str(&branches_json)
                .map_err(|_| AppError::TemporarilyUnavailable)?;
            let current = connection
                .query_row(
                    "SELECT memory_json FROM memories WHERE owner_id=? AND memory_id=?",
                    params![owner_id, memory_id],
                    |row| row.get::<_, Option<String>>(0),
                )
                .optional()
                .map_err(storage_error)?
                .flatten()
                .map(|json| {
                    serde_json::from_str::<Memory>(&json)
                        .map_err(|_| AppError::TemporarilyUnavailable)
                })
                .transpose()?;
            output.push(serde_json::json!({
                "owner_id": owner_id,
                "memory_id": memory_id,
                "namespace": namespace,
                "created_at": created_at,
                "last_uncontested": current,
                "branches": branches,
            }));
        }
        Ok(output)
    }

    pub fn resolve_conflict(
        &self,
        owner_id: &str,
        memory_id: &str,
        chosen_event_id: &str,
        actor_id: &str,
    ) -> Result<MutationEvent, AppError> {
        if actor_id.trim().is_empty()
            || actor_id.chars().count() > 128
            || actor_id.chars().any(char::is_control)
        {
            return Err(crate::domain::invalid(
                "actor_id",
                "actor_id must contain 1 to 128 non-control characters",
            ));
        }
        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;
        let (namespace, branches_json) = tx.query_row(
            "SELECT namespace,branches_json FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
            params![owner_id,memory_id], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?)),
        ).optional().map_err(storage_error)?.ok_or(AppError::NotFound)?;
        let branches: Vec<MutationEvent> =
            serde_json::from_str(&branches_json).map_err(|_| AppError::TemporarilyUnavailable)?;
        let Some(chosen) = branches
            .iter()
            .find(|branch| branch.event_id == chosen_event_id)
        else {
            return Err(crate::domain::invalid(
                "chosen_event_id",
                "chosen_event_id must identify one of the retained conflict branches",
            ));
        };
        let current_revision: i64 = tx
            .query_row(
                "SELECT revision FROM memories WHERE owner_id=? AND memory_id=?",
                params![owner_id, memory_id],
                |row| row.get(0),
            )
            .optional()
            .map_err(storage_error)?
            .unwrap_or(0);
        let revision = current_revision
            .checked_add(1)
            .ok_or(AppError::TemporarilyUnavailable)?;
        let event_id = Uuid::now_v7().to_string();
        let timestamp = now_rfc3339();
        let payload = match &chosen.payload {
            MutationPayload::Record(record) => {
                if record.id != memory_id || record.namespace != namespace {
                    return Err(AppError::TemporarilyUnavailable);
                }
                let mut resolved = record.clone();
                resolved.revision = revision;
                resolved.updated_at = timestamp.clone();
                resolved.deleted_at = None;
                MutationPayload::Record(resolved)
            }
            MutationPayload::Tombstone(tombstone) => {
                if tombstone.memory_id != memory_id || tombstone.namespace != namespace {
                    return Err(AppError::TemporarilyUnavailable);
                }
                let mut resolved = tombstone.clone();
                resolved.revision = revision;
                resolved.deleted_at = timestamp.clone();
                resolved.version_event_id = event_id.clone();
                MutationPayload::Tombstone(resolved)
            }
        };
        let sequence = next_sequence(&tx).map_err(storage_error)?;
        let event = MutationEvent {
            event_id: event_id.clone(),
            origin_replica_id: self.replica_id().to_owned(),
            origin_seq: sequence,
            owner_id: owner_id.to_owned(),
            client_id: actor_id.to_owned(),
            memory_id: memory_id.to_owned(),
            namespace: namespace.clone(),
            operation: MutationOperation::Resolve,
            base_event_id: Some(chosen_event_id.to_owned()),
            payload: payload.clone(),
            created_at: timestamp.clone(),
            idempotency: None,
        };
        match &payload {
            MutationPayload::Record(record)
                if record.id == memory_id && record.namespace == namespace => {}
            MutationPayload::Tombstone(tombstone)
                if tombstone.memory_id == memory_id && tombstone.namespace == namespace => {}
            _ => return Err(AppError::TemporarilyUnavailable),
        }
        write_current_version(&tx, &event).map_err(storage_error)?;
        let branch_ids: Vec<&str> = branches
            .iter()
            .map(|branch| branch.event_id.as_str())
            .collect();
        tx.execute(
            "INSERT INTO conflict_audit(audit_id,owner_id,memory_id,action,branch_event_ids_json,actor_id,created_at) VALUES (?,?,?,?,?,?,?)",
            params![Uuid::now_v7().to_string(),owner_id,memory_id,"resolve",serde_json::to_string(&branch_ids).unwrap_or_default(),actor_id,timestamp],
        ).map_err(storage_error)?;
        tx.execute(
            "DELETE FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
            params![owner_id, memory_id],
        )
        .map_err(storage_error)?;
        append_event(&tx, &event).map_err(storage_error)?;
        tx.commit().map_err(storage_error)?;
        self.refresh_fts_scope(&mut connection, owner_id, &namespace);
        self.refresh_embeddings_scope(&connection, owner_id, &namespace);
        Ok(event)
    }
}

fn inbound_cursor_in_transaction(
    tx: &Transaction<'_>,
    peer_replica_id: &str,
) -> Result<i64, AppError> {
    tx.query_row(
        "SELECT inbound_cursor FROM replica_state WHERE peer_replica_id=?",
        params![peer_replica_id],
        |row| row.get(0),
    )
    .optional()
    .map(|value| value.unwrap_or(0))
    .map_err(storage_error)
}

/// Cursor positions and conflict count for one peer: `(inbound_cursor, outbound_ack, conflicts)`.
fn replication_progress_in_transaction(
    tx: &Transaction<'_>,
    peer_replica_id: &str,
) -> Result<(i64, i64, i64), AppError> {
    let (inbound, outbound) = tx
        .query_row(
            "SELECT inbound_cursor,outbound_ack FROM replica_state WHERE peer_replica_id=?",
            params![peer_replica_id],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?)),
        )
        .optional()
        .map_err(storage_error)?
        .unwrap_or((0, 0));
    let conflicts: i64 = tx
        .query_row("SELECT COUNT(*) FROM replication_conflicts", [], |row| {
            row.get(0)
        })
        .map_err(storage_error)?;
    Ok((inbound, outbound, conflicts))
}

/// Log an exchange that moved data. The counts are cursor advances inside this transaction, so
/// they are changes the peer confirmed (sent) and changes newly applied here (received); idle
/// exchanges, retries and duplicate deliveries add nothing.
fn record_replication_run_in_transaction(
    tx: &Transaction<'_>,
    peer_replica_id: &str,
    role: &str,
    before: (i64, i64, i64),
) -> Result<(), AppError> {
    let after = replication_progress_in_transaction(tx, peer_replica_id)?;
    let received = (after.0 - before.0).max(0);
    let sent = (after.1 - before.1).max(0);
    let conflicts = (after.2 - before.2).max(0);
    if sent == 0 && received == 0 && conflicts == 0 {
        return Ok(());
    }
    insert_replication_run(
        tx,
        &now_rfc3339(),
        peer_replica_id,
        role,
        "completed",
        (sent, received, conflicts),
        None,
    )
    .map_err(storage_error)
}

fn insert_replication_run(
    tx: &Transaction<'_>,
    at: &str,
    peer_replica_id: &str,
    role: &str,
    outcome: &str,
    (sent, received, conflicts): (i64, i64, i64),
    error_kind: Option<&str>,
) -> duckdb::Result<()> {
    let next_seq: i64 = tx.query_row(
        "SELECT COALESCE(MAX(run_seq),0)+1 FROM replication_runs",
        [],
        |row| row.get(0),
    )?;
    tx.execute(
        "INSERT INTO replication_runs(run_seq,started_at,finished_at,peer_replica_id,role,outcome,
                                      sent_count,received_count,conflict_count,error_kind,repeat_count)
         VALUES (?,?,?,?,?,?,?,?,?,?,1)",
        params![
            next_seq,
            at,
            at,
            peer_replica_id,
            role,
            outcome,
            sent,
            received,
            conflicts,
            error_kind
        ],
    )?;
    tx.execute(
        "DELETE FROM replication_runs WHERE run_seq<=?",
        params![next_seq - REPLICATION_RUN_RETENTION],
    )?;
    Ok(())
}

fn apply_remote_events_in_transaction(
    tx: &Transaction<'_>,
    peer_replica_id: &str,
    events: &[MutationEvent],
) -> Result<(i64, Vec<(String, String)>), AppError> {
    let mut cursor = inbound_cursor_in_transaction(tx, peer_replica_id)?;
    let mut touched_scopes: Vec<(String, String)> = Vec::new();
    for event in events {
        if event.origin_replica_id != peer_replica_id {
            return Err(AppError::TemporarilyUnavailable);
        }
        if event.origin_seq <= cursor {
            continue;
        }
        if event.origin_seq != cursor + 1 {
            return Err(AppError::TemporarilyUnavailable);
        }
        apply_event(tx, event).map_err(storage_error)?;
        append_event(tx, event).map_err(storage_error)?;
        let scope = (event.owner_id.clone(), event.namespace.clone());
        if !touched_scopes.contains(&scope) {
            touched_scopes.push(scope);
        }
        tx.execute(
            "INSERT INTO applied_events(event_id,origin_replica_id,origin_seq,applied_at)
             VALUES (?,?,?,?)",
            params![
                event.event_id,
                event.origin_replica_id,
                event.origin_seq,
                now_rfc3339()
            ],
        )
        .map_err(storage_error)?;
        if let Some(idem) = &event.idempotency {
            let exists = tx
                .query_row(
                    "SELECT request_fingerprint FROM idempotency_ledger
                     WHERE owner_id=? AND client_id=? AND client_request_id=?",
                    params![event.owner_id, idem.client_id, idem.client_request_id],
                    |row| row.get::<_, String>(0),
                )
                .optional()
                .map_err(storage_error)?;
            if exists.is_none() {
                tx.execute(
                    "INSERT INTO idempotency_ledger
                     (owner_id,client_id,client_request_id,request_fingerprint,result_json,event_id)
                     VALUES (?,?,?,?,?,?)",
                    params![
                        event.owner_id,
                        idem.client_id,
                        idem.client_request_id,
                        idem.request_fingerprint,
                        idem.result_json,
                        event.event_id
                    ],
                )
                .map_err(storage_error)?;
            }
        }
        cursor = event.origin_seq;
    }
    tx.execute(
        "INSERT INTO replica_state(peer_replica_id,inbound_cursor,outbound_ack) VALUES (?,?,0)
         ON CONFLICT(peer_replica_id) DO UPDATE SET
             inbound_cursor=GREATEST(replica_state.inbound_cursor,excluded.inbound_cursor)",
        params![peer_replica_id, cursor],
    )
    .map_err(storage_error)?;
    Ok((cursor, touched_scopes))
}

fn events_after_in_transaction(
    tx: &Transaction<'_>,
    origin_replica_id: &str,
    cursor: i64,
    limit: usize,
) -> Result<Vec<MutationEvent>, AppError> {
    let mut statement = tx
        .prepare(
            "SELECT event_json FROM mutation_log
             WHERE origin_replica_id=? AND origin_seq>? ORDER BY origin_seq LIMIT ?",
        )
        .map_err(storage_error)?;
    let rows = statement
        .query_map(params![origin_replica_id, cursor, limit as i64], |row| {
            row.get::<_, String>(0)
        })
        .map_err(storage_error)?;
    rows.map(|row| {
        row.map_err(storage_error).and_then(|json| {
            serde_json::from_str(&json).map_err(|_| AppError::TemporarilyUnavailable)
        })
    })
    .collect()
}

fn refresh_remote_scopes(
    store: &Store,
    connection: &mut Connection,
    touched_scopes: Vec<(String, String)>,
) {
    for (owner_id, namespace) in touched_scopes {
        store.refresh_fts_scope(connection, &owner_id, &namespace);
        store.refresh_embeddings_scope(connection, &owner_id, &namespace);
    }
}

fn event_log_watermark(connection: &Connection, origin_replica_id: &str) -> duckdb::Result<i64> {
    connection
        .query_row(
            "SELECT pruned_through FROM event_log_watermarks WHERE origin_replica_id=?",
            params![origin_replica_id],
            |row| row.get(0),
        )
        .optional()
        .map(|value| value.unwrap_or(0))
}

fn compact_event_log(
    tx: &Transaction<'_>,
    local_replica_id: &str,
) -> duckdb::Result<(usize, usize)> {
    let local_sequence: i64 = tx.query_row(
        "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
        [],
        |row| row.get(0),
    )?;
    let mut origins = vec![local_replica_id.to_owned()];
    {
        let mut statement = tx.prepare(
            "SELECT origin_replica_id FROM mutation_log
             UNION SELECT origin_replica_id FROM event_log_watermarks",
        )?;
        for row in statement.query_map([], |row| row.get::<_, String>(0))? {
            let origin = row?;
            if !origins.contains(&origin) {
                origins.push(origin);
            }
        }
    }

    let cutoff = Utc::now() - chrono::Duration::days(EVENT_LOG_RETENTION_DAYS);
    let mut purged_events = 0usize;
    let mut purged_applied = 0usize;
    for origin in origins {
        let high_watermark = if origin == local_replica_id {
            local_sequence
        } else {
            tx.query_row(
                "SELECT inbound_cursor FROM replica_state WHERE peer_replica_id=?",
                params![origin],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or(0)
        };
        let pruned_through = tx
            .query_row(
                "SELECT pruned_through FROM event_log_watermarks WHERE origin_replica_id=?",
                params![origin],
                |row| row.get::<_, i64>(0),
            )
            .optional()?
            .unwrap_or(0);
        if high_watermark <= pruned_through {
            continue;
        }

        // Age/count retention does not wait for peer acknowledgements. Peers below this
        // watermark are rejected and must be re-seeded from a verified current-state copy.
        let count_through = high_watermark.saturating_sub(EVENT_LOG_MAX_EVENTS_PER_ORIGIN);
        let mut age_through = pruned_through;
        let mut contiguous_through = pruned_through;
        let mut expected_sequence = pruned_through.saturating_add(1);
        {
            let mut statement = tx.prepare(
                "SELECT origin_seq,created_at FROM mutation_log
                 WHERE origin_replica_id=? AND origin_seq>? ORDER BY origin_seq",
            )?;
            for row in statement.query_map(params![origin, pruned_through], |row| {
                Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
            })? {
                let (sequence, created_at) = row?;
                if sequence != expected_sequence || sequence > high_watermark {
                    break;
                }
                contiguous_through = sequence;
                expected_sequence = sequence.saturating_add(1);
                let old_enough = DateTime::parse_from_rfc3339(&created_at)
                    .ok()
                    .is_some_and(|created| created.with_timezone(&Utc) < cutoff);
                if old_enough {
                    // Prune through the highest expired sequence. Removing the whole prefix
                    // keeps the replication feed contiguous even if timestamps are out of order.
                    age_through = sequence;
                }
            }
        }
        let candidate = age_through.max(count_through);
        let through = candidate.min(contiguous_through);
        if through <= pruned_through {
            continue;
        }

        purged_events += tx.execute(
            "DELETE FROM mutation_log
             WHERE origin_replica_id=? AND origin_seq>? AND origin_seq<=?",
            params![origin, pruned_through, through],
        )?;
        purged_applied += tx.execute(
            "DELETE FROM applied_events WHERE origin_replica_id=? AND origin_seq<=?",
            params![origin, through],
        )?;
        tx.execute(
            "INSERT INTO event_log_watermarks(origin_replica_id,pruned_through,updated_at)
             VALUES (?,?,?)
             ON CONFLICT(origin_replica_id) DO UPDATE SET
                 pruned_through=GREATEST(event_log_watermarks.pruned_through,excluded.pruned_through),
                 updated_at=excluded.updated_at",
            params![origin, through, now_rfc3339()],
        )?;
    }
    Ok((purged_events, purged_applied))
}

const SEARCH_MODE_SEMANTIC_DEGRADED_REASON: &str =
    "Semantic search is unavailable; showing lexical results instead.";

fn ensure_search_mode_canonical_revision(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    memory: &Memory,
) -> Result<(), AppError> {
    let row_revision = connection
        .query_row(
            "SELECT revision FROM memories WHERE owner_id=? AND namespace=? AND memory_id=? AND deleted_at IS NULL AND memory_json IS NOT NULL",
            params![owner_id, namespace, memory.id],
            |row| row.get::<_, i64>(0),
        )
        .optional()
        .map_err(storage_error)?;
    if row_revision == Some(memory.revision) {
        Ok(())
    } else {
        Err(AppError::TemporarilyUnavailable)
    }
}

fn load_search_mode_current_embedding(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    memory: &Memory,
    model: &EmbeddingModel,
) -> Result<Vec<f32>, AppError> {
    let json = connection
        .query_row(
            "SELECT embedding_json FROM memory_embeddings WHERE owner_id=? AND namespace=? AND memory_id=? AND model_name=? AND model_version=? AND dimension=? AND revision=?",
            params![
                owner_id,
                namespace,
                memory.id,
                model.name,
                model.version,
                model.dimension as i64,
                memory.revision
            ],
            |row| row.get::<_, String>(0),
        )
        .optional()
        .map_err(|_| AppError::SemanticUnavailable)?
        .ok_or(AppError::SemanticUnavailable)?;
    let vector =
        serde_json::from_str::<Vec<f32>>(&json).map_err(|_| AppError::SemanticUnavailable)?;
    if validate_vector(&vector, model.dimension) {
        Ok(vector)
    } else {
        Err(AppError::SemanticUnavailable)
    }
}

fn search_mode_scores_match(
    projected: &HashMap<String, f32>,
    exact: &HashMap<String, f32>,
    candidates: &[CatalogCandidate],
) -> bool {
    let mut scoped = projected.clone();
    scoped.retain(|id, _| {
        candidates
            .iter()
            .any(|candidate| candidate.item.memory.id == *id)
    });
    if scoped.len() != exact.len() {
        return false;
    }
    exact.iter().all(|(id, expected)| {
        scoped
            .get(id)
            .is_some_and(|actual| (actual - expected).abs() <= 0.0001)
    })
}

fn combine_relevance(lexical: Option<f32>, semantic: Option<f32>) -> Option<f32> {
    match (lexical, semantic) {
        (Some(lexical), Some(semantic)) => Some((lexical * 0.35 + semantic * 0.65).clamp(0.0, 1.0)),
        (Some(lexical), None) => Some(lexical.clamp(0.0, 1.0)),
        (None, Some(semantic)) => Some(semantic.clamp(0.0, 1.0)),
        (None, None) => None,
    }
}

fn vector_scope_table(owner_id: &str, namespace: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(owner_id.as_bytes());
    hasher.update([0]);
    hasher.update(namespace.as_bytes());
    format!("vss_scope_{}", hex::encode(hasher.finalize()))
}

fn vector_index_name(table: &str) -> String {
    format!("vss_hnsw_{}", &table["vss_scope_".len()..])
}

fn upsert_persisted_embedding(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    memory_id: &str,
    revision: i64,
    model: &EmbeddingModel,
    vector: &[f32],
) -> duckdb::Result<()> {
    let vector_json = serde_json::to_string(vector)
        .map_err(|error| duckdb::Error::ToSqlConversionFailure(Box::new(error)))?;
    connection.execute(
        "INSERT INTO memory_embeddings(owner_id,namespace,memory_id,model_name,model_version,dimension,revision,embedding_json) VALUES (?,?,?,?,?,?,?,?) ON CONFLICT(owner_id,namespace,memory_id,model_name,model_version) DO UPDATE SET dimension=excluded.dimension,revision=excluded.revision,embedding_json=excluded.embedding_json",
        params![owner_id, namespace, memory_id, model.name, model.version, model.dimension as i64, revision, vector_json],
    )?;
    Ok(())
}

fn load_persisted_embedding(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    memory: &Memory,
    model: &EmbeddingModel,
) -> duckdb::Result<Option<Vec<f32>>> {
    let json = connection
        .query_row(
            "SELECT embedding_json FROM memory_embeddings WHERE owner_id=? AND namespace=? AND memory_id=? AND model_name=? AND model_version=? AND dimension=? AND revision=?",
            params![owner_id, namespace, memory.id, model.name, model.version, model.dimension as i64, memory.revision],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    Ok(json
        .and_then(|json| serde_json::from_str::<Vec<f32>>(&json).ok())
        .filter(|v| validate_vector(v, model.dimension)))
}

fn clear_vector_projection(connection: &Connection) -> duckdb::Result<()> {
    let mut statement = connection.prepare(
        "SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'vss_scope_%'",
    )?;
    let tables = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<duckdb::Result<Vec<_>>>()?;
    drop(statement);
    for table in tables {
        connection.execute_batch(&format!("DROP TABLE IF EXISTS {table};"))?;
    }
    Ok(())
}

fn project_vector(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    memory_id: &str,
    vector: &[f32],
    dimension: usize,
    upsert: bool,
) -> duckdb::Result<()> {
    let table = vector_scope_table(owner_id, namespace);
    connection.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {table}(memory_id VARCHAR PRIMARY KEY, embedding FLOAT[{dimension}]);"
    ))?;
    let literal = vector_literal(vector).ok_or_else(|| {
        duckdb::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(
            "invalid embedding vector",
        )))
    })?;
    let sql = if upsert {
        format!(
            "INSERT INTO {table} VALUES (?, {literal}) ON CONFLICT(memory_id) DO UPDATE SET embedding=excluded.embedding"
        )
    } else {
        format!("INSERT INTO {table} VALUES (?, {literal})")
    };
    connection.execute(&sql, params![memory_id])?;
    Ok(())
}

fn build_hnsw_index(connection: &Connection, table: &str) -> duckdb::Result<()> {
    let index = vector_index_name(table);
    connection.execute_batch(&format!(
        "CREATE INDEX IF NOT EXISTS {index} ON {table} USING HNSW (embedding) WITH (metric='cosine');"
    ))
}

fn build_all_hnsw_indexes(connection: &Connection, _dimension: usize) -> duckdb::Result<()> {
    let mut statement = connection.prepare(
        "SELECT table_name FROM information_schema.tables WHERE table_name LIKE 'vss_scope_%'",
    )?;
    let tables = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<duckdb::Result<Vec<_>>>()?;
    drop(statement);
    for table in tables {
        let count: i64 =
            connection.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })?;
        if count > 0 {
            build_hnsw_index(connection, &table)?;
        }
    }
    Ok(())
}

fn delete_projected_vector(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    memory_id: &str,
    _dimension: usize,
) -> duckdb::Result<()> {
    let table = vector_scope_table(owner_id, namespace);
    let exists = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name=?)",
        params![table],
        |row| row.get::<_, bool>(0),
    )?;
    if exists {
        connection.execute(
            &format!("DELETE FROM {table} WHERE memory_id=?"),
            params![memory_id],
        )?;
    }
    Ok(())
}

fn rebuild_hnsw_for_scope(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    _dimension: usize,
) -> duckdb::Result<()> {
    let table = vector_scope_table(owner_id, namespace);
    let exists = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name=?)",
        params![table],
        |row| row.get::<_, bool>(0),
    )?;
    if exists {
        let index = vector_index_name(&table);
        let has_index = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM duckdb_indexes() WHERE index_name=?)",
            params![index],
            |row| row.get::<_, bool>(0),
        )?;
        if has_index {
            connection.execute_batch(&format!("DROP INDEX {index};"))?;
        }
        let count: i64 =
            connection.query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                row.get(0)
            })?;
        if count > 0 {
            build_hnsw_index(connection, &table)?;
        }
    }
    Ok(())
}

fn rebuild_vector_scope(
    vector_connection: &Connection,
    store_connection: &Connection,
    owner_id: &str,
    namespace: &str,
    model: &EmbeddingModel,
) -> duckdb::Result<()> {
    let table = vector_scope_table(owner_id, namespace);
    connection_drop_table(vector_connection, &table)?;
    let mut statement = store_connection.prepare(
        "SELECT e.memory_id,e.embedding_json FROM memory_embeddings e JOIN memories m ON m.owner_id=e.owner_id AND m.namespace=e.namespace AND m.memory_id=e.memory_id AND m.revision=e.revision WHERE e.owner_id=? AND e.namespace=? AND e.model_name=? AND e.model_version=? AND e.dimension=? AND m.deleted_at IS NULL AND m.memory_json IS NOT NULL AND (m.expires_at IS NULL OR TRY_CAST(m.expires_at AS TIMESTAMPTZ) > CURRENT_TIMESTAMP)",
    )?;
    let rows = statement.query_map(
        params![
            owner_id,
            namespace,
            model.name,
            model.version,
            model.dimension as i64
        ],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
    )?;
    let mut vectors = Vec::new();
    for row in rows {
        let (memory_id, json) = row?;
        let vector: Vec<f32> = serde_json::from_str(&json).map_err(|error| {
            duckdb::Error::FromSqlConversionFailure(1, duckdb::types::Type::Text, Box::new(error))
        })?;
        if validate_vector(&vector, model.dimension) {
            vectors.push((memory_id, vector));
        }
    }
    drop(statement);
    for (memory_id, vector) in &vectors {
        project_vector(
            vector_connection,
            owner_id,
            namespace,
            memory_id,
            vector,
            model.dimension,
            false,
        )?;
    }
    if !vectors.is_empty() {
        build_hnsw_index(vector_connection, &table)?;
    }
    Ok(())
}

fn connection_drop_table(connection: &Connection, table: &str) -> duckdb::Result<()> {
    connection.execute_batch(&format!("DROP TABLE IF EXISTS {table};"))
}

fn query_hnsw_scope(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    query_vector: &[f32],
    dimension: usize,
) -> Option<HashMap<String, f32>> {
    let table = vector_scope_table(owner_id, namespace);
    let exists = connection
        .query_row(
            "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name=?)",
            params![table],
            |row| row.get::<_, bool>(0),
        )
        .ok()?;
    if !exists {
        return None;
    }
    let literal = vector_literal(query_vector)?;
    let sql = format!(
        "SELECT memory_id,1.0-array_cosine_distance(embedding,{literal}) AS similarity FROM {table} ORDER BY array_cosine_distance(embedding,{literal}) LIMIT {VSS_CANDIDATE_LIMIT}"
    );
    let mut statement = connection.prepare(&sql).ok()?;
    let rows = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, f32>(1)?))
        })
        .ok()?;
    let mut scores = HashMap::new();
    for row in rows {
        let (memory_id, similarity) = row.ok()?;
        if similarity > MIN_SEMANTIC_COSINE_SIMILARITY {
            scores.insert(memory_id, ((similarity + 1.0) * 0.5).clamp(0.0, 1.0));
        }
    }
    let _ = dimension;
    Some(scores)
}

fn exact_vector_scores(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    model: &EmbeddingModel,
    query_vector: &[f32],
) -> duckdb::Result<HashMap<String, f32>> {
    let mut statement = connection.prepare(
        "SELECT e.memory_id,e.embedding_json FROM memory_embeddings e JOIN memories m ON m.owner_id=e.owner_id AND m.namespace=e.namespace AND m.memory_id=e.memory_id AND m.revision=e.revision WHERE e.owner_id=? AND e.namespace=? AND e.model_name=? AND e.model_version=? AND e.dimension=? AND m.deleted_at IS NULL AND m.memory_json IS NOT NULL AND (m.expires_at IS NULL OR TRY_CAST(m.expires_at AS TIMESTAMPTZ) > CURRENT_TIMESTAMP)",
    )?;
    let rows = statement.query_map(
        params![
            owner_id,
            namespace,
            model.name,
            model.version,
            model.dimension as i64
        ],
        |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
    )?;
    let mut scores = HashMap::new();
    for row in rows {
        let (memory_id, json) = row?;
        let Ok(vector) = serde_json::from_str::<Vec<f32>>(&json) else {
            continue;
        };
        if let Some(similarity) = cosine_similarity(query_vector, &vector)
            && similarity > MIN_SEMANTIC_COSINE_SIMILARITY
        {
            scores.insert(memory_id, ((similarity + 1.0) * 0.5).clamp(0.0, 1.0));
        }
    }
    Ok(scores)
}

fn fts_scope_table(owner_id: &str, namespace: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(owner_id.as_bytes());
    hasher.update([0]);
    hasher.update(namespace.as_bytes());
    format!("search_scope_{}", hex::encode(hasher.finalize()))
}

fn rebuild_fts_scope(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
) -> duckdb::Result<()> {
    let table = fts_scope_table(owner_id, namespace);
    let schema = format!("fts_main_{table}");
    connection.execute_batch(&format!("CREATE TABLE IF NOT EXISTS {table} (document_id VARCHAR PRIMARY KEY, title VARCHAR, content VARCHAR, tags VARCHAR);"))?;
    // FTS indexes are derived and DuckDB does not refresh them for ordinary table changes.
    // Calling drop_fts_index for a never-indexed table errors and aborts the transaction.
    let schema_exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM information_schema.schemata WHERE schema_name=?)",
        params![schema.as_str()],
        |row| row.get(0),
    )?;
    if schema_exists {
        connection.execute_batch(&format!("PRAGMA drop_fts_index('{table}');"))?;
    }
    connection.execute(&format!("DELETE FROM {table}"), [])?;
    connection.execute(
        &format!("INSERT INTO {table} SELECT memory_id, COALESCE(title,''), COALESCE(content,''), COALESCE(tags,'') FROM memories WHERE owner_id=? AND namespace=? AND deleted_at IS NULL AND (expires_at IS NULL OR TRY_CAST(expires_at AS TIMESTAMPTZ) > CURRENT_TIMESTAMP)"),
        params![owner_id, namespace],
    )?;
    let create = format!(
        "PRAGMA create_fts_index('{table}', 'document_id', 'title', 'content', 'tags', stemmer='none', stopwords='none', ignore='[^\\p{{L}}\\p{{N}}]+');"
    );
    if let Err(error) = connection.execute_batch(&create) {
        // Best-effort removal prevents stale derived text from being queryable after a failed rebuild.
        let _ = connection.execute_batch(&format!(
            "DROP SCHEMA IF EXISTS {schema} CASCADE; DELETE FROM {table};"
        ));
        return Err(error);
    }
    Ok(())
}

fn query_fts_scores(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    query: &str,
) -> duckdb::Result<HashMap<String, f32>> {
    let table = fts_scope_table(owner_id, namespace);
    let exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM information_schema.tables WHERE table_name=?)",
        params![table],
        |row| row.get(0),
    )?;
    if !exists {
        return Ok(HashMap::new());
    }
    let schema = format!("fts_main_{table}");
    let sql =
        format!("SELECT document_id, {schema}.match_bm25(document_id, ?) AS score FROM {table}");
    let mut statement = connection.prepare(&sql)?;
    let rows = statement.query_map(params![query], |row| {
        Ok((row.get::<_, String>(0)?, row.get::<_, Option<f32>>(1)?))
    })?;
    let mut scores = HashMap::new();
    for row in rows {
        let (document_id, score) = row?;
        if let Some(score) = score {
            scores.insert(document_id, score);
        }
    }
    Ok(scores)
}

fn ensure_catalog_read(auth: &AuthContext) -> Result<(), AppError> {
    if auth.has_scope("memory:read") {
        Ok(())
    } else {
        Err(AppError::Forbidden)
    }
}

fn parse_catalog_timestamp(value: &str) -> Result<DateTime<Utc>, AppError> {
    DateTime::parse_from_rfc3339(value)
        .map(|time| time.with_timezone(&Utc))
        .map_err(|_| AppError::TemporarilyUnavailable)
}

fn parse_catalog_anchor(anchor: &CatalogAnchor) -> Result<(DateTime<Utc>, String), AppError> {
    let time = parse_catalog_timestamp(&anchor.updated_at)
        .map_err(|_| invalid("cursor", "cursor anchor is invalid"))?;
    // Validate UUID syntax without rewriting the exact stored ordering key.
    Uuid::parse_str(&anchor.memory_id)
        .map_err(|_| invalid("cursor", "cursor anchor is invalid"))?;
    Ok((time, anchor.memory_id.clone()))
}

fn read_catalog_candidates(
    connection: &Connection,
    owner_id: &str,
    namespace: &str,
    now: &DateTime<Utc>,
) -> Result<Vec<CatalogCandidate>, AppError> {
    let mut statement = connection.prepare(
        "SELECT m.memory_id, m.namespace, m.memory_json, \
         EXISTS(SELECT 1 FROM replication_conflicts c WHERE c.owner_id=m.owner_id AND c.memory_id=m.memory_id) \
         FROM memories m WHERE m.owner_id=? AND m.namespace=? AND m.deleted_at IS NULL AND m.memory_json IS NOT NULL",
    ).map_err(storage_error)?;
    let rows = statement
        .query_map(params![owner_id, namespace], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, bool>(3)?,
            ))
        })
        .map_err(storage_error)?;
    let mut out = Vec::new();
    for row in rows {
        let (stored_id, stored_namespace, json, conflicted) = row.map_err(storage_error)?;
        let memory: Memory =
            serde_json::from_str(&json).map_err(|_| AppError::TemporarilyUnavailable)?;
        if memory.id != stored_id
            || memory.namespace != stored_namespace
            || stored_namespace != namespace
            || memory.deleted_at.is_some()
        {
            return Err(AppError::TemporarilyUnavailable);
        }
        parse_catalog_timestamp(&memory.created_at)?;
        let updated_at = parse_catalog_timestamp(&memory.updated_at)?;
        let expiry = memory
            .expires_at
            .as_deref()
            .map(parse_catalog_timestamp)
            .transpose()?;
        if expiry.as_ref().is_some_and(|expiry| expiry <= now) {
            continue;
        }
        out.push(CatalogCandidate {
            item: CatalogItem {
                memory,
                has_unresolved_conflict: conflicted,
            },
            updated_at,
        });
    }
    Ok(out)
}

fn ensure_catalog_selected_namespace(auth: &AuthContext, namespace: &str) -> Result<(), AppError> {
    if normalize_namespace(Some(namespace))? != namespace {
        return Err(invalid("namespace", "namespace must be normalized"));
    }
    if !auth.allows_namespace(namespace) {
        return Err(AppError::Forbidden);
    }
    Ok(())
}

fn load_catalog_live_memory(
    tx: &Transaction<'_>,
    owner_id: &str,
    memory_id: &str,
    namespace: &str,
) -> Result<Option<(Memory, Option<String>)>, AppError> {
    let row = tx.query_row(
        "SELECT memory_json,version_event_id FROM memories WHERE owner_id=? AND memory_id=? AND namespace=? AND deleted_at IS NULL AND memory_json IS NOT NULL",
        params![owner_id, memory_id, namespace],
        |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Option<String>>(1)?)),
    ).optional().map_err(storage_error)?;
    let Some((json, version_event_id)) = row else {
        return Ok(None);
    };
    let json = json.ok_or(AppError::TemporarilyUnavailable)?;
    let memory = serde_json::from_str(&json).map_err(|_| AppError::TemporarilyUnavailable)?;
    Ok(Some((memory, version_event_id)))
}

fn storage_error<E>(_error: E) -> AppError {
    AppError::TemporarilyUnavailable
}

fn next_sequence(tx: &Transaction<'_>) -> duckdb::Result<i64> {
    let current: i64 = tx.query_row(
        "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
        [],
        |row| row.get(0),
    )?;
    let next = current.checked_add(1).ok_or_else(|| {
        duckdb::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(
            "replica sequence overflow",
        )))
    })?;
    tx.execute(
        "UPDATE service_meta SET value=? WHERE key='local_sequence'",
        params![next.to_string()],
    )?;
    Ok(next)
}

fn append_event(tx: &Transaction<'_>, event: &MutationEvent) -> duckdb::Result<()> {
    tx.execute(
        "INSERT INTO mutation_log(event_id,origin_replica_id,origin_seq,owner_id,client_id,memory_id,event_json,namespace,operation,base_event_id,payload_json,idempotency_json,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        params![
            event.event_id, event.origin_replica_id, event.origin_seq, event.owner_id, event.client_id,
            event.memory_id, serde_json::to_string(event).unwrap_or_default(), event.namespace,
            serde_json::to_string(&event.operation).unwrap_or_default(), event.base_event_id,
            serde_json::to_string(&event.payload).unwrap_or_default(),
            event.idempotency.as_ref().and_then(|i| serde_json::to_string(i).ok()), event.created_at,
        ],
    )?;
    Ok(())
}

fn write_current_version(tx: &Transaction<'_>, event: &MutationEvent) -> duckdb::Result<()> {
    let event_json = serde_json::to_string(event).unwrap_or_default();
    match &event.payload {
        MutationPayload::Record(memory) => {
            let memory_json = serde_json::to_string(memory).unwrap_or_default();
            tx.execute(
                "INSERT INTO memories(owner_id,memory_id,namespace,memory_json,content,title,tags,expires_at,deleted_at,revision,version_event_id,current_version_event_json) VALUES (?,?,?,?,?,?,?, ?,NULL,?,?,?) ON CONFLICT(owner_id,memory_id) DO UPDATE SET namespace=excluded.namespace,memory_json=excluded.memory_json,content=excluded.content,title=excluded.title,tags=excluded.tags,expires_at=excluded.expires_at,deleted_at=NULL,revision=excluded.revision,version_event_id=excluded.version_event_id,current_version_event_json=excluded.current_version_event_json",
                params![event.owner_id, memory.id, memory.namespace, memory_json, memory.content, memory.title, memory.tags.join(" "), memory.expires_at, memory.revision, event.event_id, event_json],
            )?;
        }
        MutationPayload::Tombstone(tombstone) => {
            tx.execute(
                "INSERT INTO memories(owner_id,memory_id,namespace,memory_json,content,title,tags,expires_at,deleted_at,revision,version_event_id,current_version_event_json) VALUES (?,?,?,NULL,NULL,NULL,NULL,NULL,?,?,?,?) ON CONFLICT(owner_id,memory_id) DO UPDATE SET namespace=excluded.namespace,memory_json=NULL,content=NULL,title=NULL,tags=NULL,expires_at=NULL,deleted_at=excluded.deleted_at,revision=excluded.revision,version_event_id=excluded.version_event_id,current_version_event_json=excluded.current_version_event_json",
                params![event.owner_id, tombstone.memory_id, tombstone.namespace, tombstone.deleted_at, tombstone.revision, event.event_id, event_json],
            )?;
        }
    }
    Ok(())
}

fn load_live_memory(
    tx: &Transaction<'_>,
    owner_id: &str,
    memory_id: &str,
    namespace: &str,
) -> duckdb::Result<Option<(Memory, Option<String>)>> {
    let row = tx.query_row(
        "SELECT memory_json,version_event_id FROM memories WHERE owner_id=? AND memory_id=? AND namespace=? AND deleted_at IS NULL",
        params![owner_id, memory_id, namespace],
        |row| Ok((row.get::<_, Option<String>>(0)?, row.get::<_, Option<String>>(1)?)),
    ).optional()?;
    row.and_then(|(json, version)| {
        json.map(|json| {
            serde_json::from_str::<Memory>(&json)
                .map(|memory| (memory, version))
                .map_err(|error| {
                    duckdb::Error::FromSqlConversionFailure(
                        0,
                        duckdb::types::Type::Text,
                        Box::new(error),
                    )
                })
        })
    })
    .transpose()
}

fn ensure_not_conflicted(
    tx: &Transaction<'_>,
    owner_id: &str,
    memory_id: &str,
) -> Result<(), AppError> {
    let conflict = tx
        .query_row(
            "SELECT 1 FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
            params![owner_id, memory_id],
            |_| Ok(()),
        )
        .optional()
        .map_err(storage_error)?
        .is_some();
    if conflict {
        return Err(AppError::ReplicationConflict);
    }
    Ok(())
}

fn is_expired(value: Option<&str>) -> bool {
    value
        .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
        .is_some_and(|timestamp| timestamp.with_timezone(&Utc) <= Utc::now())
}

fn resolve_payloads_equivalent(a: &MutationPayload, b: &MutationPayload) -> bool {
    match (a, b) {
        (MutationPayload::Record(left), MutationPayload::Record(right)) => {
            let mut left = left.clone();
            let mut right = right.clone();
            for record in [&mut left, &mut right] {
                record.revision = 0;
                record.updated_at = String::new();
                record.deleted_at = None;
                record.version_event_id = None;
            }
            left == right
        }
        (MutationPayload::Tombstone(left), MutationPayload::Tombstone(right)) => {
            left.memory_id == right.memory_id && left.namespace == right.namespace
        }
        _ => false,
    }
}

fn load_current_version_event(
    tx: &Transaction<'_>,
    version_event_id: Option<&str>,
) -> duckdb::Result<Option<MutationEvent>> {
    let Some(version_event_id) = version_event_id else {
        return Ok(None);
    };
    let Some(json) = tx
        .query_row(
            "SELECT current_version_event_json FROM memories WHERE version_event_id=?",
            params![version_event_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?
    else {
        return Ok(None);
    };
    serde_json::from_str(&json).map(Some).map_err(|error| {
        duckdb::Error::FromSqlConversionFailure(0, duckdb::types::Type::Text, Box::new(error))
    })
}

fn conflict_audit_shares_branch_set(
    tx: &Transaction<'_>,
    owner_id: &str,
    memory_id: &str,
    first: &str,
    second: &str,
) -> duckdb::Result<bool> {
    // Branch event IDs are unique per conflict generation, so any audited set
    // containing both IDs proves the two resolutions chose branches of the same
    // conflict. Searching all rows avoids depending on audited timestamps,
    // which for replicated resolutions carry the origin replica's clock.
    let mut statement = tx.prepare(
        "SELECT branch_event_ids_json FROM conflict_audit WHERE owner_id=? AND memory_id=? AND action IN ('resolve','replicated_resolve','concurrent_resolve')",
    )?;
    let rows = statement.query_map(params![owner_id, memory_id], |row| row.get::<_, String>(0))?;
    for row in rows {
        let ids: Vec<String> = serde_json::from_str(&row?).unwrap_or_default();
        if ids.iter().any(|id| id == first) && ids.iter().any(|id| id == second) {
            return Ok(true);
        }
    }
    Ok(false)
}

fn apply_event(tx: &Transaction<'_>, event: &MutationEvent) -> duckdb::Result<()> {
    let current = tx
        .query_row(
            "SELECT version_event_id,deleted_at FROM memories WHERE owner_id=? AND memory_id=?",
            params![event.owner_id, event.memory_id],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, Option<String>>(1)?,
                ))
            },
        )
        .optional()?;
    let already_current = current.as_ref().and_then(|(version, _)| version.as_deref())
        == Some(event.event_id.as_str());
    if already_current {
        return Ok(());
    }
    if matches!(&event.operation, MutationOperation::Delete)
        && matches!(&event.payload, MutationPayload::Tombstone(_))
        && event.base_event_id.is_some()
        && let Some((Some(current_event_id), Some(_))) = current.as_ref()
        && let Some(current_json) = tx
            .query_row(
                "SELECT current_version_event_json FROM memories WHERE version_event_id=?",
                params![current_event_id],
                |row| row.get::<_, String>(0),
            )
            .optional()?
    {
        let current_event: MutationEvent =
            serde_json::from_str(&current_json).map_err(|error| {
                duckdb::Error::FromSqlConversionFailure(
                    0,
                    duckdb::types::Type::Text,
                    Box::new(error),
                )
            })?;
        if matches!(&current_event.operation, MutationOperation::Delete)
            && current_event.base_event_id == event.base_event_id
        {
            return Ok(());
        }
    }
    let conflict_exists = tx
        .query_row(
            "SELECT branches_json FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
            params![event.owner_id, event.memory_id],
            |row| row.get::<_, String>(0),
        )
        .optional()?;
    let current_version = current.as_ref().and_then(|(version, _)| version.clone());
    if matches!(&event.operation, MutationOperation::Resolve) {
        let selected_id = event.base_event_id.as_deref().ok_or_else(|| {
            duckdb::Error::ToSqlConversionFailure(Box::new(std::io::Error::other(
                "resolution must identify a chosen branch",
            )))
        })?;
        // Case 1: an open replication conflict exists; the chosen branch must be one of its
        // retained branches.
        if let Some(conflict_json) = &conflict_exists {
            let branches: Vec<MutationEvent> =
                serde_json::from_str(conflict_json).map_err(|error| {
                    duckdb::Error::FromSqlConversionFailure(
                        0,
                        duckdb::types::Type::Text,
                        Box::new(error),
                    )
                })?;
            if !branches.iter().any(|branch| branch.event_id == selected_id)
                && !(branches.is_empty() && current_version.as_deref() == Some(selected_id))
            {
                return Err(duckdb::Error::ToSqlConversionFailure(Box::new(
                    std::io::Error::other("resolution branch is not present"),
                )));
            }
            match &event.payload {
                MutationPayload::Record(memory)
                    if memory.id == event.memory_id && memory.namespace == event.namespace =>
                {
                    write_current_version(tx, event)?
                }
                MutationPayload::Tombstone(tombstone)
                    if tombstone.memory_id == event.memory_id
                        && tombstone.namespace == event.namespace =>
                {
                    write_current_version(tx, event)?;
                }
                _ => {
                    return Err(duckdb::Error::ToSqlConversionFailure(Box::new(
                        std::io::Error::other("resolution payload does not match record identity"),
                    )));
                }
            }
            let branch_ids: Vec<&str> = branches
                .iter()
                .map(|branch| branch.event_id.as_str())
                .collect();
            tx.execute(
                "INSERT INTO conflict_audit(audit_id,owner_id,memory_id,action,branch_event_ids_json,actor_id,created_at) VALUES (?,?,?,?,?,?,?)",
                params![Uuid::now_v7().to_string(),event.owner_id,event.memory_id,"replicated_resolve",serde_json::to_string(&branch_ids).unwrap_or_default(),event.client_id,event.created_at],
            )?;
            tx.execute(
                "DELETE FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
                params![event.owner_id, event.memory_id],
            )?;
            return Ok(());
        }
        // Case 2: no open conflict, but the current version is itself a Resolve.
        let current_event = load_current_version_event(tx, current_version.as_deref())?;
        if let Some(current_event) =
            current_event.filter(|current| matches!(current.operation, MutationOperation::Resolve))
        {
            // Case 2a: convergent duplicate of the resolution already applied.
            if current_event.base_event_id.as_deref() == Some(selected_id)
                && resolve_payloads_equivalent(&current_event.payload, &event.payload)
            {
                return Ok(());
            }
            // Case 2b: both resolutions chose branches from the same audited conflict.
            if let Some(local_base) = current_event.base_event_id.as_deref()
                && local_base != selected_id
                && conflict_audit_shares_branch_set(
                    tx,
                    &event.owner_id,
                    &event.memory_id,
                    local_base,
                    selected_id,
                )?
            {
                let branches = vec![current_event.clone(), event.clone()];
                tx.execute(
                    "INSERT INTO replication_conflicts(owner_id,memory_id,namespace,branches_json,created_at) VALUES (?,?,?,?,?)",
                    params![event.owner_id, event.memory_id, event.namespace, serde_json::to_string(&branches).unwrap_or_default(), now_rfc3339()],
                )?;
                let branch_ids: Vec<&str> = branches
                    .iter()
                    .map(|branch| branch.event_id.as_str())
                    .collect();
                tx.execute(
                    "INSERT INTO conflict_audit(audit_id,owner_id,memory_id,action,branch_event_ids_json,actor_id,created_at) VALUES (?,?,?,?,?,?,?)",
                    params![Uuid::now_v7().to_string(),event.owner_id,event.memory_id,"concurrent_resolve",serde_json::to_string(&branch_ids).unwrap_or_default(),event.client_id,event.created_at],
                )?;
                return Ok(());
            }
            // Case 2c: a Resolve over a different, unaudited base is an unknown branch.
            return Err(duckdb::Error::ToSqlConversionFailure(Box::new(
                std::io::Error::other("resolution branch is not present"),
            )));
        }
        // Case 3: no open conflict and the current version is not a Resolve; preserve the
        // existing fallback that only accepts a resolution of the current version itself.
        let selected_is_known = current_version.as_deref() == Some(selected_id);
        if !selected_is_known {
            return Err(duckdb::Error::ToSqlConversionFailure(Box::new(
                std::io::Error::other("resolution branch is not present"),
            )));
        }
        match &event.payload {
            MutationPayload::Record(memory)
                if memory.id == event.memory_id && memory.namespace == event.namespace =>
            {
                write_current_version(tx, event)?
            }
            MutationPayload::Tombstone(tombstone)
                if tombstone.memory_id == event.memory_id
                    && tombstone.namespace == event.namespace =>
            {
                write_current_version(tx, event)?;
            }
            _ => {
                return Err(duckdb::Error::ToSqlConversionFailure(Box::new(
                    std::io::Error::other("resolution payload does not match record identity"),
                )));
            }
        }
        let branch_ids: Vec<&str> = Vec::new();
        tx.execute(
            "INSERT INTO conflict_audit(audit_id,owner_id,memory_id,action,branch_event_ids_json,actor_id,created_at) VALUES (?,?,?,?,?,?,?)",
            params![Uuid::now_v7().to_string(),event.owner_id,event.memory_id,"replicated_resolve",serde_json::to_string(&branch_ids).unwrap_or_default(),event.client_id,event.created_at],
        )?;
        tx.execute(
            "DELETE FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
            params![event.owner_id, event.memory_id],
        )?;
        return Ok(());
    }
    let causally_applies = match (&current, &event.base_event_id) {
        (None, None) => true,
        (Some((Some(version), deleted)), Some(base)) => {
            version == base
                && (deleted.is_none() || matches!(event.payload, MutationPayload::Tombstone(_)))
        }
        (Some((None, _)), None) => true,
        _ => false,
    };
    if causally_applies && conflict_exists.is_none() {
        match &event.payload {
            MutationPayload::Record(_) => write_current_version(tx, event)?,
            MutationPayload::Tombstone(_) => write_current_version(tx, event)?,
        }
    } else {
        let mut branches: Vec<MutationEvent> = match conflict_exists {
            Some(json) => serde_json::from_str(&json).unwrap_or_default(),
            None => Vec::new(),
        };
        if !branches
            .iter()
            .any(|branch| branch.event_id == event.event_id)
        {
            branches.push(event.clone());
        }
        if let Some((owner_id, memory_id, namespace, created_at)) = tx.query_row(
            "SELECT owner_id,memory_id,namespace,created_at FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
            params![event.owner_id, event.memory_id], |row| Ok((row.get::<_,String>(0)?,row.get::<_,String>(1)?,row.get::<_,String>(2)?,row.get::<_,String>(3)?)),
        ).optional()? {
            tx.execute("UPDATE replication_conflicts SET branches_json=? WHERE owner_id=? AND memory_id=?", params![serde_json::to_string(&branches).unwrap_or_default(), owner_id, memory_id])?;
            let _ = (namespace, created_at);
        } else {
            let namespace = event.namespace.clone();
            if let Some(version) = current_version {
                let existing_branch = tx.query_row("SELECT current_version_event_json FROM memories WHERE version_event_id=?", params![version], |row| row.get::<_,String>(0)).optional()?;
                if let Some(json) = existing_branch
                    && let Ok(branch) = serde_json::from_str::<MutationEvent>(&json)
                {
                    branches.insert(0, branch);
                }
            }
            tx.execute("INSERT INTO replication_conflicts(owner_id,memory_id,namespace,branches_json,created_at) VALUES (?,?,?,?,?)", params![event.owner_id, event.memory_id, namespace, serde_json::to_string(&branches).unwrap_or_default(), now_rfc3339()])?;
        }
    }
    Ok(())
}

fn load_save_ledger_replay(
    tx: &Transaction<'_>,
    owner_id: &str,
    client_id: &str,
    request_id: Option<&str>,
    fingerprint: &str,
) -> Result<Option<Memory>, AppError> {
    let Some(request_id) = request_id else {
        return Ok(None);
    };

    let entry = tx
        .query_row(
            "SELECT request_fingerprint, result_json FROM idempotency_ledger WHERE owner_id=? AND client_id=? AND client_request_id=?",
            params![owner_id, client_id, request_id],
            |row| Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()
        .map_err(storage_error)?;
    let Some((stored_fingerprint, result_json)) = entry else {
        return Ok(None);
    };
    if stored_fingerprint != fingerprint {
        return Err(AppError::IdempotencyConflict);
    }
    let saved = serde_json::from_str(&result_json).map_err(|_| AppError::TemporarilyUnavailable)?;
    Ok(Some(saved))
}

fn count_owner_non_tombstoned_memories(
    tx: &Transaction<'_>,
    owner_id: &str,
) -> Result<i64, AppError> {
    tx.query_row(
        "SELECT COUNT(*) FROM memories WHERE owner_id=? AND deleted_at IS NULL",
        params![owner_id],
        |row| row.get(0),
    )
    .map_err(storage_error)
}

fn load_transfer_source(
    tx: &Transaction<'_>,
    owner_id: &str,
    memory_id: &str,
    source_namespace: &str,
    expected_revision: i64,
    now: DateTime<Utc>,
) -> Result<(Memory, Option<String>), AppError> {
    let row = tx
        .query_row(
            "SELECT memory_json, revision, deleted_at, version_event_id FROM memories WHERE owner_id=? AND memory_id=? AND namespace=?",
            params![owner_id, memory_id, source_namespace],
            |row| {
                Ok((
                    row.get::<_, Option<String>>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            },
        )
        .optional()
        .map_err(storage_error)?;
    let Some((memory_json, persisted_revision, deleted_at, base_event_id)) = row else {
        return Err(AppError::NotFound);
    };
    if deleted_at.is_some() {
        return Err(AppError::NotFound);
    }

    let memory_json = memory_json.ok_or(AppError::TemporarilyUnavailable)?;
    let memory: Memory =
        serde_json::from_str(&memory_json).map_err(|_| AppError::TemporarilyUnavailable)?;
    let canonical_id = Uuid::parse_str(&memory.id)
        .map(|id| id.to_string())
        .map_err(|_| AppError::TemporarilyUnavailable)?;
    if canonical_id != memory.id || memory.id != memory_id || memory.namespace != source_namespace {
        return Err(AppError::TemporarilyUnavailable);
    }
    if memory.deleted_at.is_some() {
        return Err(AppError::NotFound);
    }

    parse_catalog_timestamp(&memory.created_at)?;
    parse_catalog_timestamp(&memory.updated_at)?;
    if let Some(expires_at) = memory.expires_at.as_deref()
        && parse_catalog_timestamp(expires_at)? <= now
    {
        return Err(AppError::NotFound);
    }

    if memory.revision <= 0 || persisted_revision <= 0 || memory.revision != persisted_revision {
        return Err(AppError::TemporarilyUnavailable);
    }
    ensure_not_conflicted(tx, owner_id, memory_id)?;
    if memory.revision != expected_revision {
        return Err(AppError::RevisionConflict {
            current_revision: memory.revision,
        });
    }
    Ok((memory, base_event_id))
}

#[cfg(test)]
#[derive(Clone, Default)]
struct ReviewTransferPrecommitState {
    armed: bool,
    observed: Option<(i64, i64, i64, i64, i64)>,
}
#[cfg(test)]
std::thread_local! {
    static REVIEW_TRANSFER_PRECOMMIT_STATE: std::cell::RefCell<ReviewTransferPrecommitState> = const {
        std::cell::RefCell::new(ReviewTransferPrecommitState { armed: false, observed: None })
    };
}
#[cfg(test)]
struct ReviewTransferPrecommitGuard(ReviewTransferPrecommitState);
#[cfg(test)]
impl ReviewTransferPrecommitGuard {
    fn arm() -> Self {
        Self(REVIEW_TRANSFER_PRECOMMIT_STATE.with(|state| {
            std::mem::replace(
                &mut *state.borrow_mut(),
                ReviewTransferPrecommitState {
                    armed: true,
                    observed: None,
                },
            )
        }))
    }
    fn observed(&self) -> Option<(i64, i64, i64, i64, i64)> {
        REVIEW_TRANSFER_PRECOMMIT_STATE.with(|state| state.borrow().observed)
    }
}
#[cfg(test)]
impl Drop for ReviewTransferPrecommitGuard {
    fn drop(&mut self) {
        REVIEW_TRANSFER_PRECOMMIT_STATE
            .with(|state| *state.borrow_mut() = std::mem::take(&mut self.0));
    }
}
#[cfg(test)]
fn review_transfer_before_commit(tx: &Transaction<'_>, owner: &str) -> Result<(), AppError> {
    if !REVIEW_TRANSFER_PRECOMMIT_STATE.with(|state| state.borrow().armed) {
        return Ok(());
    }
    let rows = tx
        .query_row(
            "SELECT COUNT(*) FROM memories WHERE owner_id=?",
            params![owner],
            |r| r.get(0),
        )
        .map_err(storage_error)?;
    let tombstones = tx
        .query_row(
            "SELECT COUNT(*) FROM memories WHERE owner_id=? AND deleted_at IS NOT NULL",
            params![owner],
            |r| r.get(0),
        )
        .map_err(storage_error)?;
    let ledger = tx
        .query_row(
            "SELECT COUNT(*) FROM idempotency_ledger WHERE owner_id=?",
            params![owner],
            |r| r.get(0),
        )
        .map_err(storage_error)?;
    let events = tx
        .query_row(
            "SELECT COUNT(*) FROM mutation_log WHERE owner_id=?",
            params![owner],
            |r| r.get(0),
        )
        .map_err(storage_error)?;
    let sequence = tx
        .query_row(
            "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
            [],
            |r| r.get(0),
        )
        .map_err(storage_error)?;
    REVIEW_TRANSFER_PRECOMMIT_STATE.with(|state| {
        state.borrow_mut().observed = Some((rows, tombstones, ledger, events, sequence))
    });
    Err(AppError::TemporarilyUnavailable)
}

impl Store {
    pub(crate) fn transfer(
        &self,
        auth: &AuthContext,
        request: crate::domain::NormalizedTransferInput,
    ) -> Result<crate::domain::TransferOutput, AppError> {
        // Re-run all normalization and authorization at the persistence boundary. This
        // catches forged IDs, namespaces, revisions, request IDs, confirmations and hashes.
        let checked = crate::memory_service::prepare_transfer(
            auth,
            crate::domain::TransferInput {
                memory_id: request.source_memory_id.clone(),
                source_namespace: request.source_namespace.clone(),
                destination_namespace: request.destination_namespace.clone(),
                expected_revision: request.expected_revision,
                operation: request.operation,
                client_request_id: request.client_request_id.clone(),
                confirm_move: request.confirm_move,
            },
        )?;
        if checked.source_memory_id != request.source_memory_id
            || checked.source_namespace != request.source_namespace
            || checked.destination_namespace != request.destination_namespace
            || checked.expected_revision != request.expected_revision
            || checked.operation != request.operation
            || checked.client_request_id != request.client_request_id
            || checked.confirm_move != request.confirm_move
            || checked.request_fingerprint != request.request_fingerprint
        {
            return Err(invalid(
                "transfer",
                "normalized transfer does not match the authorized request",
            ));
        }

        let mut connection = self.lock()?;
        let tx = connection.transaction().map_err(storage_error)?;

        // The ledger is deliberately the first record-level read in this transaction.
        if let Some(historical_memory) = load_save_ledger_replay(
            &tx,
            &auth.owner_id,
            &auth.client_id,
            Some(&request.client_request_id),
            &request.request_fingerprint,
        )? {
            let receipt =
                crate::memory_service::transfer_result(&request, historical_memory, true)?;
            tx.commit().map_err(storage_error)?;
            return Ok(receipt);
        }

        let (source, source_base_event_id) = load_transfer_source(
            &tx,
            &auth.owner_id,
            &request.source_memory_id,
            &request.source_namespace,
            request.expected_revision,
            Utc::now(),
        )?;
        let source_next_revision = if request.operation == crate::domain::TransferOperation::Move {
            // A Delete must carry its actual current base event, never an unconditional branch.
            let base = source_base_event_id
                .as_deref()
                .ok_or(AppError::TemporarilyUnavailable)?;
            Uuid::parse_str(base).map_err(|_| AppError::TemporarilyUnavailable)?;
            Some(
                source
                    .revision
                    .checked_add(1)
                    .ok_or(AppError::TemporarilyUnavailable)?,
            )
        } else {
            None
        };

        if request.operation == crate::domain::TransferOperation::Copy
            && count_owner_non_tombstoned_memories(&tx, &auth.owner_id)? >= self.quota_per_owner
        {
            self.operational_metrics
                .owner_quota_rejections
                .fetch_add(1, Ordering::Relaxed);
            return Err(AppError::QuotaExceeded);
        }

        // UUIDv7 is the only identity copied into the destination; never reuse a
        // current or tombstoned identity if an extraordinarily unlikely collision occurs.
        let mut destination_id = None;
        for _ in 0..8 {
            let candidate = Uuid::now_v7().to_string();
            if candidate == source.id {
                continue;
            }
            let exists: bool = tx
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM memories WHERE memory_id=?)",
                    params![candidate],
                    |row| row.get(0),
                )
                .map_err(storage_error)?;
            if !exists {
                destination_id = Some(candidate);
                break;
            }
        }
        let destination_id = destination_id.ok_or(AppError::TemporarilyUnavailable)?;

        let created_at = now_rfc3339();
        let destination = Memory {
            id: destination_id,
            namespace: request.destination_namespace.clone(),
            content: source.content.clone(),
            title: source.title.clone(),
            kind: source.kind,
            tags: source.tags.clone(),
            confidence: source.confidence,
            importance: source.importance,
            provenance: source.provenance,
            source_client: auth.client_id.clone(),
            created_at: created_at.clone(),
            updated_at: created_at.clone(),
            expires_at: source.expires_at.clone(),
            revision: 1,
            deleted_at: None,
            version_event_id: None,
        };
        // The ledger must remain the ordinary, backward-compatible Memory JSON.
        let destination_json =
            serde_json::to_string(&destination).map_err(|_| AppError::TemporarilyUnavailable)?;

        let destination_event_id = Uuid::now_v7().to_string();
        let destination_sequence = next_sequence(&tx).map_err(storage_error)?;
        let idempotency = IdempotencyEntry {
            client_id: auth.client_id.clone(),
            client_request_id: request.client_request_id.clone(),
            request_fingerprint: request.request_fingerprint.clone(),
            result_json: destination_json.clone(),
        };
        let destination_event = MutationEvent {
            event_id: destination_event_id.clone(),
            origin_replica_id: self.replica_id().to_owned(),
            origin_seq: destination_sequence,
            owner_id: auth.owner_id.clone(),
            client_id: auth.client_id.clone(),
            memory_id: destination.id.clone(),
            namespace: destination.namespace.clone(),
            operation: MutationOperation::Save,
            base_event_id: None,
            payload: MutationPayload::Record(destination.clone()),
            created_at: created_at.clone(),
            idempotency: Some(idempotency),
        };
        // Existing event writers have legacy infallible serialization. Preflight each
        // new transfer event so serialization failures occur before canonical writes.
        serde_json::to_string(&destination_event).map_err(|_| AppError::TemporarilyUnavailable)?;
        serde_json::to_string(&destination_event.operation)
            .map_err(|_| AppError::TemporarilyUnavailable)?;
        serde_json::to_string(&destination_event.payload)
            .map_err(|_| AppError::TemporarilyUnavailable)?;
        serde_json::to_string(&destination_event.idempotency)
            .map_err(|_| AppError::TemporarilyUnavailable)?;

        let source_deleted_at = if let Some(next_revision) = source_next_revision {
            let deleted_at = now_rfc3339();
            let source_event_id = Uuid::now_v7().to_string();
            let source_sequence = next_sequence(&tx).map_err(storage_error)?;
            let tombstone = Tombstone {
                memory_id: source.id.clone(),
                namespace: request.source_namespace.clone(),
                revision: next_revision,
                deleted_at: deleted_at.clone(),
                version_event_id: source_event_id.clone(),
            };
            let source_event = MutationEvent {
                event_id: source_event_id,
                origin_replica_id: self.replica_id().to_owned(),
                origin_seq: source_sequence,
                owner_id: auth.owner_id.clone(),
                client_id: auth.client_id.clone(),
                memory_id: source.id.clone(),
                namespace: request.source_namespace.clone(),
                operation: MutationOperation::Delete,
                base_event_id: source_base_event_id,
                payload: MutationPayload::Tombstone(tombstone),
                created_at: deleted_at.clone(),
                idempotency: None,
            };
            serde_json::to_string(&source_event).map_err(|_| AppError::TemporarilyUnavailable)?;
            serde_json::to_string(&source_event.operation)
                .map_err(|_| AppError::TemporarilyUnavailable)?;
            serde_json::to_string(&source_event.payload)
                .map_err(|_| AppError::TemporarilyUnavailable)?;

            write_current_version(&tx, &destination_event).map_err(storage_error)?;
            append_event(&tx, &destination_event).map_err(storage_error)?;
            tx.execute(
                "INSERT INTO idempotency_ledger(owner_id,client_id,client_request_id,request_fingerprint,result_json,event_id) VALUES (?,?,?,?,?,?)",
                params![
                    auth.owner_id,
                    auth.client_id,
                    request.client_request_id,
                    request.request_fingerprint,
                    destination_json,
                    destination_event_id,
                ],
            )
            .map_err(storage_error)?;
            write_current_version(&tx, &source_event).map_err(storage_error)?;
            append_event(&tx, &source_event).map_err(storage_error)?;
            Some(deleted_at)
        } else {
            write_current_version(&tx, &destination_event).map_err(storage_error)?;
            append_event(&tx, &destination_event).map_err(storage_error)?;
            tx.execute(
                "INSERT INTO idempotency_ledger(owner_id,client_id,client_request_id,request_fingerprint,result_json,event_id) VALUES (?,?,?,?,?,?)",
                params![
                    auth.owner_id,
                    auth.client_id,
                    request.client_request_id,
                    request.request_fingerprint,
                    destination_json,
                    destination_event_id,
                ],
            )
            .map_err(storage_error)?;
            None
        };

        // Prepare and validate the public historical receipt before commit, so no
        // post-commit validation can turn a successful canonical write into a false error.
        let receipt = crate::memory_service::transfer_result(&request, destination.clone(), false)?;
        #[cfg(test)]
        review_transfer_before_commit(&tx, &auth.owner_id)?;
        tx.commit().map_err(storage_error)?;

        // Projection helpers are intentionally non-returning: canonical success remains
        // success even if a derived FTS or vector projection degrades.
        self.refresh_fts_scope(
            &mut connection,
            &auth.owner_id,
            &request.destination_namespace,
        );
        if request.source_namespace != request.destination_namespace {
            self.refresh_fts_scope(&mut connection, &auth.owner_id, &request.source_namespace);
        }
        self.sync_record_embedding(&connection, &auth.owner_id, &destination);
        if source_deleted_at.is_some() {
            self.remove_record_embedding(
                &connection,
                &auth.owner_id,
                &request.source_namespace,
                &request.source_memory_id,
            );
        }
        Ok(receipt)
    }
}

#[cfg(test)]
impl Store {
    pub(crate) fn transfer_test_snapshot(
        &self,
        owner: &str,
    ) -> Result<(i64, i64, i64, i64, i64), AppError> {
        let connection = self.lock()?;
        let rows = connection
            .query_row(
                "SELECT COUNT(*) FROM memories WHERE owner_id=?",
                params![owner],
                |row| row.get(0),
            )
            .map_err(storage_error)?;
        let tombstones = connection
            .query_row(
                "SELECT COUNT(*) FROM memories WHERE owner_id=? AND deleted_at IS NOT NULL",
                params![owner],
                |row| row.get(0),
            )
            .map_err(storage_error)?;
        let ledger = connection
            .query_row(
                "SELECT COUNT(*) FROM idempotency_ledger WHERE owner_id=?",
                params![owner],
                |row| row.get(0),
            )
            .map_err(storage_error)?;
        let events = connection
            .query_row(
                "SELECT COUNT(*) FROM mutation_log WHERE owner_id=?",
                params![owner],
                |row| row.get(0),
            )
            .map_err(storage_error)?;
        let sequence = connection
            .query_row(
                "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
                [],
                |row| row.get(0),
            )
            .map_err(storage_error)?;
        Ok((rows, tombstones, ledger, events, sequence))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::Provenance;
    use std::collections::HashSet;
    use tempfile::tempdir;

    struct SearchModeChannelsTestProvider {
        model: EmbeddingModel,
        query_vector: [f32; 2],
        stored_vector: [f32; 2],
        calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
        fail: std::sync::Arc<std::sync::atomic::AtomicBool>,
    }

    impl SearchModeChannelsTestProvider {
        fn new(query_vector: [f32; 2], stored_vector: [f32; 2]) -> std::sync::Arc<Self> {
            std::sync::Arc::new(Self {
                model: EmbeddingModel {
                    name: "search_mode_channels_test".into(),
                    version: "1".into(),
                    dimension: 2,
                },
                query_vector,
                stored_vector,
                calls: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                fail: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
            })
        }
    }

    impl EmbeddingProvider for SearchModeChannelsTestProvider {
        fn model(&self) -> EmbeddingModel {
            self.model.clone()
        }

        fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            if self.fail.load(Ordering::Relaxed) {
                return Err("synthetic provider failure".into());
            }
            let vector = if text.contains('\n') {
                self.stored_vector
            } else {
                self.query_vector
            };
            Ok(vector.to_vec())
        }
    }

    fn search_mode_channels_save(store: &Store, auth: &AuthContext, memory: Memory) -> Memory {
        store
            .save_record(auth, memory, None, "search-mode-channels-test")
            .expect("save synthetic search-mode memory")
            .0
    }

    #[test]
    fn search_mode_channels_lexical_skips_embedding_and_hybrid_keeps_weighted_mix() {
        let directory = tempfile::tempdir().expect("temporary DuckDB directory");
        let store = catalog_store_open(&directory);
        let auth = catalog_store_auth(
            "search_mode_channels_mix_owner",
            "search_mode_channels_mix_client",
            &["shared"],
        );
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [1.0, 0.0]);
        let memory = search_mode_channels_save(&store, &auth, record("needle"));
        store
            .configure_embeddings(provider.clone())
            .expect("configure deterministic provider");
        provider.calls.store(0, Ordering::Relaxed);
        store.fts_available.store(false, Ordering::Relaxed);
        let ignored_legacy_vector = [0.0_f32];

        let lexical = store
            .search_records_mode(
                SearchRequest {
                    auth: &auth,
                    namespace: "shared",
                    query: "needle",
                    kinds: None,
                    tags_any: None,
                    query_embedding: Some(&ignored_legacy_vector),
                    page: SearchPage {
                        offset: 0,
                        limit: 10,
                    },
                },
                SearchMode::Lexical,
            )
            .expect("lexical search");
        assert_eq!(provider.calls.load(Ordering::Relaxed), 0);
        assert_eq!(lexical.search_mode, SearchMode::Lexical);
        assert_eq!(lexical.results.len(), 1);
        assert_eq!(lexical.results[0].memory.id, memory.id);
        assert!((lexical.results[0].relevance - 0.86).abs() < 0.0001);

        let hybrid = store
            .search_records_mode(
                SearchRequest {
                    auth: &auth,
                    namespace: "shared",
                    query: "needle",
                    kinds: None,
                    tags_any: None,
                    query_embedding: Some(&ignored_legacy_vector),
                    page: SearchPage {
                        offset: 0,
                        limit: 10,
                    },
                },
                SearchMode::Hybrid,
            )
            .expect("hybrid search");
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
        assert_eq!(hybrid.search_mode, SearchMode::Hybrid);
        assert!((hybrid.results[0].relevance - (0.86 * 0.35 + 1.0 * 0.65)).abs() < 0.0001);
    }

    #[test]
    fn search_mode_channels_failure_degrades_but_valid_empty_semantics_do_not() {
        let directory = tempfile::tempdir().expect("temporary DuckDB directory");
        let store = catalog_store_open(&directory);
        let auth = catalog_store_auth(
            "search_mode_channels_failure_owner",
            "search_mode_channels_failure_client",
            &["shared"],
        );
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [0.0, 1.0]);
        search_mode_channels_save(&store, &auth, record("needle"));
        store
            .configure_embeddings(provider.clone())
            .expect("configure deterministic provider");
        provider.calls.store(0, Ordering::Relaxed);
        store.fts_available.store(false, Ordering::Relaxed);
        provider.fail.store(true, Ordering::Relaxed);

        let degraded = store
            .search_records_mode(
                SearchRequest {
                    auth: &auth,
                    namespace: "shared",
                    query: "needle",
                    kinds: None,
                    tags_any: None,
                    query_embedding: None,
                    page: SearchPage {
                        offset: 0,
                        limit: 10,
                    },
                },
                SearchMode::Hybrid,
            )
            .expect("hybrid returns lexical results on semantic failure");
        assert_eq!(degraded.search_mode, SearchMode::Lexical);
        assert_eq!(
            degraded.degraded_reason.as_deref(),
            Some(SEARCH_MODE_SEMANTIC_DEGRADED_REASON)
        );
        assert_eq!(degraded.results.len(), 1);
        assert!(matches!(
            store.search_records_mode(
                SearchRequest {
                    auth: &auth,
                    namespace: "shared",
                    query: "needle",
                    kinds: None,
                    tags_any: None,
                    query_embedding: None,
                    page: SearchPage {
                        offset: 0,
                        limit: 10
                    },
                },
                SearchMode::Semantic,
            ),
            Err(AppError::SemanticUnavailable)
        ));

        provider.fail.store(false, Ordering::Relaxed);
        let valid_hybrid = store
            .search_records_mode(
                SearchRequest {
                    auth: &auth,
                    namespace: "shared",
                    query: "needle",
                    kinds: None,
                    tags_any: None,
                    query_embedding: None,
                    page: SearchPage {
                        offset: 0,
                        limit: 10,
                    },
                },
                SearchMode::Hybrid,
            )
            .expect("valid empty vector matches are not degradation");
        assert_eq!(valid_hybrid.search_mode, SearchMode::Hybrid);
        assert_eq!(valid_hybrid.degraded_reason, None);
        assert_eq!(valid_hybrid.results.len(), 1);

        let semantic = store
            .search_records_mode(
                SearchRequest {
                    auth: &auth,
                    namespace: "shared",
                    query: "needle",
                    kinds: None,
                    tags_any: None,
                    query_embedding: None,
                    page: SearchPage {
                        offset: 0,
                        limit: 10,
                    },
                },
                SearchMode::Semantic,
            )
            .expect("valid semantic query with no qualifying matches");
        assert_eq!(semantic.search_mode, SearchMode::Semantic);
        assert_eq!(semantic.degraded_reason, None);
        assert!(semantic.results.is_empty());
    }

    #[test]
    fn search_mode_channels_semantic_returns_vector_only_match_without_fts() {
        let directory = tempfile::tempdir().expect("temporary DuckDB directory");
        let store = catalog_store_open(&directory);
        let auth = catalog_store_auth(
            "search_mode_channels_vector_only_owner",
            "search_mode_channels_vector_only_client",
            &["shared"],
        );
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [1.0, 0.0]);
        let memory = search_mode_channels_save(&store, &auth, record("archived astronomy notes"));
        store
            .configure_embeddings(provider)
            .expect("configure deterministic provider");
        store.fts_available.store(false, Ordering::Relaxed);

        let result = store
            .search_records_mode(
                SearchRequest {
                    auth: &auth,
                    namespace: "shared",
                    query: "quasar",
                    kinds: None,
                    tags_any: None,
                    query_embedding: None,
                    page: SearchPage {
                        offset: 0,
                        limit: 10,
                    },
                },
                SearchMode::Semantic,
            )
            .expect("semantic-only search");
        assert_eq!(result.search_mode, SearchMode::Semantic);
        assert_eq!(result.degraded_reason, None);
        assert_eq!(result.results.len(), 1);
        assert_eq!(result.results[0].memory.id, memory.id);
        assert_eq!(
            result.results[0].match_reason.as_deref(),
            Some("semantic vector similarity")
        );
    }

    #[test]
    fn search_mode_channels_requires_complete_current_embeddings_and_canonical_revision() {
        for corruption in [
            "missing",
            "corrupt",
            "stale",
            "model",
            "dimension",
            "canonical-row-revision",
        ] {
            let directory = tempfile::tempdir().expect("temporary DuckDB directory");
            let store = catalog_store_open(&directory);
            let auth = catalog_store_auth(
                "search_mode_channels_current_owner",
                "search_mode_channels_current_client",
                &["shared"],
            );
            let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [1.0, 0.0]);
            let memory = search_mode_channels_save(&store, &auth, record("needle"));
            store
                .configure_embeddings(provider)
                .expect("configure deterministic provider");
            {
                let connection = store.lock().expect("lock test DuckDB");
                match corruption {
                    "missing" => {
                        connection
                            .execute(
                                "DELETE FROM memory_embeddings WHERE memory_id=?",
                                params![memory.id],
                            )
                            .expect("remove current vector");
                    }
                    "corrupt" => {
                        connection
                            .execute("UPDATE memory_embeddings SET embedding_json='not-json' WHERE memory_id=?", params![memory.id])
                            .expect("corrupt current vector");
                    }
                    "stale" => {
                        connection
                            .execute("UPDATE memory_embeddings SET revision=revision+1 WHERE memory_id=?", params![memory.id])
                            .expect("stale current vector revision");
                    }
                    "model" => {
                        connection
                            .execute("UPDATE memory_embeddings SET model_version='old-version' WHERE memory_id=?", params![memory.id])
                            .expect("stale current model version");
                    }
                    "dimension" => {
                        connection
                            .execute("UPDATE memory_embeddings SET dimension=dimension+1 WHERE memory_id=?", params![memory.id])
                            .expect("stale current vector dimension");
                    }
                    "canonical-row-revision" => {
                        connection
                            .execute(
                                "UPDATE memories SET revision=revision+1 WHERE memory_id=?",
                                params![memory.id],
                            )
                            .expect("make canonical row revision inconsistent");
                    }
                    _ => unreachable!(),
                }
            }
            let result = store.search_records_mode(
                SearchRequest {
                    auth: &auth,
                    namespace: "shared",
                    query: "needle",
                    kinds: None,
                    tags_any: None,
                    query_embedding: None,
                    page: SearchPage {
                        offset: 0,
                        limit: 10,
                    },
                },
                SearchMode::Semantic,
            );
            if corruption == "canonical-row-revision" {
                assert!(
                    matches!(result, Err(AppError::TemporarilyUnavailable)),
                    "case: {corruption}"
                );
            } else {
                assert!(
                    matches!(result, Err(AppError::SemanticUnavailable)),
                    "case: {corruption}"
                );
            }
        }
    }

    #[test]
    fn search_mode_channels_filters_scope_expiry_deletion_and_falls_back_without_hnsw_fts() {
        let directory = tempfile::tempdir().expect("temporary DuckDB directory");
        let store = catalog_store_open(&directory);
        let auth = catalog_store_auth(
            "search_mode_channels_scope_owner",
            "search_mode_channels_scope_client",
            &["shared"],
        );
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [1.0, 0.0]);

        let mut wanted = record("needle");
        wanted.tags = vec!["alpha".into()];
        let wanted = search_mode_channels_save(&store, &auth, wanted);
        let mut wrong_kind = record("needle");
        wrong_kind.kind = MemoryKind::Event;
        wrong_kind.tags = vec!["alpha".into()];
        let wrong_kind = search_mode_channels_save(&store, &auth, wrong_kind);
        let mut wrong_tag = record("needle");
        wrong_tag.tags = vec!["beta".into()];
        search_mode_channels_save(&store, &auth, wrong_tag);
        let mut expired = record("needle");
        expired.tags = vec!["alpha".into()];
        expired.expires_at = Some("2020-01-01T00:00:00Z".into());
        search_mode_channels_save(&store, &auth, expired);
        let mut deleted = record("needle");
        deleted.tags = vec!["alpha".into()];
        let deleted = search_mode_channels_save(&store, &auth, deleted);
        {
            let connection = store.lock().expect("lock test DuckDB");
            connection
                .execute(
                    "UPDATE memories SET deleted_at='2026-11-28T12:00:00Z' WHERE memory_id=?",
                    params![deleted.id],
                )
                .expect("mark synthetic record deleted");
        }
        store
            .configure_embeddings(provider.clone())
            .expect("configure deterministic provider");
        provider.calls.store(0, Ordering::Relaxed);
        store.fts_available.store(false, Ordering::Relaxed);
        store
            .lock()
            .expect("lock configured synthetic Store")
            .execute(
                "DELETE FROM memory_embeddings WHERE memory_id=?",
                params![wrong_kind.id],
            )
            .expect("filtered-out record remains without current embedding after configuration");
        store.vss_available.store(true, Ordering::Relaxed);
        let projection = vector_scope_table(&auth.owner_id, "shared");
        {
            let vector_connection = store.vector_connection.lock().expect("lock vector DuckDB");
            vector_connection
                .execute(&format!("DROP TABLE IF EXISTS {projection}"), [])
                .expect("remove optional scoped HNSW projection");
        }

        let kinds = [MemoryKind::Fact];
        let tags = ["alpha".to_owned()];
        let result = store
            .search_records_mode(
                SearchRequest {
                    auth: &auth,
                    namespace: "shared",
                    query: "needle",
                    kinds: Some(&kinds),
                    tags_any: Some(&tags),
                    query_embedding: None,
                    page: SearchPage {
                        offset: 0,
                        limit: 10,
                    },
                },
                SearchMode::Hybrid,
            )
            .expect("current exact vectors and canonical lexical fallback");
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
        assert_eq!(result.search_mode, SearchMode::Hybrid);
        assert_eq!(result.degraded_reason, None);
        assert_eq!(result.results.len(), 1);
        assert_eq!(result.results[0].memory.id, wanted.id);

        let denied = store.search_records_mode(
            SearchRequest {
                auth: &auth,
                namespace: "private",
                query: "needle",
                kinds: None,
                tags_any: None,
                query_embedding: None,
                page: SearchPage {
                    offset: 0,
                    limit: 10,
                },
            },
            SearchMode::Semantic,
        );
        assert!(matches!(denied, Err(AppError::Forbidden)));
        assert_eq!(provider.calls.load(Ordering::Relaxed), 1);
    }
    fn search_mode_channels_review_search(
        store: &Store,
        owner: &AuthContext,
        namespace: &str,
        mode: SearchMode,
    ) -> Result<SearchOutput, AppError> {
        store.search_records_mode(
            SearchRequest {
                auth: owner,
                namespace,
                query: "needle",
                kinds: None,
                tags_any: None,
                query_embedding: None,
                page: SearchPage {
                    offset: 0,
                    limit: 20,
                },
            },
            mode,
        )
    }

    #[test]
    fn search_mode_channels_review_threshold_is_strict_and_scores_are_normalized() {
        for cosine in [0.0_f32, 0.149, 0.15, 0.151, 0.8, 1.0] {
            let directory = tempdir().expect("temporary directory");
            let store = catalog_store_open(&directory);
            let owner = auth("threshold-owner", "cue");
            let stored = [cosine, (1.0 - cosine * cosine).sqrt()];
            let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], stored);
            search_mode_channels_save(&store, &owner, record("needle"));
            store
                .configure_embeddings(provider)
                .expect("configure provider");
            store.vss_available.store(false, Ordering::Relaxed);
            store.fts_available.store(false, Ordering::Relaxed);
            let score = cosine_similarity(&[1.0, 0.0], &stored).expect("valid cosine");
            if cosine == 0.15 {
                assert_eq!(score, MIN_SEMANTIC_COSINE_SIMILARITY);
            }
            let output =
                search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Semantic)
                    .expect("valid vector processing");
            assert_eq!(output.search_mode, SearchMode::Semantic);
            assert!(output.degraded_reason.is_none());
            if score > MIN_SEMANTIC_COSINE_SIMILARITY {
                assert_eq!(output.results.len(), 1);
                assert!((output.results[0].relevance - ((score + 1.0) * 0.5)).abs() < 0.000001);
                assert_eq!(
                    output.results[0].match_reason.as_deref(),
                    Some("semantic vector similarity")
                );
            } else {
                assert!(output.results.is_empty(), "at or below threshold: {score}");
            }
        }
    }

    #[test]
    fn search_mode_channels_review_invalid_query_vectors_and_absent_provider_are_unavailable() {
        struct InvalidQueryProvider(Vec<f32>);
        impl EmbeddingProvider for InvalidQueryProvider {
            fn model(&self) -> EmbeddingModel {
                EmbeddingModel {
                    name: "invalid-query-test".into(),
                    version: "1".into(),
                    dimension: 2,
                }
            }
            fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
                Ok(if text.contains('\n') {
                    vec![1.0, 0.0]
                } else {
                    self.0.clone()
                })
            }
        }
        for query in [
            vec![],
            vec![1.0],
            vec![0.0, 0.0],
            vec![f32::NAN, 1.0],
            vec![f32::INFINITY, 1.0],
        ] {
            let directory = tempdir().expect("temporary directory");
            let store = catalog_store_open(&directory);
            let owner = auth("invalid-query-owner", "cue");
            search_mode_channels_save(&store, &owner, record("needle"));
            store
                .configure_embeddings(Arc::new(InvalidQueryProvider(query)))
                .expect("configure valid memory embeddings");
            assert!(store.semantic_ready());
            assert!(matches!(
                search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Semantic),
                Err(AppError::SemanticUnavailable)
            ));
            let hybrid =
                search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Hybrid)
                    .expect("honest hybrid degradation");
            assert_eq!(hybrid.search_mode, SearchMode::Lexical);
            assert!(hybrid.degraded_reason.is_some());
            assert_eq!(hybrid.results.len(), 1);
        }
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let owner = auth("absent-provider-owner", "cue");
        assert!(matches!(
            search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Semantic),
            Err(AppError::SemanticUnavailable)
        ));
        let lexical =
            search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Lexical)
                .expect("lexical without provider");
        assert!(lexical.results.is_empty());
        assert_eq!(lexical.search_mode, SearchMode::Lexical);
        assert!(lexical.degraded_reason.is_none());
    }

    #[test]
    fn search_mode_channels_review_scoring_backend_failure_is_not_valid_empty_or_storage_success() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let owner = auth("missing-backend-owner", "cue");
        search_mode_channels_save(&store, &owner, record("needle"));
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [1.0, 0.0]);
        store
            .configure_embeddings(provider.clone())
            .expect("configure provider");
        store
            .lock()
            .expect("lock synthetic Store")
            .execute_batch("DROP TABLE memory_embeddings;")
            .expect("remove only synthetic derived backend");
        assert!(
            store.semantic_ready(),
            "backend failure is discovered by processing, not a pre-cleared flag"
        );
        assert!(matches!(
            search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Semantic),
            Err(AppError::SemanticUnavailable)
        ));
        let hybrid =
            search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Hybrid)
                .expect("scoring failure degrades to real lexical results");
        assert_eq!(hybrid.search_mode, SearchMode::Lexical);
        assert_eq!(hybrid.results.len(), 1);
        assert_eq!(
            hybrid.degraded_reason.as_deref(),
            Some(SEARCH_MODE_SEMANTIC_DEGRADED_REASON)
        );
        provider.fail.store(true, Ordering::Relaxed);
        provider.calls.store(0, Ordering::Relaxed);
        let lexical =
            search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Lexical)
                .expect("lexical bypasses both failed provider and derived backend");
        assert_eq!(provider.calls.load(Ordering::Relaxed), 0);
        assert_eq!(lexical.results.len(), 1);
        assert!(
            !serde_json::to_string(&hybrid)
                .expect("safe output")
                .contains("synthetic provider failure")
        );
    }

    #[test]
    fn search_mode_channels_review_invalid_persisted_vectors_never_yield_partial_semantics() {
        for json in ["[]", "[1]", "[0,0]", "[null,1]", "[1e999,1]"] {
            let directory = tempdir().expect("temporary directory");
            let store = catalog_store_open(&directory);
            let owner = auth("corrupt-vector-owner", "cue");
            let bad = search_mode_channels_save(&store, &owner, record("needle"));
            search_mode_channels_save(&store, &owner, record("needle good"));
            store
                .configure_embeddings(SearchModeChannelsTestProvider::new([1.0, 0.0], [1.0, 0.0]))
                .expect("configure provider");
            store.lock().expect("lock").execute("UPDATE memory_embeddings SET embedding_json=? WHERE owner_id=? AND memory_id=?", params![json, owner.owner_id, bad.id]).expect("corrupt synthetic current vector");
            assert!(
                matches!(
                    search_mode_channels_review_search(
                        &store,
                        &owner,
                        "shared",
                        SearchMode::Semantic
                    ),
                    Err(AppError::SemanticUnavailable)
                ),
                "invalid vector: {json}"
            );
            let hybrid =
                search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Hybrid)
                    .expect("not partial semantic success");
            assert_eq!(hybrid.search_mode, SearchMode::Lexical);
            assert_eq!(hybrid.results.len(), 2);
            assert!(hybrid.degraded_reason.is_some());
        }
    }

    #[test]
    fn search_mode_channels_review_owner_namespace_isolation_ignores_unauthorized_corruption() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("isolated-owner", "cue", &["shared", "hermes", "shared-x"]);
        let outsider = auth("other-owner", "cue");
        let wanted = search_mode_channels_save(&store, &owner, record("needle"));
        let mut hermes = record("needle");
        hermes.namespace = "hermes".into();
        let hermes = search_mode_channels_save(&store, &owner, hermes);
        let mut prefix = record("needle");
        prefix.namespace = "shared-x".into();
        let prefix = search_mode_channels_save(&store, &owner, prefix);
        let other = search_mode_channels_save(&store, &outsider, record("needle"));
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [1.0, 0.0]);
        store
            .configure_embeddings(provider.clone())
            .expect("configure synthetic provider");
        {
            let connection = store.lock().expect("lock");
            for id in [&prefix.id, &other.id] {
                connection
                    .execute(
                        "UPDATE memories SET memory_json='not-json' WHERE memory_id=?",
                        params![id],
                    )
                    .expect("corrupt records outside selected owner/namespace");
                connection
                    .execute(
                        "UPDATE memory_embeddings SET embedding_json='not-json' WHERE memory_id=?",
                        params![id],
                    )
                    .expect("corrupt out-of-scope derived data");
            }
        }
        for mode in [
            SearchMode::Lexical,
            SearchMode::Semantic,
            SearchMode::Hybrid,
        ] {
            let shared = search_mode_channels_review_search(&store, &owner, "shared", mode)
                .expect("isolated shared search");
            assert_eq!(shared.results.len(), 1);
            assert_eq!(shared.results[0].memory.id, wanted.id);
            let selected = search_mode_channels_review_search(&store, &owner, "hermes", mode)
                .expect("authorized selected namespace");
            assert_eq!(selected.results.len(), 1);
            assert_eq!(selected.results[0].memory.id, hermes.id);
        }
        let mut denied = owner.clone();
        denied.scopes.clear();
        provider.calls.store(0, Ordering::Relaxed);
        assert!(matches!(
            search_mode_channels_review_search(&store, &denied, "shared", SearchMode::Semantic),
            Err(AppError::Forbidden)
        ));
        denied = owner.clone();
        denied.allowed_namespaces.remove("hermes");
        assert!(matches!(
            search_mode_channels_review_search(&store, &denied, "hermes", SearchMode::Semantic),
            Err(AppError::Forbidden)
        ));
        assert_eq!(provider.calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn search_mode_channels_review_failed_fts_and_stale_hnsw_keep_exact_canonical_results() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let owner = auth("optional-index-owner", "cue");
        let saved = search_mode_channels_save(&store, &owner, record("needle"));
        store
            .configure_embeddings(SearchModeChannelsTestProvider::new([1.0, 0.0], [1.0, 0.0]))
            .expect("configure provider");
        store.fts_available.store(true, Ordering::Relaxed);
        {
            let connection = store.lock().expect("lock");
            let table = fts_scope_table(&owner.owner_id, "shared");
            connection.execute_batch(&format!("CREATE TABLE IF NOT EXISTS {table}(document_id VARCHAR PRIMARY KEY); DROP SCHEMA IF EXISTS fts_main_{table} CASCADE;")).expect("break only synthetic optional FTS schema");
        }
        store.vss_available.store(true, Ordering::Relaxed);
        {
            let connection = store
                .vector_connection
                .lock()
                .expect("lock synthetic vector projection");
            let table = vector_scope_table(&owner.owner_id, "shared");
            connection.execute_batch(&format!("DROP TABLE IF EXISTS {table}; CREATE TABLE {table}(memory_id VARCHAR PRIMARY KEY,embedding FLOAT[2]);")).expect("replace synthetic optional projection");
            connection
                .execute(
                    &format!("INSERT INTO {table} VALUES (?,[0.0,1.0]::FLOAT[2])"),
                    params![saved.id],
                )
                .expect("same ID/count but stale vector");
        }
        let output =
            search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Hybrid)
                .expect("exact persisted fallback");
        assert_eq!(output.search_mode, SearchMode::Hybrid);
        assert!(output.degraded_reason.is_none());
        assert_eq!(output.results.len(), 1);
        assert!((output.results[0].relevance - (0.86 * 0.35 + 0.65)).abs() < 0.000001);
        assert!(!store.fts_available());
        assert!(
            store
                .operational_metrics
                .hnsw_exact_fallbacks
                .load(Ordering::Relaxed)
                >= 1
        );
    }

    #[test]
    fn search_mode_channels_review_three_candidate_channels_keep_single_and_mixed_scores() {
        struct ThreeCandidateProvider;
        impl EmbeddingProvider for ThreeCandidateProvider {
            fn model(&self) -> EmbeddingModel {
                EmbeddingModel {
                    name: "three-channel-test".into(),
                    version: "1".into(),
                    dimension: 2,
                }
            }
            fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
                Ok(
                    if !text.contains('\n') || text.contains("vector") || text.contains("mixed") {
                        vec![1.0, 0.0]
                    } else {
                        vec![0.0, 1.0]
                    },
                )
            }
        }
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let owner = auth("three-channel-owner", "cue");
        let lexical = search_mode_channels_save(&store, &owner, record("needle lexical"));
        let vector = search_mode_channels_save(&store, &owner, record("vector only note"));
        let mixed = search_mode_channels_save(&store, &owner, record("needle mixed"));
        store
            .configure_embeddings(Arc::new(ThreeCandidateProvider))
            .expect("configure provider");
        store.fts_available.store(false, Ordering::Relaxed);
        store.vss_available.store(false, Ordering::Relaxed);
        let ids = |output: &SearchOutput| {
            output
                .results
                .iter()
                .map(|item| item.memory.id.clone())
                .collect::<HashSet<_>>()
        };
        let lexical_output =
            search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Lexical)
                .expect("lexical");
        assert_eq!(
            ids(&lexical_output),
            HashSet::from([lexical.id.clone(), mixed.id.clone()])
        );
        assert!(
            lexical_output
                .results
                .iter()
                .all(|item| (item.relevance - 0.86).abs() < 0.000001)
        );
        let semantic_output =
            search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Semantic)
                .expect("semantic");
        assert_eq!(
            ids(&semantic_output),
            HashSet::from([vector.id.clone(), mixed.id.clone()])
        );
        assert!(
            semantic_output
                .results
                .iter()
                .all(|item| item.relevance == 1.0
                    && item.match_reason.as_deref() == Some("semantic vector similarity"))
        );
        let hybrid =
            search_mode_channels_review_search(&store, &owner, "shared", SearchMode::Hybrid)
                .expect("hybrid");
        assert_eq!(
            ids(&hybrid),
            HashSet::from([lexical.id.clone(), vector.id.clone(), mixed.id.clone()])
        );
        for (id, score) in [
            (lexical.id, 0.86),
            (vector.id, 1.0),
            (mixed.id, 0.86 * 0.35 + 0.65),
        ] {
            let result = hybrid
                .results
                .iter()
                .find(|item| item.memory.id == id)
                .expect("candidate");
            assert!((result.relevance - score).abs() < 0.000001);
        }
        assert_eq!(hybrid.search_mode, SearchMode::Hybrid);
        assert!(hybrid.degraded_reason.is_none());
    }

    #[test]
    fn migrations_create_history_and_reopen_legacy_database() {
        let mut connection = Connection::open_in_memory().expect("connection");
        apply_migrations(&mut connection, MIGRATIONS).expect("initial migration");
        let history = connection
            .query_row(
                "SELECT version, checksum FROM schema_migrations",
                [],
                |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
            )
            .expect("migration history");
        assert_eq!(history.0, 1);
        assert_eq!(history.1, migration_checksum(MIGRATIONS[0].sql));
        apply_migrations(&mut connection, MIGRATIONS).expect("reopen migrated database");

        let mut legacy = Connection::open_in_memory().expect("legacy connection");
        legacy
            .execute_batch(MIGRATIONS[0].sql)
            .expect("legacy schema");
        apply_migrations(&mut legacy, MIGRATIONS).expect("adopt existing schema");
        let count: i64 = legacy
            .query_row("SELECT COUNT(*) FROM schema_migrations", [], |row| {
                row.get(0)
            })
            .expect("legacy history");
        assert_eq!(
            count,
            i64::try_from(MIGRATIONS.len()).expect("migration count"),
            "opening the legacy schema applies every later migration"
        );
    }

    #[test]
    fn migrations_reject_checksum_mismatch_and_roll_back_failed_sql() {
        let mut connection = Connection::open_in_memory().expect("connection");
        apply_migrations(&mut connection, MIGRATIONS).expect("initial migration");
        connection
            .execute(
                "UPDATE schema_migrations SET checksum='tampered' WHERE version=1",
                [],
            )
            .expect("tamper test history");
        let error = apply_migrations(&mut connection, MIGRATIONS).expect_err("checksum mismatch");
        assert!(error.to_string().contains("checksum mismatch"));

        let mut failing = Connection::open_in_memory().expect("failing connection");
        let migrations = [SqlMigration {
            version: 1,
            sql: "CREATE TABLE must_rollback (id INTEGER); THIS IS NOT SQL;",
        }];
        assert!(apply_migrations(&mut failing, &migrations).is_err());
        let table_exists: i64 = failing
            .query_row(
                "SELECT COUNT(*) FROM information_schema.tables WHERE table_name='must_rollback'",
                [],
                |row| row.get(0),
            )
            .expect("inspect rollback");
        assert_eq!(table_exists, 0);
        let history: i64 = failing
            .query_row("SELECT COUNT(*) FROM schema_migrations", [], |row| {
                row.get(0)
            })
            .expect("inspect history");
        assert_eq!(history, 0);
    }

    #[test]
    fn rolling_search_latency_and_hnsw_fallback_metrics_are_calculated() {
        let metrics = OperationalMetrics::default();
        for millis in [1, 2, 3, 4, 5] {
            metrics.record_search_latency(Duration::from_millis(millis));
        }
        metrics.hnsw_search_attempts.store(4, Ordering::Relaxed);
        metrics.hnsw_exact_fallbacks.store(1, Ordering::Relaxed);
        assert_eq!(metrics.search_latency_sample_count(), 5);
        assert_eq!(metrics.search_latency_p95_seconds(), Some(0.005));
        assert_eq!(metrics.hnsw_fallback_rate(), 0.25);
    }

    #[test]
    fn owner_quota_rejections_and_replication_failures_are_counted() {
        let directory = tempdir().expect("temporary directory");
        let store = Store::open(
            &directory.path().join("metrics.duckdb"),
            "metrics-replica",
            1,
        )
        .expect("open store");
        let auth = auth("owner-a", "cue");
        store
            .save_record(&auth, record("first record"), None, "")
            .expect("save within quota");
        assert!(matches!(
            store.save_record(&auth, record("over quota"), None, ""),
            Err(AppError::QuotaExceeded)
        ));
        store.record_replication_failure();

        let snapshot = store
            .operational_snapshot(Some("peer-replica"))
            .expect("operational snapshot");
        assert_eq!(snapshot.owner_quota_rejections_total, 1);
        assert_eq!(snapshot.replication_failures_total, 1);
    }

    fn catalog_store_auth(owner: &str, client: &str, namespaces: &[&str]) -> AuthContext {
        let mut context = auth(owner, client);
        context.allowed_namespaces = namespaces.iter().map(|name| (*name).to_owned()).collect();
        context
    }

    fn catalog_store_open(directory: &tempfile::TempDir) -> Store {
        let path = directory.path().join("catalog.duckdb");
        let db_path = path.display().to_string();
        Store::open(&path, "catalog-test-replica", 100)
            .unwrap_or_else(|error| panic!("open test database {db_path}: {error}"))
    }

    fn catalog_store_memory(
        id: &str,
        namespace: &str,
        kind: MemoryKind,
        tags: &[&str],
        updated: &str,
        expiry: Option<&str>,
    ) -> Memory {
        let mut memory = record(id);
        memory.id = id.to_owned();
        memory.namespace = namespace.to_owned();
        memory.kind = kind;
        memory.tags = tags.iter().map(|tag| (*tag).to_owned()).collect();
        memory.created_at = "2026-11-28T10:00:00Z".into();
        memory.updated_at = updated.into();
        memory.expires_at = expiry.map(str::to_owned);
        memory
    }

    fn catalog_store_request<'a>(
        auth: &'a AuthContext,
        namespace: &'a str,
        limit: usize,
        tags_any: Option<&'a [String]>,
        after: Option<&'a CatalogAnchor>,
    ) -> CatalogRequest<'a> {
        CatalogRequest {
            auth,
            namespace,
            limit,
            kinds: None,
            tags_any,
            after,
        }
    }

    fn catalog_store_save(store: &Store, owner: &AuthContext, memory: Memory) -> Memory {
        store
            .save_record(owner, memory, None, "catalog-store-fixture")
            .expect("save synthetic canonical catalog memory")
            .0
    }

    fn catalog_store_conflict(store: &Store, owner: &str, id: &str, namespace: &str) {
        store.lock().expect("lock test database for conflict fixture").execute(
            "INSERT INTO replication_conflicts(owner_id,memory_id,namespace,branches_json,created_at) VALUES (?,?,?,?,?)",
            params![owner, id, namespace, "[]", "2026-11-28T10:00:00Z"],
        ).expect("insert synthetic replication conflict");
    }

    #[test]
    fn catalog_store_discovery_is_sorted_authorized_and_counts_deleted_conflicts() {
        let directory = tempdir().expect("create catalog test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner-a", "client-a", &["zeta", "shared", "empty"]);
        let broad = catalog_store_auth("owner-a", "client-a", &["other"]);
        let other = catalog_store_auth("owner-b", "client-b", &["shared"]);
        let same_id = "00000000-0000-0000-0000-000000000001";
        catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                same_id,
                "shared",
                MemoryKind::Fact,
                &["x"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                "00000000-0000-0000-0000-000000000002",
                "shared",
                MemoryKind::Fact,
                &["x"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                "00000000-0000-0000-0000-000000000003",
                "shared",
                MemoryKind::Fact,
                &["x"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        catalog_store_save(
            &store,
            &broad,
            catalog_store_memory(
                "00000000-0000-0000-0000-000000000004",
                "other",
                MemoryKind::Fact,
                &["x"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        catalog_store_save(
            &store,
            &other,
            catalog_store_memory(
                same_id,
                "shared",
                MemoryKind::Fact,
                &["x"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        catalog_store_conflict(&store, "owner-b", same_id, "shared");
        catalog_store_conflict(
            &store,
            "owner-a",
            "00000000-0000-0000-0000-000000000002",
            "shared",
        );
        store
            .delete_record(&owner, "00000000-0000-0000-0000-000000000003", "shared", 1)
            .expect("delete canonical row before adding its conflict");
        catalog_store_conflict(
            &store,
            "owner-a",
            "00000000-0000-0000-0000-000000000003",
            "shared",
        );
        catalog_store_conflict(
            &store,
            "owner-a",
            "00000000-0000-0000-0000-000000000099",
            "shared",
        );
        let summaries = store
            .namespace_counts(&owner)
            .expect("count only owner's allowed namespaces");
        assert_eq!(
            summaries
                .iter()
                .map(|s| s.name.as_str())
                .collect::<Vec<_>>(),
            vec!["empty", "shared", "zeta"]
        );
        assert_eq!(
            (
                summaries[0].active_count,
                summaries[1].active_count,
                summaries[1].conflict_count
            ),
            (0, 2, 3)
        );
        let page = store
            .catalog_page(CatalogRequest {
                auth: &owner,
                namespace: "shared",
                limit: 10,
                kinds: None,
                tags_any: None,
                after: None,
            })
            .expect("read owner's exact-namespace catalog");
        assert_eq!(page.items.len(), 2);
        assert!(
            page.items
                .iter()
                .all(|item| item.memory.namespace == "shared")
        );
        assert!(matches!(
            store.catalog_page(CatalogRequest {
                auth: &owner,
                namespace: "other",
                limit: 10,
                kinds: None,
                tags_any: None,
                after: None
            }),
            Err(AppError::Forbidden)
        ));
        assert!(
            !page
                .items
                .iter()
                .find(|item| item.memory.id == same_id)
                .expect("find owner-scoped same-ID record")
                .has_unresolved_conflict
        );
        assert!(
            page.items
                .iter()
                .find(|item| item.memory.id == "00000000-0000-0000-0000-000000000002")
                .expect("find live conflicted record")
                .has_unresolved_conflict
        );
        let broad_summaries = store
            .namespace_counts(&broad)
            .expect("count only the separately authorized namespace");
        assert_eq!(broad_summaries.len(), 1);
        assert_eq!(broad_summaries[0].name, "other");
        assert_eq!(broad_summaries[0].active_count, 1);
    }

    #[test]
    fn catalog_store_filters_and_paginates_canonical_eligible_records() {
        let directory = tempdir().expect("create catalog test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "client", &["shared"]);
        let entries = [
            (
                "00000000-0000-0000-0000-000000000031",
                MemoryKind::Fact,
                vec!["blue"],
                "2026-11-28T11:00:00Z",
                None,
            ),
            (
                "00000000-0000-0000-0000-000000000032",
                MemoryKind::Fact,
                vec!["blue"],
                "2026-11-28T12:00:00+01:00",
                None,
            ),
            (
                "00000000-0000-0000-0000-000000000033",
                MemoryKind::Fact,
                vec!["green"],
                "2026-11-28T11:30:00Z",
                None,
            ),
            (
                "00000000-0000-0000-0000-000000000034",
                MemoryKind::Preference,
                vec!["green"],
                "2026-11-28T13:00:00Z",
                None,
            ),
            (
                "00000000-0000-0000-0000-000000000035",
                MemoryKind::Fact,
                vec!["blue"],
                "2026-11-28T14:00:00Z",
                Some("2000-01-01T00:00:00Z"),
            ),
            (
                "00000000-0000-0000-0000-000000000036",
                MemoryKind::Fact,
                vec!["green"],
                "2026-11-28T15:00:00Z",
                None,
            ),
        ];
        for (id, kind, tags, updated, expiry) in entries {
            catalog_store_save(
                &store,
                &owner,
                catalog_store_memory(id, "shared", kind, tags.as_slice(), updated, expiry),
            );
        }
        store
            .delete_record(&owner, "00000000-0000-0000-0000-000000000036", "shared", 1)
            .expect("delete synthetic catalog fixture");
        let kinds = [MemoryKind::Fact];
        let tags = vec!["blue".into(), "green".into()];
        let first = store
            .catalog_page(CatalogRequest {
                auth: &owner,
                namespace: "shared",
                limit: 2,
                kinds: Some(&kinds),
                tags_any: Some(&tags),
                after: None,
            })
            .expect("apply kind and OR-tag filters before paging");
        assert_eq!(first.total_count, 3);
        assert_eq!(
            first
                .items
                .iter()
                .map(|item| item.memory.id.as_str())
                .collect::<Vec<_>>(),
            vec![
                "00000000-0000-0000-0000-000000000033",
                "00000000-0000-0000-0000-000000000031"
            ]
        );
        let anchor = first
            .next_anchor
            .as_ref()
            .expect("emit keyset anchor when another match follows");
        let second = store
            .catalog_page(CatalogRequest {
                auth: &owner,
                namespace: "shared",
                limit: 2,
                kinds: Some(&kinds),
                tags_any: Some(&tags),
                after: Some(anchor),
            })
            .expect("continue without repeating an item");
        assert_eq!(second.total_count, first.total_count);
        assert_eq!(
            second.items[0].memory.id,
            "00000000-0000-0000-0000-000000000032"
        );
        assert!(second.next_anchor.is_none());
        let all = store
            .catalog_page(CatalogRequest {
                auth: &owner,
                namespace: "shared",
                limit: 1,
                kinds: Some(&[]),
                tags_any: None,
                after: None,
            })
            .expect("empty kind set means no kind filter and limit does not change count");
        assert_eq!(all.total_count, 4);
        assert_eq!(
            all.items[0].memory.id,
            "00000000-0000-0000-0000-000000000034"
        );
        let exact = store
            .catalog_page(CatalogRequest {
                auth: &owner,
                namespace: "shared",
                limit: 3,
                kinds: Some(&kinds),
                tags_any: Some(&tags),
                after: None,
            })
            .expect("exact page size must not manufacture another cursor");
        assert_eq!(exact.items.len(), 3);
        assert!(exact.next_anchor.is_none());
        let end = CatalogAnchor {
            updated_at: "2026-11-28T12:00:00+01:00".into(),
            memory_id: "00000000-0000-0000-0000-000000000032".into(),
        };
        let beyond = store
            .catalog_page(CatalogRequest {
                auth: &owner,
                namespace: "shared",
                limit: 2,
                kinds: Some(&kinds),
                tags_any: Some(&tags),
                after: Some(&end),
            })
            .expect("page after the last eligible record is empty without changing total");
        assert_eq!(beyond.total_count, 3);
        assert!(beyond.items.is_empty() && beyond.next_anchor.is_none());
        let both_kinds = [MemoryKind::Fact, MemoryKind::Preference];
        let mixed = store
            .catalog_page(CatalogRequest {
                auth: &owner,
                namespace: "shared",
                limit: 100,
                kinds: Some(&both_kinds),
                tags_any: Some(&tags),
                after: None,
            })
            .expect("multiple kinds form a set, not an intersection");
        assert_eq!(mixed.total_count, 4);
        assert_eq!(mixed.items.len(), 4);
    }

    #[test]
    fn catalog_store_rejects_invalid_scope_input_and_corrupt_canonical_rows() {
        let directory = tempdir().expect("create catalog test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "client", &["shared"]);
        let no_read = {
            let mut value = owner.clone();
            value.scopes.remove("memory:read");
            value
        };
        assert!(matches!(
            store.namespace_counts(&no_read),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            store.catalog_page(catalog_store_request(&no_read, "shared", 10, None, None)),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            store.catalog_page(catalog_store_request(&owner, "denied", 10, None, None)),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            store.catalog_page(catalog_store_request(&owner, "shared", 101, None, None)),
            Err(AppError::InvalidArgument { .. })
        ));
        assert!(matches!(
            store.catalog_page(catalog_store_request(&owner, "shared", 10, Some(&[]), None)),
            Err(AppError::InvalidArgument { .. })
        ));
        assert!(matches!(
            store.catalog_page(catalog_store_request(&owner, " shared ", 10, None, None)),
            Err(AppError::InvalidArgument { .. })
        ));
        assert!(matches!(
            store.catalog_page(catalog_store_request(&owner, "shared", 0, None, None)),
            Err(AppError::InvalidArgument { .. })
        ));
        let bad_id = CatalogAnchor {
            updated_at: "2026-11-28T11:00:00Z".into(),
            memory_id: "not-a-uuid".into(),
        };
        assert!(matches!(
            store.catalog_page(catalog_store_request(
                &owner,
                "shared",
                10,
                None,
                Some(&bad_id)
            )),
            Err(AppError::InvalidArgument { .. })
        ));
        let bad_anchor = CatalogAnchor {
            updated_at: "yesterday".into(),
            memory_id: "not-a-uuid".into(),
        };
        assert!(matches!(
            store.catalog_page(catalog_store_request(
                &owner,
                "shared",
                10,
                None,
                Some(&bad_anchor)
            )),
            Err(AppError::InvalidArgument { .. })
        ));
        let memory = catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                "00000000-0000-0000-0000-000000000041",
                "shared",
                MemoryKind::Fact,
                &["x"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        store
            .lock()
            .expect("lock test database to corrupt canonical JSON")
            .execute(
                "UPDATE memories SET memory_json=? WHERE owner_id=? AND memory_id=?",
                params!["{", owner.owner_id, memory.id],
            )
            .expect("inject synthetic invalid canonical JSON");
        assert!(matches!(
            store.catalog_page(catalog_store_request(&owner, "shared", 10, None, None)),
            Err(AppError::TemporarilyUnavailable)
        ));
        let mut bad_time = memory;
        bad_time.updated_at = "not-rfc3339".into();
        let json = serde_json::to_string(&bad_time).expect("serialize invalid timestamp fixture");
        store
            .lock()
            .expect("lock test database to corrupt timestamp")
            .execute(
                "UPDATE memories SET memory_json=? WHERE owner_id=? AND memory_id=?",
                params![json, owner.owner_id, bad_time.id],
            )
            .expect("inject synthetic invalid stored timestamp");
        assert!(matches!(
            store.catalog_page(catalog_store_request(&owner, "shared", 10, None, None)),
            Err(AppError::TemporarilyUnavailable)
        ));
    }

    #[test]
    fn catalog_store_uses_canonical_tags_and_expiry_not_search_projections() {
        let directory = tempdir().expect("create canonical projection test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "client", &["shared"]);
        let memory = catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                "00000000-0000-0000-0000-000000000051",
                "shared",
                MemoryKind::Fact,
                &["red apple", "blue"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        store
            .lock()
            .expect("lock synthetic database to alter only search projections")
            .execute(
                "UPDATE memories SET tags=?, expires_at=? WHERE owner_id=? AND memory_id=?",
                params![
                    "forged tag",
                    "2000-01-01T00:00:00Z",
                    owner.owner_id,
                    memory.id
                ],
            )
            .expect("alter synthetic projected fields without changing canonical memory JSON");
        let whole_tag = vec!["red apple".to_owned()];
        let page = store
            .catalog_page(catalog_store_request(
                &owner,
                "shared",
                10,
                Some(&whole_tag),
                None,
            ))
            .expect("use exact canonical tags and canonical unexpired status");
        assert_eq!(page.total_count, 1);
        assert_eq!(page.items.len(), 1);
        assert_eq!(page.items[0].memory, memory);
        for tag in ["apple", "forged"] {
            let tags = vec![tag.to_owned()];
            let absent = store
                .catalog_page(catalog_store_request(
                    &owner,
                    "shared",
                    10,
                    Some(&tags),
                    None,
                ))
                .expect("partial or forged projected tag must not match");
            assert_eq!(absent.total_count, 0);
            assert!(absent.items.is_empty() && absent.next_anchor.is_none());
        }
        assert_eq!(
            store
                .namespace_counts(&owner)
                .expect("count canonical active memories")[0]
                .active_count,
            1
        );
    }

    #[test]
    fn catalog_store_expiry_boundary_uses_one_parsed_instant_across_offsets() {
        let directory = tempdir().expect("create expiry boundary test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "client", &["shared"]);
        for (id, expiry) in [
            (
                "00000000-0000-0000-0000-000000000061",
                Some("1999-12-31T23:59:59Z"),
            ),
            (
                "00000000-0000-0000-0000-000000000062",
                Some("2000-01-01T01:00:00+01:00"),
            ),
            (
                "00000000-0000-0000-0000-000000000063",
                Some("2000-01-01T01:00:01+01:00"),
            ),
            ("00000000-0000-0000-0000-000000000064", None),
        ] {
            catalog_store_save(
                &store,
                &owner,
                catalog_store_memory(
                    id,
                    "shared",
                    MemoryKind::Fact,
                    &["x"],
                    "1999-01-01T00:00:00Z",
                    expiry,
                ),
            );
        }
        let now = DateTime::parse_from_rfc3339("2000-01-01T00:00:00Z")
            .expect("parse fixed synthetic operation time")
            .with_timezone(&Utc);
        let connection = store.lock().expect("lock synthetic expiry fixture once");
        let candidates = read_catalog_candidates(&connection, &owner.owner_id, "shared", &now)
            .expect("compare expiries against the same instant including offset equivalents");
        let mut ids = candidates
            .iter()
            .map(|candidate| candidate.item.memory.id.as_str())
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(
            ids,
            vec![
                "00000000-0000-0000-0000-000000000063",
                "00000000-0000-0000-0000-000000000064"
            ]
        );
    }

    #[test]
    fn catalog_store_fails_closed_on_inconsistent_canonical_bodies_and_timestamps() {
        let directory = tempdir().expect("create canonical corruption test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "client", &["shared"]);
        let memory = catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                "00000000-0000-0000-0000-000000000071",
                "shared",
                MemoryKind::Fact,
                &["x"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        let mut invalid_created = memory.clone();
        invalid_created.created_at = "bad-time".into();
        let mut invalid_updated = memory.clone();
        invalid_updated.updated_at = "bad-time".into();
        let mut invalid_expiry = memory.clone();
        invalid_expiry.expires_at = Some("bad-time".into());
        let mut wrong_namespace = memory.clone();
        wrong_namespace.namespace = "private".into();
        let mut wrong_id = memory.clone();
        wrong_id.id = "00000000-0000-0000-0000-000000000072".into();
        let mut deleted_body = memory.clone();
        deleted_body.deleted_at = Some("2026-11-28T11:00:00Z".into());
        for corrupt in [
            invalid_created,
            invalid_updated,
            invalid_expiry,
            wrong_namespace,
            wrong_id,
            deleted_body,
        ] {
            let json =
                serde_json::to_string(&corrupt).expect("serialize synthetic canonical corruption");
            store
                .lock()
                .expect("lock synthetic database to inject inconsistent canonical JSON")
                .execute(
                    "UPDATE memories SET memory_json=? WHERE owner_id=? AND memory_id=?",
                    params![json, owner.owner_id, memory.id],
                )
                .expect("replace only the synthetic canonical body");
            assert!(matches!(
                store.catalog_page(catalog_store_request(&owner, "shared", 10, None, None)),
                Err(AppError::TemporarilyUnavailable)
            ));
            assert!(matches!(
                store.namespace_counts(&owner),
                Err(AppError::TemporarilyUnavailable)
            ));
        }
        let json =
            serde_json::to_string(&memory).expect("serialize original synthetic canonical body");
        store
            .lock()
            .expect("lock synthetic database to restore canonical fixture")
            .execute(
                "UPDATE memories SET memory_json=? WHERE owner_id=? AND memory_id=?",
                params![json, owner.owner_id, memory.id],
            )
            .expect("restore synthetic canonical body after corruption cases");
        assert_eq!(
            store
                .catalog_page(catalog_store_request(&owner, "shared", 10, None, None))
                .expect("restored synthetic catalog is usable")
                .total_count,
            1
        );
    }

    #[test]
    fn catalog_store_exact_allowlist_and_scans_ignore_unauthorized_corruption() {
        let directory = tempdir().expect("create scope isolation test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner'; --", "client", &["shared"]);
        let unallowed = catalog_store_auth(&owner.owner_id, "other-client", &["hidden"]);
        let other_owner = catalog_store_auth("other-owner", "client", &["shared"]);
        for context in [&unallowed, &other_owner] {
            let memory = catalog_store_save(
                &store,
                context,
                catalog_store_memory(
                    "00000000-0000-0000-0000-000000000081",
                    context
                        .allowed_namespaces
                        .iter()
                        .next()
                        .expect("fixture has one allowed namespace"),
                    MemoryKind::Fact,
                    &["x"],
                    "2026-11-28T11:00:00Z",
                    None,
                ),
            );
            store
                .lock()
                .expect("lock synthetic database to corrupt an unauthorized row")
                .execute(
                    "UPDATE memories SET memory_json=? WHERE owner_id=? AND memory_id=?",
                    params!["{", context.owner_id, memory.id],
                )
                .expect("inject corruption only outside the caller's authorized scope");
            catalog_store_conflict(&store, &context.owner_id, &memory.id, &memory.namespace);
        }
        let summaries = store
            .namespace_counts(&owner)
            .expect("authorized empty namespace ignores unauthorized corruption and conflicts");
        assert_eq!(summaries.len(), 1);
        assert_eq!(summaries[0].name, "shared");
        assert_eq!(
            (summaries[0].active_count, summaries[0].conflict_count),
            (0, 0)
        );
        let empty = store
            .catalog_page(catalog_store_request(&owner, "shared", 100, None, None))
            .expect("parameterized owner scan excludes other owner and namespace");
        assert_eq!(empty.total_count, 0);
        assert!(empty.items.is_empty() && empty.next_anchor.is_none());
        let wildcard = catalog_store_auth(&owner.owner_id, "client", &["*"]);
        assert!(matches!(
            store.catalog_page(catalog_store_request(&wildcard, "shared", 10, None, None)),
            Err(AppError::Forbidden)
        ));
        let no_namespaces = catalog_store_auth(&owner.owner_id, "client", &[]);
        assert!(
            store
                .namespace_counts(&no_namespaces)
                .expect("empty allowlist discovers no namespaces")
                .is_empty()
        );
    }

    fn catalog_edit_mutation_count(store: &Store, owner: &str) -> i64 {
        store
            .lock()
            .expect("lock catalog edit test database for event count")
            .query_row(
                "SELECT COUNT(*) FROM mutation_log WHERE owner_id=?",
                params![owner],
                |row| row.get(0),
            )
            .expect("count catalog edit test mutation events")
    }

    fn catalog_edit_sequence(store: &Store) -> i64 {
        store
            .lock()
            .expect("lock catalog edit test database for sequence")
            .query_row(
                "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
                [],
                |row| row.get(0),
            )
            .expect("read catalog edit replica sequence")
    }

    #[test]
    fn catalog_edit_detail_scopes_before_conflict_metadata() {
        let directory = tempdir().expect("create scoped catalog edit database directory");
        let store = catalog_store_open(&directory);
        let owner_a = catalog_store_auth("owner-a", "client-a", &["shared", "other"]);
        let owner_b = catalog_store_auth("owner-b", "client-b", &["shared"]);
        let same_id = "00000000-0000-0000-0000-000000000101";
        catalog_store_save(
            &store,
            &owner_a,
            catalog_store_memory(
                same_id,
                "shared",
                MemoryKind::Fact,
                &["a"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        catalog_store_save(
            &store,
            &owner_b,
            catalog_store_memory(
                same_id,
                "shared",
                MemoryKind::Fact,
                &["b"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        catalog_store_conflict(&store, "owner-b", same_id, "shared");
        let (memory_b, conflict_b) = store
            .catalog_get_record(&owner_b, same_id, "shared")
            .expect("read owner B live conflict flag");
        assert!(memory_b.is_some());
        assert!(conflict_b);
        let (memory_a, conflict_a) = store
            .catalog_get_record(&owner_a, same_id, "shared")
            .expect("read same ID for owner A only");
        assert_eq!(
            memory_a.expect("owner A has canonical record").tags,
            vec!["a"]
        );
        assert!(!conflict_a);
        let owner_a_conflicted_id = "00000000-0000-0000-0000-000000000104";
        catalog_store_save(
            &store,
            &owner_a,
            catalog_store_memory(
                owner_a_conflicted_id,
                "shared",
                MemoryKind::Fact,
                &["conflicted"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        catalog_store_conflict(&store, "owner-a", owner_a_conflicted_id, "shared");
        let (visible_conflict, visible_flag) = store
            .catalog_get_record(&owner_a, owner_a_conflicted_id, "shared")
            .expect("read live in-scope conflict flag");
        assert!(visible_conflict.is_some());
        assert!(visible_flag);
        let (wrong_namespace, wrong_flag) = store
            .catalog_get_record(&owner_a, owner_a_conflicted_id, "other")
            .expect("hide conflict for wrong selected namespace");
        assert!(wrong_namespace.is_none());
        assert!(!wrong_flag);
        let absent_id = "00000000-0000-0000-0000-000000000199";
        catalog_store_conflict(&store, "owner-a", absent_id, "shared");
        let (absent, absent_flag) = store
            .catalog_get_record(&owner_a, absent_id, "shared")
            .expect("hide conflict for absent canonical row");
        assert!(absent.is_none());
        assert!(!absent_flag);
        assert!(matches!(
            store.catalog_update_record(
                &owner_a,
                absent_id,
                "shared",
                1,
                catalog_edit_content_patch("must remain absent")
            ),
            Err(AppError::NotFound)
        ));
        let expired_id = "00000000-0000-0000-0000-000000000102";
        catalog_store_save(
            &store,
            &owner_a,
            catalog_store_memory(
                expired_id,
                "shared",
                MemoryKind::Fact,
                &["expired"],
                "2026-11-28T11:00:00Z",
                Some("2000-01-01T00:00:00Z"),
            ),
        );
        catalog_store_conflict(&store, "owner-a", expired_id, "shared");
        let deleted_id = "00000000-0000-0000-0000-000000000103";
        catalog_store_save(
            &store,
            &owner_a,
            catalog_store_memory(
                deleted_id,
                "shared",
                MemoryKind::Fact,
                &["deleted"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        store
            .delete_record(&owner_a, deleted_id, "shared", 1)
            .expect("delete synthetic detail fixture");
        catalog_store_conflict(&store, "owner-a", deleted_id, "shared");
        for id in [
            expired_id,
            deleted_id,
            "00000000-0000-0000-0000-000000000199",
        ] {
            let (memory, conflict) = store
                .catalog_get_record(&owner_a, id, "shared")
                .expect("hide absent, deleted, and expired conflict metadata");
            assert!(memory.is_none());
            assert!(!conflict);
        }
    }

    #[test]
    fn catalog_edit_update_is_atomic_scoped_and_revision_checked() {
        let directory = tempdir().expect("create atomic catalog edit database directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "client", &["shared", "other"]);
        let conflicted_id = "00000000-0000-0000-0000-000000000111";
        catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                conflicted_id,
                "shared",
                MemoryKind::Fact,
                &["x"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        let initial_events = catalog_edit_mutation_count(&store, "owner");
        let initial_sequence = catalog_edit_sequence(&store);
        let patch = || UpdatePatch {
            content: Some("updated".into()),
            title: None,
            kind: None,
            tags: None,
            confidence: None,
            importance: None,
            expires_at: None,
        };
        assert!(matches!(
            store.catalog_update_record(&owner, conflicted_id, "other", 1, patch()),
            Err(AppError::NotFound)
        ));
        assert_eq!(catalog_edit_mutation_count(&store, "owner"), initial_events);
        assert_eq!(catalog_edit_sequence(&store), initial_sequence);
        let unchanged = store
            .get_record(&owner, conflicted_id, "shared")
            .expect("read row after denied namespace update")
            .expect("row remains after denied namespace update");
        assert_eq!(
            (
                unchanged.namespace.as_str(),
                unchanged.content.as_str(),
                unchanged.revision
            ),
            ("shared", conflicted_id, 1)
        );
        assert!(matches!(
            store.catalog_update_record(&owner, conflicted_id, "shared", 2, patch()),
            Err(AppError::RevisionConflict {
                current_revision: 1
            })
        ));
        assert_eq!(catalog_edit_mutation_count(&store, "owner"), initial_events);
        assert_eq!(catalog_edit_sequence(&store), initial_sequence);
        let unchanged = store
            .get_record(&owner, conflicted_id, "shared")
            .expect("read row after stale revision")
            .expect("row remains after stale revision");
        assert_eq!(
            (
                unchanged.namespace.as_str(),
                unchanged.content.as_str(),
                unchanged.revision
            ),
            ("shared", conflicted_id, 1)
        );
        catalog_store_conflict(&store, "owner", conflicted_id, "shared");
        assert!(matches!(
            store.catalog_update_record(&owner, conflicted_id, "other", 1, patch()),
            Err(AppError::NotFound)
        ));
        assert!(matches!(
            store.catalog_update_record(&owner, conflicted_id, "shared", 1, patch()),
            Err(AppError::ReplicationConflict)
        ));
        assert_eq!(catalog_edit_mutation_count(&store, "owner"), initial_events);
        assert_eq!(catalog_edit_sequence(&store), initial_sequence);
        let unchanged = store
            .get_record(&owner, conflicted_id, "shared")
            .expect("read row after conflicted update")
            .expect("row remains after conflicted update");
        assert_eq!(
            (
                unchanged.namespace.as_str(),
                unchanged.content.as_str(),
                unchanged.revision
            ),
            ("shared", conflicted_id, 1)
        );
        for (id, expiry) in [
            (
                "00000000-0000-0000-0000-000000000113",
                Some("2000-01-01T00:00:00Z"),
            ),
            ("00000000-0000-0000-0000-000000000114", None),
        ] {
            catalog_store_save(
                &store,
                &owner,
                catalog_store_memory(
                    id,
                    "shared",
                    MemoryKind::Fact,
                    &["x"],
                    "2026-11-28T11:00:00Z",
                    expiry,
                ),
            );
        }
        store
            .delete_record(&owner, "00000000-0000-0000-0000-000000000114", "shared", 1)
            .expect("delete synthetic update-ineligible row");
        let before_ineligible_updates = catalog_edit_mutation_count(&store, "owner");
        let sequence_before_ineligible_updates = catalog_edit_sequence(&store);
        for id in [
            "00000000-0000-0000-0000-000000000113",
            "00000000-0000-0000-0000-000000000114",
        ] {
            catalog_store_conflict(&store, "owner", id, "shared");
            let mut ineligible_patch = patch();
            ineligible_patch.expires_at = Some(None);
            assert!(matches!(
                store.catalog_update_record(&owner, id, "shared", 1, ineligible_patch),
                Err(AppError::NotFound)
            ));
        }
        assert_eq!(
            catalog_edit_mutation_count(&store, "owner"),
            before_ineligible_updates
        );
        assert_eq!(
            catalog_edit_sequence(&store),
            sequence_before_ineligible_updates
        );
        let before_clean_events = catalog_edit_mutation_count(&store, "owner");
        let before_clean_sequence = catalog_edit_sequence(&store);
        let clean_id = "00000000-0000-0000-0000-000000000112";
        catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                clean_id,
                "shared",
                MemoryKind::Fact,
                &["x"],
                "2026-11-28T11:00:00Z",
                None,
            ),
        );
        let updated = store
            .catalog_update_record(
                &owner,
                clean_id,
                "shared",
                1,
                UpdatePatch {
                    content: Some("clean update".into()),
                    title: Some(Some("title".into())),
                    kind: None,
                    tags: Some(Vec::new()),
                    confidence: None,
                    importance: None,
                    expires_at: Some(None),
                },
            )
            .expect("commit selected-namespace revision-aware update");
        assert_eq!(updated.memory.id, clean_id);
        assert_eq!(updated.memory.namespace, "shared");
        assert_eq!(updated.memory.revision, 2);
        assert_eq!(updated.memory.content, "clean update");
        assert!(updated.memory.tags.is_empty());
        assert_eq!(updated.memory.expires_at, None);
        assert_eq!(
            catalog_edit_mutation_count(&store, "owner"),
            before_clean_events + 2
        );
        assert_eq!(catalog_edit_sequence(&store), before_clean_sequence + 2);
    }

    fn catalog_edit_content_patch(content: &str) -> UpdatePatch {
        UpdatePatch {
            content: Some(content.into()),
            title: None,
            kind: None,
            tags: None,
            confidence: None,
            importance: None,
            expires_at: None,
        }
    }

    #[test]
    fn catalog_edit_store_enforces_read_write_and_exact_namespace_authorization() {
        let directory = tempdir().expect("create catalog Store authorization test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "client", &["shared"]);
        let id = "00000000-0000-0000-0000-000000000501";
        catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                id,
                "shared",
                MemoryKind::Fact,
                &[],
                "2026-11-28T10:00:00Z",
                None,
            ),
        );
        let events = catalog_edit_mutation_count(&store, "owner");
        let sequence = catalog_edit_sequence(&store);
        let mut no_read = owner.clone();
        no_read.scopes.remove("memory:read");
        assert!(matches!(
            store.catalog_get_record(&no_read, id, "shared"),
            Err(AppError::Forbidden)
        ));
        let mut no_write = owner.clone();
        no_write.scopes.remove("memory:write");
        assert!(matches!(
            store.catalog_update_record(
                &no_write,
                id,
                "shared",
                1,
                catalog_edit_content_patch("denied")
            ),
            Err(AppError::Forbidden)
        ));
        let mut wildcard = owner.clone();
        wildcard.allowed_namespaces = std::collections::HashSet::from(["*".into()]);
        assert!(matches!(
            store.catalog_get_record(&wildcard, id, "shared"),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            store.catalog_update_record(
                &wildcard,
                id,
                "shared",
                1,
                catalog_edit_content_patch("denied")
            ),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            store.catalog_get_record(&owner, id, "hermes"),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            store.catalog_update_record(
                &owner,
                id,
                "hermes",
                1,
                catalog_edit_content_patch("denied")
            ),
            Err(AppError::Forbidden)
        ));
        assert!(matches!(
            store.catalog_get_record(&owner, id, " shared "),
            Err(AppError::InvalidArgument { .. })
        ));
        assert!(matches!(
            store.catalog_update_record(
                &owner,
                id,
                "shared",
                0,
                catalog_edit_content_patch("denied")
            ),
            Err(AppError::InvalidArgument { .. })
        ));
        assert_eq!(catalog_edit_mutation_count(&store, "owner"), events);
        assert_eq!(catalog_edit_sequence(&store), sequence);
        assert_eq!(
            store
                .get_record(&owner, id, "shared")
                .expect("read untouched authorized row")
                .expect("authorized row exists")
                .revision,
            1
        );
    }

    #[test]
    fn catalog_edit_canonical_corruption_fails_closed_and_absence_hides_conflicts() {
        let directory = tempdir().expect("create canonical detail corruption test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "client", &["shared"]);
        let id = "00000000-0000-0000-0000-000000000502";
        let original = catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                id,
                "shared",
                MemoryKind::Fact,
                &[],
                "2026-11-28T10:00:00Z",
                None,
            ),
        );
        let mut variants = Vec::new();
        let mut bad = original.clone();
        bad.id = "00000000-0000-0000-0000-000000000503".into();
        variants.push(bad);
        let mut bad = original.clone();
        bad.namespace = "hermes".into();
        variants.push(bad);
        let mut bad = original.clone();
        bad.deleted_at = Some("2026-11-28T10:00:00Z".into());
        variants.push(bad);
        let mut bad = original.clone();
        bad.created_at = "corrupt".into();
        variants.push(bad);
        let mut bad = original.clone();
        bad.updated_at = "corrupt".into();
        variants.push(bad);
        let mut bad = original.clone();
        bad.expires_at = Some("corrupt".into());
        variants.push(bad);
        let events = catalog_edit_mutation_count(&store, "owner");
        let sequence = catalog_edit_sequence(&store);
        for bad in variants {
            store
                .lock()
                .expect("lock run-owned corruption fixture")
                .execute(
                    "UPDATE memories SET memory_json=? WHERE owner_id=? AND memory_id=?",
                    params![
                        serde_json::to_string(&bad).expect("encode synthetic corrupt body"),
                        "owner",
                        id
                    ],
                )
                .expect("replace synthetic canonical JSON");
            assert!(matches!(
                store.catalog_get_record(&owner, id, "shared"),
                Err(AppError::TemporarilyUnavailable)
            ));
            assert!(matches!(
                store.catalog_update_record(
                    &owner,
                    id,
                    "shared",
                    1,
                    catalog_edit_content_patch("must not write")
                ),
                Err(AppError::TemporarilyUnavailable)
            ));
            assert_eq!(catalog_edit_mutation_count(&store, "owner"), events);
            assert_eq!(catalog_edit_sequence(&store), sequence);
        }
        store
            .lock()
            .expect("lock absent canonical fixture")
            .execute(
                "UPDATE memories SET memory_json=NULL WHERE owner_id=? AND memory_id=?",
                params!["owner", id],
            )
            .expect("make synthetic canonical body absent");
        catalog_store_conflict(&store, "owner", id, "shared");
        let (memory, conflict) = store
            .catalog_get_record(&owner, id, "shared")
            .expect("absent canonical body is not a detail");
        assert!(memory.is_none());
        assert!(!conflict);
        assert!(matches!(
            store.catalog_update_record(
                &owner,
                id,
                "shared",
                1,
                catalog_edit_content_patch("must not write")
            ),
            Err(AppError::NotFound)
        ));
        assert_eq!(catalog_edit_mutation_count(&store, "owner"), events);
        assert_eq!(catalog_edit_sequence(&store), sequence);
    }

    #[test]
    fn catalog_edit_revision_overflow_rolls_back_without_sequence_or_event() {
        let directory = tempdir().expect("create revision overflow test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "client", &["shared"]);
        let id = "00000000-0000-0000-0000-000000000504";
        let memory = catalog_store_memory(
            id,
            "shared",
            MemoryKind::Fact,
            &[],
            "2026-11-28T10:00:00Z",
            None,
        );
        let mut memory = catalog_store_save(&store, &owner, memory);
        memory.revision = i64::MAX;
        store
            .lock()
            .expect("lock run-owned revision boundary fixture")
            .execute(
                "UPDATE memories SET memory_json=?,revision=? WHERE owner_id=? AND memory_id=?",
                params![
                    serde_json::to_string(&memory).expect("encode max-revision canonical fixture"),
                    i64::MAX,
                    "owner",
                    id
                ],
            )
            .expect("set synthetic canonical revision boundary after revision-one save");
        let events = catalog_edit_mutation_count(&store, "owner");
        let sequence = catalog_edit_sequence(&store);
        assert!(matches!(
            store.catalog_update_record(
                &owner,
                id,
                "shared",
                i64::MAX,
                catalog_edit_content_patch("overflow must not commit")
            ),
            Err(AppError::TemporarilyUnavailable)
        ));
        assert_eq!(catalog_edit_mutation_count(&store, "owner"), events);
        assert_eq!(catalog_edit_sequence(&store), sequence);
        let current = store
            .get_record(&owner, id, "shared")
            .expect("read row after checked overflow")
            .expect("overflow did not remove canonical row");
        assert_eq!(current.revision, i64::MAX);
        assert_eq!(current.content, id);
    }

    #[test]
    fn catalog_edit_concurrent_same_revision_has_exactly_one_committed_update() {
        let directory = tempdir().expect("create concurrent catalog edit test directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "client", &["shared"]);
        let id = "00000000-0000-0000-0000-000000000505";
        catalog_store_save(
            &store,
            &owner,
            catalog_store_memory(
                id,
                "shared",
                MemoryKind::Fact,
                &[],
                "2026-11-28T10:00:00Z",
                None,
            ),
        );
        let events = catalog_edit_mutation_count(&store, "owner");
        let sequence = catalog_edit_sequence(&store);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(3));
        let mut workers = Vec::new();
        for content in ["concurrent edit A", "concurrent edit B"] {
            let store = store.clone();
            let auth = owner.clone();
            let start = barrier.clone();
            workers.push(std::thread::spawn(move || {
                start.wait();
                store.catalog_update_record(
                    &auth,
                    id,
                    "shared",
                    1,
                    catalog_edit_content_patch(content),
                )
            }));
        }
        barrier.wait();
        let results: Vec<_> = workers
            .into_iter()
            .map(|worker| worker.join().expect("join synthetic edit worker"))
            .collect();
        assert_eq!(results.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            results
                .iter()
                .filter(|result| matches!(
                    result,
                    Err(AppError::RevisionConflict {
                        current_revision: 2
                    })
                ))
                .count(),
            1
        );
        assert_eq!(catalog_edit_mutation_count(&store, "owner"), events + 1);
        assert_eq!(catalog_edit_sequence(&store), sequence + 1);
        let current = store
            .get_record(&owner, id, "shared")
            .expect("read winning concurrent edit")
            .expect("winning row exists");
        assert_eq!(current.revision, 2);
        assert_eq!(current.namespace, "shared");
        assert!(["concurrent edit A", "concurrent edit B"].contains(&current.content.as_str()));
    }

    fn auth(owner: &str, client: &str) -> AuthContext {
        AuthContext {
            owner_id: owner.into(),
            client_id: client.into(),
            scopes: HashSet::from([
                "memory:read".into(),
                "memory:write".into(),
                "memory:delete".into(),
            ]),
            allowed_namespaces: HashSet::from(["shared".into()]),
            token_fingerprint: "hash".into(),
        }
    }

    fn record(content: &str) -> Memory {
        Memory {
            id: Uuid::now_v7().to_string(),
            namespace: "shared".into(),
            content: content.into(),
            title: None,
            kind: MemoryKind::Fact,
            tags: vec!["test".into()],
            confidence: 1.0,
            importance: 0.5,
            provenance: Provenance::UserStated,
            source_client: "".into(),
            created_at: now_rfc3339(),
            updated_at: now_rfc3339(),
            expires_at: None,
            revision: 1,
            deleted_at: None,
            version_event_id: None,
        }
    }

    #[test]
    fn operational_snapshot_reports_queue_lag_and_persisted_sync_time() {
        let directory = tempdir().expect("temporary directory");
        let database = directory.path().join("metrics.duckdb");
        let store = Store::open(&database, "metrics-replica", 100).expect("open store");
        store
            .save_record(&auth("owner-a", "cue"), record("queued event"), None, "")
            .expect("save local event");

        let pending = store
            .operational_snapshot(Some("peer-replica"))
            .expect("pending metrics");
        assert_eq!(pending.replication_queue_depth, 1);
        assert_eq!(pending.replication_lag_events, 1);
        assert!(pending.replication_lag_seconds >= 0);

        store
            .acknowledge_outbound("peer-replica", 1)
            .expect("acknowledge event");
        store
            .record_successful_sync()
            .expect("record successful sync");
        let synchronized = store
            .operational_snapshot(Some("peer-replica"))
            .expect("synchronized metrics");
        assert_eq!(synchronized.replication_queue_depth, 0);
        assert_eq!(synchronized.replication_lag_events, 0);
        assert!(synchronized.last_successful_sync_at.is_some());
        drop(store);

        let reopened = Store::open(&database, "metrics-replica", 100).expect("reopen store");
        assert!(
            reopened
                .operational_snapshot(Some("peer-replica"))
                .expect("reopened metrics")
                .last_successful_sync_at
                .is_some()
        );
    }

    #[test]
    fn receiver_side_snapshot_reports_trusted_peer_pending_and_drains_on_ack() {
        let directory = tempdir().expect("temporary directory");
        let cloud = Store::open(&directory.path().join("cloud.duckdb"), "cloud-stable", 100)
            .expect("open cloud receiver replica");
        let local = Store::open(&directory.path().join("local.duckdb"), "local-stable", 100)
            .expect("open local replica");
        let owner = auth("owner-a", "cue");
        cloud
            .save_record(&owner, record("cloud event one"), None, "")
            .expect("save first cloud event");
        cloud
            .save_record(&owner, record("cloud event two"), None, "")
            .expect("save second cloud event");

        // The receiver-only direction is keyed by the trusted peer: two
        // unacknowledged cloud-originated events report two pending.
        let pending = cloud
            .operational_snapshot(Some("local-stable"))
            .expect("receiver pending metrics");
        assert_eq!(pending.replication_queue_depth, 2);
        assert_eq!(pending.replication_lag_events, 2);
        assert!(pending.replication_lag_seconds >= 0);
        // No configured peer direction still reports zero, not measured pending.
        let unconfigured = cloud
            .operational_snapshot(None)
            .expect("unconfigured metrics");
        assert_eq!(unconfigured.replication_queue_depth, 0);
        assert_eq!(unconfigured.replication_lag_events, 0);
        assert_eq!(unconfigured.replication_lag_seconds, 0);

        // Deliver the batch to the peer twice: duplicates apply once, so the
        // receiver-side pending count does not double.
        let batch = cloud
            .pending_events("local-stable", 128)
            .expect("cloud outbound batch");
        assert_eq!(batch.len(), 2);
        local
            .receive_replication_exchange("cloud-stable", 0, &batch, 128)
            .expect("first delivery");
        local
            .receive_replication_exchange("cloud-stable", 0, &batch, 128)
            .expect("duplicate delivery");
        assert_eq!(
            local.inbound_cursor("cloud-stable").expect("local cursor"),
            2
        );
        let still_pending = cloud
            .operational_snapshot(Some("local-stable"))
            .expect("pending after duplicates");
        assert_eq!(still_pending.replication_queue_depth, 2);
        assert_eq!(still_pending.replication_lag_events, 2);

        // The peer's acknowledgement drains the receiver pending count to zero.
        cloud
            .acknowledge_outbound("local-stable", 2)
            .expect("acknowledge cloud events");
        let drained = cloud
            .operational_snapshot(Some("local-stable"))
            .expect("drained metrics");
        assert_eq!(drained.replication_queue_depth, 0);
        assert_eq!(drained.replication_lag_events, 0);
        assert_eq!(drained.replication_lag_seconds, 0);
    }

    #[test]
    fn busy_snapshot_fails_fast_while_writer_holds_the_lock() {
        let directory = tempdir().expect("temporary directory");
        let store = Store::open(
            &directory.path().join("liveness.duckdb"),
            "liveness-replica",
            100,
        )
        .expect("open store");
        // A bulk save, backfill, or replication exchange holds the
        // single-writer guard across synchronous embedding inference; the
        // health path must fail fast instead of queueing behind it.
        let _writer = store.lock().expect("hold single-writer guard");
        let started = Instant::now();
        let busy = store.try_operational_snapshot(None);
        assert!(
            matches!(busy, Err(AppError::TemporarilyUnavailable)),
            "contended snapshot must surface busy, got {busy:?}"
        );
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "contended snapshot must return within the probe budget"
        );
        drop(_writer);
        assert!(
            store.try_operational_snapshot(None).is_ok(),
            "uncontended snapshot must succeed"
        );
    }

    #[test]
    fn retention_collection_tombstones_expired_records_and_removes_derived_embeddings() {
        let directory = tempdir().expect("temporary directory");
        let store = Store::open(
            &directory.path().join("expiry.duckdb"),
            "expiry-replica",
            100,
        )
        .expect("open store");
        let owner = auth("owner", "cue");
        let mut expired = record("expired secret text");
        expired.expires_at = Some("2000-01-01T00:00:00Z".into());
        let (saved, _) = store
            .save_record(&owner, expired, None, "")
            .expect("save expired memory");
        {
            let connection = store.lock().expect("lock store");
            connection
                .execute(
                    "INSERT INTO memory_embeddings(owner_id,namespace,memory_id,model_name,model_version,dimension,revision,embedding_json) VALUES (?,?,?,?,?,?,?,?)",
                    params!["owner", "shared", saved.id, "test", "1", 3, saved.revision, "[1.0,0.0,0.0]"],
                )
                .expect("insert derived embedding");
        }

        let summary = store
            .collect_expired_and_compact()
            .expect("collect expired record");
        assert_eq!(summary.expired_records, 1);
        assert!(
            store
                .get_record(&owner, &saved.id, "shared")
                .expect("get deleted record")
                .is_none()
        );
        let connection = store.lock().expect("lock store");
        let embeddings: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM memory_embeddings WHERE memory_id=?",
                params![saved.id],
                |row| row.get(0),
            )
            .expect("count derived embeddings");
        assert_eq!(embeddings, 0);
        let tombstone_count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM mutation_log WHERE memory_id=? AND operation='\"delete\"'",
                params![saved.id],
                |row| row.get(0),
            )
            .expect("count deletion tombstones");
        assert_eq!(tombstone_count, 1);
    }

    #[test]
    fn retention_prunes_aged_history_for_stale_peers_and_preserves_current_state() {
        let directory = tempdir().expect("temporary directory");
        let database = directory.path().join("compaction.duckdb");
        let store = Store::open(&database, "compact-replica", 100).expect("open store");
        let owner = auth("owner", "cue");
        let (created, _) = store
            .save_record(&owner, record("original content"), None, "")
            .expect("save original");
        store
            .update_record(
                &owner,
                &created.id,
                "shared",
                created.revision,
                UpdatePatch {
                    content: Some("replacement content".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("update record");
        store
            .acknowledge_outbound("peer-replica", 1)
            .expect("create a peer cursor older than the eventual watermark");

        let old_timestamp = "2000-01-01T00:00:00Z";
        let events = store.events_after(0, 10).expect("read local events");
        let latest_event_id = events.last().expect("latest event").event_id.clone();
        let connection = store.lock().expect("lock store");
        for mut event in events {
            event.created_at = old_timestamp.into();
            connection
                .execute(
                    "UPDATE mutation_log SET created_at=?,event_json=? WHERE event_id=?",
                    params![
                        old_timestamp,
                        serde_json::to_string(&event).expect("serialize old event"),
                        event.event_id
                    ],
                )
                .expect("age mutation event");
        }
        drop(connection);

        let summary = store
            .collect_expired_and_compact()
            .expect("compact the expired event prefix");
        assert_eq!(summary.purged_mutation_events, 2);
        assert!(
            store.events_after(1, 10).is_err(),
            "an inbound cursor below the watermark must require re-seeding"
        );
        assert!(
            store.pending_events("peer-replica", 10).is_err(),
            "an unacknowledged outbound peer below the watermark must fail closed"
        );
        assert!(
            matches!(
                crate::replication::receive_exchange(
                    &store,
                    crate::replication::SyncRequest {
                        source_replica_id: "peer-replica".into(),
                        remote_cursor: 1,
                        events: Vec::new(),
                    },
                ),
                Err(AppError::TemporarilyUnavailable)
            ),
            "the replication exchange must reject an inbound cursor below the watermark"
        );
        let peer_path = directory.path().join("peer.duckdb");
        let stale_peer_id = "stale-peer-exchange";
        let peer = Store::open(&peer_path, stale_peer_id, 100).expect("open peer replica");
        let (peer_record, _) = peer
            .save_record(&owner, record("peer event during stale exchange"), None, "")
            .expect("save peer event");
        let pending_before = peer
            .pending_events("compact-replica", 10)
            .expect("peer event to send");
        let receiver_peer_rows_before: i64 = store
            .lock()
            .expect("lock compacted store")
            .query_row(
                "SELECT COUNT(*) FROM replica_state WHERE peer_replica_id=?",
                params![stale_peer_id],
                |row| row.get(0),
            )
            .expect("count receiver peer rows");
        assert_eq!(receiver_peer_rows_before, 0);
        let stale_request = crate::replication::SyncRequest {
            source_replica_id: stale_peer_id.into(),
            remote_cursor: 1,
            events: pending_before.clone(),
        };
        assert!(matches!(
            crate::replication::receive_exchange(&store, stale_request),
            Err(AppError::TemporarilyUnavailable)
        ));
        assert!(matches!(
            store.apply_replication_response(stale_peer_id, 1, &pending_before),
            Err(AppError::TemporarilyUnavailable)
        ));
        assert_eq!(
            store
                .inbound_cursor(stale_peer_id)
                .expect("receiver inbound cursor"),
            0
        );
        assert!(
            store
                .get_record(&owner, &peer_record.id, "shared")
                .expect("check rejected peer record")
                .is_none()
        );
        let pending_after = peer
            .pending_events("compact-replica", 10)
            .expect("peer event remains queued");
        assert_eq!(
            pending_before
                .iter()
                .map(|event| event.event_id.as_str())
                .collect::<Vec<_>>(),
            pending_after
                .iter()
                .map(|event| event.event_id.as_str())
                .collect::<Vec<_>>()
        );
        assert_eq!(
            peer.inbound_cursor("compact-replica")
                .expect("sender inbound cursor"),
            0
        );
        let receiver_peer_rows_after: i64 = store
            .lock()
            .expect("lock compacted store")
            .query_row(
                "SELECT COUNT(*) FROM replica_state WHERE peer_replica_id=?",
                params![stale_peer_id],
                |row| row.get(0),
            )
            .expect("count receiver peer rows after rejection");
        assert_eq!(receiver_peer_rows_after, receiver_peer_rows_before);
        drop(peer);

        let connection = store.lock().expect("lock compacted store");
        let watermark: i64 = connection
            .query_row(
                "SELECT pruned_through FROM event_log_watermarks WHERE origin_replica_id='compact-replica'",
                [],
                |row| row.get(0),
            )
            .expect("read local watermark");
        assert_eq!(watermark, 2);
        let retained: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM mutation_log WHERE origin_replica_id='compact-replica'",
                [],
                |row| row.get(0),
            )
            .expect("count retained events");
        assert_eq!(
            retained, 0,
            "even the current version's history row expires"
        );
        let (memory_json, snapshot_json): (String, String) = connection
            .query_row(
                "SELECT memory_json,current_version_event_json FROM memories WHERE owner_id=? AND memory_id=?",
                params![owner.owner_id, created.id],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("read canonical current record and event snapshot");
        let current: Memory = serde_json::from_str(&memory_json).expect("decode current memory");
        assert_eq!(current.content, "replacement content");
        let snapshot: MutationEvent =
            serde_json::from_str(&snapshot_json).expect("decode current event snapshot");
        assert_eq!(snapshot.event_id, latest_event_id);
        assert!(matches!(
            snapshot.payload,
            MutationPayload::Record(ref memory) if memory.content == "replacement content"
        ));
        drop(connection);
        drop(store);
        let backup = directory.path().join("current-state.backup.duckdb");
        let restored_path = directory.path().join("current-state.restored.duckdb");
        let backed_up = crate::backup::backup_database(&database, &backup)
            .expect("back up current state after pruning its history row");
        let restored = crate::backup::restore_database(&backup, &restored_path, true)
            .expect("restore the verified current-state snapshot");
        assert_eq!(restored, backed_up);
        let reloaded = Store::open(&restored_path, "compact-replica", 100)
            .expect("open restored snapshot with its original identity");
        let current = reloaded
            .get_record(&owner, &created.id, "shared")
            .expect("read restored canonical current record")
            .expect("current record remains present");
        assert_eq!(current.content, "replacement content");
        assert!(
            reloaded.pending_events("peer-replica", 10).is_err(),
            "restore preserves the stale peer cursor; operator re-seed is still required"
        );
    }

    #[test]
    fn exact_vector_scan_is_owner_namespace_expiry_and_tombstone_safe() {
        let dir = tempdir().expect("temp dir");
        let store = Store::open(&dir.path().join("exact.duckdb"), "replica-exact", 100)
            .expect("open store");
        let owner_a = auth("owner-a", "cue");
        let mut private_auth = owner_a.clone();
        private_auth.allowed_namespaces.insert("private".into());
        let owner_b = auth("owner-b", "hermes");

        let (shared, _) = store
            .save_record(&owner_a, record("owner A shared vehicle"), None, "")
            .expect("save shared memory");
        let mut private_record = record("owner A private vehicle");
        private_record.namespace = "private".into();
        let (private, _) = store
            .save_record(&private_auth, private_record, None, "")
            .expect("save private memory");
        let (other_owner, _) = store
            .save_record(&owner_b, record("owner B shared vehicle"), None, "")
            .expect("save other owner's memory");
        let mut expired_record = record("expired shared vehicle");
        expired_record.expires_at = Some("2000-01-01T00:00:00Z".into());
        let (expired, _) = store
            .save_record(&owner_a, expired_record, None, "")
            .expect("save expired memory");

        let model = EmbeddingModel {
            name: "exact-scan-test".into(),
            version: "1".into(),
            dimension: 3,
        };
        {
            let connection = store.lock().expect("lock store");
            for (owner, memory, vector) in [
                ("owner-a", &shared, [1.0, 0.0, 0.0]),
                ("owner-a", &private, [0.0, 1.0, 0.0]),
                ("owner-b", &other_owner, [1.0, 0.0, 0.0]),
                ("owner-a", &expired, [1.0, 0.0, 0.0]),
            ] {
                upsert_persisted_embedding(
                    &connection,
                    owner,
                    &memory.namespace,
                    &memory.id,
                    memory.revision,
                    &model,
                    &vector,
                )
                .expect("persist test embedding");
            }

            let shared_scores =
                exact_vector_scores(&connection, "owner-a", "shared", &model, &[1.0, 0.0, 0.0])
                    .expect("exact shared scan");
            assert_eq!(
                shared_scores.keys().cloned().collect::<HashSet<_>>(),
                HashSet::from([shared.id.clone()])
            );
            let private_scores =
                exact_vector_scores(&connection, "owner-a", "private", &model, &[0.0, 1.0, 0.0])
                    .expect("exact private scan");
            assert_eq!(
                private_scores.keys().cloned().collect::<HashSet<_>>(),
                HashSet::from([private.id.clone()])
            );
        }

        store
            .delete_record(&owner_a, &shared.id, "shared", 1)
            .expect("delete shared memory");
        let connection = store.lock().expect("lock store after delete");
        assert!(
            exact_vector_scores(&connection, "owner-a", "shared", &model, &[1.0, 0.0, 0.0],)
                .expect("exact scan after delete")
                .is_empty()
        );
    }

    #[test]
    fn semantic_search_uses_exact_scoped_fallback_when_vss_is_unavailable() {
        struct FallbackEmbeddingProvider;

        impl EmbeddingProvider for FallbackEmbeddingProvider {
            fn model(&self) -> EmbeddingModel {
                EmbeddingModel {
                    name: "fallback-search-test".into(),
                    version: "1".into(),
                    dimension: 3,
                }
            }

            fn embed(&self, text: &str) -> Result<Vec<f32>, String> {
                if text.to_lowercase().contains("sparrow") || text.to_lowercase().contains("avian")
                {
                    Ok(vec![1.0, 0.0, 0.0])
                } else {
                    Ok(vec![0.0, 1.0, 0.0])
                }
            }
        }

        let dir = tempdir().expect("temp dir");
        let store = Store::open(&dir.path().join("fallback.duckdb"), "replica-fallback", 100)
            .expect("open store");
        let owner = auth("owner-a", "cue");
        store
            .configure_embeddings(Arc::new(FallbackEmbeddingProvider))
            .expect("configure test embeddings");
        let (saved, _) = store
            .save_record(&owner, record("A sparrow visits the courtyard"), None, "")
            .expect("save semantic memory");
        let (expired, _) = store
            .save_record(
                &owner,
                record("A sparrow memory that should expire"),
                None,
                "",
            )
            .expect("save expiring semantic memory");
        {
            let connection = store.lock().expect("lock store to expire memory");
            connection
                .execute(
                    "UPDATE memories SET expires_at='2000-01-01T00:00:00Z' WHERE owner_id=? AND memory_id=?",
                    params![owner.owner_id, expired.id],
                )
                .expect("expire test memory");
        }
        let vector_table = vector_scope_table(&owner.owner_id, "shared");
        let fts_table = fts_scope_table(&owner.owner_id, "shared");
        store.vss_available.store(false, Ordering::Relaxed);

        let query_embedding = [1.0, 0.0, 0.0];
        let result = store
            .search_records_semantic(SearchRequest {
                auth: &owner,
                namespace: "shared",
                query: "avian",
                kinds: None,
                tags_any: None,
                query_embedding: Some(&query_embedding),
                page: SearchPage {
                    offset: 0,
                    limit: 8,
                },
            })
            .expect("exact semantic fallback search");
        assert_eq!(result.search_mode, SearchMode::Hybrid);
        assert_eq!(result.results.len(), 1);
        assert_eq!(result.results[0].memory.id, saved.id);
        assert_eq!(
            result.results[0].match_reason.as_deref(),
            Some("semantic vector similarity")
        );
        assert_eq!(store.search_engine(), "exact_scoped_vector_scan");

        // Keep the projection-mismatch probe independent from the expired-row purge above.
        {
            let connection = store
                .lock()
                .expect("lock expired fixture before projection-mismatch check");
            connection
                .execute(
                    "UPDATE memories SET deleted_at=CAST(CURRENT_TIMESTAMP AS VARCHAR) WHERE owner_id=? AND memory_id=?",
                    params![owner.owner_id, expired.id],
                )
                .expect("exclude expired fixture from later purge");
        }

        store.vss_available.store(true, Ordering::Relaxed);
        {
            let vector_connection = store
                .vector_connection
                .lock()
                .expect("lock vector projection");
            vector_connection
                .execute_batch(&format!(
                    "INSERT INTO {vector_table} VALUES ('projection-orphan', [0.0, 1.0, 0.0]);"
                ))
                .expect("add mismatched projection row");
        }
        let fallback_result = store
            .search_records_semantic(SearchRequest {
                auth: &owner,
                namespace: "shared",
                query: "avian",
                kinds: None,
                tags_any: None,
                query_embedding: Some(&query_embedding),
                page: SearchPage {
                    offset: 0,
                    limit: 8,
                },
            })
            .expect("exact fallback after HNSW projection mismatch");
        assert_eq!(fallback_result.results[0].memory.id, saved.id);
        let metrics = store
            .operational_snapshot(None)
            .expect("read semantic-search metrics");
        assert_eq!(metrics.hnsw_search_attempts, 1);
        assert_eq!(metrics.hnsw_exact_fallbacks, 1);
        assert_eq!(metrics.hnsw_exact_fallback_rate, 1.0);
        assert_eq!(metrics.hnsw_index_estimated_bytes, 2 * 3 * 12);

        let connection = store.lock().expect("lock store after expiry purge");
        let persisted_count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM memory_embeddings WHERE owner_id=? AND namespace='shared' AND memory_id=?",
                params![owner.owner_id, expired.id],
                |row| row.get(0),
            )
            .expect("count expired persisted embeddings");
        assert_eq!(persisted_count, 0, "expired embedding cache is removed");
        if store.fts_available() {
            let fts_count: i64 = connection
                .query_row(
                    &format!("SELECT COUNT(*) FROM {fts_table} WHERE document_id=?"),
                    params![expired.id],
                    |row| row.get(0),
                )
                .expect("count expired FTS documents");
            assert_eq!(fts_count, 0, "expired FTS document is removed");
        }
        let vector_connection = store
            .vector_connection
            .lock()
            .expect("lock vector projection after expiry purge");
        let vector_count: i64 = vector_connection
            .query_row(
                &format!("SELECT COUNT(*) FROM {vector_table} WHERE memory_id=?"),
                params![expired.id],
                |row| row.get(0),
            )
            .expect("count expired projected vectors");
        assert_eq!(vector_count, 0, "expired live vector row is removed");
    }

    #[test]
    fn owner_scope_revision_update_and_delete_are_enforced() {
        let dir = tempdir().expect("temp dir");
        let store =
            Store::open(&dir.path().join("memory.duckdb"), "replica-a", 100).expect("open store");
        let owner_a = auth("owner-a", "cue");
        let owner_b = auth("owner-b", "hermes");
        let (created, was_created) = store
            .save_record(&owner_a, record("Cantonese voice practice"), None, "")
            .expect("save");
        assert!(was_created);
        assert!(
            store
                .get_record(&owner_b, &created.id, "shared")
                .expect("scoped get")
                .is_none()
        );
        let updated = store
            .update_record(
                &owner_a,
                &created.id,
                "shared",
                1,
                UpdatePatch {
                    content: Some("Cantonese voice pitch practice".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("update");
        assert_eq!(updated.memory.revision, 2);
        assert!(matches!(
            store.update_record(
                &owner_a,
                &created.id,
                "shared",
                1,
                UpdatePatch {
                    content: Some("stale".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None
                }
            ),
            Err(AppError::RevisionConflict { .. })
        ));
        store
            .delete_record(&owner_a, &created.id, "shared", 2)
            .expect("delete");
        assert!(
            store
                .get_record(&owner_a, &created.id, "shared")
                .expect("get after delete")
                .is_none()
        );
    }

    #[test]
    fn idempotent_save_returns_original_and_rejects_changed_payload() {
        let dir = tempdir().expect("temp dir");
        let store =
            Store::open(&dir.path().join("memory.duckdb"), "replica-a", 100).expect("open store");
        let owner = auth("owner-a", "cue");
        let (saved, _) = store
            .save_record(&owner, record("same"), Some("request-1"), "fingerprint-a")
            .expect("first save");
        let (again, created) = store
            .save_record(
                &owner,
                record("ignored duplicate"),
                Some("request-1"),
                "fingerprint-a",
            )
            .expect("retry");
        assert!(!created);
        assert_eq!(again.id, saved.id);
        assert!(matches!(
            store.save_record(
                &owner,
                record("changed"),
                Some("request-1"),
                "fingerprint-b"
            ),
            Err(AppError::IdempotencyConflict)
        ));
    }

    #[test]
    fn concurrent_updates_require_resolution_and_converge() {
        let dir = tempdir().expect("temp dir");
        let store_a = Store::open(&dir.path().join("a.duckdb"), "replica-a", 100).expect("store a");
        let store_b = Store::open(&dir.path().join("b.duckdb"), "replica-b", 100).expect("store b");
        let owner = auth("owner-a", "cue");
        let (created, _) = store_a
            .save_record(&owner, record("base version"), None, "")
            .expect("initial save");
        let first_a = store_a
            .pending_events("replica-b", 100)
            .expect("initial event");
        assert_eq!(
            store_b
                .apply_remote_events("replica-a", &first_a)
                .expect("replicate initial"),
            1
        );
        store_a
            .acknowledge_outbound("replica-b", 1)
            .expect("ack initial");

        store_a
            .update_record(
                &owner,
                &created.id,
                "shared",
                1,
                UpdatePatch {
                    content: Some("branch from A".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("update A");
        store_b
            .update_record(
                &owner,
                &created.id,
                "shared",
                1,
                UpdatePatch {
                    content: Some("branch from B".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("update B");

        let branch_b = store_b
            .pending_events("replica-a", 100)
            .expect("B branch event");
        assert_eq!(branch_b.len(), 1);
        store_a
            .apply_remote_events("replica-b", &branch_b)
            .expect("detect conflict at A");
        assert_eq!(store_a.conflict_count().expect("conflict count"), 1);
        assert!(matches!(
            store_a.update_record(
                &owner,
                &created.id,
                "shared",
                2,
                UpdatePatch {
                    content: Some("blocked".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None
                }
            ),
            Err(AppError::ReplicationConflict)
        ));

        store_a
            .resolve_conflict(
                "owner-a",
                &created.id,
                &branch_b[0].event_id,
                "test-operator",
            )
            .expect("resolve choosing B");
        assert_eq!(store_a.conflict_count().expect("resolved count"), 0);
        let resolution_and_branch = store_a
            .pending_events("replica-b", 100)
            .expect("resolution events");
        assert_eq!(resolution_and_branch.len(), 2);
        store_b
            .apply_remote_events("replica-a", &resolution_and_branch)
            .expect("replicate conflict and resolution");
        assert_eq!(store_b.conflict_count().expect("peer conflict count"), 0);
        assert_eq!(
            store_a
                .get_record(&owner, &created.id, "shared")
                .expect("A resolved record")
                .expect("A exists")
                .content,
            "branch from B"
        );
        assert_eq!(
            store_b
                .get_record(&owner, &created.id, "shared")
                .expect("B resolved record")
                .expect("B exists")
                .content,
            "branch from B"
        );
    }

    #[test]
    fn fts_unicode_projection_refreshes_on_mutation_and_rebuilds_after_restart() {
        let dir = tempdir().expect("temp dir");
        let path = dir.path().join("fts.duckdb");
        let owner = auth("owner-a", "cue");
        let store = Store::open(&path, "replica-fts", 100).expect("open store");
        if !store.fts_available() {
            eprintln!("DuckDB FTS is not installed; skipping FTS-specific checks");
            return;
        }

        let (created, _) = store
            .save_record(&owner, record("東京 café"), None, "")
            .expect("save Unicode memory");
        assert!(
            store.fts_available(),
            "FTS was disabled during save refresh"
        );
        assert_eq!(
            store
                .get_record(&owner, &created.id, "shared")
                .expect("read canonical Unicode memory")
                .expect("canonical memory exists")
                .content,
            "東京 café"
        );
        let found = store
            .search_records(
                &owner,
                "shared",
                "café",
                None,
                None,
                SearchPage {
                    offset: 0,
                    limit: 10,
                },
            )
            .expect("search Unicode token");
        assert_eq!(found.results.len(), 1);
        assert_eq!(
            found.results[0].match_reason.as_deref(),
            Some("DuckDB FTS BM25 lexical match")
        );

        store
            .update_record(
                &owner,
                &created.id,
                "shared",
                1,
                UpdatePatch {
                    content: Some("mañana renewal".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("update Unicode memory");
        assert!(
            store
                .search_records(
                    &owner,
                    "shared",
                    "café",
                    None,
                    None,
                    SearchPage {
                        offset: 0,
                        limit: 10
                    },
                )
                .expect("search old term")
                .results
                .is_empty()
        );
        let updated = store
            .search_records(
                &owner,
                "shared",
                "mañana",
                None,
                None,
                SearchPage {
                    offset: 0,
                    limit: 10,
                },
            )
            .expect("search refreshed term");
        assert_eq!(updated.results.len(), 1);
        assert_eq!(
            updated.results[0].match_reason.as_deref(),
            Some("DuckDB FTS BM25 lexical match")
        );

        drop(store);
        let restarted = Store::open(&path, "replica-fts", 100).expect("reopen store");
        assert!(restarted.fts_available());
        assert_eq!(
            restarted
                .search_records(
                    &owner,
                    "shared",
                    "mañana",
                    None,
                    None,
                    SearchPage {
                        offset: 0,
                        limit: 10
                    },
                )
                .expect("search after FTS rebuild")
                .results
                .len(),
            1
        );
        restarted
            .delete_record(&owner, &created.id, "shared", 2)
            .expect("delete Unicode memory");
        assert!(
            restarted
                .search_records(
                    &owner,
                    "shared",
                    "mañana",
                    None,
                    None,
                    SearchPage {
                        offset: 0,
                        limit: 10
                    },
                )
                .expect("search after deletion")
                .results
                .is_empty()
        );
    }

    fn transfer_helpers_insert_ledger(
        tx: &Transaction<'_>,
        owner_id: &str,
        client_id: &str,
        request_id: &str,
        fingerprint: &str,
        result_json: &str,
    ) -> duckdb::Result<()> {
        tx.execute(
        "INSERT INTO idempotency_ledger(owner_id,client_id,client_request_id,request_fingerprint,result_json,event_id) VALUES (?,?,?,?,?,?)",
        params![owner_id, client_id, request_id, fingerprint, result_json, format!("test-event-{request_id}")],
    )?;
        Ok(())
    }

    fn transfer_helpers_insert_memory_row(
        tx: &Transaction<'_>,
        owner_id: &str,
        row_memory_id: &str,
        row_namespace: &str,
        memory_json: &str,
        metadata: (i64, Option<&str>, Option<&str>, &str),
    ) -> duckdb::Result<()> {
        let (persisted_revision, row_deleted_at, derived_expires_at, base_event_id) = metadata;
        tx.execute(
        "INSERT INTO memories(owner_id,memory_id,namespace,memory_json,content,title,tags,expires_at,deleted_at,revision,version_event_id) VALUES (?,?,?, ?,NULL,NULL,NULL,?,?,?,?)",
        params![
            owner_id,
            row_memory_id,
            row_namespace,
            memory_json,
            derived_expires_at,
            row_deleted_at,
            persisted_revision,
            base_event_id,
        ],
    )?;
        Ok(())
    }

    #[test]
    fn transfer_helpers_preserve_legacy_save_replay_mismatch_and_memory_ledger() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let context = auth("transfer-save-owner", "transfer-save-client");

        let (saved, created) = store
            .save_record(
                &context,
                record("original save"),
                Some("save-key"),
                "save-fp",
            )
            .expect("initial save");
        assert!(created);

        let (replayed, created) = store
            .save_record(
                &context,
                record("must not replace replay"),
                Some("save-key"),
                "save-fp",
            )
            .expect("same-key replay");
        assert!(!created);
        assert_eq!(replayed, saved);
        assert!(matches!(
            store.save_record(
                &context,
                record("must not be inspected on mismatch"),
                Some("save-key"),
                "different-fingerprint",
            ),
            Err(AppError::IdempotencyConflict)
        ));

        let mut historical = record("ordinary historical Memory ledger value");
        historical.revision = 7;
        historical.source_client = context.client_id.clone();
        let historical_json =
            serde_json::to_string(&historical).expect("serialize historical Memory");
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            transfer_helpers_insert_ledger(
                &tx,
                &context.owner_id,
                &context.client_id,
                "historical-key",
                "historical-fp",
                &historical_json,
            )
            .expect("insert legacy Memory ledger entry");
            tx.commit().expect("commit fixture");
        }

        let (historical_replay, created) = store
            .save_record(
                &context,
                record("ignored for historical replay"),
                Some("historical-key"),
                "historical-fp",
            )
            .expect("deserialize ordinary historical Memory ledger entry");
        assert!(!created);
        assert_eq!(historical_replay, historical);
    }

    #[test]
    fn transfer_helpers_ledger_fails_closed_and_isolates_owner_client_and_key() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let valid_json = serde_json::to_string(&record("valid ledger Memory")).expect("serialize");
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            transfer_helpers_insert_ledger(
                &tx,
                "owner-a",
                "client-a",
                "request-a",
                "fingerprint-a",
                &valid_json,
            )
            .expect("insert valid entry");
            transfer_helpers_insert_ledger(
                &tx,
                "owner-a",
                "client-a",
                "corrupt-request",
                "corrupt-fingerprint",
                "{not-json",
            )
            .expect("insert corrupt entry");
            tx.commit().expect("commit fixtures");
        }

        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            assert!(
                load_save_ledger_replay(&tx, "owner-a", "client-a", None, "fingerprint-a")
                    .expect("None request skips lookup")
                    .is_none()
            );
            assert!(
                load_save_ledger_replay(
                    &tx,
                    "owner-a",
                    "client-a",
                    Some("request-a"),
                    "fingerprint-a"
                )
                .expect("exact ledger lookup")
                .is_some()
            );
            assert!(
                load_save_ledger_replay(
                    &tx,
                    "owner-b",
                    "client-a",
                    Some("request-a"),
                    "fingerprint-a"
                )
                .expect("owner isolation")
                .is_none()
            );
            assert!(
                load_save_ledger_replay(
                    &tx,
                    "owner-a",
                    "client-b",
                    Some("request-a"),
                    "fingerprint-a"
                )
                .expect("client isolation")
                .is_none()
            );
            assert!(
                load_save_ledger_replay(
                    &tx,
                    "owner-a",
                    "client-a",
                    Some("other-key"),
                    "fingerprint-a"
                )
                .expect("request-key isolation")
                .is_none()
            );
            assert!(matches!(
                load_save_ledger_replay(
                    &tx,
                    "owner-a",
                    "client-a",
                    Some("corrupt-request"),
                    "corrupt-fingerprint",
                ),
                Err(AppError::TemporarilyUnavailable)
            ));
            assert!(matches!(
                load_save_ledger_replay(
                    &tx,
                    "owner-a",
                    "client-a",
                    Some("corrupt-request"),
                    "different-fingerprint",
                ),
                Err(AppError::IdempotencyConflict)
            ));
            tx.rollback().expect("finish read-only test transaction");
        }
    }

    #[test]
    fn transfer_helpers_owner_quota_count_includes_expired_and_excludes_tombstones() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            tx.execute(
            "INSERT INTO memories(owner_id,memory_id,namespace,expires_at,deleted_at,revision) VALUES (?,?,?,NULL,NULL,1)",
            params!["quota-owner", "active-row", "shared"],
        )
        .expect("insert active row");
            tx.execute(
            "INSERT INTO memories(owner_id,memory_id,namespace,expires_at,deleted_at,revision) VALUES (?,?,?,?,NULL,1)",
            params!["quota-owner", "expired-row", "shared", "2000-01-01T00:00:00Z"],
        )
        .expect("insert expired but non-tombstoned row");
            tx.execute(
            "INSERT INTO memories(owner_id,memory_id,namespace,expires_at,deleted_at,revision) VALUES (?,?,?,NULL,?,1)",
            params!["quota-owner", "deleted-row", "shared", "2026-01-01T00:00:00Z"],
        )
        .expect("insert tombstone row");
            tx.commit().expect("commit fixtures");
        }

        let mut connection = store.lock().expect("store lock");
        let tx = connection.transaction().expect("transaction");
        assert_eq!(
            count_owner_non_tombstoned_memories(&tx, "quota-owner").expect("owner count"),
            2
        );
        assert_eq!(
            count_owner_non_tombstoned_memories(&tx, "another-owner").expect("isolated count"),
            0
        );
        tx.rollback().expect("finish read-only test transaction");
    }

    #[test]
    fn transfer_helpers_source_loader_orders_eligibility_conflict_and_revision_checks() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let owner_id = "transfer-source-owner";
        let now = chrono::Utc::now();
        let mut source = record("canonical transfer source");
        source.revision = 4;
        source.expires_at = None;
        let memory_json = serde_json::to_string(&source).expect("serialize source");
        let stale_derived_expiry = "2000-01-01T00:00:00Z";
        let base_event_id = "source-base-event";
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            transfer_helpers_insert_memory_row(
                &tx,
                owner_id,
                &source.id,
                &source.namespace,
                &memory_json,
                (
                    source.revision,
                    None,
                    Some(stale_derived_expiry),
                    base_event_id,
                ),
            )
            .expect("insert canonical source row");
            tx.execute(
            "INSERT INTO replication_conflicts(owner_id,memory_id,namespace,branches_json,created_at) VALUES (?,?,?,?,?)",
            params![owner_id, source.id, source.namespace, "[]", now.to_rfc3339()],
        )
        .expect("insert synthetic unresolved conflict");
            tx.commit().expect("commit fixtures");
        }

        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            assert!(matches!(
                load_transfer_source(&tx, owner_id, &source.id, "wrong-namespace", 1, now),
                Err(AppError::NotFound)
            ));
            tx.rollback().expect("finish read-only transaction");
        }
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            tx.execute(
                "DELETE FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
                params![owner_id, source.id],
            )
            .expect("clear synthetic conflict");
            tx.commit().expect("commit conflict removal");
        }
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            let (loaded, loaded_base_event_id) = load_transfer_source(
                &tx,
                owner_id,
                &source.id,
                &source.namespace,
                source.revision,
                now,
            )
            .expect("canonical expiry overrides stale derived expiry");
            assert_eq!(loaded, source);
            assert_eq!(loaded_base_event_id.as_deref(), Some(base_event_id));
            tx.rollback().expect("finish read-only transaction");
        }
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            tx.execute(
            "INSERT INTO replication_conflicts(owner_id,memory_id,namespace,branches_json,created_at) VALUES (?,?,?,?,?)",
            params![owner_id, source.id, source.namespace, "[]", now.to_rfc3339()],
        )
        .expect("reinsert synthetic conflict");
            tx.commit().expect("commit conflict fixture");
        }
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            assert!(matches!(
                load_transfer_source(
                    &tx,
                    owner_id,
                    &source.id,
                    &source.namespace,
                    source.revision - 1,
                    now
                ),
                Err(AppError::ReplicationConflict)
            ));
            tx.rollback().expect("finish read-only transaction");
        }
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            tx.execute(
                "DELETE FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
                params![owner_id, source.id],
            )
            .expect("clear synthetic conflict");
            tx.commit().expect("commit conflict removal");
        }
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            assert!(matches!(
                load_transfer_source(
                    &tx,
                    owner_id,
                    &source.id,
                    &source.namespace,
                    source.revision - 1,
                    now
                ),
                Err(AppError::RevisionConflict {
                    current_revision: 4
                })
            ));
            tx.rollback().expect("finish read-only transaction");
        }

        let expired_at = (now - chrono::Duration::seconds(60)).to_rfc3339();
        let future_derived_expiry = (now + chrono::Duration::days(30)).to_rfc3339();
        let mut canonically_expired = source.clone();
        canonically_expired.expires_at = Some(expired_at);
        let expired_json =
            serde_json::to_string(&canonically_expired).expect("serialize expired source");
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            tx.execute(
                "UPDATE memories SET memory_json=?,expires_at=? WHERE owner_id=? AND memory_id=?",
                params![expired_json, future_derived_expiry, owner_id, source.id],
            )
            .expect("persist canonical expiry with stale future projection");
            tx.execute(
            "INSERT INTO replication_conflicts(owner_id,memory_id,namespace,branches_json,created_at) VALUES (?,?,?,?,?)",
            params![owner_id, source.id, source.namespace, "[]", now.to_rfc3339()],
        )
        .expect("insert conflict for expired source");
            tx.commit().expect("commit expiry fixture");
        }
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            assert!(matches!(
                load_transfer_source(
                    &tx,
                    owner_id,
                    &source.id,
                    &source.namespace,
                    source.revision - 1,
                    now
                ),
                Err(AppError::NotFound)
            ));
            tx.rollback().expect("finish read-only transaction");
        }
    }

    #[test]
    fn transfer_helpers_source_loader_fails_closed_on_identity_revision_and_tombstones() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let owner_id = "transfer-integrity-owner";
        let now = chrono::Utc::now();
        let mut mismatched = record("wrong canonical id");
        let row_id = mismatched.id.clone();
        mismatched.id = Uuid::now_v7().to_string();
        let mismatched_json = serde_json::to_string(&mismatched).expect("serialize mismatched ID");

        let mut revision_mismatch = record("wrong persisted revision");
        revision_mismatch.revision = 2;
        let revision_json =
            serde_json::to_string(&revision_mismatch).expect("serialize revision row");

        let mut malformed_time = record("malformed timestamp");
        malformed_time.created_at = "not-rfc3339".into();
        let malformed_time_json =
            serde_json::to_string(&malformed_time).expect("serialize bad timestamp");

        let tombstone_id = Uuid::now_v7().to_string();
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("transaction");
            transfer_helpers_insert_memory_row(
                &tx,
                owner_id,
                &row_id,
                &mismatched.namespace,
                &mismatched_json,
                (mismatched.revision, None, None, "base-mismatch"),
            )
            .expect("insert mismatched canonical identity");
            transfer_helpers_insert_memory_row(
                &tx,
                owner_id,
                &revision_mismatch.id,
                &revision_mismatch.namespace,
                &revision_json,
                (revision_mismatch.revision + 1, None, None, "base-revision"),
            )
            .expect("insert inconsistent persisted revision");
            transfer_helpers_insert_memory_row(
                &tx,
                owner_id,
                &malformed_time.id,
                &malformed_time.namespace,
                &malformed_time_json,
                (malformed_time.revision, None, None, "base-time"),
            )
            .expect("insert malformed timestamp");
            transfer_helpers_insert_memory_row(
                &tx,
                owner_id,
                &tombstone_id,
                "shared",
                "not-json",
                (9, Some("2026-01-01T00:00:00Z"), None, "base-tombstone"),
            )
            .expect("insert persisted tombstone");
            tx.commit().expect("commit fixtures");
        }

        let mut connection = store.lock().expect("store lock");
        let tx = connection.transaction().expect("transaction");
        assert!(matches!(
            load_transfer_source(&tx, owner_id, &row_id, &mismatched.namespace, 1, now),
            Err(AppError::TemporarilyUnavailable)
        ));
        assert!(matches!(
            load_transfer_source(
                &tx,
                owner_id,
                &revision_mismatch.id,
                &revision_mismatch.namespace,
                revision_mismatch.revision,
                now,
            ),
            Err(AppError::TemporarilyUnavailable)
        ));
        assert!(matches!(
            load_transfer_source(
                &tx,
                owner_id,
                &malformed_time.id,
                &malformed_time.namespace,
                malformed_time.revision,
                now,
            ),
            Err(AppError::TemporarilyUnavailable)
        ));
        assert!(matches!(
            load_transfer_source(&tx, owner_id, &tombstone_id, "shared", 1, now),
            Err(AppError::NotFound)
        ));
        assert!(matches!(
            load_transfer_source(
                &tx,
                owner_id,
                "00000000-0000-7000-8000-000000000000",
                "shared",
                1,
                now
            ),
            Err(AppError::NotFound)
        ));
        tx.rollback().expect("finish read-only test transaction");
    }

    #[test]
    fn transfer_helpers_outer_transaction_drop_rolls_back_copy_ledger_sequence_and_source_tombstone()
     {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let owner_id = "transfer-rollback-owner";
        let source_client_id = "source-client";
        let operator_client_id = "transfer-operator";
        let mut source = record("rollback source");
        source.source_client = source_client_id.into();
        source.revision = 1;
        source.deleted_at = None;
        let source_event_id = Uuid::now_v7().to_string();
        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("seed transaction");
            let source_sequence = next_sequence(&tx).expect("source sequence");
            let source_event = MutationEvent {
                event_id: source_event_id.clone(),
                origin_replica_id: store.replica_id().to_owned(),
                origin_seq: source_sequence,
                owner_id: owner_id.into(),
                client_id: source_client_id.into(),
                memory_id: source.id.clone(),
                namespace: source.namespace.clone(),
                operation: MutationOperation::Save,
                base_event_id: None,
                payload: MutationPayload::Record(source.clone()),
                created_at: now_rfc3339(),
                idempotency: None,
            };
            write_current_version(&tx, &source_event).expect("seed source current version");
            append_event(&tx, &source_event).expect("seed source event");
            tx.commit().expect("commit source fixture");
        }

        let mut destination = source.clone();
        destination.id = Uuid::now_v7().to_string();
        destination.namespace = "destination".into();
        destination.content = "uncommitted copied content".into();
        destination.revision = 1;
        destination.source_client = operator_client_id.into();
        destination.deleted_at = None;

        {
            let mut connection = store.lock().expect("store lock");
            let tx = connection.transaction().expect("outer transaction");
            let destination_event_id = Uuid::now_v7().to_string();
            let destination_sequence = next_sequence(&tx).expect("destination sequence");
            let idempotency = IdempotencyEntry {
                client_id: operator_client_id.into(),
                client_request_id: "rollback-transfer-request".into(),
                request_fingerprint: "rollback-transfer-fingerprint".into(),
                result_json: serde_json::to_string(&destination)
                    .expect("serialize destination Memory"),
            };
            let destination_event = MutationEvent {
                event_id: destination_event_id.clone(),
                origin_replica_id: store.replica_id().to_owned(),
                origin_seq: destination_sequence,
                owner_id: owner_id.into(),
                client_id: operator_client_id.into(),
                memory_id: destination.id.clone(),
                namespace: destination.namespace.clone(),
                operation: MutationOperation::Save,
                base_event_id: None,
                payload: MutationPayload::Record(destination.clone()),
                created_at: now_rfc3339(),
                idempotency: Some(idempotency.clone()),
            };
            write_current_version(&tx, &destination_event)
                .expect("write destination current version");
            append_event(&tx, &destination_event).expect("append destination event");
            tx.execute(
            "INSERT INTO idempotency_ledger(owner_id,client_id,client_request_id,request_fingerprint,result_json,event_id) VALUES (?,?,?,?,?,?)",
            params![
                owner_id,
                operator_client_id,
                idempotency.client_request_id,
                idempotency.request_fingerprint,
                idempotency.result_json,
                destination_event_id,
            ],
        )
        .expect("write transfer ledger entry");

            let delete_event_id = Uuid::now_v7().to_string();
            let delete_sequence = next_sequence(&tx).expect("source delete sequence");
            let deleted_at = now_rfc3339();
            let tombstone = Tombstone {
                memory_id: source.id.clone(),
                namespace: source.namespace.clone(),
                revision: source.revision + 1,
                deleted_at: deleted_at.clone(),
                version_event_id: delete_event_id.clone(),
            };
            let delete_event = MutationEvent {
                event_id: delete_event_id,
                origin_replica_id: store.replica_id().to_owned(),
                origin_seq: delete_sequence,
                owner_id: owner_id.into(),
                client_id: operator_client_id.into(),
                memory_id: source.id.clone(),
                namespace: source.namespace.clone(),
                operation: MutationOperation::Delete,
                base_event_id: Some(source_event_id.clone()),
                payload: MutationPayload::Tombstone(tombstone),
                created_at: deleted_at,
                idempotency: None,
            };
            write_current_version(&tx, &delete_event).expect("write source tombstone");
            append_event(&tx, &delete_event).expect("append source delete event");
            assert_eq!(destination_sequence, 2);
            assert_eq!(delete_sequence, destination_sequence + 1);
            let visible_destination: i64 = tx.query_row(
            "SELECT COUNT(*) FROM memories WHERE owner_id=? AND memory_id=? AND deleted_at IS NULL",
            params![owner_id, destination.id], |row| row.get(0),
        ).expect("destination is written inside outer transaction");
            assert_eq!(visible_destination, 1);
            let visible_tombstone: (i64, Option<String>) = tx
                .query_row(
                    "SELECT revision,deleted_at FROM memories WHERE owner_id=? AND memory_id=?",
                    params![owner_id, source.id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .expect("source tombstone is written inside outer transaction");
            assert_eq!(visible_tombstone.0, 2);
            assert!(visible_tombstone.1.is_some());
            assert_eq!(
                load_save_ledger_replay(
                    &tx,
                    owner_id,
                    operator_client_id,
                    Some("rollback-transfer-request"),
                    "rollback-transfer-fingerprint"
                )
                .expect("ledger visible before rollback"),
                Some(destination.clone())
            );
            let visible_events: i64 = tx
                .query_row(
                    "SELECT COUNT(*) FROM mutation_log WHERE owner_id=?",
                    params![owner_id],
                    |row| row.get(0),
                )
                .expect("events before rollback");
            assert_eq!(visible_events, 3);
            // Deliberately drop the uncommitted outer transaction. This proves rollback on drop;
            // it is not an injected or observed DuckDB commit failure.
            drop(tx);

            let (source_revision, source_deleted_at): (i64, Option<String>) = connection
                .query_row(
                    "SELECT revision,deleted_at FROM memories WHERE owner_id=? AND memory_id=?",
                    params![owner_id, source.id],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .expect("source row after dropped transaction");
            assert_eq!(source_revision, 1);
            assert_eq!(source_deleted_at, None);
            let source_json: String = connection
                .query_row(
                    "SELECT memory_json FROM memories WHERE owner_id=? AND memory_id=?",
                    params![owner_id, source.id],
                    |row| row.get(0),
                )
                .expect("source canonical JSON restored after rollback");
            assert_eq!(
                serde_json::from_str::<Memory>(&source_json).expect("restored Memory"),
                source
            );
            let source_version: String = connection
                .query_row(
                    "SELECT version_event_id FROM memories WHERE owner_id=? AND memory_id=?",
                    params![owner_id, source.id],
                    |row| row.get(0),
                )
                .expect("source base event restored after rollback");
            assert_eq!(source_version, source_event_id);
            let destination_count: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM memories WHERE owner_id=? AND memory_id=?",
                    params![owner_id, destination.id],
                    |row| row.get(0),
                )
                .expect("destination count after rollback");
            assert_eq!(destination_count, 0);
            let memory_count: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM memories WHERE owner_id=?",
                    params![owner_id],
                    |row| row.get(0),
                )
                .expect("memory count after rollback");
            assert_eq!(memory_count, 1);
            let event_count: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM mutation_log WHERE owner_id=?",
                    params![owner_id],
                    |row| row.get(0),
                )
                .expect("event count after rollback");
            assert_eq!(event_count, 1);
            let ledger_count: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM idempotency_ledger WHERE owner_id=?",
                    params![owner_id],
                    |row| row.get(0),
                )
                .expect("ledger count after rollback");
            assert_eq!(ledger_count, 0);
            let sequence: String = connection
                .query_row(
                    "SELECT value FROM service_meta WHERE key='local_sequence'",
                    [],
                    |row| row.get(0),
                )
                .expect("sequence after rollback");
            assert_eq!(sequence, "1");
        }
    }

    #[test]
    fn transfer_helpers_source_loader_corrupt_json_and_all_canonical_fields_fail_closed() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let context = auth("transfer-field-integrity-owner", "source-client");
        let source = store
            .save_record(&context, record("source field integrity"), None, "")
            .expect("source fixture")
            .0;
        let now = Utc::now();
        for field in [
            "id",
            "namespace",
            "created_at",
            "updated_at",
            "expires_at",
            "revision",
            "deleted_at",
        ] {
            let mut corrupt = source.clone();
            match field {
                "id" => corrupt.id = "not-a-uuid".into(),
                "namespace" => corrupt.namespace = "another-scope".into(),
                "created_at" => corrupt.created_at = "invalid".into(),
                "updated_at" => corrupt.updated_at = "invalid".into(),
                "expires_at" => corrupt.expires_at = Some("invalid".into()),
                "revision" => corrupt.revision = 0,
                _ => corrupt.deleted_at = Some("2000-01-01T00:00:00Z".into()),
            }
            let mut connection = store.lock().expect("lock");
            let tx = connection.transaction().expect("transaction");
            tx.execute(
                "UPDATE memories SET memory_json=? WHERE owner_id=? AND memory_id=?",
                params![
                    serde_json::to_string(&corrupt).expect("corrupt fixture JSON"),
                    context.owner_id,
                    source.id
                ],
            )
            .expect("write temporary corruption");
            let result = load_transfer_source(
                &tx,
                &context.owner_id,
                &source.id,
                "shared",
                source.revision,
                now,
            );
            if field == "deleted_at" {
                assert!(matches!(result, Err(AppError::NotFound)));
            } else {
                assert!(
                    matches!(result, Err(AppError::TemporarilyUnavailable)),
                    "field {field}"
                );
            }
            tx.rollback().expect("restore fixture");
        }
        for json in [None, Some("not-json"), Some("{}"), Some("null")] {
            let mut connection = store.lock().expect("lock");
            let tx = connection.transaction().expect("transaction");
            tx.execute(
                "UPDATE memories SET memory_json=? WHERE owner_id=? AND memory_id=?",
                params![json, context.owner_id, source.id],
            )
            .expect("write unreadable canonical JSON");
            assert!(matches!(
                load_transfer_source(
                    &tx,
                    &context.owner_id,
                    &source.id,
                    "shared",
                    source.revision,
                    now
                ),
                Err(AppError::TemporarilyUnavailable)
            ));
            assert!(matches!(
                load_transfer_source(
                    &tx,
                    "other-owner",
                    &source.id,
                    "shared",
                    source.revision,
                    now
                ),
                Err(AppError::NotFound)
            ));
            assert!(matches!(
                load_transfer_source(
                    &tx,
                    &context.owner_id,
                    &source.id,
                    "another-scope",
                    source.revision,
                    now
                ),
                Err(AppError::NotFound)
            ));
            tx.rollback().expect("restore fixture");
        }
    }

    #[test]
    fn transfer_helpers_source_loader_uses_exact_instant_expiry_before_conflict_or_revision() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let context = auth("transfer-expiry-instant-owner", "source-client");
        let mut source = record("expiry instant boundary");
        source.expires_at = Some("2030-01-01T01:00:00+01:00".into());
        let source = store
            .save_record(&context, source, None, "")
            .expect("future expiry source")
            .0;
        let now = chrono::DateTime::parse_from_rfc3339("2030-01-01T00:00:00Z")
            .expect("fixed instant")
            .with_timezone(&Utc);
        let mut connection = store.lock().expect("lock");
        let tx = connection.transaction().expect("transaction");
        tx.execute(
            "UPDATE memories SET expires_at=? WHERE owner_id=? AND memory_id=?",
            params!["2099-01-01T00:00:00Z", context.owner_id, source.id],
        )
        .expect("stale future derived expiry");
        tx.execute("INSERT INTO replication_conflicts(owner_id,memory_id,namespace,branches_json,created_at) VALUES (?,?,?,?,?)",params![context.owner_id,source.id,"shared","[]",now.to_rfc3339()]).expect("synthetic conflict");
        assert!(matches!(
            load_transfer_source(&tx, &context.owner_id, &source.id, "shared", 99, now),
            Err(AppError::NotFound)
        ));
        tx.execute(
            "DELETE FROM replication_conflicts WHERE owner_id=? AND memory_id=?",
            params![context.owner_id, source.id],
        )
        .expect("remove synthetic conflict");
        assert!(
            load_transfer_source(
                &tx,
                &context.owner_id,
                &source.id,
                "shared",
                source.revision,
                now - chrono::Duration::nanoseconds(1)
            )
            .is_ok()
        );
        assert!(matches!(
            load_transfer_source(
                &tx,
                &context.owner_id,
                &source.id,
                "shared",
                source.revision,
                now
            ),
            Err(AppError::NotFound)
        ));
        tx.rollback().expect("restore fixture");
    }

    fn transfer_test_store_with_quota(directory: &tempfile::TempDir, quota: i64) -> Store {
        let path = directory.path().join("transfer.duckdb");
        let display = path.display().to_string();
        Store::open(&path, "transfer-test-replica", quota)
            .unwrap_or_else(|error| panic!("open transfer test database {display}: {error}"))
    }

    fn seed_transfer_test_source(store: &Store, auth: &AuthContext, memory: Memory) {
        let mut connection = store.lock().expect("lock test store");
        let tx = connection
            .transaction()
            .expect("begin source fixture transaction");
        let event_id = Uuid::now_v7().to_string();
        let sequence = next_sequence(&tx).expect("allocate source fixture sequence");
        let event = MutationEvent {
            event_id: event_id.clone(),
            origin_replica_id: store.replica_id().to_owned(),
            origin_seq: sequence,
            owner_id: auth.owner_id.clone(),
            client_id: auth.client_id.clone(),
            memory_id: memory.id.clone(),
            namespace: memory.namespace.clone(),
            operation: MutationOperation::Save,
            base_event_id: None,
            payload: MutationPayload::Record(memory),
            created_at: now_rfc3339(),
            idempotency: None,
        };
        write_current_version(&tx, &event).expect("write source fixture version");
        append_event(&tx, &event).expect("append source fixture event");
        tx.commit().expect("commit source fixture");
    }

    fn transfer_test_request(
        auth: &AuthContext,
        memory_id: &str,
        source_namespace: &str,
        destination_namespace: &str,
        expected_revision: i64,
        operation: crate::domain::TransferOperation,
        client_request_id: &str,
    ) -> crate::domain::NormalizedTransferInput {
        crate::memory_service::prepare_transfer(
            auth,
            crate::domain::TransferInput {
                memory_id: memory_id.to_owned(),
                source_namespace: source_namespace.to_owned(),
                destination_namespace: destination_namespace.to_owned(),
                expected_revision,
                operation,
                client_request_id: client_request_id.to_owned(),
                confirm_move: (operation == crate::domain::TransferOperation::Move).then_some(true),
            },
        )
        .expect("prepare valid transfer fixture")
    }

    fn transfer_test_local_sequence(store: &Store) -> i64 {
        let connection = store.lock().expect("lock test store");
        connection
            .query_row(
                "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
                [],
                |row| row.get(0),
            )
            .expect("read test local sequence")
    }

    fn insert_transfer_test_conflict(store: &Store, auth: &AuthContext, memory: &Memory) {
        let connection = store.lock().expect("lock test store");
        connection
        .execute(
            "INSERT INTO replication_conflicts(owner_id,memory_id,namespace,branches_json,created_at) VALUES (?,?,?,?,?)",
            params![
                auth.owner_id,
                memory.id,
                memory.namespace,
                "[]",
                now_rfc3339(),
            ],
        )
        .expect("insert synthetic unresolved conflict");
    }

    #[test]
    fn transfer_transaction_preserves_approved_fields_and_writes_ordinary_save_ledger_and_sequence()
    {
        let directory = tempdir().expect("create temporary directory");
        let store = catalog_store_open(&directory);
        let auth = catalog_store_auth(
            "transfer-owner",
            "transfer-client",
            &["source", "destination"],
        );
        let mut source = record("preserved transfer content");
        source.namespace = "source".into();
        source.title = Some("approved title".into());
        source.kind = MemoryKind::Project;
        source.tags = vec!["alpha".into(), "beta".into()];
        source.confidence = 0.75;
        source.importance = 0.9;
        source.provenance = crate::domain::Provenance::Imported;
        source.source_client = "original-author".into();
        source.created_at = "2020-01-02T03:04:05Z".into();
        source.updated_at = "2021-02-03T04:05:06Z".into();
        source.expires_at = Some((chrono::Utc::now() + chrono::Duration::days(30)).to_rfc3339());
        let source_id = source.id.clone();
        seed_transfer_test_source(&store, &auth, source.clone());

        let receipt = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "preserved-fields",
                ),
            )
            .expect("copy source memory");
        assert!(!receipt.replayed);
        assert!(!receipt.source_deleted_at_commit);
        assert_eq!(receipt.source_memory_id, source_id);
        assert_ne!(receipt.memory.id, source.id);
        assert_eq!(
            Uuid::parse_str(&receipt.memory.id)
                .expect("destination UUID")
                .get_version_num(),
            7
        );
        assert_eq!(receipt.memory.created_at, receipt.memory.updated_at);
        assert_eq!(receipt.memory.namespace, "destination");
        assert_eq!(receipt.memory.content, source.content);
        assert_eq!(receipt.memory.title, source.title);
        assert_eq!(receipt.memory.kind, source.kind);
        assert_eq!(receipt.memory.tags, source.tags);
        assert_eq!(receipt.memory.confidence, source.confidence);
        assert_eq!(receipt.memory.importance, source.importance);
        assert_eq!(receipt.memory.provenance, source.provenance);
        assert_eq!(receipt.memory.expires_at, source.expires_at);
        assert_eq!(receipt.memory.source_client, auth.client_id);
        assert_eq!(receipt.memory.revision, 1);
        assert!(receipt.memory.deleted_at.is_none());
        assert!(receipt.memory.version_event_id.is_none());
        assert_ne!(receipt.memory.created_at, source.created_at);
        assert_ne!(receipt.memory.updated_at, source.updated_at);

        let events = store
            .pending_events("transfer-test-peer", 20)
            .expect("read transfer events");
        assert_eq!(
            events
                .iter()
                .map(|event| event.origin_seq)
                .collect::<Vec<_>>(),
            vec![1, 2]
        );
        assert!(matches!(&events[1].operation, MutationOperation::Save));
        let event_entry = events[1]
            .idempotency
            .as_ref()
            .expect("ordinary save idempotency entry");
        assert_eq!(event_entry.client_id, auth.client_id);
        assert_eq!(event_entry.client_request_id, "preserved-fields");
        assert_eq!(
            serde_json::from_str::<Memory>(&event_entry.result_json)
                .expect("decode save ledger memory"),
            receipt.memory
        );
        let connection = store.lock().expect("lock test store");
        let (ledger_json, ledger_event_id): (String, String) = connection
        .query_row(
            "SELECT result_json,event_id FROM idempotency_ledger WHERE owner_id=? AND client_id=? AND client_request_id=?",
            params![auth.owner_id, auth.client_id, "preserved-fields"],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .expect("read ordinary idempotency ledger row");
        assert_eq!(
            ledger_json,
            serde_json::to_string(&receipt.memory).expect("serialize receipt memory")
        );
        assert_eq!(ledger_event_id, events[1].event_id);
    }

    #[test]
    fn transfer_transaction_same_namespace_copy_creates_a_distinct_live_record() {
        let directory = tempdir().expect("create temporary directory");
        let store = catalog_store_open(&directory);
        let auth = catalog_store_auth("same-ns-owner", "same-ns-client", &["shared"]);
        let source = record("same namespace source");
        let source_id = source.id.clone();
        seed_transfer_test_source(&store, &auth, source);

        let receipt = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &source_id,
                    "shared",
                    "shared",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "same-namespace",
                ),
            )
            .expect("copy within namespace");
        assert_ne!(receipt.memory.id, source_id);
        assert_eq!(receipt.memory.namespace, "shared");
        assert!(
            store
                .get_record(&auth, &source_id, "shared")
                .expect("get source")
                .is_some()
        );
        assert!(
            store
                .get_record(&auth, &receipt.memory.id, "shared")
                .expect("get copy")
                .is_some()
        );
        let connection = store.lock().expect("lock test store");
        let count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM memories WHERE owner_id=? AND deleted_at IS NULL",
                params![auth.owner_id],
                |row| row.get(0),
            )
            .expect("count same-namespace live records");
        assert_eq!(count, 2);
    }

    #[test]
    fn transfer_transaction_move_is_quota_neutral_and_copy_rejection_has_no_canonical_side_effects()
    {
        let directory = tempdir().expect("create temporary directory");
        let store = transfer_test_store_with_quota(&directory, 1);
        let auth = catalog_store_auth("quota-owner", "quota-client", &["source", "destination"]);
        let mut source = record("at quota");
        source.namespace = "source".into();
        let source_id = source.id.clone();
        seed_transfer_test_source(&store, &auth, source);
        let sequence_before = transfer_test_local_sequence(&store);

        let copy_error = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "quota-copy",
                ),
            )
            .expect_err("copy must be rejected at owner quota");
        assert!(matches!(copy_error, AppError::QuotaExceeded));
        assert_eq!(transfer_test_local_sequence(&store), sequence_before);
        assert!(
            store
                .get_record(&auth, &source_id, "destination")
                .expect("query absent destination")
                .is_none()
        );
        {
            let connection = store.lock().expect("lock test store");
            let ledger_count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM idempotency_ledger WHERE owner_id=? AND client_id=? AND client_request_id=?",
                params![auth.owner_id, auth.client_id, "quota-copy"],
                |row| row.get(0),
            )
            .expect("count rejected copy ledger");
            assert_eq!(ledger_count, 0);
        }

        let move_receipt = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Move,
                    "quota-move",
                ),
            )
            .expect("move is quota neutral");
        assert!(move_receipt.source_deleted_at_commit);
        assert!(
            store
                .get_record(&auth, &source_id, "source")
                .expect("get moved source")
                .is_none()
        );
        assert!(
            store
                .get_record(&auth, &move_receipt.memory.id, "destination")
                .expect("get moved destination")
                .is_some()
        );
        let events = store
            .pending_events("transfer-test-peer", 20)
            .expect("read move events");
        assert_eq!(
            events
                .iter()
                .map(|event| event.origin_seq)
                .collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert!(matches!(&events[1].operation, MutationOperation::Save));
        assert!(matches!(&events[2].operation, MutationOperation::Delete));
        assert_eq!(
            events[2].base_event_id.as_deref(),
            Some(events[0].event_id.as_str())
        );
        if let MutationPayload::Tombstone(tombstone) = &events[2].payload {
            assert_eq!(tombstone.memory_id, source_id);
            assert_eq!(tombstone.revision, 2);
        } else {
            panic!("move source event must carry an ordinary tombstone");
        }
        let connection = store.lock().expect("lock test store");
        let live_count: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM memories WHERE owner_id=? AND deleted_at IS NULL",
                params![auth.owner_id],
                |row| row.get(0),
            )
            .expect("count post-move live memories");
        assert_eq!(live_count, 1);
    }

    #[test]
    fn transfer_transaction_rejects_stale_expired_deleted_and_conflicted_sources_without_transfer_writes()
     {
        let directory = tempdir().expect("create temporary directory");
        let store = catalog_store_open(&directory);
        let auth = catalog_store_auth(
            "invalid-source-owner",
            "invalid-source-client",
            &["source", "destination"],
        );

        let mut stale_source = record("stale source");
        stale_source.namespace = "source".into();
        let stale_id = stale_source.id.clone();
        seed_transfer_test_source(&store, &auth, stale_source);
        let stale_before = transfer_test_local_sequence(&store);
        let stale_error = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &stale_id,
                    "source",
                    "destination",
                    2,
                    crate::domain::TransferOperation::Copy,
                    "stale-source",
                ),
            )
            .expect_err("stale source revision must fail");
        assert!(matches!(stale_error, AppError::RevisionConflict { .. }));
        assert_eq!(transfer_test_local_sequence(&store), stale_before);

        let mut expired_source = record("expired source");
        expired_source.namespace = "source".into();
        expired_source.expires_at = Some("2000-01-01T00:00:00Z".into());
        let expired_id = expired_source.id.clone();
        seed_transfer_test_source(&store, &auth, expired_source);
        let expired_before = transfer_test_local_sequence(&store);
        let expired_error = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &expired_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "expired-source",
                ),
            )
            .expect_err("expired source must fail");
        assert!(matches!(expired_error, AppError::NotFound));
        assert_eq!(transfer_test_local_sequence(&store), expired_before);

        let mut deleted_source = record("deleted source");
        deleted_source.namespace = "source".into();
        let deleted_id = deleted_source.id.clone();
        seed_transfer_test_source(&store, &auth, deleted_source);
        store
            .delete_record(&auth, &deleted_id, "source", 1)
            .expect("tombstone source fixture");
        let deleted_before = transfer_test_local_sequence(&store);
        let deleted_error = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &deleted_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "deleted-source",
                ),
            )
            .expect_err("deleted source must fail");
        assert!(matches!(deleted_error, AppError::NotFound));
        assert_eq!(transfer_test_local_sequence(&store), deleted_before);

        let mut conflicted_source = record("conflicted source");
        conflicted_source.namespace = "source".into();
        let conflicted_id = conflicted_source.id.clone();
        seed_transfer_test_source(&store, &auth, conflicted_source.clone());
        insert_transfer_test_conflict(&store, &auth, &conflicted_source);
        let conflicted_before = transfer_test_local_sequence(&store);
        let conflict_error = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &conflicted_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "conflicted-source",
                ),
            )
            .expect_err("unresolved conflict must block transfer");
        assert!(matches!(conflict_error, AppError::ReplicationConflict));
        assert_eq!(transfer_test_local_sequence(&store), conflicted_before);
    }

    #[test]
    fn transfer_transaction_rechecks_owner_scopes_and_move_revision_overflow_before_writes() {
        let directory = tempdir().expect("create temporary directory");
        let store = catalog_store_open(&directory);
        let owner_auth =
            catalog_store_auth("scope-owner", "scope-client", &["source", "destination"]);
        let mut source = record("scoped source");
        source.namespace = "source".into();
        let source_id = source.id.clone();
        seed_transfer_test_source(&store, &owner_auth, source);
        let before = transfer_test_local_sequence(&store);

        let denied_destination = catalog_store_auth("scope-owner", "scope-client", &["source"]);
        let scope_error = store
            .transfer(
                &denied_destination,
                transfer_test_request(
                    &owner_auth,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "denied-destination",
                ),
            )
            .expect_err("destination namespace must be authorized");
        assert!(matches!(scope_error, AppError::Forbidden));

        let mut no_write_scope =
            catalog_store_auth("scope-owner", "scope-client", &["source", "destination"]);
        no_write_scope.scopes.remove("memory:write");
        let missing_write_error = store
            .transfer(
                &no_write_scope,
                transfer_test_request(
                    &owner_auth,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "missing-write-scope",
                ),
            )
            .expect_err("write scope must be rechecked at the Store boundary");
        assert!(matches!(missing_write_error, AppError::Forbidden));

        let mut no_delete_scope =
            catalog_store_auth("scope-owner", "scope-client", &["source", "destination"]);
        no_delete_scope.scopes.remove("memory:delete");
        let missing_delete_error = store
            .transfer(
                &no_delete_scope,
                transfer_test_request(
                    &owner_auth,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Move,
                    "missing-delete-scope",
                ),
            )
            .expect_err("delete scope must be rechecked for move");
        assert!(matches!(missing_delete_error, AppError::Forbidden));

        let mut forged = transfer_test_request(
            &owner_auth,
            &source_id,
            "source",
            "destination",
            1,
            crate::domain::TransferOperation::Copy,
            "forged-fingerprint",
        );
        forged.request_fingerprint.push('x');
        let forged_error = store
            .transfer(&owner_auth, forged)
            .expect_err("Store must recompute the caller-supplied fingerprint");
        assert!(matches!(forged_error, AppError::InvalidArgument { .. }));

        let wrong_owner = catalog_store_auth(
            "different-owner",
            "scope-client",
            &["source", "destination"],
        );
        let owner_error = store
            .transfer(
                &wrong_owner,
                transfer_test_request(
                    &wrong_owner,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "wrong-owner",
                ),
            )
            .expect_err("another owner cannot transfer this source");
        assert!(matches!(owner_error, AppError::NotFound));
        assert_eq!(transfer_test_local_sequence(&store), before);

        let mut max_revision_source = record("max revision source");
        max_revision_source.namespace = "source".into();
        max_revision_source.revision = i64::MAX;
        let max_revision_id = max_revision_source.id.clone();
        seed_transfer_test_source(&store, &owner_auth, max_revision_source);
        let before_overflow_attempt = transfer_test_local_sequence(&store);
        let overflow_error = store
            .transfer(
                &owner_auth,
                transfer_test_request(
                    &owner_auth,
                    &max_revision_id,
                    "source",
                    "destination",
                    i64::MAX,
                    crate::domain::TransferOperation::Move,
                    "revision-overflow",
                ),
            )
            .expect_err("move revision increment must use checked arithmetic");
        assert!(matches!(overflow_error, AppError::TemporarilyUnavailable));
        assert_eq!(
            transfer_test_local_sequence(&store),
            before_overflow_attempt
        );
        assert_eq!(transfer_test_local_sequence(&store), before + 1);
        assert!(
            store
                .get_record(&owner_auth, &max_revision_id, "source")
                .expect("get max revision source")
                .is_some()
        );
    }

    #[test]
    fn transfer_replay_is_ledger_first_after_source_change_expiry_conflict_and_destination_edit_or_delete()
     {
        let directory = tempdir().expect("create temporary directory");
        let store = catalog_store_open(&directory);
        let auth = catalog_store_auth("replay-owner", "replay-client", &["source", "destination"]);
        let mut source = record("original source value");
        source.namespace = "source".into();
        let source_id = source.id.clone();
        seed_transfer_test_source(&store, &auth, source);
        let request = transfer_test_request(
            &auth,
            &source_id,
            "source",
            "destination",
            1,
            crate::domain::TransferOperation::Copy,
            "ledger-first-copy",
        );
        let original = store.transfer(&auth, request).expect("commit initial copy");

        store
            .update_record(
                &auth,
                &source_id,
                "source",
                1,
                UpdatePatch {
                    content: Some("source changed after copy".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("change source after copy");
        let expired_source = store
            .update_record(
                &auth,
                &source_id,
                "source",
                2,
                UpdatePatch {
                    content: None,
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: Some(Some("2000-01-01T00:00:00Z".into())),
                },
            )
            .expect("synthetic source expiry through real Store update seam")
            .memory;
        insert_transfer_test_conflict(&store, &auth, &expired_source);

        store
            .update_record(
                &auth,
                &original.memory.id,
                "destination",
                1,
                UpdatePatch {
                    content: Some("destination edited after copy".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("edit destination after copy");
        let current_destination = store
            .get_record(&auth, &original.memory.id, "destination")
            .expect("get current destination details")
            .expect("edited destination remains live");
        assert_eq!(current_destination.content, "destination edited after copy");

        let replay = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "ledger-first-copy",
                ),
            )
            .expect("replay despite source conflict and expiry");
        assert!(replay.replayed);
        assert_eq!(replay.memory, original.memory);
        assert_eq!(
            store
                .get_record(&auth, &original.memory.id, "destination")
                .expect("get current destination after replay")
                .expect("destination was not overwritten")
                .content,
            "destination edited after copy"
        );
        assert!(
            store
                .get_record(&auth, &source_id, "source")
                .expect("get expired source current details")
                .is_none()
        );

        store
            .delete_record(&auth, &original.memory.id, "destination", 2)
            .expect("delete current destination after replay");
        let replay_after_delete = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "ledger-first-copy",
                ),
            )
            .expect("replay after destination deletion");
        assert!(replay_after_delete.replayed);
        assert_eq!(replay_after_delete.memory, original.memory);
        assert!(
            store
                .get_record(&auth, &original.memory.id, "destination")
                .expect("get destination after replay")
                .is_none()
        );
    }

    #[test]
    fn transfer_replay_move_after_source_and_destination_deletion_returns_historical_receipt_without_resurrection()
     {
        let directory = tempdir().expect("create temporary directory");
        let store = catalog_store_open(&directory);
        let auth = catalog_store_auth(
            "move-replay-owner",
            "move-replay-client",
            &["source", "destination"],
        );
        let mut source = record("move replay source");
        source.namespace = "source".into();
        let source_id = source.id.clone();
        seed_transfer_test_source(&store, &auth, source);
        let request = transfer_test_request(
            &auth,
            &source_id,
            "source",
            "destination",
            1,
            crate::domain::TransferOperation::Move,
            "ledger-first-move",
        );
        let original = store.transfer(&auth, request).expect("commit initial move");
        assert!(original.source_deleted_at_commit);
        store
            .delete_record(&auth, &original.memory.id, "destination", 1)
            .expect("delete current move destination");

        let replay = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Move,
                    "ledger-first-move",
                ),
            )
            .expect("replay after both current records changed");
        assert!(replay.replayed);
        assert!(replay.source_deleted_at_commit);
        assert_eq!(replay.memory, original.memory);
        assert!(
            store
                .get_record(&auth, &source_id, "source")
                .expect("get source")
                .is_none()
        );
        assert!(
            store
                .get_record(&auth, &original.memory.id, "destination")
                .expect("get destination")
                .is_none()
        );
        let connection = store.lock().expect("lock test store");
        let live_destination_count: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM memories WHERE owner_id=? AND namespace='destination' AND deleted_at IS NULL",
            params![auth.owner_id],
            |row| row.get(0),
        )
        .expect("count current destinations");
        assert_eq!(live_destination_count, 0);
    }

    #[test]
    fn transfer_replay_changed_fingerprint_and_owner_client_request_keys_are_isolated() {
        let directory = tempdir().expect("create temporary directory");
        let store = catalog_store_open(&directory);
        let auth = catalog_store_auth(
            "isolation-owner",
            "client-a",
            &["source", "destination", "other-destination"],
        );
        let mut source = record("isolation source");
        source.namespace = "source".into();
        let source_id = source.id.clone();
        seed_transfer_test_source(&store, &auth, source.clone());
        let first_request = transfer_test_request(
            &auth,
            &source_id,
            "source",
            "destination",
            1,
            crate::domain::TransferOperation::Copy,
            "shared-request-key",
        );
        let first = store
            .transfer(&auth, first_request)
            .expect("first owner/client copy");

        let changed_fingerprint = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &source_id,
                    "source",
                    "other-destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "shared-request-key",
                ),
            )
            .expect_err("same ledger key with changed fingerprint must fail");
        assert!(matches!(changed_fingerprint, AppError::IdempotencyConflict));
        assert!(
            store
                .get_record(&auth, &source_id, "other-destination")
                .expect("query changed destination")
                .is_none()
        );

        let client_b =
            catalog_store_auth("isolation-owner", "client-b", &["source", "destination"]);
        let client_b_result = store
            .transfer(
                &client_b,
                transfer_test_request(
                    &client_b,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "shared-request-key",
                ),
            )
            .expect("different client ledger key is isolated");
        assert_ne!(client_b_result.memory.id, first.memory.id);

        let new_request_key = store
            .transfer(
                &auth,
                transfer_test_request(
                    &auth,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "different-request-key",
                ),
            )
            .expect("different request key creates an independent copy");
        assert_ne!(new_request_key.memory.id, first.memory.id);
        assert_ne!(new_request_key.memory.id, client_b_result.memory.id);

        let other_owner =
            catalog_store_auth("isolation-owner-b", "client-a", &["source", "destination"]);
        seed_transfer_test_source(&store, &other_owner, source);
        let other_owner_result = store
            .transfer(
                &other_owner,
                transfer_test_request(
                    &other_owner,
                    &source_id,
                    "source",
                    "destination",
                    1,
                    crate::domain::TransferOperation::Copy,
                    "shared-request-key",
                ),
            )
            .expect("owner is part of the ledger key");
        assert_ne!(other_owner_result.memory.id, first.memory.id);
        assert!(
            store
                .get_record(&other_owner, &other_owner_result.memory.id, "destination")
                .expect("get isolated owner destination")
                .is_some()
        );
    }

    #[test]
    fn transfer_replay_concurrent_same_key_creates_exactly_one_destination() {
        let directory = tempdir().expect("create temporary directory");
        let store = Arc::new(catalog_store_open(&directory));
        let auth = Arc::new(catalog_store_auth(
            "concurrent-owner",
            "concurrent-client",
            &["source", "destination"],
        ));
        let mut source = record("concurrent source");
        source.namespace = "source".into();
        let source_id = source.id.clone();
        seed_transfer_test_source(&store, &auth, source);

        let workers = 8;
        let barrier = Arc::new(std::sync::Barrier::new(workers));
        let handles = (0..workers)
            .map(|_| {
                let store = Arc::clone(&store);
                let auth = Arc::clone(&auth);
                let barrier = Arc::clone(&barrier);
                let source_id = source_id.clone();
                std::thread::spawn(move || {
                    barrier.wait();
                    let request = crate::memory_service::prepare_transfer(
                        &auth,
                        crate::domain::TransferInput {
                            memory_id: source_id,
                            source_namespace: "source".into(),
                            destination_namespace: "destination".into(),
                            expected_revision: 1,
                            operation: crate::domain::TransferOperation::Copy,
                            client_request_id: "concurrent-same-key".into(),
                            confirm_move: None,
                        },
                    )
                    .expect("prepare concurrent request");
                    store.transfer(&auth, request)
                })
            })
            .collect::<Vec<_>>();
        let outputs = handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .expect("join transfer worker")
                    .expect("transfer worker result")
            })
            .collect::<Vec<_>>();
        let distinct_ids = outputs
            .iter()
            .map(|output| output.memory.id.as_str())
            .collect::<std::collections::HashSet<_>>();
        assert_eq!(distinct_ids.len(), 1);
        assert_eq!(outputs.iter().filter(|output| !output.replayed).count(), 1);
        assert_eq!(
            outputs.iter().filter(|output| output.replayed).count(),
            workers - 1
        );
        let connection = store.lock().expect("lock test store");
        let destinations: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM memories WHERE owner_id=? AND namespace='destination' AND deleted_at IS NULL",
            params![auth.owner_id],
            |row| row.get(0),
        )
        .expect("count concurrent destination records");
        assert_eq!(destinations, 1);
        let ledger_rows: i64 = connection
        .query_row(
            "SELECT COUNT(*) FROM idempotency_ledger WHERE owner_id=? AND client_id=? AND client_request_id='concurrent-same-key'",
            params![auth.owner_id, auth.client_id],
            |row| row.get(0),
        )
        .expect("count concurrent ledger rows");
        assert_eq!(ledger_rows, 1);
    }

    #[test]
    fn transfer_transaction_sequence_overflow_rolls_back_allocations_and_does_not_publish_records_or_ledger()
     {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let context = catalog_store_auth(
            "sequence-overflow-owner",
            "operator",
            &["source", "destination"],
        );
        let mut source = record("sequence overflow source");
        source.namespace = "source".into();
        seed_transfer_test_source(&store, &context, source.clone());
        {
            let connection = store.lock().expect("lock");
            connection
                .execute(
                    "UPDATE service_meta SET value=? WHERE key='local_sequence'",
                    params![(i64::MAX - 1).to_string()],
                )
                .expect("synthetic sequence boundary");
        }
        let request = transfer_test_request(
            &context,
            &source.id,
            "source",
            "destination",
            1,
            crate::domain::TransferOperation::Move,
            "sequence-overflow-key",
        );
        assert!(matches!(
            store.transfer(&context, request.clone()),
            Err(AppError::TemporarilyUnavailable)
        ));
        assert_eq!(transfer_test_local_sequence(&store), i64::MAX - 1);
        assert!(
            store
                .get_record(&context, &source.id, "source")
                .expect("source after rollback")
                .is_some()
        );
        {
            let connection = store.lock().expect("lock");
            let destinations: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM memories WHERE owner_id=? AND namespace=?",
                    params![context.owner_id, "destination"],
                    |row| row.get(0),
                )
                .expect("destination rows");
            assert_eq!(destinations, 0);
            let ledger: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM idempotency_ledger WHERE owner_id=?",
                    params![context.owner_id],
                    |row| row.get(0),
                )
                .expect("ledger rows");
            assert_eq!(ledger, 0);
            let events: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM mutation_log WHERE owner_id=?",
                    params![context.owner_id],
                    |row| row.get(0),
                )
                .expect("event rows");
            assert_eq!(events, 1);
            connection
                .execute(
                    "UPDATE service_meta SET value='1' WHERE key='local_sequence'",
                    [],
                )
                .expect("restore synthetic sequence to committed event");
        }
        let result = store
            .transfer(&context, request)
            .expect("same-key retry after corrected synthetic storage state");
        assert!(!result.replayed);
        assert!(result.source_deleted_at_commit);
        assert_eq!(transfer_test_local_sequence(&store), 3);
    }

    #[test]
    fn transfer_transaction_move_rejects_missing_or_malformed_current_base_event_without_writes() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let context =
            catalog_store_auth("missing-base-owner", "operator", &["source", "destination"]);
        let mut source = record("source requiring correct Delete base");
        source.namespace = "source".into();
        seed_transfer_test_source(&store, &context, source.clone());
        let original_base = store.pending_events("test-peer", 10).expect("source event")[0]
            .event_id
            .clone();
        for base in [None, Some("not-an-event-uuid")] {
            {
                let connection = store.lock().expect("lock");
                connection
                    .execute(
                        "UPDATE memories SET version_event_id=? WHERE owner_id=? AND memory_id=?",
                        params![base, context.owner_id, source.id],
                    )
                    .expect("synthetic missing base");
            }
            let request = transfer_test_request(
                &context,
                &source.id,
                "source",
                "destination",
                1,
                crate::domain::TransferOperation::Move,
                "base-event-key",
            );
            assert!(matches!(
                store.transfer(&context, request),
                Err(AppError::TemporarilyUnavailable)
            ));
            assert_eq!(transfer_test_local_sequence(&store), 1);
            let connection = store.lock().expect("lock");
            let ledger: i64 = connection
                .query_row(
                    "SELECT COUNT(*) FROM idempotency_ledger WHERE owner_id=?",
                    params![context.owner_id],
                    |row| row.get(0),
                )
                .expect("ledger count");
            assert_eq!(ledger, 0);
        }
        {
            let connection = store.lock().expect("lock");
            connection
                .execute(
                    "UPDATE memories SET version_event_id=? WHERE owner_id=? AND memory_id=?",
                    params![original_base, context.owner_id, source.id],
                )
                .expect("restore base fixture");
        }
        let request = transfer_test_request(
            &context,
            &source.id,
            "source",
            "destination",
            1,
            crate::domain::TransferOperation::Move,
            "base-event-key",
        );
        assert!(
            store
                .transfer(&context, request)
                .expect("same-key valid move after restoring base")
                .source_deleted_at_commit
        );
    }

    #[test]
    fn transfer_replay_store_rechecks_each_scope_and_both_exact_allowlists_before_historical_lookup()
     {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let context =
            catalog_store_auth("replay-auth-owner", "operator", &["source", "destination"]);
        let mut source = record("replay authorization source");
        source.namespace = "source".into();
        seed_transfer_test_source(&store, &context, source.clone());
        let request = transfer_test_request(
            &context,
            &source.id,
            "source",
            "destination",
            1,
            crate::domain::TransferOperation::Move,
            "replay-auth-key",
        );
        let receipt = store
            .transfer(&context, request.clone())
            .expect("commit initial move");
        let before = transfer_test_local_sequence(&store);
        for scope in ["memory:read", "memory:write", "memory:delete"] {
            let mut denied = context.clone();
            denied.scopes.remove(scope);
            assert!(matches!(
                store.transfer(&denied, request.clone()),
                Err(AppError::Forbidden)
            ));
        }
        for namespace in ["source", "destination"] {
            let mut denied = context.clone();
            denied.allowed_namespaces.remove(namespace);
            denied
                .allowed_namespaces
                .insert(format!("{namespace}-prefix"));
            assert!(matches!(
                store.transfer(&denied, request.clone()),
                Err(AppError::Forbidden)
            ));
        }
        assert_eq!(transfer_test_local_sequence(&store), before);
        assert_eq!(
            store
                .transfer(&context, request)
                .expect("authorized historical replay")
                .memory,
            receipt.memory
        );
    }

    #[test]
    fn transfer_replay_corrupt_historical_memory_fails_closed_without_consulting_current_source() {
        let directory = tempdir().expect("temporary directory");
        let store = catalog_store_open(&directory);
        let context = catalog_store_auth(
            "corrupt-replay-owner",
            "operator",
            &["source", "destination"],
        );
        let mut source = record("corrupt receipt source");
        source.namespace = "source".into();
        seed_transfer_test_source(&store, &context, source.clone());
        let request = transfer_test_request(
            &context,
            &source.id,
            "source",
            "destination",
            1,
            crate::domain::TransferOperation::Move,
            "corrupt-replay-key",
        );
        let receipt = store
            .transfer(&context, request.clone())
            .expect("initial move");
        let before = transfer_test_local_sequence(&store);
        let mut corrupt = receipt.memory.clone();
        corrupt.namespace = "source".into();
        for json in [
            "not-json".to_owned(),
            serde_json::to_string(&corrupt).expect("wrong namespace receipt"),
            "null".to_owned(),
        ] {
            {
                let connection = store.lock().expect("lock");
                connection.execute("UPDATE idempotency_ledger SET result_json=? WHERE owner_id=? AND client_id=? AND client_request_id=?",params![json,context.owner_id,context.client_id,"corrupt-replay-key"]).expect("synthetic corrupt ledger");
            }
            assert!(matches!(
                store.transfer(&context, request.clone()),
                Err(AppError::TemporarilyUnavailable)
            ));
            assert_eq!(transfer_test_local_sequence(&store), before);
        }
        {
            let connection = store.lock().expect("lock");
            connection.execute("UPDATE idempotency_ledger SET result_json=? WHERE owner_id=? AND client_id=? AND client_request_id=?",params![serde_json::to_string(&receipt.memory).expect("original Memory receipt"),context.owner_id,context.client_id,"corrupt-replay-key"]).expect("restore ledger fixture");
        }
        assert!(
            store
                .transfer(&context, request)
                .expect("authorized restored replay")
                .replayed
        );
    }

    fn transfer_projection_store_search(
        store: &Store,
        owner: &AuthContext,
        namespace: &str,
        query: &str,
        query_vector: &[f32],
    ) -> SearchOutput {
        store
            .search_records_semantic(SearchRequest {
                auth: owner,
                namespace,
                query,
                kinds: None,
                tags_any: None,
                query_embedding: Some(query_vector),
                page: SearchPage {
                    offset: 0,
                    limit: 20,
                },
            })
            .expect("Store transfer projection search")
    }

    fn transfer_projection_store_assert_move_commit(
        store: &Store,
        owner: &AuthContext,
        source: &Memory,
        receipt: &crate::domain::TransferOutput,
        before: (i64, i64, i64, i64, i64),
    ) {
        assert!(receipt.source_deleted_at_commit);
        let after = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("transfer state snapshot after commit");
        assert_eq!(after.0, before.0 + 1, "destination row committed");
        assert_eq!(after.1, before.1 + 1, "source tombstone committed");
        assert_eq!(after.2, before.2 + 1, "one idempotency receipt committed");
        assert_eq!(
            after.3,
            before.3 + 2,
            "destination save and source delete events committed"
        );
        assert_eq!(after.4, before.4 + 2, "both event sequences committed");
        assert!(
            store
                .get_record(owner, &source.id, "shared")
                .expect("read moved source")
                .is_none(),
            "moved source is hidden by its canonical tombstone"
        );
        let current_destination = store
            .get_record(owner, &receipt.memory.id, "archive")
            .expect("read current destination")
            .expect("destination is canonical and live");
        assert_eq!(current_destination.id, receipt.memory.id);
        assert_eq!(current_destination.namespace, receipt.memory.namespace);
        assert_eq!(current_destination.content, receipt.memory.content);
        assert_eq!(current_destination.title, receipt.memory.title);
        assert_eq!(current_destination.kind, receipt.memory.kind);
        assert_eq!(current_destination.tags, receipt.memory.tags);
        assert_eq!(current_destination.revision, receipt.memory.revision);
    }

    #[test]
    fn transfer_projection_store_success_move_removes_source_cache_and_projects_destination() {
        let directory = tempdir().expect("temporary Store projection directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "cue", &["shared", "archive"]);
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [0.0, 1.0]);
        store
            .configure_embeddings(provider.clone())
            .expect("configure deterministic Store test embeddings");
        let source = search_mode_channels_save(
            &store,
            &owner,
            record("store-success-transfer vehicle marker"),
        );
        provider
            .calls
            .store(0, std::sync::atomic::Ordering::Relaxed);
        let before = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot before Store transfer");
        let request = transfer_test_request(
            &owner,
            &source.id,
            "shared",
            "archive",
            source.revision,
            crate::domain::TransferOperation::Move,
            "store-transfer-projection-success",
        );
        let receipt = store
            .transfer(&owner, request.clone())
            .expect("Store move commit");
        transfer_projection_store_assert_move_commit(&store, &owner, &source, &receipt, before);
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::Relaxed), 1);

        let connection = store.lock().expect("inspect persisted embedding cache");
        let source_cache: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM memory_embeddings WHERE owner_id=? AND namespace='shared' AND memory_id=?",
                params![owner.owner_id, source.id],
                |row| row.get(0),
            )
            .expect("count removed source embedding");
        let destination_cache: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM memory_embeddings WHERE owner_id=? AND namespace='archive' AND memory_id=?",
                params![owner.owner_id, receipt.memory.id],
                |row| row.get(0),
            )
            .expect("count destination embedding");
        assert_eq!(
            source_cache, 0,
            "successful move removes the source cache row"
        );
        assert_eq!(
            destination_cache, 1,
            "successful move persists one destination vector"
        );
        drop(connection);

        let destination_vector_table = vector_scope_table(&owner.owner_id, "archive");
        let source_vector_table = vector_scope_table(&owner.owner_id, "shared");
        let vector_connection = store
            .vector_connection
            .lock()
            .expect("inspect in-memory vector projections");
        let destination_vectors: i64 = vector_connection
            .query_row(
                &format!("SELECT COUNT(*) FROM {destination_vector_table} WHERE memory_id=?"),
                params![receipt.memory.id],
                |row| row.get(0),
            )
            .expect("count projected destination vector");
        let source_vectors: i64 = vector_connection
            .query_row(
                &format!("SELECT COUNT(*) FROM {source_vector_table} WHERE memory_id=?"),
                params![source.id],
                |row| row.get(0),
            )
            .expect("count removed projected source vector");
        assert_eq!(destination_vectors, 1);
        assert_eq!(source_vectors, 0);
        drop(vector_connection);

        let query = [0.0, 1.0];
        let destination_search = transfer_projection_store_search(
            &store,
            &owner,
            "archive",
            "store-success-transfer",
            &query,
        );
        assert!(
            destination_search
                .results
                .iter()
                .any(|row| row.memory.id == receipt.memory.id)
        );
        let source_search = transfer_projection_store_search(
            &store,
            &owner,
            "shared",
            "store-success-transfer",
            &query,
        );
        assert!(
            source_search
                .results
                .iter()
                .all(|row| row.memory.id != source.id)
        );

        let committed = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot before Store replay");
        let replay = store.transfer(&owner, request).expect("Store replay");
        assert!(replay.replayed);
        assert_eq!(replay.memory, receipt.memory);
        assert_eq!(
            store
                .transfer_test_snapshot(&owner.owner_id)
                .expect("snapshot after Store replay"),
            committed
        );
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[test]
    fn transfer_projection_store_fts_failure_keeps_move_and_uses_canonical_lexical_fallback() {
        let directory = tempdir().expect("temporary FTS fault directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "cue", &["shared", "archive"]);
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [0.0, 1.0]);
        store
            .configure_embeddings(provider.clone())
            .expect("configure deterministic embeddings");
        let source =
            search_mode_channels_save(&store, &owner, record("transferftsmarker vehicle source"));
        let destination_fts = fts_scope_table(&owner.owner_id, "archive");
        {
            let connection = store
                .lock()
                .expect("inject only a derived FTS schema fault");
            connection
                .execute_batch(&format!(
                    "DROP TABLE IF EXISTS {destination_fts}; CREATE TABLE {destination_fts}(bad_derived_column VARCHAR);"
                ))
                .expect("create malformed run-owned FTS projection table");
        }
        // Force the normal postcommit refresh path through the malformed derived table even
        // when the optional FTS extension is absent; the canonical table is untouched.
        store
            .fts_available
            .store(true, std::sync::atomic::Ordering::Relaxed);
        let before = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot before FTS-faulted transfer");
        let request = transfer_test_request(
            &owner,
            &source.id,
            "shared",
            "archive",
            source.revision,
            crate::domain::TransferOperation::Move,
            "store-transfer-projection-fts-fault",
        );
        let receipt = store
            .transfer(&owner, request.clone())
            .expect("derived FTS failure cannot undo committed move");
        transfer_projection_store_assert_move_commit(&store, &owner, &source, &receipt, before);
        assert!(
            !store.fts_available(),
            "failed derived refresh disables FTS safely"
        );

        let fallback = store
            .search_records(
                &owner,
                "archive",
                "transferftsmarker",
                None,
                None,
                SearchPage {
                    offset: 0,
                    limit: 20,
                },
            )
            .expect("canonical lexical fallback remains available");
        assert!(
            fallback
                .results
                .iter()
                .any(|row| row.memory.id == receipt.memory.id)
        );
        let committed = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot before FTS-fault replay");
        let replay = store
            .transfer(&owner, request)
            .expect("replay after FTS failure");
        assert!(replay.replayed);
        assert_eq!(replay.memory, receipt.memory);
        assert_eq!(
            store
                .transfer_test_snapshot(&owner.owner_id)
                .expect("snapshot after FTS-fault replay"),
            committed
        );

        // Remove only the malformed derived table. Whether DuckDB's optional FTS extension is
        // installed or not, recovery is positively checked through canonical lexical search.
        {
            let connection = store.lock().expect("remove malformed derived FTS table");
            connection
                .execute_batch(&format!("DROP TABLE IF EXISTS {destination_fts};"))
                .expect("drop malformed derived table");
        }
        store
            .fts_available
            .store(false, std::sync::atomic::Ordering::Relaxed);
        let recovered_fallback = store
            .search_records(
                &owner,
                "archive",
                "transferftsmarker",
                None,
                None,
                SearchPage {
                    offset: 0,
                    limit: 20,
                },
            )
            .expect("lexical fallback remains correct after derived-table cleanup");
        assert!(
            recovered_fallback
                .results
                .iter()
                .any(|row| row.memory.id == receipt.memory.id)
        );
    }

    #[test]
    fn transfer_projection_store_vector_failure_recovers_from_persisted_embeddings() {
        let directory = tempdir().expect("temporary vector fault directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "cue", &["shared", "archive"]);
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [0.0, 1.0]);
        store
            .configure_embeddings(provider.clone())
            .expect("configure deterministic embeddings");
        let source =
            search_mode_channels_save(&store, &owner, record("transfervectorfault vehicle source"));
        let broken_vector_table = vector_scope_table(&owner.owner_id, "archive");
        {
            let vector_connection = store
                .vector_connection
                .lock()
                .expect("inject only an in-memory derived-vector fault");
            vector_connection
                .execute_batch(&format!(
                    "DROP TABLE IF EXISTS {broken_vector_table}; CREATE TABLE {broken_vector_table}(bad_derived_column VARCHAR);"
                ))
                .expect("create malformed in-memory vector projection table");
        }
        store
            .vss_available
            .store(true, std::sync::atomic::Ordering::Relaxed);
        provider
            .calls
            .store(0, std::sync::atomic::Ordering::Relaxed);
        let before = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot before vector-faulted move");
        let request = transfer_test_request(
            &owner,
            &source.id,
            "shared",
            "archive",
            source.revision,
            crate::domain::TransferOperation::Move,
            "store-transfer-projection-vector-fault",
        );
        let receipt = store
            .transfer(&owner, request.clone())
            .expect("vector projection failure cannot undo committed move");
        transfer_projection_store_assert_move_commit(&store, &owner, &source, &receipt, before);
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(
            !store.vss_available(),
            "bad in-memory projection disables HNSW use"
        );
        assert!(
            store.semantic_ready(),
            "persisted exact scoped scan remains available"
        );

        let connection = store
            .lock()
            .expect("inspect canonical persisted embeddings");
        let source_cache: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM memory_embeddings WHERE owner_id=? AND namespace='shared' AND memory_id=?",
                params![owner.owner_id, source.id],
                |row| row.get(0),
            )
            .expect("count removed source persisted embedding");
        let destination_cache: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM memory_embeddings WHERE owner_id=? AND namespace='archive' AND memory_id=?",
                params![owner.owner_id, receipt.memory.id],
                |row| row.get(0),
            )
            .expect("count destination persisted embedding");
        assert_eq!(source_cache, 0);
        assert_eq!(destination_cache, 1);
        drop(connection);

        let query = [0.0, 1.0];
        let search = transfer_projection_store_search(
            &store,
            &owner,
            "archive",
            "transfervectorfault",
            &query,
        );
        assert!(
            search
                .results
                .iter()
                .any(|row| row.memory.id == receipt.memory.id)
        );
        let source_search = transfer_projection_store_search(
            &store,
            &owner,
            "shared",
            "transfervectorfault",
            &query,
        );
        assert!(
            source_search
                .results
                .iter()
                .all(|row| row.memory.id != source.id)
        );

        let committed = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot before vector-fault replay");
        let calls_before_replay = provider.calls.load(std::sync::atomic::Ordering::Relaxed);
        let replay = store
            .transfer(&owner, request)
            .expect("replay after vector failure");
        assert!(replay.replayed);
        assert_eq!(replay.memory, receipt.memory);
        assert_eq!(
            store
                .transfer_test_snapshot(&owner.owner_id)
                .expect("snapshot after vector-fault replay"),
            committed
        );
        assert_eq!(
            provider.calls.load(std::sync::atomic::Ordering::Relaxed),
            calls_before_replay
        );

        store
            .configure_embeddings(provider.clone())
            .expect("rebuild vector projection from persisted current embeddings");
        let vector_connection = store
            .vector_connection
            .lock()
            .expect("inspect recovered vector projection");
        let recovered_vectors: i64 = vector_connection
            .query_row(
                &format!("SELECT COUNT(*) FROM {broken_vector_table} WHERE memory_id=?"),
                params![receipt.memory.id],
                |row| row.get(0),
            )
            .expect("count recovered destination vector");
        assert_eq!(recovered_vectors, 1);
        drop(vector_connection);
        let recovered = transfer_projection_store_search(
            &store,
            &owner,
            "archive",
            "transfervectorfault",
            &query,
        );
        assert!(
            recovered
                .results
                .iter()
                .any(|row| row.memory.id == receipt.memory.id)
        );
    }

    #[test]
    fn transfer_projection_store_persisted_embedding_failure_preserves_receipt_and_recovers() {
        let directory = tempdir().expect("temporary persisted-embedding fault directory");
        let store = catalog_store_open(&directory);
        let owner = catalog_store_auth("owner", "cue", &["shared", "archive"]);
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [0.0, 1.0]);
        store
            .configure_embeddings(provider.clone())
            .expect("configure deterministic embeddings");
        let source = search_mode_channels_save(
            &store,
            &owner,
            record("transferpersistfault vehicle source"),
        );
        {
            let connection = store.lock().expect("rename only derived embedding cache");
            connection
                .execute_batch(
                    "ALTER TABLE memory_embeddings RENAME TO memory_embeddings_t04b_saved;",
                )
                .expect("rename derived cache table after fixture setup");
        }
        provider
            .calls
            .store(0, std::sync::atomic::Ordering::Relaxed);
        let before = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot before persisted-cache fault");
        let request = transfer_test_request(
            &owner,
            &source.id,
            "shared",
            "archive",
            source.revision,
            crate::domain::TransferOperation::Move,
            "store-transfer-projection-persisted-fault",
        );
        let receipt = store
            .transfer(&owner, request.clone())
            .expect("persisted embedding-table failure is postcommit");
        transfer_projection_store_assert_move_commit(&store, &owner, &source, &receipt, before);
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        assert!(
            !store.semantic_ready(),
            "persisted-cache failure disables semantic mode explicitly"
        );

        let committed = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("snapshot before persisted-cache replay");
        let calls_before_replay = provider.calls.load(std::sync::atomic::Ordering::Relaxed);
        let replay = store
            .transfer(&owner, request)
            .expect("historical receipt replay");
        assert!(replay.replayed);
        assert_eq!(replay.memory, receipt.memory);
        assert_eq!(
            store
                .transfer_test_snapshot(&owner.owner_id)
                .expect("snapshot after persisted-cache replay"),
            committed
        );
        assert_eq!(
            provider.calls.load(std::sync::atomic::Ordering::Relaxed),
            calls_before_replay
        );

        {
            let connection = store.lock().expect("restore run-owned derived cache table");
            connection
                .execute_batch(
                    "ALTER TABLE memory_embeddings_t04b_saved RENAME TO memory_embeddings;",
                )
                .expect("restore derived cache table name");
        }
        store
            .configure_embeddings(provider.clone())
            .expect("rebuild semantic and vector projections from canonical live records");
        assert!(store.semantic_ready());
        let query = [0.0, 1.0];
        let recovered = transfer_projection_store_search(
            &store,
            &owner,
            "archive",
            "transferpersistfault",
            &query,
        );
        assert!(
            recovered
                .results
                .iter()
                .any(|row| row.memory.id == receipt.memory.id)
        );
        let source_search = transfer_projection_store_search(
            &store,
            &owner,
            "shared",
            "transferpersistfault",
            &query,
        );
        assert!(
            source_search
                .results
                .iter()
                .all(|row| row.memory.id != source.id)
        );
        // configure_embeddings rebuilds from live canonical rows but intentionally does not
        // promise to garbage-collect this stale derived row left by the injected failed delete.
        let connection = store
            .lock()
            .expect("inspect retained stale derived cache row");
        let stale_source_cache: i64 = connection
            .query_row(
                "SELECT COUNT(*) FROM memory_embeddings WHERE owner_id=? AND namespace='shared' AND memory_id=?",
                params![owner.owner_id, source.id],
                |row| row.get(0),
            )
            .expect("count stale source cache without treating it as canonical");
        assert_eq!(stale_source_cache, 1);
    }

    fn review_transfer_raw_rows(store: &Store, owner: &str) -> Vec<serde_json::Value> {
        let connection = store.lock().expect("same Store snapshot lock");
        let mut statement = connection.prepare("SELECT owner_id,memory_id,namespace,memory_json,content,title,tags,expires_at,deleted_at,revision,version_event_id,current_version_event_json FROM memories WHERE owner_id=? ORDER BY memory_id").expect("all canonical columns");
        statement
            .query_map(params![owner], |r| {
                Ok(serde_json::json!([
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, Option<String>>(8)?,
                    r.get::<_, i64>(9)?,
                    r.get::<_, Option<String>>(10)?,
                    r.get::<_, Option<String>>(11)?
                ]))
            })
            .expect("snapshot query")
            .collect::<duckdb::Result<Vec<_>>>()
            .expect("snapshot rows")
    }

    #[test]
    fn transfer_fault_review_final_precommit_observes_all_writes_then_rolls_back_and_retries() {
        // Simulated BEFORE commit, not an observed engine COMMIT failure.
        let directory = tempdir().expect("synthetic precommit directory");
        let store = transfer_test_store_with_quota(&directory, 100);
        let owner = catalog_store_auth("precommit-owner", "operator", &["shared", "archive"]);
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [0.0, 1.0]);
        store
            .configure_embeddings(provider.clone())
            .expect("counting provider");
        let source = search_mode_channels_save(&store, &owner, record("precommit source"));
        provider
            .calls
            .store(0, std::sync::atomic::Ordering::Relaxed);
        let request = transfer_test_request(
            &owner,
            &source.id,
            "shared",
            "archive",
            source.revision,
            crate::domain::TransferOperation::Move,
            "review-precommit-key",
        );
        let before = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("before counts");
        let original = review_transfer_raw_rows(&store, &owner.owner_id);
        let guard = ReviewTransferPrecommitGuard::arm();
        assert!(matches!(
            store.transfer(&owner, request.clone()),
            Err(AppError::TemporarilyUnavailable)
        ));
        assert_eq!(
            guard.observed(),
            Some((
                before.0 + 1,
                before.1 + 1,
                before.2 + 1,
                before.3 + 2,
                before.4 + 2
            )),
            "all fresh destination/ledger/events/tombstone/sequence writes were inside active tx"
        );
        drop(guard);
        assert_eq!(
            store
                .transfer_test_snapshot(&owner.owner_id)
                .expect("rolled back counts"),
            before
        );
        assert_eq!(
            review_transfer_raw_rows(&store, &owner.owner_id),
            original,
            "all source columns/base/current-version snapshot restored; destination absent"
        );
        assert_eq!(
            provider.calls.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "precommit error never infers"
        );
        let receipt = store
            .transfer(&owner, request.clone())
            .expect("same-key retry after guard reset");
        assert!(!receipt.replayed);
        transfer_projection_store_assert_move_commit(&store, &owner, &source, &receipt, before);
        assert_eq!(provider.calls.load(std::sync::atomic::Ordering::Relaxed), 1);
        let committed = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("committed snapshot");
        let replay = store.transfer(&owner, request).expect("historical replay");
        assert!(replay.replayed);
        assert_eq!(
            serde_json::to_value(replay.memory).expect("replayed Memory"),
            serde_json::to_value(receipt.memory).expect("original Memory")
        );
        assert_eq!(
            store
                .transfer_test_snapshot(&owner.owner_id)
                .expect("after replay"),
            committed
        );
        assert_eq!(
            provider.calls.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "replay does no projection/inference"
        );
        let events = store
            .pending_events("review-precommit-peer", 10)
            .expect("contiguous events");
        assert_eq!(
            events.iter().map(|e| e.origin_seq).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert!(matches!(events[1].operation, MutationOperation::Save));
        assert!(matches!(events[2].operation, MutationOperation::Delete));
        assert_eq!(
            events[2].base_event_id.as_deref(),
            Some(events[0].event_id.as_str())
        );
    }

    #[test]
    fn transfer_concurrency_review_identical_moves_commit_once_and_all_other_calls_replay() {
        let directory = tempdir().expect("synthetic concurrent moves directory");
        let store = transfer_test_store_with_quota(&directory, 100);
        let owner = catalog_store_auth("concurrent-move-owner", "operator", &["shared", "archive"]);
        let source = store
            .save_record(&owner, record("concurrent move source"), None, "")
            .expect("source Save")
            .0;
        let request = transfer_test_request(
            &owner,
            &source.id,
            "shared",
            "archive",
            source.revision,
            crate::domain::TransferOperation::Move,
            "review-concurrent-move-key",
        );
        let before = store
            .transfer_test_snapshot(&owner.owner_id)
            .expect("before concurrent moves");
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(8));
        let handles = (0..8)
            .map(|_| {
                let (store, owner, request, barrier) = (
                    store.clone(),
                    owner.clone(),
                    request.clone(),
                    barrier.clone(),
                );
                std::thread::spawn(move || {
                    barrier.wait();
                    store
                        .transfer(&owner, request)
                        .expect("concurrent move or replay")
                })
            })
            .collect::<Vec<_>>();
        let receipts = handles
            .into_iter()
            .map(|h| h.join().expect("move worker joins"))
            .collect::<Vec<_>>();
        assert_eq!(receipts.iter().filter(|r| !r.replayed).count(), 1);
        assert_eq!(receipts.iter().filter(|r| r.replayed).count(), 7);
        let original = serde_json::to_value(&receipts[0].memory).expect("Memory");
        for r in &receipts {
            assert!(r.source_deleted_at_commit);
            assert_eq!(serde_json::to_value(&r.memory).expect("Memory"), original);
        }
        transfer_projection_store_assert_move_commit(&store, &owner, &source, &receipts[0], before);
        let connection = store.lock().expect("same Store tombstone");
        let revision:i64=connection.query_row("SELECT revision FROM memories WHERE owner_id=? AND memory_id=? AND deleted_at IS NOT NULL",params![owner.owner_id,source.id],|r|r.get(0)).expect("source tombstone");
        assert_eq!(revision, source.revision + 1);
        drop(connection);
        let events = store
            .pending_events("review-concurrency-peer", 10)
            .expect("events");
        assert_eq!(
            events.iter().map(|e| e.origin_seq).collect::<Vec<_>>(),
            vec![1, 2, 3]
        );
        assert!(matches!(events[1].operation, MutationOperation::Save));
        assert!(matches!(events[2].operation, MutationOperation::Delete));
        assert_eq!(
            events[2].base_event_id.as_deref(),
            Some(events[0].event_id.as_str())
        );
    }

    fn transfer_persistence_canonical_ledger(
        store: &Store,
        owner: &str,
    ) -> (Vec<serde_json::Value>, Vec<serde_json::Value>, i64) {
        let c = store.lock().expect("lock persisted state");
        let records = {
            let mut s=c.prepare("SELECT owner_id,memory_id,namespace,memory_json,content,title,tags,expires_at,deleted_at,revision,version_event_id,current_version_event_json FROM memories WHERE owner_id=? ORDER BY memory_id").expect("prepare canonical snapshot");
            s.query_map(params![owner], |r| {
                Ok(serde_json::json!([
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, Option<String>>(8)?,
                    r.get::<_, i64>(9)?,
                    r.get::<_, Option<String>>(10)?,
                    r.get::<_, Option<String>>(11)?
                ]))
            })
            .expect("query canonical")
            .collect::<duckdb::Result<Vec<_>>>()
            .expect("collect canonical")
        };
        let ledger = {
            let mut s=c.prepare("SELECT owner_id,client_id,client_request_id,request_fingerprint,result_json,event_id FROM idempotency_ledger WHERE owner_id=? ORDER BY client_id,client_request_id").expect("prepare ledger snapshot");
            s.query_map(params![owner], |r| {
                Ok(serde_json::json!([
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?
                ]))
            })
            .expect("query ledger")
            .collect::<duckdb::Result<Vec<_>>>()
            .expect("collect ledger")
        };
        let seq = c
            .query_row(
                "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
                [],
                |r| r.get(0),
            )
            .expect("read sequence");
        (records, ledger, seq)
    }

    fn seed_transfer_count_history(store: &Store, auth: &AuthContext, first: i64, count: i64) {
        let mut c = store
            .lock()
            .expect("lock Store to seed bounded synthetic log");
        let tx = c
            .transaction()
            .expect("begin synthetic history transaction");
        let created = now_rfc3339();
        let mut insert=tx.prepare("INSERT INTO mutation_log(event_id,origin_replica_id,origin_seq,owner_id,client_id,memory_id,event_json,namespace,operation,base_event_id,payload_json,idempotency_json,created_at) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)").expect("prepare bulk ordinary event insert");
        for seq in first..first + count {
            let event_id = Uuid::from_u128(10_000_000_000_000u128 + seq as u128).to_string();
            let memory_id = Uuid::from_u128(20_000_000_000_000u128 + seq as u128).to_string();
            let mut memory = record("bounded synthetic count-retention event");
            memory.id = memory_id.clone();
            memory.created_at = created.clone();
            memory.updated_at = created.clone();
            let event = MutationEvent {
                event_id: event_id.clone(),
                origin_replica_id: store.replica_id().to_owned(),
                origin_seq: seq,
                owner_id: auth.owner_id.clone(),
                client_id: auth.client_id.clone(),
                memory_id: memory_id.clone(),
                namespace: memory.namespace.clone(),
                operation: MutationOperation::Save,
                base_event_id: None,
                payload: MutationPayload::Record(memory),
                created_at: created.clone(),
                idempotency: None,
            };
            let event_json =
                serde_json::to_string(&event).expect("serialize ordinary synthetic MutationEvent");
            let operation = serde_json::to_string(&event.operation).expect("serialize operation");
            let payload = serde_json::to_string(&event.payload).expect("serialize payload");
            insert
                .execute(params![
                    event.event_id,
                    event.origin_replica_id,
                    event.origin_seq,
                    event.owner_id,
                    event.client_id,
                    event.memory_id,
                    event_json,
                    event.namespace,
                    operation,
                    event.base_event_id,
                    payload,
                    Option::<String>::None,
                    event.created_at
                ])
                .expect("insert contiguous valid synthetic log event");
        }
        drop(insert);
        let last = first + count - 1;
        tx.execute(
            "UPDATE service_meta SET value=? WHERE key='local_sequence'",
            params![last.to_string()],
        )
        .expect("advance sequence to actual contiguous fixture high-watermark");
        tx.commit().expect("commit synthetic contiguous log");
    }

    #[derive(Debug, Clone, PartialEq)]
    struct TransferFaultSnapshot {
        records: Vec<serde_json::Value>,
        ledger: Vec<serde_json::Value>,
        events: Vec<serde_json::Value>,
        sequence: i64,
    }
    fn transfer_fault_snapshot(store: &Store, owner: &str) -> TransferFaultSnapshot {
        let c = store
            .lock()
            .expect("lock same Store for consistent state snapshot");
        let records = {
            let mut s=c.prepare("SELECT owner_id,memory_id,namespace,memory_json,content,title,tags,expires_at,deleted_at,revision,version_event_id,current_version_event_json FROM memories WHERE owner_id=? ORDER BY memory_id").expect("prepare canonical snapshot");
            s.query_map(params![owner], |r| {
                Ok(serde_json::json!([
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, Option<String>>(4)?,
                    r.get::<_, Option<String>>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, Option<String>>(8)?,
                    r.get::<_, i64>(9)?,
                    r.get::<_, Option<String>>(10)?,
                    r.get::<_, Option<String>>(11)?
                ]))
            })
            .expect("query canonical rows")
            .collect::<duckdb::Result<Vec<_>>>()
            .expect("collect canonical rows")
        };
        let ledger = {
            let mut s=c.prepare("SELECT owner_id,client_id,client_request_id,request_fingerprint,result_json,event_id FROM idempotency_ledger WHERE owner_id=? ORDER BY client_id,client_request_id").expect("prepare ledger snapshot");
            s.query_map(params![owner], |r| {
                Ok(serde_json::json!([
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?
                ]))
            })
            .expect("query ledger")
            .collect::<duckdb::Result<Vec<_>>>()
            .expect("collect ledger")
        };
        let events = {
            let mut s=c.prepare("SELECT event_id,origin_replica_id,origin_seq,owner_id,client_id,memory_id,event_json,namespace,operation,base_event_id,payload_json,idempotency_json,created_at FROM mutation_log WHERE owner_id=? ORDER BY origin_replica_id,origin_seq").expect("prepare events snapshot");
            s.query_map(params![owner], |r| {
                Ok(serde_json::json!([
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, String>(3)?,
                    r.get::<_, String>(4)?,
                    r.get::<_, String>(5)?,
                    r.get::<_, String>(6)?,
                    r.get::<_, String>(7)?,
                    r.get::<_, String>(8)?,
                    r.get::<_, Option<String>>(9)?,
                    r.get::<_, String>(10)?,
                    r.get::<_, Option<String>>(11)?,
                    r.get::<_, String>(12)?
                ]))
            })
            .expect("query events")
            .collect::<duckdb::Result<Vec<_>>>()
            .expect("collect events")
        };
        let sequence = c
            .query_row(
                "SELECT CAST(value AS BIGINT) FROM service_meta WHERE key='local_sequence'",
                [],
                |r| r.get(0),
            )
            .expect("read sequence");
        TransferFaultSnapshot {
            records,
            ledger,
            events,
            sequence,
        }
    }
    fn install_transfer_check(
        store: &Store,
        table: &str,
        backup: &str,
        check: &str,
    ) -> Vec<String> {
        let c = store.lock().expect("lock Store to add synthetic CHECK");
        let ddl: String = c
            .query_row(
                "SELECT sql FROM duckdb_tables() WHERE schema_name='main' AND table_name=?",
                params![table],
                |r| r.get(0),
            )
            .expect("read exact original CREATE SQL");
        let indexes = {
            let mut statement=c.prepare("SELECT index_name,sql FROM duckdb_indexes() WHERE schema_name='main' AND table_name=? AND sql IS NOT NULL ORDER BY index_name").expect("capture exact original synthetic indexes");
            statement
                .query_map(params![table], |r| {
                    Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?))
                })
                .expect("read index definitions")
                .collect::<duckdb::Result<Vec<_>>>()
                .expect("collect index definitions")
        };
        // DuckDB refuses ALTER TABLE on indexed tables. Only this run-owned fixture is changed.
        for (name, _) in &indexes {
            assert!(name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_'));
            c.execute_batch(&format!("DROP INDEX {name};"))
                .expect("drop captured fixture index before rename");
        }
        let ddl = ddl.trim().trim_end_matches(';');
        let close = ddl.rfind(')').expect("DDL close");
        let constrained = format!("{}, CHECK ({}){}", &ddl[..close], check, &ddl[close..]);
        c.execute_batch(&format!("ALTER TABLE {table} RENAME TO {backup}; {constrained}; INSERT INTO {table} SELECT * FROM {backup};")).expect("recreate exact schema with targeted CHECK and copy original rows");
        indexes.into_iter().map(|(_, sql)| sql).collect()
    }
    fn restore_transfer_check(store: &Store, table: &str, backup: &str, indexes: &[String]) {
        let c = store
            .lock()
            .expect("lock synthetic Store to restore original schema");
        c.execute_batch(&format!(
            "DROP TABLE {table}; ALTER TABLE {backup} RENAME TO {table};"
        ))
        .expect("restore original table");
        for sql in indexes {
            c.execute_batch(sql)
                .expect("restore exact original captured index");
        }
        let restored = {
            let mut statement=c.prepare("SELECT sql FROM duckdb_indexes() WHERE schema_name='main' AND table_name=? AND sql IS NOT NULL ORDER BY index_name").expect("check restored indexes");
            statement
                .query_map(params![table], |r| r.get::<_, String>(0))
                .expect("read restored indexes")
                .collect::<duckdb::Result<Vec<_>>>()
                .expect("collect restored indexes")
        };
        assert_eq!(
            restored, indexes,
            "exact original index definitions restored before same-key retry"
        );
    }
    fn transfer_fault_auth() -> AuthContext {
        let mut a = auth("t05a-fault-owner", "transfer-operator");
        a.allowed_namespaces.insert("archive".into());
        a
    }
    #[derive(Clone, Copy)]
    enum TransferWriteFault {
        DestinationRecord,
        DestinationSaveEvent,
        LedgerInsert,
        SourceTombstone,
        SourceDeleteEvent,
    }
    fn run_transfer_write_fault(fault: TransferWriteFault, key: &str) {
        let dir = tempdir().expect("temporary synthetic store");
        let store = transfer_test_store_with_quota(&dir, 100);
        let auth = transfer_fault_auth();
        let source = record("synthetic source for transaction fault");
        seed_transfer_test_source(&store, &auth, source.clone());
        let provider = SearchModeChannelsTestProvider::new([1.0, 0.0], [0.0, 1.0]);
        store
            .configure_embeddings(provider.clone())
            .expect("counting fault provider");
        provider
            .calls
            .store(0, std::sync::atomic::Ordering::Relaxed);
        let request = transfer_test_request(
            &auth,
            &source.id,
            "shared",
            "archive",
            1,
            crate::domain::TransferOperation::Move,
            key,
        );
        let (table, backup, check): (String, String, String) = match fault {
            TransferWriteFault::DestinationRecord => (
                "memories".into(),
                "memories_t05a_original".into(),
                "namespace <> 'archive'".into(),
            ),
            TransferWriteFault::DestinationSaveEvent => (
                "mutation_log".into(),
                "mutation_log_t05a_original".into(),
                r#"operation <> '"save"' OR namespace <> 'archive'"#.into(),
            ),
            TransferWriteFault::LedgerInsert => (
                "idempotency_ledger".into(),
                "idempotency_ledger_t05a_original".into(),
                format!("client_request_id <> '{}'", key),
            ),
            TransferWriteFault::SourceTombstone => (
                "memories".into(),
                "memories_t05a_original".into(),
                format!("memory_id <> '{}' OR deleted_at IS NULL", source.id),
            ),
            TransferWriteFault::SourceDeleteEvent => (
                "mutation_log".into(),
                "mutation_log_t05a_original".into(),
                format!("operation <> '\"delete\"' OR memory_id <> '{}'", source.id),
            ),
        };
        let before = transfer_fault_snapshot(&store, &auth.owner_id);
        let seq = before.sequence;
        let original_indexes = install_transfer_check(&store, &table, &backup, &check);
        assert!(
            matches!(
                store.transfer(&auth, request.clone()),
                Err(AppError::TemporarilyUnavailable)
            ),
            "selected real SQL CHECK fault should abort"
        );
        assert_eq!(
            provider.calls.load(std::sync::atomic::Ordering::Relaxed),
            0,
            "precommit statement fault never infers"
        );
        assert_eq!(
            transfer_fault_snapshot(&store, &auth.owner_id),
            before,
            "rollback restores full canonical row including current_version_event_json/base event, ledger, events and local sequence"
        );
        assert!(
            store
                .get_record(&auth, &source.id, "shared")
                .expect("source remains live")
                .is_some()
        );
        let archive: i64 = {
            let c = store.lock().expect("lock Store");
            c.query_row(
                "SELECT COUNT(*) FROM memories WHERE owner_id=? AND namespace='archive'",
                params![auth.owner_id],
                |r| r.get(0),
            )
            .expect("no destination row after rollback")
        };
        assert_eq!(archive, 0);
        restore_transfer_check(&store, &table, &backup, &original_indexes);
        let first = store
            .transfer(&auth, request.clone())
            .expect("same key succeeds after restoring schema");
        assert!(!first.replayed);
        assert!(first.source_deleted_at_commit);
        let after = transfer_fault_snapshot(&store, &auth.owner_id);
        let replay = store.transfer(&auth, request).expect("same key replays");
        assert!(replay.replayed);
        assert_eq!(replay.memory, first.memory);
        assert_eq!(
            provider.calls.load(std::sync::atomic::Ordering::Relaxed),
            1,
            "only fresh successful destination sync infers; replay never does"
        );
        assert_eq!(
            transfer_fault_snapshot(&store, &auth.owner_id),
            after,
            "replay adds nothing"
        );
        assert_eq!(
            store
                .transfer_test_snapshot(&auth.owner_id)
                .expect("same-connection counts"),
            (2, 1, 1, 3, seq + 2)
        );
        let events = store.events_after(seq, 10).expect("two transfer events");
        assert_eq!(
            events.iter().map(|e| e.origin_seq).collect::<Vec<_>>(),
            vec![seq + 1, seq + 2]
        );
        assert_eq!(
            serde_json::to_value(&events[0].operation).expect("Save op"),
            "save"
        );
        assert_eq!(
            serde_json::to_value(&events[1].operation).expect("Delete op"),
            "delete"
        );
    }
    #[test]
    fn transfer_fault_destination_record_insert_rolls_back_then_retries() {
        run_transfer_write_fault(
            TransferWriteFault::DestinationRecord,
            "fault-destination-row",
        );
    }
    #[test]
    fn transfer_fault_destination_save_event_rolls_back_then_retries() {
        run_transfer_write_fault(TransferWriteFault::DestinationSaveEvent, "fault-save-event");
    }
    #[test]
    fn transfer_fault_ledger_insert_rolls_back_then_retries() {
        run_transfer_write_fault(TransferWriteFault::LedgerInsert, "fault-ledger");
    }
    #[test]
    fn transfer_fault_source_tombstone_write_rolls_back_then_retries() {
        run_transfer_write_fault(
            TransferWriteFault::SourceTombstone,
            "fault-source-tombstone",
        );
    }
    #[test]
    fn transfer_fault_source_delete_event_rolls_back_then_retries() {
        run_transfer_write_fault(TransferWriteFault::SourceDeleteEvent, "fault-delete-event");
    }

    #[test]
    fn transfer_persistence_age_compaction_preserves_transfer_ledger_and_current_snapshot() {
        let dir = tempdir().expect("temporary age-compaction store");
        let store = transfer_test_store_with_quota(&dir, 100);
        let auth = transfer_fault_auth();
        let source = record("age-compaction source");
        seed_transfer_test_source(&store, &auth, source.clone());
        let request = transfer_test_request(
            &auth,
            &source.id,
            "shared",
            "archive",
            1,
            crate::domain::TransferOperation::Copy,
            "age-compaction-key",
        );
        let original = store
            .transfer(&auth, request.clone())
            .expect("initial copy");
        let destination = original.memory.clone();
        store
            .delete_record(&auth, &destination.id, "archive", 1)
            .expect("delete current destination");
        let before = transfer_persistence_canonical_ledger(&store, &auth.owner_id);
        let seq = before.2;
        let mut events = store.events_after(0, 8).expect("read synthetic events");
        assert_eq!(events.len(), 3);
        let old = "2000-01-01T00:00:00Z";
        for event in &mut events {
            event.created_at = old.into();
        }
        let c = store.lock().expect("lock to age fixture events");
        for event in &events {
            c.execute(
                "UPDATE mutation_log SET created_at=?,event_json=? WHERE event_id=?",
                params![
                    old,
                    serde_json::to_string(event).expect("serialize aged valid event"),
                    event.event_id
                ],
            )
            .expect("age ordinary synthetic event");
        }
        drop(c);
        let summary = store
            .collect_expired_and_compact()
            .expect("compact aged history");
        assert_eq!(
            summary.purged_mutation_events, 3,
            "all three contiguous old events are purged by age"
        );
        let watermark: i64 = {
            let c = store.lock().expect("read age watermark");
            c.query_row(
                "SELECT pruned_through FROM event_log_watermarks WHERE origin_replica_id=?",
                params![store.replica_id()],
                |r| r.get(0),
            )
            .expect("read persisted local watermark")
        };
        assert_eq!(watermark, seq);
        assert_eq!(
            transfer_persistence_canonical_ledger(&store, &auth.owner_id),
            before,
            "age compaction preserves canonical Memory/current_version_event_json, Memory ledger and local sequence"
        );
        let replay = store
            .transfer(&auth, request)
            .expect("replay identical request after age compaction");
        assert!(replay.replayed);
        assert_eq!(replay.memory, original.memory);
        assert!(
            store
                .get_record(&auth, &destination.id, "archive")
                .expect("current destination remains deleted")
                .is_none(),
            "historical receipt must not resurrect current state"
        );
        assert_eq!(
            transfer_persistence_canonical_ledger(&store, &auth.owner_id),
            before
        );
    }

    #[test]
    fn transfer_persistence_count_compaction_preserves_ledger_current_snapshot_and_replay() {
        let dir = tempdir().expect("temporary count-compaction store");
        let store = transfer_test_store_with_quota(&dir, 100);
        let auth = transfer_fault_auth();
        let source = record("count-compaction source");
        seed_transfer_test_source(&store, &auth, source.clone());
        let request = transfer_test_request(
            &auth,
            &source.id,
            "shared",
            "archive",
            1,
            crate::domain::TransferOperation::Copy,
            "count-compaction-key",
        );
        let original = store
            .transfer(&auth, request.clone())
            .expect("initial copy before compaction");
        let before = transfer_persistence_canonical_ledger(&store, &auth.owner_id);
        assert_eq!(before.2, 2);
        seed_transfer_count_history(&store, &auth, 3, 100_000);
        assert_eq!(
            transfer_test_local_sequence(&store),
            100_002,
            "fixture records the real contiguous high-watermark, not a hole"
        );
        let summary = store
            .collect_expired_and_compact()
            .expect("run unchanged count retention");
        assert!(summary.purged_mutation_events > 0);
        assert_eq!(
            summary.purged_mutation_events, 2,
            "count threshold retains exactly the newest 100000 contiguous rows"
        );
        let watermark: i64 = {
            let c = store.lock().expect("read count watermark");
            c.query_row(
                "SELECT pruned_through FROM event_log_watermarks WHERE origin_replica_id=?",
                params![store.replica_id()],
                |r| r.get(0),
            )
            .expect("read watermark")
        };
        assert_eq!(watermark, 2);
        assert_eq!(
            transfer_persistence_canonical_ledger(&store, &auth.owner_id),
            (before.0.clone(), before.1.clone(), 100_002),
            "count compaction preserves canonical/ledger state and the actual seeded sequence, not pre-seed sequence2"
        );
        assert_eq!(
            store
                .transfer_test_snapshot(&auth.owner_id)
                .expect("after count compaction"),
            (2, 0, 1, 100_000, 100_002)
        );
        let replay = store
            .transfer(&auth, request)
            .expect("same transfer key replays after count compaction");
        assert!(replay.replayed);
        assert_eq!(replay.memory, original.memory);
        assert_eq!(
            store
                .transfer_test_snapshot(&auth.owner_id)
                .expect("replay does not extend compacted state"),
            (2, 0, 1, 100_000, 100_002)
        );
        assert!(
            store
                .get_record(&auth, &original.memory.id, "archive")
                .expect("current destination lookup")
                .is_some(),
            "replay/compaction does not alter current destination"
        );
    }

    #[test]
    fn transfer_persistence_child_process_replays_original_after_source_and_destination_changes() {
        if let Ok(path) = std::env::var("T05A_CHILD_DATABASE") {
            let owner = std::env::var("T05A_CHILD_OWNER").expect("child owner");
            let client = std::env::var("T05A_CHILD_CLIENT").expect("child client");
            let source_id = std::env::var("T05A_CHILD_SOURCE_ID").expect("child source ID");
            let key = std::env::var("T05A_CHILD_REQUEST_KEY").expect("child request key");
            let expected: Memory = serde_json::from_str(
                &std::env::var("T05A_CHILD_MEMORY_JSON").expect("original receipt Memory"),
            )
            .expect("parse expected Memory");
            let store = Store::open(std::path::Path::new(&path), "transfer-test-replica", 100)
                .expect("child process open persisted Store");
            let mut auth = auth(&owner, &client);
            auth.allowed_namespaces.insert("archive".into());
            let before = transfer_fault_snapshot(&store, &owner);
            let request = transfer_test_request(
                &auth,
                &source_id,
                "shared",
                "archive",
                1,
                crate::domain::TransferOperation::Copy,
                &key,
            );
            let replay = store
                .transfer(&auth, request)
                .expect("ledger replay after process restart");
            assert!(replay.replayed);
            assert_eq!(
                replay.memory, expected,
                "result is original historical destination Memory"
            );
            assert_eq!(
                transfer_fault_snapshot(&store, &owner),
                before,
                "replay performs no writes or sequence allocation"
            );
            assert!(
                store
                    .get_record(&auth, &source_id, "shared")
                    .expect("source current detail")
                    .is_some()
            );
            assert!(
                store
                    .get_record(&auth, &expected.id, "archive")
                    .expect("destination current detail")
                    .is_none(),
                "replay cannot resurrect current destination"
            );
            return;
        }
        let dir = tempdir().expect("temporary child-process database");
        let path = dir.path().join("transfer-persistence.duckdb");
        let store = Store::open(&path, "transfer-test-replica", 100).expect("parent open database");
        let owner = "t05a-child-owner";
        let client = "transfer-operator";
        let mut auth = auth(owner, client);
        auth.allowed_namespaces.insert("archive".into());
        let source = record("source before copy");
        let source_id = source.id.clone();
        seed_transfer_test_source(&store, &auth, source);
        let key = "child-restart-same-key";
        let req = transfer_test_request(
            &auth,
            &source_id,
            "shared",
            "archive",
            1,
            crate::domain::TransferOperation::Copy,
            key,
        );
        let first = store.transfer(&auth, req).expect("commit original copy");
        let historical = first.memory.clone();
        drop(first);
        store
            .update_record(
                &auth,
                &source_id,
                "shared",
                1,
                UpdatePatch {
                    content: Some("source changed later".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("change source after initial receipt is discarded");
        let edited = store
            .update_record(
                &auth,
                &historical.id,
                "archive",
                1,
                UpdatePatch {
                    content: Some("destination edited later".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("edit current destination")
            .memory;
        store
            .delete_record(&auth, &historical.id, "archive", edited.revision)
            .expect("delete current destination");
        let before = transfer_fault_snapshot(&store, owner);
        let expected_json = serde_json::to_string(&historical)
            .expect("serialize expected original Memory for child");
        drop(store);
        let executable = std::env::current_exe().expect("current test harness executable");
        let mut child = std::process::Command::new(executable);
        child.arg("--exact").arg("store::tests::transfer_persistence_child_process_replays_original_after_source_and_destination_changes").arg("--nocapture").env("T05A_CHILD_DATABASE",path.to_str().expect("database path UTF-8")).env("T05A_CHILD_OWNER",owner).env("T05A_CHILD_CLIENT",client).env("T05A_CHILD_SOURCE_ID",&source_id).env("T05A_CHILD_REQUEST_KEY",key).env("T05A_CHILD_MEMORY_JSON",expected_json).stdout(std::process::Stdio::piped()).stderr(std::process::Stdio::piped());
        let mut child = child.spawn().expect("spawn bounded child harness process");
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        loop {
            if child.try_wait().expect("check child process").is_some() {
                break;
            }
            if std::time::Instant::now() >= deadline {
                let _ = child.kill();
                let _ = child.wait();
                panic!("run-owned restart child exceeded finite30-second deadline");
            }
            std::thread::sleep(std::time::Duration::from_millis(10));
        }
        let child = child
            .wait_with_output()
            .expect("collect child assertion output");
        assert!(
            child.status.success(),
            "child process assertion failed: stdout={} stderr={}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        let reopened = Store::open(&path, "transfer-test-replica", 100)
            .expect("parent reopen after child exits");
        assert_eq!(
            transfer_fault_snapshot(&reopened, owner),
            before,
            "child-process replay changed no current row, ledger, event, or sequence"
        );
        assert_eq!(
            reopened
                .get_record(&auth, &source_id, "shared")
                .expect("read latest source")
                .expect("source exists")
                .content,
            "source changed later"
        );
        assert!(
            reopened
                .get_record(&auth, &historical.id, "archive")
                .expect("read current destination")
                .is_none(),
            "current destination remains deleted after historical replay"
        );
        assert_eq!(
            transfer_persistence_canonical_ledger(&reopened, owner),
            (
                before.records.clone(),
                before.ledger.clone(),
                before.sequence
            )
        );
    }

    #[derive(Debug, serde::Deserialize)]
    #[serde(rename_all = "kebab-case")]
    enum LegacyMutationOperationWire {
        Save,
        Update,
        Delete,
        Resolve,
    }

    #[derive(Debug, serde::Deserialize)]
    #[serde(tag = "type", content = "value", rename_all = "kebab-case")]
    enum LegacyMutationPayloadWire {
        Record(crate::domain::Memory),
        Tombstone(crate::domain::Tombstone),
    }

    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct LegacyIdempotencyEntryWire {
        client_id: String,
        client_request_id: String,
        request_fingerprint: String,
        result_json: String,
    }

    #[derive(Debug, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct LegacyMutationEventWire {
        event_id: String,
        origin_replica_id: String,
        origin_seq: i64,
        owner_id: String,
        client_id: String,
        memory_id: String,
        namespace: String,
        operation: LegacyMutationOperationWire,
        base_event_id: Option<String>,
        payload: LegacyMutationPayloadWire,
        created_at: String,
        idempotency: Option<LegacyIdempotencyEntryWire>,
    }

    fn transfer_replication_legacy_wire_event(
        store: &Store,
        owner: &str,
        event_id: &str,
    ) -> LegacyMutationEventWire {
        let snapshot = transfer_fault_snapshot(store, owner);
        let row = snapshot
            .events
            .iter()
            .find(|row| row.get(0).and_then(serde_json::Value::as_str) == Some(event_id))
            .expect("find persisted event in same-Store snapshot");
        let event_json = row
            .get(6)
            .and_then(serde_json::Value::as_str)
            .expect("snapshot carries the original event_json string");
        serde_json::from_str(event_json).expect("decode frozen legacy event shape")
    }

    fn transfer_replication_legacy_event_json(
        store: &Store,
        owner: &str,
        event_id: &str,
    ) -> serde_json::Value {
        let snapshot = transfer_fault_snapshot(store, owner);
        let row = snapshot
            .events
            .iter()
            .find(|row| row.get(0).and_then(serde_json::Value::as_str) == Some(event_id))
            .expect("find legacy event in same-Store snapshot");
        let event_json = row
            .get(6)
            .and_then(serde_json::Value::as_str)
            .expect("same-Store snapshot includes raw event_json");
        serde_json::from_str(event_json).expect("parse raw legacy event JSON")
    }

    fn transfer_replication_assert_legacy_event_fields(store: &Store, owner: &str, event_id: &str) {
        let value = transfer_replication_legacy_event_json(store, owner, event_id);
        let object = value.as_object().expect("legacy event is a JSON object");
        let mut keys = object.keys().map(String::as_str).collect::<Vec<_>>();
        keys.sort_unstable();
        assert_eq!(
            keys,
            vec![
                "base_event_id",
                "client_id",
                "created_at",
                "event_id",
                "idempotency",
                "memory_id",
                "namespace",
                "operation",
                "origin_replica_id",
                "origin_seq",
                "owner_id",
                "payload",
            ],
            "all established event fields stay on the legacy wire shape",
        );
    }

    fn transfer_replication_assert_conflict_branches(
        conflicts: &[serde_json::Value],
        memory_id: &str,
        update_event: &crate::domain::MutationEvent,
        delete_event: &crate::domain::MutationEvent,
    ) {
        let conflict = conflicts
            .iter()
            .find(|item| {
                item.get("memory_id").and_then(serde_json::Value::as_str) == Some(memory_id)
            })
            .expect("unresolved conflict is retained for the source memory");
        let branches = conflict
            .get("branches")
            .and_then(serde_json::Value::as_array)
            .expect("conflict exposes both actual event branches");
        let update = branches
            .iter()
            .find(|branch| {
                branch.get("event_id").and_then(serde_json::Value::as_str)
                    == Some(update_event.event_id.as_str())
            })
            .expect("conflict retains the offline Update event");
        let delete = branches
            .iter()
            .find(|branch| {
                branch.get("event_id").and_then(serde_json::Value::as_str)
                    == Some(delete_event.event_id.as_str())
            })
            .expect("conflict retains the cloud Delete event");
        assert_eq!(update["operation"], "update");
        assert_eq!(update["payload"]["type"], "record");
        assert_eq!(update["payload"]["value"]["content"], "offline local edit");
        assert_eq!(delete["operation"], "delete");
        assert_eq!(delete["payload"]["type"], "tombstone");
        assert_eq!(delete["payload"]["value"]["memory_id"], memory_id);
    }

    #[test]
    fn transfer_replication_legacy_event_shapes_and_ordinary_save_replay_remain_compatible() {
        let dir = tempfile::tempdir().expect("temporary transfer wire database");
        let path = dir.path().join("cloud.duckdb");
        let store =
            Store::open(&path, "transfer-wire-cloud", 100).expect("open independent cloud Store");
        let auth = catalog_store_auth(
            "transfer-wire-owner",
            "transfer-wire-client",
            &["shared", "archive"],
        );
        let source_input = record("wire compatibility source");
        let source_id = source_input.id.clone();
        let (source, inserted) = store
            .save_record(
                &auth,
                source_input.clone(),
                Some("ordinary-save-key"),
                "ordinary-save-fingerprint",
            )
            .expect("ordinary source Save");
        assert!(inserted);
        let update = store
            .update_record(
                &auth,
                &source_id,
                "shared",
                1,
                UpdatePatch {
                    content: Some("current source before MOVE".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("ordinary source Update before MOVE");
        assert_eq!(update.memory.revision, 2);

        let request = transfer_test_request(
            &auth,
            &source_id,
            "shared",
            "archive",
            2,
            crate::domain::TransferOperation::Move,
            "wire-move-key",
        );
        let moved = store.transfer(&auth, request).expect("ordinary-event MOVE");
        assert!(!moved.replayed);
        assert!(moved.source_deleted_at_commit);
        let events = store
            .events_after(0, 16)
            .expect("read actual local event sequence");
        assert_eq!(events.len(), 4);
        assert_eq!(
            events
                .iter()
                .map(|event| event.origin_seq)
                .collect::<Vec<_>>(),
            vec![1, 2, 3, 4]
        );
        let update_event = &events[1];
        let destination_save = &events[2];
        let source_delete = &events[3];
        assert_eq!(destination_save.origin_replica_id, "transfer-wire-cloud");
        assert_eq!(destination_save.owner_id, auth.owner_id);
        assert_eq!(destination_save.client_id, auth.client_id);
        assert_eq!(destination_save.memory_id, moved.memory.id);
        assert_eq!(destination_save.namespace, "archive");
        assert_eq!(destination_save.base_event_id, None);
        assert_eq!(source_delete.origin_replica_id, "transfer-wire-cloud");
        assert_eq!(source_delete.owner_id, auth.owner_id);
        assert_eq!(source_delete.client_id, auth.client_id);
        assert_eq!(source_delete.memory_id, source_id);
        assert_eq!(source_delete.namespace, "shared");
        assert_eq!(
            source_delete.base_event_id.as_deref(),
            Some(update_event.event_id.as_str())
        );

        assert!(matches!(
            serde_json::from_str::<LegacyMutationOperationWire>(r#""resolve""#)
                .expect("legacy resolve wire op"),
            LegacyMutationOperationWire::Resolve
        ));
        assert!(
            serde_json::from_str::<LegacyMutationOperationWire>(r#""transfer""#).is_err(),
            "no transfer wire operation exists"
        );
        transfer_replication_assert_legacy_event_fields(
            &store,
            &auth.owner_id,
            &destination_save.event_id,
        );
        let save_json = transfer_replication_legacy_event_json(
            &store,
            &auth.owner_id,
            &destination_save.event_id,
        );
        assert_eq!(save_json["operation"], "save");
        assert_eq!(save_json["payload"]["type"], "record");
        assert_eq!(
            save_json["payload"]["value"],
            serde_json::to_value(&moved.memory).expect("serialize expected destination Memory")
        );
        let save_wire = transfer_replication_legacy_wire_event(
            &store,
            &auth.owner_id,
            &destination_save.event_id,
        );
        assert_eq!(save_wire.event_id, destination_save.event_id);
        assert_eq!(save_wire.origin_replica_id, "transfer-wire-cloud");
        assert_eq!(save_wire.origin_seq, 3);
        assert_eq!(save_wire.owner_id, auth.owner_id);
        assert_eq!(save_wire.client_id, auth.client_id);
        assert_eq!(save_wire.memory_id, moved.memory.id);
        assert_eq!(save_wire.namespace, "archive");
        assert!(save_wire.created_at.len() > 10);
        assert!(matches!(
            save_wire.operation,
            LegacyMutationOperationWire::Save
        ));
        assert_eq!(save_wire.base_event_id, None);
        match save_wire.payload {
            LegacyMutationPayloadWire::Record(memory) => assert_eq!(memory, moved.memory),
            LegacyMutationPayloadWire::Tombstone(_) => {
                panic!("legacy Save payload must remain a Record")
            }
        }
        let save_idempotency = save_wire
            .idempotency
            .expect("destination Save carries the transfer ledger entry");
        assert_eq!(save_idempotency.client_id, auth.client_id);
        assert_eq!(save_idempotency.client_request_id, "wire-move-key");
        assert!(!save_idempotency.request_fingerprint.is_empty());
        let historical_memory: crate::domain::Memory =
            serde_json::from_str(&save_idempotency.result_json)
                .expect("ledger result_json is the original Memory, not TransferOutput");
        assert_eq!(historical_memory, moved.memory);

        transfer_replication_assert_legacy_event_fields(
            &store,
            &auth.owner_id,
            &source_delete.event_id,
        );
        let delete_json =
            transfer_replication_legacy_event_json(&store, &auth.owner_id, &source_delete.event_id);
        assert_eq!(delete_json["operation"], "delete");
        assert_eq!(delete_json["payload"]["type"], "tombstone");
        assert_eq!(delete_json["idempotency"], serde_json::Value::Null);
        let delete_wire =
            transfer_replication_legacy_wire_event(&store, &auth.owner_id, &source_delete.event_id);
        assert_eq!(delete_wire.event_id, source_delete.event_id);
        assert_eq!(delete_wire.origin_seq, 4);
        assert_eq!(delete_wire.memory_id, source_id);
        assert_eq!(delete_wire.namespace, "shared");
        assert!(matches!(
            delete_wire.operation,
            LegacyMutationOperationWire::Delete
        ));
        assert_eq!(
            delete_wire.base_event_id.as_deref(),
            Some(update_event.event_id.as_str())
        );
        match delete_wire.payload {
            LegacyMutationPayloadWire::Tombstone(tombstone) => {
                assert_eq!(tombstone.memory_id, source_id);
                assert_eq!(tombstone.namespace, "shared");
                assert_eq!(tombstone.revision, 3);
                assert_eq!(tombstone.version_event_id, source_delete.event_id);
                assert_eq!(tombstone.deleted_at, source_delete.created_at);
            }
            LegacyMutationPayloadWire::Record(_) => {
                panic!("legacy Delete payload must remain a Tombstone")
            }
        }

        let before_replay = transfer_fault_snapshot(&store, &auth.owner_id);
        let (save_replay, inserted_again) = store
            .save_record(
                &auth,
                source_input,
                Some("ordinary-save-key"),
                "ordinary-save-fingerprint",
            )
            .expect("ordinary Save ledger replay remains available after MOVE");
        assert!(!inserted_again);
        assert_eq!(save_replay, source);
        assert_eq!(
            transfer_fault_snapshot(&store, &auth.owner_id),
            before_replay
        );
    }

    #[test]
    fn transfer_replication_split_move_batches_keep_legacy_visibility_and_replay_read_only() {
        let dir = tempfile::tempdir().expect("temporary independent replica files");
        let cloud_path = dir.path().join("cloud.duckdb");
        let local_path = dir.path().join("local.duckdb");
        let cloud =
            Store::open(&cloud_path, "transfer-split-cloud", 100).expect("open cloud Store file");
        let local = Store::open(&local_path, "transfer-split-local", 100)
            .expect("open distinct local Store file");
        let auth = catalog_store_auth(
            "transfer-split-owner",
            "transfer-split-client",
            &["shared", "archive"],
        );
        let source = record("split-batch move source");
        let source_id = source.id.clone();
        let (source, _) = cloud
            .save_record(&auth, source, None, "source-save")
            .expect("save source on cloud");
        let initial = cloud
            .pending_events("transfer-split-local", 16)
            .expect("cloud source event for local peer");
        assert_eq!(initial.len(), 1);
        assert_eq!(initial[0].origin_seq, 1);
        let initial_cursor = local
            .apply_remote_events(initial[0].origin_replica_id.as_str(), &initial)
            .expect("replicate initial source");
        assert_eq!(initial_cursor, 1);
        assert_eq!(
            local
                .inbound_cursor("transfer-split-cloud")
                .expect("initial inbound cursor"),
            1
        );
        cloud
            .acknowledge_outbound("transfer-split-local", initial_cursor)
            .expect("acknowledge source delivery");
        assert_eq!(
            local
                .get_record(&auth, &source_id, "shared")
                .expect("local source lookup")
                .as_ref(),
            Some(&source)
        );

        let request = transfer_test_request(
            &auth,
            &source_id,
            "shared",
            "archive",
            1,
            crate::domain::TransferOperation::Move,
            "split-move-key",
        );
        let moved = cloud
            .transfer(&auth, request.clone())
            .expect("cloud MOVE commits its ordinary Save/Delete events");
        let events = cloud
            .pending_events("transfer-split-local", 16)
            .expect("MOVE events after acknowledged source");
        assert_eq!(events.len(), 2);
        assert_eq!(
            events
                .iter()
                .map(|event| event.origin_seq)
                .collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert_eq!(events[0].memory_id, moved.memory.id);
        assert_eq!(events[1].memory_id, source_id);

        // Replication deliberately exposes a Save-only interval; there is no distributed atomic visibility.
        let save_cursor = local
            .apply_remote_events(events[0].origin_replica_id.as_str(), &events[..1])
            .expect("apply destination Save batch only");
        assert_eq!(save_cursor, 2);
        assert_eq!(
            local
                .inbound_cursor("transfer-split-cloud")
                .expect("cursor after Save batch"),
            2
        );
        cloud
            .acknowledge_outbound("transfer-split-local", save_cursor)
            .expect("acknowledge Save batch");
        assert!(
            local
                .get_record(&auth, &moved.memory.id, "archive")
                .expect("destination after Save batch")
                .is_some()
        );
        assert!(
            local
                .get_record(&auth, &source_id, "shared")
                .expect("source remains live before Delete batch")
                .is_some()
        );

        let delete_cursor = local
            .apply_remote_events(events[1].origin_replica_id.as_str(), &events[1..])
            .expect("apply source Delete batch separately");
        assert_eq!(delete_cursor, 3);
        assert_eq!(
            local
                .inbound_cursor("transfer-split-cloud")
                .expect("cursor after Delete batch"),
            3
        );
        cloud
            .acknowledge_outbound("transfer-split-local", delete_cursor)
            .expect("acknowledge Delete batch");
        assert!(
            local
                .get_record(&auth, &moved.memory.id, "archive")
                .expect("destination after full Move")
                .is_some()
        );
        assert!(
            local
                .get_record(&auth, &source_id, "shared")
                .expect("moved source is now tombstoned")
                .is_none()
        );

        let before_duplicate = transfer_fault_snapshot(&local, &auth.owner_id);
        assert_eq!(
            local
                .apply_remote_events(events[0].origin_replica_id.as_str(), &events[..1])
                .expect("duplicate earlier Save is harmless"),
            3
        );
        assert_eq!(
            local
                .inbound_cursor("transfer-split-cloud")
                .expect("duplicate delivery leaves cursor"),
            3
        );
        assert_eq!(
            transfer_fault_snapshot(&local, &auth.owner_id),
            before_duplicate
        );
        assert_eq!(
            transfer_fault_snapshot(&cloud, &auth.owner_id).ledger,
            transfer_fault_snapshot(&local, &auth.owner_id).ledger,
            "the imported transfer Save keeps the compatible Memory ledger result",
        );

        let ordinary = record("ordinary delete still replicates beside MOVE");
        let (ordinary, _) = cloud
            .save_record(&auth, ordinary, None, "ordinary-save")
            .expect("ordinary Save after transfer");
        cloud
            .delete_record(&auth, &ordinary.id, "shared", ordinary.revision)
            .expect("ordinary Delete after transfer");
        let ordinary_events = cloud
            .pending_events("transfer-split-local", 16)
            .expect("ordinary Save/Delete batch");
        assert_eq!(
            ordinary_events
                .iter()
                .map(|event| event.origin_seq)
                .collect::<Vec<_>>(),
            vec![4, 5]
        );
        assert!(matches!(
            &ordinary_events[0].operation,
            crate::domain::MutationOperation::Save
        ));
        assert!(matches!(
            &ordinary_events[1].operation,
            crate::domain::MutationOperation::Delete
        ));
        let ordinary_cursor = local
            .apply_remote_events(
                ordinary_events[0].origin_replica_id.as_str(),
                &ordinary_events,
            )
            .expect("apply ordinary Save/Delete events");
        assert_eq!(ordinary_cursor, 5);
        assert_eq!(
            local
                .inbound_cursor("transfer-split-cloud")
                .expect("ordinary batch cursor"),
            5
        );
        cloud
            .acknowledge_outbound("transfer-split-local", ordinary_cursor)
            .expect("acknowledge ordinary batch");
        assert!(
            local
                .get_record(&auth, &ordinary.id, "shared")
                .expect("ordinary deletion replicated")
                .is_none()
        );

        let before_replay = transfer_fault_snapshot(&local, &auth.owner_id);
        let replay = local
            .transfer(&auth, request)
            .expect("replicated transfer ledger replays on independent local Store");
        assert!(replay.replayed);
        assert!(replay.source_deleted_at_commit);
        assert_eq!(replay.memory, moved.memory);
        assert_eq!(
            transfer_fault_snapshot(&local, &auth.owner_id),
            before_replay
        );
        assert_eq!(
            local
                .inbound_cursor("transfer-split-cloud")
                .expect("replay does not change replication cursor"),
            5
        );
    }

    #[test]
    fn transfer_replication_offline_update_conflicts_with_cloud_move_without_resolution() {
        let dir = tempfile::tempdir().expect("temporary conflict replica files");
        let cloud_path = dir.path().join("cloud.duckdb");
        let local_path = dir.path().join("local.duckdb");
        let cloud = Store::open(&cloud_path, "transfer-conflict-cloud", 100)
            .expect("open cloud Store file");
        let local = Store::open(&local_path, "transfer-conflict-local", 100)
            .expect("open independent local Store file");
        let auth = catalog_store_auth(
            "transfer-conflict-owner",
            "transfer-conflict-client",
            &["shared", "archive"],
        );
        let source = record("shared baseline before offline edit");
        let source_id = source.id.clone();
        cloud
            .save_record(&auth, source, None, "conflict-baseline-save")
            .expect("save baseline on cloud");
        let baseline = cloud
            .pending_events("transfer-conflict-local", 8)
            .expect("baseline event");
        assert_eq!(
            local
                .apply_remote_events(baseline[0].origin_replica_id.as_str(), &baseline)
                .expect("replicate baseline"),
            1
        );
        cloud
            .acknowledge_outbound("transfer-conflict-local", 1)
            .expect("acknowledge baseline");

        let local_update = local
            .update_record(
                &auth,
                &source_id,
                "shared",
                1,
                UpdatePatch {
                    content: Some("offline local edit".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("local offline Update from baseline");
        let offline_events = local
            .pending_events("transfer-conflict-cloud", 8)
            .expect("local offline Update event");
        assert_eq!(offline_events.len(), 1);
        assert!(matches!(
            &offline_events[0].operation,
            crate::domain::MutationOperation::Update
        ));
        assert_eq!(offline_events[0].origin_seq, 1);

        let request = transfer_test_request(
            &auth,
            &source_id,
            "shared",
            "archive",
            1,
            crate::domain::TransferOperation::Move,
            "conflicting-cloud-move-key",
        );
        let moved = cloud
            .transfer(&auth, request.clone())
            .expect("cloud moves its uncontested baseline");
        let cloud_move_events = cloud
            .pending_events("transfer-conflict-local", 8)
            .expect("cloud Save/Delete transfer events");
        assert_eq!(cloud_move_events.len(), 2);
        assert_eq!(cloud_move_events[0].origin_seq, 2);
        assert_eq!(cloud_move_events[1].origin_seq, 3);

        assert_eq!(
            cloud
                .apply_remote_events(
                    offline_events[0].origin_replica_id.as_str(),
                    &offline_events
                )
                .expect("cloud retains concurrent offline Update"),
            1
        );
        local
            .acknowledge_outbound("transfer-conflict-cloud", 1)
            .expect("acknowledge offline event");
        assert_eq!(
            cloud
                .inbound_cursor("transfer-conflict-local")
                .expect("cloud inbound local cursor"),
            1
        );
        // The cloud's canonical source can remain tombstoned; the unresolved branches, not a guessed live row, are the assertion.
        let cloud_conflicts = cloud
            .list_conflicts()
            .expect("cloud unresolved source conflict");
        transfer_replication_assert_conflict_branches(
            &cloud_conflicts,
            &source_id,
            &offline_events[0],
            &cloud_move_events[1],
        );

        let save_cursor = local
            .apply_remote_events(
                cloud_move_events[0].origin_replica_id.as_str(),
                &cloud_move_events[..1],
            )
            .expect("deliver cloud destination Save separately");
        assert_eq!(save_cursor, 2);
        cloud
            .acknowledge_outbound("transfer-conflict-local", save_cursor)
            .expect("acknowledge cloud Save");
        assert!(
            local
                .get_record(&auth, &moved.memory.id, "archive")
                .expect("destination arrives before source Delete")
                .is_some()
        );
        assert!(
            local
                .get_record(&auth, &source_id, "shared")
                .expect("offline source remains visible during split delivery")
                .is_some()
        );
        let delete_cursor = local
            .apply_remote_events(
                cloud_move_events[1].origin_replica_id.as_str(),
                &cloud_move_events[1..],
            )
            .expect("deliver source Delete as second batch");
        assert_eq!(delete_cursor, 3);
        cloud
            .acknowledge_outbound("transfer-conflict-local", delete_cursor)
            .expect("acknowledge cloud Delete");
        assert_eq!(
            local
                .inbound_cursor("transfer-conflict-cloud")
                .expect("local cloud cursor"),
            3
        );
        let local_conflicts = local
            .list_conflicts()
            .expect("local unresolved source conflict");
        transfer_replication_assert_conflict_branches(
            &local_conflicts,
            &source_id,
            &offline_events[0],
            &cloud_move_events[1],
        );

        let before_replay = transfer_fault_snapshot(&local, &auth.owner_id);
        let replay = local
            .transfer(&auth, request)
            .expect("ledger-first historical replay despite unresolved source conflict");
        assert!(replay.replayed);
        assert!(replay.source_deleted_at_commit);
        assert_eq!(replay.memory, moved.memory);
        assert_eq!(
            transfer_fault_snapshot(&local, &auth.owner_id),
            before_replay
        );
        assert_eq!(
            local
                .list_conflicts()
                .expect("replay leaves conflict unresolved"),
            local_conflicts
        );

        assert_eq!(local_update.memory.revision, 2);
        assert!(cloud_conflicts[0]["last_uncontested"].is_null());
        assert_eq!(
            local_conflicts[0]["last_uncontested"]["content"],
            "offline local edit"
        );
        let new_request = transfer_test_request(
            &auth,
            &source_id,
            "shared",
            "archive",
            local_update.memory.revision,
            crate::domain::TransferOperation::Copy,
            "new-key-on-conflicted-source",
        );
        let before_rejected_transfer = transfer_fault_snapshot(&local, &auth.owner_id);
        let conflicts_before_rejection = local
            .list_conflicts()
            .expect("conflict before new transfer");
        assert!(
            matches!(
                local.transfer(&auth, new_request),
                Err(AppError::ReplicationConflict)
            ),
            "new transfer on eligible conflicted local source must return ReplicationConflict"
        );
        assert_eq!(
            transfer_fault_snapshot(&local, &auth.owner_id),
            before_rejected_transfer
        );
        assert_eq!(
            local
                .list_conflicts()
                .expect("conflict remains after refused transfer"),
            conflicts_before_rejection
        );
        assert_eq!(
            local
                .inbound_cursor("transfer-conflict-cloud")
                .expect("rejection does not change inbound cursor"),
            3
        );
    }

    #[test]
    fn transfer_replication_later_destination_edit_and_delete_preserve_historical_receipt() {
        let dir = tempfile::tempdir().expect("temporary historical receipt replica files");
        let cloud_path = dir.path().join("cloud.duckdb");
        let local_path = dir.path().join("local.duckdb");
        let cloud =
            Store::open(&cloud_path, "transfer-history-cloud", 100).expect("open cloud Store file");
        let local = Store::open(&local_path, "transfer-history-local", 100)
            .expect("open independent local Store file");
        let auth = catalog_store_auth(
            "transfer-history-owner",
            "transfer-history-client",
            &["shared", "archive"],
        );
        let source = record("historical receipt source");
        let source_id = source.id.clone();
        cloud
            .save_record(&auth, source, None, "history-source-save")
            .expect("save source on cloud");
        let baseline = cloud
            .pending_events("transfer-history-local", 8)
            .expect("source baseline event");
        assert_eq!(
            local
                .apply_remote_events(baseline[0].origin_replica_id.as_str(), &baseline)
                .expect("replicate source baseline"),
            1
        );
        cloud
            .acknowledge_outbound("transfer-history-local", 1)
            .expect("acknowledge source baseline");

        let request = transfer_test_request(
            &auth,
            &source_id,
            "shared",
            "archive",
            1,
            crate::domain::TransferOperation::Move,
            "historical-transfer-key",
        );
        let original = cloud
            .transfer(&auth, request.clone())
            .expect("commit cloud MOVE");
        let move_events = cloud
            .pending_events("transfer-history-local", 8)
            .expect("transfer events for local");
        assert_eq!(
            move_events
                .iter()
                .map(|event| event.origin_seq)
                .collect::<Vec<_>>(),
            vec![2, 3]
        );
        assert_eq!(
            local
                .apply_remote_events(move_events[0].origin_replica_id.as_str(), &move_events)
                .expect("replicate complete MOVE batch"),
            3
        );
        cloud
            .acknowledge_outbound("transfer-history-local", 3)
            .expect("acknowledge transfer batch");

        let edited = cloud
            .update_record(
                &auth,
                &original.memory.id,
                "archive",
                1,
                UpdatePatch {
                    content: Some("later remote destination edit".into()),
                    title: None,
                    kind: None,
                    tags: None,
                    confidence: None,
                    importance: None,
                    expires_at: None,
                },
            )
            .expect("later ordinary destination Update");
        assert_eq!(edited.memory.revision, 2);
        let update_events = cloud
            .pending_events("transfer-history-local", 8)
            .expect("later destination Update event");
        assert_eq!(update_events.len(), 1);
        assert_eq!(update_events[0].origin_seq, 4);
        assert!(matches!(
            &update_events[0].operation,
            crate::domain::MutationOperation::Update
        ));
        assert_eq!(
            local
                .apply_remote_events(update_events[0].origin_replica_id.as_str(), &update_events)
                .expect("replicate destination Update"),
            4
        );
        cloud
            .acknowledge_outbound("transfer-history-local", 4)
            .expect("acknowledge destination Update");
        assert_eq!(
            local
                .get_record(&auth, &original.memory.id, "archive")
                .expect("read edited current destination")
                .expect("destination still live")
                .content,
            "later remote destination edit"
        );

        cloud
            .delete_record(
                &auth,
                &original.memory.id,
                "archive",
                edited.memory.revision,
            )
            .expect("later ordinary destination Delete");
        let delete_events = cloud
            .pending_events("transfer-history-local", 8)
            .expect("later destination Delete event");
        assert_eq!(delete_events.len(), 1);
        assert_eq!(delete_events[0].origin_seq, 5);
        assert!(matches!(
            &delete_events[0].operation,
            crate::domain::MutationOperation::Delete
        ));
        assert_eq!(
            local
                .apply_remote_events(delete_events[0].origin_replica_id.as_str(), &delete_events)
                .expect("replicate destination Delete"),
            5
        );
        cloud
            .acknowledge_outbound("transfer-history-local", 5)
            .expect("acknowledge destination Delete");
        assert!(
            cloud
                .get_record(&auth, &source_id, "shared")
                .expect("cloud source state")
                .is_none()
        );
        assert!(
            local
                .get_record(&auth, &source_id, "shared")
                .expect("replica source state")
                .is_none()
        );
        assert!(
            cloud
                .get_record(&auth, &original.memory.id, "archive")
                .expect("cloud destination state")
                .is_none()
        );
        assert!(
            local
                .get_record(&auth, &original.memory.id, "archive")
                .expect("replica destination state")
                .is_none()
        );

        let update_wire = transfer_replication_legacy_wire_event(
            &cloud,
            &auth.owner_id,
            &update_events[0].event_id,
        );
        assert!(matches!(
            update_wire.operation,
            LegacyMutationOperationWire::Update
        ));
        match update_wire.payload {
            LegacyMutationPayloadWire::Record(memory) => {
                assert_eq!(memory.content, "later remote destination edit")
            }
            LegacyMutationPayloadWire::Tombstone(_) => {
                panic!("legacy Update payload must remain a Record")
            }
        }
        let delete_wire = transfer_replication_legacy_wire_event(
            &cloud,
            &auth.owner_id,
            &delete_events[0].event_id,
        );
        assert!(matches!(
            delete_wire.operation,
            LegacyMutationOperationWire::Delete
        ));
        assert_eq!(
            delete_wire.base_event_id.as_deref(),
            Some(update_events[0].event_id.as_str())
        );
        match delete_wire.payload {
            LegacyMutationPayloadWire::Tombstone(tombstone) => {
                assert_eq!(tombstone.memory_id, original.memory.id);
                assert_eq!(tombstone.namespace, "archive");
                assert_eq!(tombstone.revision, 3);
                assert_eq!(tombstone.version_event_id, delete_events[0].event_id);
            }
            LegacyMutationPayloadWire::Record(_) => {
                panic!("legacy Delete payload must remain a Tombstone")
            }
        }

        let cloud_before_replay = transfer_fault_snapshot(&cloud, &auth.owner_id);
        let local_before_replay = transfer_fault_snapshot(&local, &auth.owner_id);
        assert_eq!(cloud_before_replay.records, local_before_replay.records);
        assert_eq!(cloud_before_replay.ledger, local_before_replay.ledger);
        assert_eq!(cloud_before_replay.events, local_before_replay.events);
        let cloud_replay = cloud
            .transfer(&auth, request.clone())
            .expect("cloud replays historical receipt after later destination Delete");
        let local_replay = local
            .transfer(&auth, request)
            .expect("replica replays same historical receipt after later destination Delete");
        for replay in [&cloud_replay, &local_replay] {
            assert!(replay.replayed);
            assert!(replay.source_deleted_at_commit);
            assert_eq!(replay.memory, original.memory);
            assert_eq!(replay.memory.content, "historical receipt source");
        }
        assert_eq!(
            transfer_fault_snapshot(&cloud, &auth.owner_id),
            cloud_before_replay,
            "cloud replay neither resurrects destination nor changes ledger/events/sequence"
        );
        assert_eq!(
            transfer_fault_snapshot(&local, &auth.owner_id),
            local_before_replay,
            "replica replay is also read-only"
        );
        assert!(
            cloud
                .get_record(&auth, &original.memory.id, "archive")
                .expect("cloud current destination remains deleted")
                .is_none()
        );
        assert!(
            local
                .get_record(&auth, &original.memory.id, "archive")
                .expect("replica current destination remains deleted")
                .is_none()
        );
    }
}
