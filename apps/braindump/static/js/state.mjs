const SEARCH_MODES = new Set(["lexical", "semantic", "hybrid"]);
const TRANSFER_MODES = new Set(["duplicate", "copy", "move"]);

function clone(value) {
  if (value == null) return value;
  if (typeof structuredClone === "function") return structuredClone(value);
  return JSON.parse(JSON.stringify(value));
}

function defaultRequestId() {
  if (globalThis.crypto?.randomUUID) return globalThis.crypto.randomUUID();
  throw new Error("A secure request ID generator is unavailable.");
}

function namespaceIsAuthorized(state, namespace) {
  return typeof namespace === "string" && state.authorizedNamespaces.some((item) => item.name === namespace);
}

function resetList(state) {
  state.listGeneration += 1;
  state.statusMessage = "";
  state.cursor = null;
  state.cursorStack = [];
  state.nextCursor = null;
  state.totalCount = 0;
  state.listItems = [];
  state.listError = null;
  state.pagination = { hasNext: false, hasPrevious: false };
  const query = state.searchQuery.trim();
  state.searchFeedback = query
    ? {
        mode: "search", requestedMode: state.searchMode, actualMode: null, degradedReason: null,
        isDegraded: false, label: `${state.searchMode} search`, message: `${state.searchMode} search`, error: null,
      }
    : {
        mode: "catalog", requestedMode: state.searchMode, actualMode: "catalog", degradedReason: null,
        isDegraded: false, label: "Catalog browse", message: "Catalog browse", error: null,
      };
}

function clearSelection(state) {
  state.detailGeneration += 1;
  state.selectedMemoryId = null;
  state.loadedMemory = null;
  state.draft = null;
  state.fieldErrors = {};
  state.conflictState = null;
  state.updateUncertainty = null;
}

function effectiveText(value, cleared) {
  if (cleared) return null;
  if (typeof value !== "string" || value.trim() === "") return undefined;
  return value;
}

export function normalizeTags(tags) {
  if (!Array.isArray(tags)) return [];
  const seen = new Set();
  const result = [];
  for (const tag of tags) {
    if (typeof tag !== "string") continue;
    const normalized = tag.trim();
    if (normalized && !seen.has(normalized)) {
      seen.add(normalized);
      result.push(normalized);
    }
  }
  return result;
}

function draftFromMemory(memory) {
  return {
    content: memory.content ?? "",
    title: memory.title ?? "",
    titleCleared: false,
    kind: memory.kind ?? "fact",
    tags: normalizeTags(memory.tags),
    confidence: memory.confidence ?? 1,
    importance: memory.importance ?? 0,
    expires_at: memory.expires_at ?? "",
    expiresAtCleared: false,
  };
}

function emptyReplication() {
  return { open: false, loading: false, log: null, error: null, generation: 0 };
}

export function createInitialState({ idGenerator = defaultRequestId } = {}) {
  return {
    csrfToken: null,
    authenticated: false,
    authorizedNamespaces: [],
    activeNamespace: null,
    filters: { kinds: [], tags: [], includeExpired: false },
    searchQuery: "",
    searchMode: "hybrid",
    listGeneration: 0,
    detailGeneration: 0,
    cursor: null,
    cursorStack: [],
    nextCursor: null,
    totalCount: 0,
    pagination: { hasNext: false, hasPrevious: false },
    listItems: [],
    listError: null,
    searchFeedback: {
      mode: "catalog",
      requestedMode: "hybrid",
      actualMode: "catalog",
      degradedReason: null,
      isDegraded: false,
      label: "Catalog browse",
      message: "Catalog browse",
      error: null,
    },
    selectedMemoryId: null,
    loadedMemory: null,
    draft: null,
    fieldErrors: {},
    conflictState: null,
    updateUncertainty: null,
    pendingTransition: null,
    transferDialog: null,
    lastSavedRevision: null,
    lastTransfer: null,
    replication: emptyReplication(),
    statusMessage: "",
    idGenerator,
  };
}

export function setAuthorizedNamespaces(state, response) {
  const rows = Array.isArray(response?.namespaces) ? response.namespaces : [];
  state.authorizedNamespaces = rows
    .filter((row) => row && typeof row.name === "string" && row.name.length > 0)
    .map((row) => ({
      name: row.name,
      active_count: Number.isFinite(Number(row.active_count)) ? Number(row.active_count) : 0,
      conflict_count: Number.isFinite(Number(row.conflict_count)) ? Number(row.conflict_count) : 0,
    }));
  if (state.activeNamespace && !namespaceIsAuthorized(state, state.activeNamespace)) {
    state.activeNamespace = null;
    state.transferDialog = null;
    clearSelection(state);
    resetList(state);
  }
  return state.authorizedNamespaces;
}

export function setSearchQuery(state, query) {
  const next = String(query ?? "");
  if (next === state.searchQuery) return false;
  state.searchQuery = next;
  resetList(state);
  return true;
}

export function setSearchMode(state, mode) {
  if (!SEARCH_MODES.has(mode) || mode === state.searchMode) return false;
  state.searchMode = mode;
  resetList(state);
  return true;
}

export function setFilters(state, patch) {
  const next = {
    kinds: Array.isArray(patch?.kinds) ? [...new Set(patch.kinds.filter((item) => typeof item === "string"))] : state.filters.kinds,
    tags: Array.isArray(patch?.tags) ? normalizeTags(patch.tags) : state.filters.tags,
    includeExpired: typeof patch?.includeExpired === "boolean" ? patch.includeExpired : state.filters.includeExpired,
  };
  if (JSON.stringify(next) === JSON.stringify(state.filters)) return false;
  state.filters = next;
  resetList(state);
  return true;
}

function setActiveNamespaceNow(state, namespace) {
  if (!namespaceIsAuthorized(state, namespace)) return false;
  if (state.activeNamespace === namespace) return true;
  state.activeNamespace = namespace;
  state.transferDialog = null;
  clearSelection(state);
  resetList(state);
  state.statusMessage = "";
  return true;
}

function makePendingTransition(transition) {
  const pending = { type: transition.type };
  if (transition.targetNamespace !== undefined) pending.targetNamespace = transition.targetNamespace;
  if (transition.targetMemoryId !== undefined) pending.targetMemoryId = transition.targetMemoryId;
  if (transition.transferMode !== undefined) pending.transferMode = transition.transferMode;
  return pending;
}

async function executeTransition(state, transition, fetchImpl) {
  if (transition.type === "switch_namespace") {
    if (!setActiveNamespaceNow(state, transition.targetNamespace)) return { ok: false, error: "That namespace is not authorized." };
    return { ok: true };
  }
  if (transition.type === "select_memory") {
    if (!namespaceIsAuthorized(state, transition.targetNamespace) || transition.targetNamespace !== state.activeNamespace) {
      return { ok: false, error: "That memory is outside the active authorized namespace." };
    }
    const exists = state.listItems.some((item) => item.id === transition.targetMemoryId && (!item.namespace || item.namespace === transition.targetNamespace));
    if (!exists) return { ok: false, error: "That memory is not in the current authorized list." };
    state.transferDialog = null;
    return loadMemory(state, transition.targetNamespace, transition.targetMemoryId, fetchImpl);
  }
  if (transition.type === "open_transfer") {
    return openTransferDialog(state, transition.transferMode);
  }
  return { ok: false, error: "Unknown pending transition." };
}

async function requestTransition(state, transition, fetchImpl) {
  if (isDirty(state)) {
    state.pendingTransition = makePendingTransition(transition);
    return { ok: false, guarded: true };
  }
  state.pendingTransition = null;
  return executeTransition(state, transition, fetchImpl);
}

export function requestNamespaceSwitch(state, namespace, fetchImpl = globalThis.fetch) {
  if (state.transferDialog?.uncertainTimeout) return Promise.resolve({ ok: false, error: "Retry the uncertain transfer with its original request ID before switching namespaces." });
  if (!namespaceIsAuthorized(state, namespace)) return Promise.resolve({ ok: false, error: "That namespace is not authorized." });
  if (namespace === state.activeNamespace) return Promise.resolve({ ok: true, unchanged: true });
  return requestTransition(state, { type: "switch_namespace", targetNamespace: namespace }, fetchImpl);
}

export function requestMemorySelection(state, memoryId, fetchImpl = globalThis.fetch) {
  if (state.transferDialog?.uncertainTimeout) return Promise.resolve({ ok: false, error: "Retry the uncertain transfer with its original request ID before changing the selected memory." });
  if (!state.activeNamespace || !namespaceIsAuthorized(state, state.activeNamespace)) {
    return Promise.resolve({ ok: false, error: "Choose an authorized namespace first." });
  }
  if (!state.listItems.some((item) => item.id === memoryId && (!item.namespace || item.namespace === state.activeNamespace))) {
    return Promise.resolve({ ok: false, error: "That memory is not in the current authorized list." });
  }
  if (memoryId === state.selectedMemoryId) return Promise.resolve({ ok: true, unchanged: true });
  return requestTransition(state, { type: "select_memory", targetNamespace: state.activeNamespace, targetMemoryId: memoryId }, fetchImpl);
}

export async function resolveDirtyTransition(state, choice, fetchImpl = globalThis.fetch) {
  const pending = state.pendingTransition;
  if (!pending) return { ok: false, error: "There is no pending transition." };
  if (choice === "cancel") {
    state.pendingTransition = null;
    return { ok: true, cancelled: true };
  }
  if (choice === "discard") {
    state.draft = state.loadedMemory ? draftFromMemory(state.loadedMemory) : null;
    state.fieldErrors = {};
    state.conflictState = null;
    state.updateUncertainty = null;
    state.statusMessage = "";
    state.pendingTransition = null;
    return executeTransition(state, pending, fetchImpl);
  }
  if (choice === "save") {
    const saved = await saveMemory(state, fetchImpl);
    if (!saved.ok) {
      state.pendingTransition = null;
      return { ...saved, transitionAborted: true };
    }
    state.pendingTransition = null;
    return executeTransition(state, pending, fetchImpl);
  }
  return { ok: false, error: "Choose Save, Discard, or Cancel." };
}

function requestError(message, response, payload) {
  const envelope = payload?.error ?? payload ?? {};
  const error = new Error(typeof envelope.message === "string" ? envelope.message : message);
  error.status = response?.status ?? null;
  error.code = typeof envelope.code === "string" ? envelope.code : null;
  error.field = typeof envelope.field === "string" ? envelope.field : null;
  error.details = envelope.details && typeof envelope.details === "object" ? envelope.details : null;
  return error;
}

export async function apiRequest(path, { method = "GET", body, csrfToken, fetchImpl = globalThis.fetch } = {}) {
  if (typeof fetchImpl !== "function") throw new Error("The browser request function is unavailable.");
  const headers = { Accept: "application/json" };
  const init = { method, credentials: "same-origin", headers };
  if (body !== undefined) {
    headers["Content-Type"] = "application/json";
    init.body = JSON.stringify(body);
  }
  if (csrfToken && method !== "GET") headers["X-CSRF-Token"] = csrfToken;
  let response;
  try {
    response = await fetchImpl(path, init);
  } catch (cause) {
    const error = new Error("The request did not reach the server.");
    error.code = "transport_error";
    error.cause = cause;
    throw error;
  }
  let payload = null;
  if (response.status !== 204) {
    try {
      payload = await response.json();
    } catch {
      payload = null;
    }
  }
  if (!response.ok) throw requestError("The server could not complete the request.", response, payload);
  return payload;
}

export async function refreshAuthorizedNamespaces(state, fetchImpl = globalThis.fetch) {
  const response = await apiRequest("/braindump/api/namespaces", { csrfToken: state.csrfToken, fetchImpl });
  setAuthorizedNamespaces(state, response);
  return state.authorizedNamespaces;
}

export async function restoreSession(state, fetchImpl = globalThis.fetch) {
  try {
    const session = await apiRequest("/braindump/api/session", { fetchImpl });
    state.authenticated = session?.authenticated !== false;
    state.csrfToken = session?.csrf_token ?? session?.csrfToken ?? null;
    if (state.authenticated) await refreshAuthorizedNamespaces(state, fetchImpl);
    return { ok: true, authenticated: state.authenticated };
  } catch (error) {
    state.authenticated = false;
    state.csrfToken = null;
    return { ok: false, authenticated: false, error };
  }
}

export async function login(state, secret, fetchImpl = globalThis.fetch) {
  try {
    const session = await apiRequest("/braindump/api/login", { method: "POST", body: { secret }, fetchImpl });
    state.authenticated = true;
    state.csrfToken = session?.csrf_token ?? session?.csrfToken ?? null;
    await refreshAuthorizedNamespaces(state, fetchImpl);
    return { ok: true };
  } catch (error) {
    state.authenticated = false;
    state.csrfToken = null;
    return { ok: false, error };
  }
}

export async function logout(state, fetchImpl = globalThis.fetch) {
  try {
    await apiRequest("/braindump/api/logout", { method: "POST", body: {}, csrfToken: state.csrfToken, fetchImpl });
  } finally {
    state.authenticated = false;
    state.csrfToken = null;
    state.authorizedNamespaces = [];
    state.activeNamespace = null;
    state.filters = { kinds: [], tags: [], includeExpired: false };
    state.searchQuery = "";
    state.searchMode = "hybrid";
    state.pendingTransition = null;
    state.transferDialog = null;
    state.replication = { ...emptyReplication(), generation: (state.replication?.generation ?? 0) + 1 };
    clearSelection(state);
    resetList(state);
  }
}

const count = (value) => (Number.isFinite(Number(value)) && Number(value) > 0 ? Math.floor(Number(value)) : 0);
const text = (value) => (typeof value === "string" && value.length > 0 ? value : null);

function normalizeReplicationLog(response) {
  const runs = Array.isArray(response?.runs) ? response.runs : [];
  return {
    replicaId: text(response?.replica_id),
    peerReplicaId: text(response?.peer_replica_id),
    lastSuccessfulSyncAt: text(response?.last_successful_sync_at),
    sentLast24h: count(response?.sent_last_24h),
    receivedLast24h: count(response?.received_last_24h),
    unresolvedConflicts: count(response?.unresolved_conflicts),
    runs: runs.filter((run) => run && typeof run === "object").map((run) => ({
      startedAt: text(run.started_at),
      finishedAt: text(run.finished_at),
      peerReplicaId: text(run.peer_replica_id),
      outcome: run.outcome === "failed" ? "failed" : "completed",
      sent: count(run.sent_count),
      received: count(run.received_count),
      conflicts: count(run.conflict_count),
      errorKind: text(run.error_kind),
      repeatCount: Math.max(1, count(run.repeat_count)),
    })),
  };
}

/** Read the replication log. It holds counts and replica IDs only, never memory content. */
export async function loadReplicationLog(state, fetchImpl = globalThis.fetch) {
  const generation = ++state.replication.generation;
  state.replication.loading = true;
  try {
    const response = await apiRequest("/braindump/api/replication", { fetchImpl });
    if (generation !== state.replication.generation) return { ok: false, stale: true };
    state.replication.log = normalizeReplicationLog(response);
    state.replication.error = null;
    state.replication.loading = false;
    return { ok: true, stale: false };
  } catch (error) {
    if (generation !== state.replication.generation) return { ok: false, stale: true, error };
    state.replication.error = error;
    state.replication.loading = false;
    return { ok: false, stale: false, error };
  }
}

export function formatRelativeTime(iso, now = Date.now()) {
  const at = Date.parse(iso ?? "");
  if (!Number.isFinite(at)) return null;
  const seconds = Math.max(0, Math.round((now - at) / 1000));
  if (seconds < 45) return "just now";
  const minutes = Math.round(seconds / 60);
  if (minutes < 60) return `${minutes} min ago`;
  const hours = Math.round(minutes / 60);
  if (hours < 24) return `${hours} h ago`;
  const days = Math.round(hours / 24);
  return `${days} ${days === 1 ? "day" : "days"} ago`;
}

const REPLICATION_FAILURES = {
  peer_unreachable: "the other replica could not be reached",
  peer_timeout: "the other replica did not answer in time",
  peer_rejected: "the other replica refused the exchange",
  peer_invalid_response: "the other replica sent an unreadable answer",
  local_rejected: "this replica could not apply the answer",
};
/** The worker exchanges every few seconds, so a longer silence means replication has stopped. */
const REPLICATION_STALE_MS = 5 * 60 * 1000;
const plural = (n, word) => `${n} ${word}${n === 1 ? "" : "s"}`;

/** Pure view model for the replication button and log window. Times stay ISO for the renderer. */
export function describeReplication(replication, now = Date.now()) {
  const log = replication?.log ?? null;
  if (!log) {
    const failed = Boolean(replication?.error);
    return {
      available: false,
      buttonLabel: failed ? "Replication status unavailable" : "Replication",
      buttonTone: failed ? "warn" : "idle",
      error: failed ? "The replication log could not be loaded. Try Refresh." : null,
      lastValue: "–", lastAt: null, lastDetail: "",
      sentLabel: "Sent to peer", receivedLabel: "Received from peer",
      sentValue: "–", receivedValue: "–", totalsDetail: "",
      rows: [], footnote: "",
    };
  }
  const me = log.replicaId ?? "this replica";
  const peer = log.peerReplicaId ?? log.runs.find((run) => run.peerReplicaId)?.peerReplicaId ?? null;
  const lastAt = Date.parse(log.lastSuccessfulSyncAt ?? "");
  const latest = log.runs[0] ?? null;
  const failingNow = latest?.outcome === "failed"
    && (!Number.isFinite(lastAt) || Date.parse(latest.finishedAt ?? "") > lastAt);
  const stale = Number.isFinite(lastAt) && now - lastAt > REPLICATION_STALE_MS;
  const relative = formatRelativeTime(log.lastSuccessfulSyncAt, now);
  let buttonLabel;
  if (failingNow) buttonLabel = relative ? `Replication failing, last ${relative}` : "Replication failing";
  else if (relative) buttonLabel = `Replicated ${relative}`;
  else buttonLabel = peer ? "Not replicated yet" : "Replication not configured";
  const lastCopied = log.runs.find((run) => run.outcome === "completed" && (run.sent > 0 || run.received > 0));
  const copiedRelative = formatRelativeTime(lastCopied?.finishedAt, now);
  const rows = log.runs.map((run) => {
    let tone = "ok";
    let result = "Completed";
    if (run.outcome === "failed") {
      tone = "fail";
      result = `Failed: ${REPLICATION_FAILURES[run.errorKind] ?? "the exchange did not complete"}`;
      if (run.repeatCount > 1) result += ` (${run.repeatCount} attempts in a row)`;
    } else if (run.conflicts > 0) {
      tone = "warn";
      result = `Completed, ${plural(run.conflicts, "conflict")} kept for review`;
    }
    return {
      at: run.finishedAt, since: run.repeatCount > 1 ? run.startedAt : null,
      failed: run.outcome === "failed", sent: run.sent, received: run.received, conflicts: run.conflicts, tone, result,
    };
  });
  const about = peer ? `Replica ${me} exchanges with ${peer}.` : `Replica ${me} has no replication peer configured.`;
  return {
    available: true,
    buttonLabel,
    buttonTone: failingNow || stale ? "warn" : relative ? "ok" : "idle",
    error: replication.error ? "The log could not be refreshed. Showing the last loaded data." : null,
    lastValue: relative ? relative[0].toUpperCase() + relative.slice(1) : "Never",
    lastAt: log.lastSuccessfulSyncAt,
    lastDetail: copiedRelative ? `Changes last copied ${copiedRelative}` : "No changes copied yet",
    sentLabel: peer ? `${me} → ${peer}` : "Sent to peer",
    receivedLabel: peer ? `${peer} → ${me}` : "Received from peer",
    sentValue: plural(log.sentLast24h, "change"),
    receivedValue: plural(log.receivedLast24h, "change"),
    totalsDetail: "in the last 24 hours",
    rows,
    footnote: `${about} Only exchanges that copied changes, and failures, are listed. ${plural(log.unresolvedConflicts, "unresolved conflict")}.`,
  };
}

function catalogMemory(item) {
  if (item?.memory && typeof item.memory === "object") {
    return { ...item.memory, has_unresolved_conflict: Boolean(item.has_unresolved_conflict ?? item.memory.has_unresolved_conflict) };
  }
  return item;
}

function humanizeReason(reason) {
  return String(reason).replaceAll("_", " ").replaceAll("-", " ");
}

export async function loadList(state, fetchImpl = globalThis.fetch) {
  const generation = state.listGeneration;
  if (!state.activeNamespace || !namespaceIsAuthorized(state, state.activeNamespace)) {
    state.listItems = [];
    return { ok: true, stale: false, skipped: true };
  }
  const query = state.searchQuery.trim();
  const common = {
    namespace: state.activeNamespace,
    limit: 50,
    cursor: state.cursor,
    // Wire shape must match the companion and native contracts exactly (deny_unknown_fields):
    // empty filters are omitted, the tag key is tags_any, and the catalog contract has no include_expired.
    ...(state.filters.kinds.length ? { kinds: [...state.filters.kinds] } : {}),
    ...(state.filters.tags.length ? { tags_any: [...state.filters.tags] } : {}),
  };
  try {
    let response;
    if (!query) {
      response = await apiRequest("/braindump/api/catalog", { method: "POST", body: common, csrfToken: state.csrfToken, fetchImpl });
      if (generation !== state.listGeneration) return { ok: false, stale: true };
      state.listItems = Array.isArray(response?.items) ? response.items.map(catalogMemory).filter(Boolean) : [];
      state.searchFeedback = {
        mode: "catalog", requestedMode: state.searchMode, actualMode: "catalog", degradedReason: null,
        isDegraded: false, label: "Catalog browse", message: "Catalog browse", error: null,
      };
    } else {
      response = await apiRequest("/braindump/api/search", {
        method: "POST",
        body: { ...common, limit: 20, include_expired: state.filters.includeExpired, query, mode: state.searchMode },
        csrfToken: state.csrfToken,
        fetchImpl,
      });
      if (generation !== state.listGeneration) return { ok: false, stale: true };
      const actualMode = SEARCH_MODES.has(response?.search_mode) ? response.search_mode : null;
      const degradedReason = response?.degraded_reason ?? null;
      const isDegraded = degradedReason !== null || actualMode !== state.searchMode;
      let message = `${actualMode ?? "Unknown"} search`;
      if (isDegraded) {
        const label = actualMode ? actualMode : "unknown";
        const reason = typeof degradedReason === "string" && degradedReason.trim() ? ` (${humanizeReason(degradedReason)})` : "";
        message = `Degraded to ${label} search${reason}`;
      }
      state.listItems = Array.isArray(response?.results) ? response.results : [];
      state.searchFeedback = {
        mode: "search", requestedMode: state.searchMode, actualMode, degradedReason,
        isDegraded, label: `${state.searchMode} search`, message, error: null,
      };
    }
    state.nextCursor = response?.next_cursor ?? null;
    state.totalCount = Number.isFinite(Number(response?.total_count)) ? Number(response.total_count) : state.listItems.length;
    state.pagination = { hasNext: Boolean(state.nextCursor), hasPrevious: state.cursorStack.length > 0 };
    state.listError = null;
    return { ok: true, stale: false, response };
  } catch (error) {
    if (generation !== state.listGeneration) return { ok: false, stale: true, error };
    state.listError = error;
    state.listItems = [];
    state.nextCursor = null;
    state.totalCount = 0;
    state.pagination = { hasNext: false, hasPrevious: false };
    if (query && state.searchMode === "semantic" && error.status === 503 && error.code === "semantic_unavailable") {
      state.searchFeedback = {
        mode: "search", requestedMode: "semantic", actualMode: null,
        degradedReason: null, isDegraded: false, label: "Semantic search unavailable",
        message: `${error.message || "Semantic search is unavailable."} No semantic results were returned.`, error,
      };
    }
    return { ok: false, stale: false, error };
  }
}

export function nextPage(state) {
  if (!state.nextCursor) return false;
  state.cursorStack.push(state.cursor);
  state.cursor = state.nextCursor;
  state.listGeneration += 1;
  state.nextCursor = null;
  state.listItems = [];
  state.listError = null;
  state.pagination = { hasNext: false, hasPrevious: true };
  return true;
}

export function previousPage(state) {
  if (state.cursorStack.length === 0) return false;
  state.cursor = state.cursorStack.pop() ?? null;
  state.listGeneration += 1;
  state.nextCursor = null;
  state.listItems = [];
  state.listError = null;
  state.pagination = { hasNext: false, hasPrevious: state.cursorStack.length > 0 };
  return true;
}

export async function loadMemory(state, namespace, memoryId, fetchImpl = globalThis.fetch, { preserveConflict = false } = {}) {
  if (!namespaceIsAuthorized(state, namespace)) return { ok: false, error: "That namespace is not authorized." };
  const generation = ++state.detailGeneration;
  try {
    const response = await apiRequest("/braindump/api/get", {
      method: "POST", body: { namespace, memory_id: memoryId }, csrfToken: state.csrfToken, fetchImpl,
    });
    if (generation !== state.detailGeneration) return { ok: false, stale: true };
    if (!response?.memory) {
      state.selectedMemoryId = null;
      state.loadedMemory = null;
      state.draft = null;
      state.statusMessage = "This memory is no longer available in the selected namespace.";
      if (!preserveConflict) state.conflictState = null;
      return { ok: true, stale: false, memory: null };
    }
    state.selectedMemoryId = memoryId;
    state.loadedMemory = { ...response.memory, has_unresolved_conflict: Boolean(response.has_unresolved_conflict) };
    state.draft = draftFromMemory(state.loadedMemory);
    state.fieldErrors = {};
    state.updateUncertainty = null;
    if (!preserveConflict) state.conflictState = null;
    state.statusMessage = "";
    return { ok: true, stale: false, memory: state.loadedMemory };
  } catch (error) {
    if (generation !== state.detailGeneration) return { ok: false, stale: true, error };
    state.statusMessage = error.message;
    return { ok: false, stale: false, error };
  }
}

export function updateDraft(state, patch) {
  if (!state.draft || !patch || typeof patch !== "object") return false;
  state.draft = { ...state.draft, ...patch };
  if (Array.isArray(patch.tags)) state.draft.tags = normalizeTags(patch.tags);
  state.statusMessage = "";
  return true;
}

export function isDirty(state) {
  const memory = state.loadedMemory;
  const draft = state.draft;
  if (!memory || !draft) return false;
  const title = effectiveText(draft.title, draft.titleCleared);
  const expiry = effectiveText(draft.expires_at, draft.expiresAtCleared);
  const originalTitle = memory.title ?? null;
  const originalExpiry = memory.expires_at ?? null;
  const tagsChanged = JSON.stringify(normalizeTags(draft.tags)) !== JSON.stringify(normalizeTags(memory.tags));
  return draft.content !== (memory.content ?? "")
    || (title !== undefined && title !== originalTitle)
    || draft.kind !== memory.kind
    || tagsChanged
    || Number(draft.confidence) !== Number(memory.confidence)
    || Number(draft.importance) !== Number(memory.importance)
    || (expiry !== undefined && expiry !== originalExpiry);
}

export function buildUpdatePayload(state) {
  if (!state.loadedMemory || !state.draft) return null;
  const memory = state.loadedMemory;
  const draft = state.draft;
  const patch = {};
  if (draft.content !== (memory.content ?? "")) patch.content = draft.content;
  const title = effectiveText(draft.title, draft.titleCleared);
  if (title !== undefined && title !== (memory.title ?? null)) patch.title = title;
  if (draft.kind !== memory.kind) patch.kind = draft.kind;
  const tags = normalizeTags(draft.tags);
  if (JSON.stringify(tags) !== JSON.stringify(normalizeTags(memory.tags))) patch.tags = tags;
  if (Number(draft.confidence) !== Number(memory.confidence) && Number.isFinite(Number(draft.confidence))) patch.confidence = Number(draft.confidence);
  if (Number(draft.importance) !== Number(memory.importance) && Number.isFinite(Number(draft.importance))) patch.importance = Number(draft.importance);
  const expiry = effectiveText(draft.expires_at, draft.expiresAtCleared);
  if (expiry !== undefined && expiry !== (memory.expires_at ?? null)) patch.expires_at = expiry;
  return {
    namespace: memory.namespace,
    patch: { memory_id: memory.id, expected_revision: memory.revision, ...patch },
  };
}

function mutationTimeout(error) {
  return (error.status === 504 && error.code === "mutation_timeout_uncertain") || error.status == null;
}

export async function saveMemory(state, fetchImpl = globalThis.fetch) {
  if (!state.loadedMemory || !state.draft) return { ok: false, error: new Error("Select a memory before saving.") };
  if (state.updateUncertainty?.outcomeUncertain && !state.updateUncertainty.inspected) {
    const error = new Error("Inspect the current server version before attempting this save again.");
    error.code = "inspection_required";
    state.statusMessage = error.message;
    return { ok: false, error };
  }
  if (!isDirty(state)) return { ok: true, unchanged: true };
  const payload = buildUpdatePayload(state);
  state.fieldErrors = {};
  try {
    const response = await apiRequest("/braindump/api/update", {
      method: "POST", body: payload, csrfToken: state.csrfToken, fetchImpl,
    });
    if (!response?.memory) throw new Error("The server response did not include the saved memory.");
    state.loadedMemory = { ...response.memory, has_unresolved_conflict: Boolean(response.has_unresolved_conflict) };
    state.draft = draftFromMemory(state.loadedMemory);
    state.lastSavedRevision = state.loadedMemory.revision;
    state.conflictState = null;
    state.updateUncertainty = null;
    state.fieldErrors = {};
    state.statusMessage = "Changes saved.";
    return { ok: true, memory: state.loadedMemory, updated: Boolean(response.updated) };
  } catch (error) {
    if (error.status === 400 && error.code === "invalid_argument") {
      state.fieldErrors[error.field || "form"] = error.message;
    } else if (error.status === 409 && ["revision_conflict", "replication_conflict"].includes(error.code)) {
      state.conflictState = {
        code: error.code,
        message: error.message,
        currentRevision: error.details?.current_revision ?? null,
        savedDraft: clone(state.draft),
        action: null,
      };
    } else if (mutationTimeout(error)) {
      state.updateUncertainty = {
        outcomeUncertain: true,
        expectedRevision: state.loadedMemory.revision,
        message: error.message,
        observedMemory: null,
      };
    }
    state.statusMessage = error.message;
    return { ok: false, error };
  }
}

export async function resolveConflict(state, action, fetchImpl = globalThis.fetch) {
  if (!state.conflictState) return { ok: false, error: "There is no active conflict." };
  if (action === "cancel") {
    if (state.conflictState.action === "reload" && state.conflictState.savedDraft) {
      state.draft = clone(state.conflictState.savedDraft);
    }
    state.conflictState = null;
    return { ok: true, cancelled: true };
  }
  if (action === "inspect") {
    const savedDraft = clone(state.conflictState.savedDraft);
    const namespace = state.loadedMemory?.namespace;
    const memoryId = state.loadedMemory?.id;
    if (!namespace || !memoryId) return { ok: false, error: "The conflicted memory is no longer selected." };
    const previousMemory = state.loadedMemory;
    const result = await loadMemory(state, namespace, memoryId, fetchImpl, { preserveConflict: true });
    if (!result.ok || result.stale) return result;
    if (!result.memory) {
      state.loadedMemory = previousMemory;
      state.selectedMemoryId = memoryId;
      state.draft = savedDraft;
      state.statusMessage = "The record is no longer available. Your saved draft is preserved for manual copying.";
      state.conflictState = { ...state.conflictState, savedDraft, action: "missing" };
      return { ok: true, inspected: false, missing: true, savedDraft };
    }
    state.draft = savedDraft;
    state.conflictState = {
      ...state.conflictState,
      savedDraft,
      currentRevision: state.loadedMemory?.revision ?? state.conflictState.currentRevision,
      reloadedMemory: clone(state.loadedMemory),
      action: "inspect",
    };
    return { ok: true, inspected: true, savedDraft, currentMemory: clone(state.loadedMemory) };
  }
  if (action === "reload") {
    const savedDraft = clone(state.conflictState.savedDraft);
    const namespace = state.loadedMemory?.namespace;
    const memoryId = state.loadedMemory?.id;
    if (!namespace || !memoryId) return { ok: false, error: "The conflicted memory is no longer selected." };
    const previousMemory = state.loadedMemory;
    const result = await loadMemory(state, namespace, memoryId, fetchImpl, { preserveConflict: true });
    if (result.ok && !result.stale) {
      if (!result.memory) {
        state.loadedMemory = previousMemory;
        state.selectedMemoryId = memoryId;
        state.draft = savedDraft;
        state.statusMessage = "The record is no longer available. Your saved draft is preserved for manual copying.";
        state.conflictState = { ...state.conflictState, savedDraft, action: "missing" };
        return { ok: true, missing: true, savedDraft };
      }
      state.conflictState = {
        ...state.conflictState,
        savedDraft,
        currentRevision: state.loadedMemory?.revision ?? state.conflictState.currentRevision,
        reloadedMemory: clone(state.loadedMemory),
        action: "reload",
      };
    }
    return result;
  }
  return { ok: false, error: "Choose reload, inspect, or cancel." };
}

export function discardConflictDraft(state) {
  if (!state.conflictState?.reloadedMemory || !state.loadedMemory) return { ok: false, error: "Reload or inspect the canonical record before discarding the saved draft." };
  state.draft = draftFromMemory(state.loadedMemory);
  state.conflictState = null;
  state.fieldErrors = {};
  state.statusMessage = "The saved draft was discarded. The canonical record is open.";
  return { ok: true };
}

export async function inspectCurrentState(state, fetchImpl = globalThis.fetch) {
  if (!state.updateUncertainty?.outcomeUncertain || !state.loadedMemory) {
    return { ok: false, error: "There is no uncertain update to inspect." };
  }
  const { namespace, id } = state.loadedMemory;
  const generation = ++state.detailGeneration;
  try {
    const response = await apiRequest("/braindump/api/get", {
      method: "POST", body: { namespace, memory_id: id }, csrfToken: state.csrfToken, fetchImpl,
    });
    if (generation !== state.detailGeneration) return { ok: false, stale: true };
    const current = response?.memory ? { ...response.memory, has_unresolved_conflict: Boolean(response.has_unresolved_conflict) } : null;
    state.updateUncertainty = { ...state.updateUncertainty, observedMemory: current, inspected: Boolean(current) };
    const revisionAdvanced = Boolean(current && current.revision > state.updateUncertainty.expectedRevision);
    state.statusMessage = current
      ? `The server currently has revision ${current.revision}${revisionAdvanced ? ", newer than the version you edited" : ""}. Review it before saving again.`
      : "The memory is no longer available in this namespace. Your draft is still preserved.";
    return { ok: true, memory: current, revisionAdvanced };
  } catch (error) {
    if (generation !== state.detailGeneration) return { ok: false, stale: true, error };
    return { ok: false, error };
  }
}

export function openTransferDialog(state, mode) {
  if (!TRANSFER_MODES.has(mode)) return { ok: false, error: "Choose Duplicate, Copy, or Move." };
  if (state.transferDialog?.uncertainTimeout) {
    return { ok: false, error: "Retry the uncertain operation with its original parameters and request ID first." };
  }
  if (!state.loadedMemory) return { ok: false, error: "Select a saved memory first." };
  if (!namespaceIsAuthorized(state, state.loadedMemory.namespace)) return { ok: false, error: "The source namespace is not authorized." };
  if (isDirty(state)) {
    state.pendingTransition = { type: "open_transfer", transferMode: mode };
    return { ok: false, guarded: true };
  }
  const sourceNamespace = state.loadedMemory.namespace;
  const initialDestination = mode === "duplicate"
    ? sourceNamespace
    : state.authorizedNamespaces.find((item) => item.name !== sourceNamespace)?.name ?? (mode === "copy" ? sourceNamespace : null);
  state.transferDialog = {
    mode,
    operation: mode === "move" ? "move" : "copy",
    sourceMemoryId: state.loadedMemory.id,
    sourceRevision: state.loadedMemory.revision,
    sourceNamespace,
    destinationNamespace: initialDestination,
    clientRequestId: state.idGenerator(),
    uncertainTimeout: false,
    acknowledged: false,
    message: "",
  };
  return { ok: true, dialog: state.transferDialog };
}

export function setTransferDestination(state, destinationNamespace) {
  const dialog = state.transferDialog;
  if (!dialog) return { ok: false, error: "Open a transfer dialog first." };
  if (!namespaceIsAuthorized(state, destinationNamespace)) return { ok: false, error: "Choose an authorized destination namespace." };
  if (dialog.mode === "duplicate" && destinationNamespace !== dialog.sourceNamespace) {
    return { ok: false, error: "Duplicate always creates a copy in the source namespace." };
  }
  if (dialog.uncertainTimeout && dialog.destinationNamespace !== destinationNamespace) {
    return { ok: false, error: "Retry the uncertain operation with its original destination and request ID." };
  }
  if (dialog.mode === "move" && destinationNamespace === dialog.sourceNamespace) {
    return { ok: false, error: "Move requires a different destination namespace." };
  }
  if (dialog.destinationNamespace !== destinationNamespace) {
    dialog.destinationNamespace = destinationNamespace;
    dialog.clientRequestId = state.idGenerator();
    dialog.uncertainTimeout = false;
    dialog.acknowledged = false;
  }
  return { ok: true, dialog };
}

export function setTransferAcknowledged(state, acknowledged) {
  if (!state.transferDialog) return false;
  state.transferDialog.acknowledged = Boolean(acknowledged);
  return true;
}

export async function confirmTransfer(state, fetchImpl = globalThis.fetch) {
  const dialog = state.transferDialog;
  if (!dialog || !state.loadedMemory) return { ok: false, error: "Open a transfer dialog for a selected memory first." };
  if (!namespaceIsAuthorized(state, dialog.sourceNamespace)) return { ok: false, error: "The source namespace is no longer authorized." };
  if (isDirty(state)) {
    state.transferDialog = null;
    state.pendingTransition = { type: "open_transfer", transferMode: dialog.mode };
    return { ok: false, guarded: true };
  }
  if (state.loadedMemory.id !== dialog.sourceMemoryId || state.loadedMemory.revision !== dialog.sourceRevision || state.loadedMemory.namespace !== dialog.sourceNamespace) {
    state.transferDialog = null;
    return { ok: false, error: "The selected source changed. Reopen the transfer dialog to review it." };
  }
  if (!dialog.destinationNamespace || !namespaceIsAuthorized(state, dialog.destinationNamespace)) {
    return { ok: false, error: "Choose an authorized destination namespace." };
  }
  if (dialog.mode === "move" && dialog.destinationNamespace === dialog.sourceNamespace) {
    return { ok: false, error: "Move requires a different destination namespace." };
  }
  if (dialog.mode === "move" && !dialog.acknowledged) {
    return { ok: false, error: "Acknowledge that Move tombstones the source and creates a new destination ID." };
  }
  const payload = {
    memory_id: state.loadedMemory.id,
    source_namespace: dialog.sourceNamespace,
    destination_namespace: dialog.destinationNamespace,
    expected_revision: state.loadedMemory.revision,
    operation: dialog.operation,
    client_request_id: dialog.clientRequestId,
  };
  if (dialog.operation === "move") payload.confirm_move = true;
  try {
    const response = await apiRequest("/braindump/api/transfer", {
      method: "POST", body: payload, csrfToken: state.csrfToken, fetchImpl,
    });
    if (!response || !["copy", "move"].includes(response.operation) || typeof response.destination_namespace !== "string" || !response.memory?.id) {
      const error = new Error("The transfer response was incomplete; its outcome may be uncertain.");
      error.code = "transport_error";
      error.status = null;
      throw error;
    }
    state.lastTransfer = clone(response);
    state.transferDialog = null;
    const destination = response.destination_namespace;
    const memoryId = response.memory?.id;
    if (namespaceIsAuthorized(state, destination)) setActiveNamespaceNow(state, destination);
    try {
      if (destination && memoryId && namespaceIsAuthorized(state, destination)) {
        if (state.activeNamespace !== destination) setActiveNamespaceNow(state, destination);
        await loadMemory(state, destination, memoryId, fetchImpl);
      }
      await refreshAuthorizedNamespaces(state, fetchImpl);
      if (destination && namespaceIsAuthorized(state, destination) && state.activeNamespace === destination) await loadList(state, fetchImpl);
    } catch (refreshError) {
      state.statusMessage = `Transfer succeeded, but the view could not refresh: ${refreshError.message}`;
    }
    if (!state.statusMessage.startsWith("Transfer succeeded, but the view could not refresh:")) {
      const verb = response.operation === "move" ? "Move" : "Copy";
      const sourceOutcome = response.source_deleted_at_commit ? " The source was tombstoned." : " The source remains unchanged.";
      const replayNote = response.replayed ? " This was a replay; current destination details were fetched." : "";
      state.statusMessage = `${verb} completed from ${response.source_namespace} to ${response.destination_namespace}.${sourceOutcome}${replayNote}`;
    }
    return { ok: true, response, replayed: Boolean(response.replayed) };
  } catch (error) {
    if (mutationTimeout(error)) {
      dialog.uncertainTimeout = true;
      dialog.message = "The outcome is uncertain. Retry with this same request ID to safely check the original operation.";
    } else {
      dialog.message = error.message;
    }
    return { ok: false, error, uncertain: dialog.uncertainTimeout };
  }
}
