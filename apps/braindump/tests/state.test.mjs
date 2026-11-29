import test from "node:test";
import assert from "node:assert/strict";
import {
  buildUpdatePayload,
  confirmTransfer,
  createInitialState,
  inspectCurrentState,
  isDirty,
  loadList,
  loadMemory,
  openTransferDialog,
  requestMemorySelection,
  requestNamespaceSwitch,
  resolveConflict,
  resolveDirtyTransition,
  saveMemory,
  setAuthorizedNamespaces,
  setFilters,
  setSearchMode,
  setSearchQuery,
  setTransferAcknowledged,
  setTransferDestination,
  updateDraft,
} from "../static/js/state.mjs";

function ok(data, status = 200) {
  return { ok: status >= 200 && status < 300, status, json: async () => data };
}

function fail(status, code, message, extra = {}) {
  return ok({ error: { code, message, ...extra } }, status);
}

function jsonFetch(handler) {
  return async (url, init = {}) => handler(String(url), init, init.body ? JSON.parse(init.body) : undefined);
}

function setupState() {
  const state = createInitialState({ idGenerator: (() => { let n = 0; return () => `request-${++n}`; })() });
  setAuthorizedNamespaces(state, { namespaces: [
    { name: "personal", active_count: 2, conflict_count: 1 },
    { name: "archive", active_count: 0, conflict_count: 2 },
    { name: "shared", active_count: 0, conflict_count: 0 },
    { name: "hermes", active_count: 1, conflict_count: 3 },
  ] });
  state.activeNamespace = "personal";
  state.listItems = [{ id: "memory-1", namespace: "personal" }, { id: "memory-2", namespace: "personal" }];
  return state;
}

function memory(overrides = {}) {
  return {
    id: "memory-1", namespace: "personal", revision: 4, content: "original content", title: "Original title",
    kind: "fact", tags: ["one", "two"], confidence: 0.8, importance: 0.5,
    expires_at: "2030-01-01T00:00:00Z", provenance: "user-stated", source_client: "braindump-operator",
    created_at: "2026-01-01T00:00:00Z", updated_at: "2026-01-02T00:00:00Z", has_unresolved_conflict: false,
    ...overrides,
  };
}

function defer() {
  let resolve;
  let reject;
  const promise = new Promise((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

test("w08_authorized_namespaces_reject_unlisted_namespace_and_preserve_conflict_badges", async () => {
  const state = setupState();
  assert.deepEqual(state.authorizedNamespaces.map((item) => item.name), ["personal", "archive", "shared", "hermes"]);
  assert.equal(state.authorizedNamespaces.find((item) => item.name === "archive").conflict_count, 2);
  assert.equal(state.authorizedNamespaces.find((item) => item.name === "hermes").conflict_count, 3);
  assert.equal((await requestNamespaceSwitch(state, "forged")).ok, false);
  assert.equal((await requestMemorySelection(state, "not-in-server-list")).ok, false);
  assert.equal(state.activeNamespace, "personal");
  assert.equal(state.authorizedNamespaces.length, 4);
});

test("w08_dirty_draft_guard_blocks_namespace_switch_and_selection_until_save_discard_or_cancel", async () => {
  const state = setupState();
  state.loadedMemory = memory();
  state.selectedMemoryId = "memory-1";
  state.draft = { content: "edited", title: "Original title", titleCleared: false, kind: "fact", tags: ["one", "two"], confidence: 0.8, importance: 0.5, expires_at: "2030-01-01T00:00:00Z", expiresAtCleared: false };
  assert.equal(isDirty(state), true);
  const guardedNamespace = await requestNamespaceSwitch(state, "archive");
  assert.equal(guardedNamespace.guarded, true);
  assert.equal(state.activeNamespace, "personal");
  const savedDraft = structuredClone(state.draft);
  await resolveDirtyTransition(state, "cancel");
  assert.equal(state.activeNamespace, "personal");
  assert.deepEqual(state.draft, savedDraft);
  const guardedSelection = await requestMemorySelection(state, "memory-2");
  assert.equal(guardedSelection.guarded, true);
  assert.equal(state.selectedMemoryId, "memory-1");
  const discarded = await resolveDirtyTransition(state, "discard", jsonFetch((url, _init, body) => {
    assert.equal(url, "/braindump/api/get");
    assert.deepEqual(body, { namespace: "personal", memory_id: "memory-2" });
    return ok({ memory: memory({ id: "memory-2" }), has_unresolved_conflict: false });
  }));
  assert.equal(discarded.ok, true);
  assert.equal(state.selectedMemoryId, "memory-2");
  assert.equal(state.loadedMemory.id, "memory-2");
  assert.equal(isDirty(state), false);
  const guardAgain = await requestNamespaceSwitch(state, "archive");
  assert.equal(guardAgain.ok, true);
  assert.equal(state.activeNamespace, "archive");
  assert.equal(state.cursor, null);
  assert.deepEqual(state.cursorStack, []);

  const saveState = setupState();
  saveState.loadedMemory = memory();
  saveState.selectedMemoryId = "memory-1";
  saveState.draft = { content: "saved before leaving", title: "Original title", titleCleared: false, kind: "fact", tags: ["one", "two"], confidence: 0.8, importance: 0.5, expires_at: "2030-01-01T00:00:00Z", expiresAtCleared: false };
  await requestNamespaceSwitch(saveState, "archive");
  const savedTransition = await resolveDirtyTransition(saveState, "save", jsonFetch((url, _init, body) => {
    assert.equal(url, "/braindump/api/update");
    assert.equal(body.patch.content, "saved before leaving");
    return ok({ memory: memory({ content: "saved before leaving", revision: 5 }), updated: true, has_unresolved_conflict: false });
  }));
  assert.equal(savedTransition.ok, true);
  assert.equal(saveState.activeNamespace, "archive");
  const failedSaveState = setupState();
  failedSaveState.loadedMemory = memory();
  failedSaveState.draft = { content: "keep this draft", title: "Original title", titleCleared: false, kind: "fact", tags: ["one", "two"], confidence: 0.8, importance: 0.5, expires_at: "2030-01-01T00:00:00Z", expiresAtCleared: false };
  await requestNamespaceSwitch(failedSaveState, "archive");
  const failedTransition = await resolveDirtyTransition(failedSaveState, "save", jsonFetch(() => fail(409, "revision_conflict", "Another edit won.")));
  assert.equal(failedTransition.ok, false);
  assert.equal(failedTransition.transitionAborted, true);
  assert.equal(failedSaveState.activeNamespace, "personal");
  assert.equal(failedSaveState.draft.content, "keep this draft");
});

test("w08_generation_counter_suppresses_stale_list_and_detail_responses_and_resets_cursors_on_filter_or_mode_change", async () => {
  const state = setupState();
  state.cursor = "old-cursor";
  state.cursorStack = [null, "older"];
  state.nextCursor = "next-old";
  const before = state.listGeneration;
  setFilters(state, { tags: ["recent"] });
  assert.ok(state.listGeneration > before);
  assert.equal(state.cursor, null);
  assert.deepEqual(state.cursorStack, []);
  assert.equal(state.nextCursor, null);
  const generationAfterFilter = state.listGeneration;
  setSearchMode(state, "lexical");
  assert.ok(state.listGeneration > generationAfterFilter);
  state.cursor = "cursor-before-expiry-toggle";
  state.cursorStack = [null];
  const generationBeforeExpiryToggle = state.listGeneration;
  setFilters(state, { includeExpired: true });
  assert.ok(state.listGeneration > generationBeforeExpiryToggle);
  assert.equal(state.cursor, null);
  assert.deepEqual(state.cursorStack, []);

  state.listItems = [];
  const listWait = defer();
  const listResult = loadList(state, async () => listWait.promise);
  setSearchQuery(state, "new query");
  listWait.resolve(ok({ items: [{ id: "stale-list" }], next_cursor: "old-next", total_count: 1 }));
  assert.equal((await listResult).stale, true);
  assert.deepEqual(state.listItems, []);

  const detailOne = defer();
  const detailTwo = defer();
  const fetchQueue = [detailOne, detailTwo];
  const fetchImpl = async () => fetchQueue.shift().promise;
  const first = loadMemory(state, "personal", "memory-1", fetchImpl);
  const second = loadMemory(state, "personal", "memory-2", fetchImpl);
  detailTwo.resolve(ok({ memory: memory({ id: "memory-2", content: "current" }), has_unresolved_conflict: false }));
  assert.equal((await second).ok, true);
  detailOne.resolve(ok({ memory: memory({ id: "memory-1", content: "stale detail" }), has_unresolved_conflict: false }));
  assert.equal((await first).stale, true);
  assert.equal(state.loadedMemory.id, "memory-2");
});

test("w08_search_feedback_distinguishes_catalog_lexical_semantic_hybrid_and_honest_degradation", async () => {
  const state = setupState();
  const seen = [];
  const fetchImpl = jsonFetch((_url, init, body) => {
    seen.push({ url: _url, body });
    if (_url.endsWith("/catalog")) return ok({ items: [], next_cursor: null, total_count: 0 });
    if (body.mode === "hybrid") return ok({ results: [{ id: "lexical-result" }], search_mode: "lexical", degraded_reason: "semantic_unavailable", next_cursor: null });
    return ok({ results: [{ id: `${body.mode}-result` }], search_mode: body.mode, degraded_reason: null, next_cursor: null });
  });
  await loadList(state, fetchImpl);
  assert.equal(seen[0].url, "/braindump/api/catalog");
  assert.deepEqual(seen[0].body, { namespace: "personal", limit: 50, cursor: null });
  assert.equal(state.searchFeedback.label, "Catalog browse");
  setSearchQuery(state, "find me");
  setSearchMode(state, "lexical");
  await loadList(state, fetchImpl);
  assert.equal(state.searchFeedback.actualMode, "lexical");
  assert.equal(state.searchFeedback.isDegraded, false);
  const lexicalRequest = seen.find((entry) => entry.url.endsWith("/search"));
  assert.equal(lexicalRequest.body.mode, "lexical");
  assert.equal(lexicalRequest.body.namespace, "personal");
  assert.equal(lexicalRequest.body.include_expired, false);
  assert.equal(lexicalRequest.body.limit, 20);
  assert.deepEqual(Object.keys(lexicalRequest.body).sort(), ["cursor", "include_expired", "limit", "mode", "namespace", "query"]);
  setSearchMode(state, "semantic");
  await loadList(state, fetchImpl);
  assert.equal(state.searchFeedback.actualMode, "semantic");
  assert.equal(state.searchFeedback.isDegraded, false);
  setSearchMode(state, "hybrid");
  await loadList(state, fetchImpl);
  assert.equal(state.searchFeedback.requestedMode, "hybrid");
  assert.equal(state.searchFeedback.actualMode, "lexical");
  assert.equal(state.searchFeedback.isDegraded, true);
  assert.match(state.searchFeedback.message, /Degraded to lexical search/);
  assert.match(state.searchFeedback.message, /semantic unavailable/);
  assert.doesNotMatch(state.searchFeedback.message, /Degraded to semantic/);

  setSearchMode(state, "semantic");
  const unavailable = await loadList(state, jsonFetch(() => fail(503, "semantic_unavailable", "Semantic provider is unavailable.")));
  assert.equal(unavailable.ok, false);
  assert.equal(state.searchFeedback.actualMode, null);
  assert.match(state.searchFeedback.message, /No semantic results were returned/);
  assert.deepEqual(state.listItems, []);
});

test("w09_three_state_patch_distinguishes_omitted_cleared_null_and_set_fields_and_applies_canonical_save_response", async () => {
  const state = setupState();
  state.loadedMemory = memory();
  state.draft = { content: "original content", title: "Original title", titleCleared: false, kind: "fact", tags: ["one", "two"], confidence: 0.8, importance: 0.5, expires_at: "2030-01-01T00:00:00Z", expiresAtCleared: false };
  assert.deepEqual(buildUpdatePayload(state), { namespace: "personal", patch: { memory_id: "memory-1", expected_revision: 4 } });
  updateDraft(state, { title: "", expires_at: "" });
  assert.deepEqual(buildUpdatePayload(state), { namespace: "personal", patch: { memory_id: "memory-1", expected_revision: 4 } });
  assert.equal(isDirty(state), false);
  updateDraft(state, { titleCleared: true, expiresAtCleared: true, tags: [] });
  const cleared = buildUpdatePayload(state);
  assert.equal(cleared.patch.title, null);
  assert.equal(cleared.patch.expires_at, null);
  assert.deepEqual(cleared.patch.tags, []);
  const setState = setupState();
  setState.loadedMemory = memory();
  setState.draft = { content: "original content", title: "Changed title", titleCleared: false, kind: "fact", tags: [" two ", "three", "three"], confidence: 0.8, importance: 0.5, expires_at: "2031-01-01T00:00:00Z", expiresAtCleared: false };
  const setPayload = buildUpdatePayload(setState);
  assert.equal(setPayload.patch.title, "Changed title");
  assert.equal(setPayload.patch.expires_at, "2031-01-01T00:00:00Z");
  assert.deepEqual(setPayload.patch.tags, ["two", "three"]);
  assert.equal(isDirty(setState), true);
  const canonical = memory({ revision: 5, title: "Changed title", tags: ["three", "two"], content: "server normalized", expires_at: "2031-01-01T00:00:00Z" });
  const saved = await saveMemory(setState, jsonFetch(() => ok({ memory: canonical, updated: true, has_unresolved_conflict: false })));
  assert.equal(saved.ok, true);
  assert.equal(setState.loadedMemory.revision, 5);
  assert.equal(setState.lastSavedRevision, 5);
  assert.equal(setState.draft.content, "server normalized");
  assert.deepEqual(setState.draft.tags, ["three", "two"]);
  assert.equal(isDirty(setState), false);
});

test("w09_conflict_and_validation_errors_preserve_dirty_draft_without_forced_overwrite", async () => {
  const state = setupState();
  state.loadedMemory = memory();
  state.draft = { content: "operator's local draft", title: "Original title", titleCleared: false, kind: "fact", tags: ["one", "two"], confidence: 0.8, importance: 0.5, expires_at: "2030-01-01T00:00:00Z", expiresAtCleared: false };
  const draftBefore = structuredClone(state.draft);
  const invalid = await saveMemory(state, jsonFetch(() => fail(400, "invalid_argument", "Content is required.", { field: "content" })));
  assert.equal(invalid.ok, false);
  assert.equal(state.fieldErrors.content, "Content is required.");
  assert.deepEqual(state.draft, draftBefore);
  assert.equal(isDirty(state), true);
  const conflict = await saveMemory(state, jsonFetch(() => fail(409, "revision_conflict", "The record changed.", { details: { current_revision: 9 } })));
  assert.equal(conflict.ok, false);
  assert.equal(state.conflictState.code, "revision_conflict");
  assert.equal(state.conflictState.currentRevision, 9);
  assert.deepEqual(state.conflictState.savedDraft, draftBefore);
  assert.deepEqual(state.draft, draftBefore);
  const inspected = await resolveConflict(state, "inspect", jsonFetch(() => ok({ memory: memory({ revision: 8, content: "newer current" }), has_unresolved_conflict: true })));
  assert.equal(inspected.ok, true);
  assert.deepEqual(inspected.savedDraft, draftBefore);
  assert.equal(state.loadedMemory.revision, 8);
  assert.equal(state.draft.content, draftBefore.content);
  await resolveConflict(state, "cancel");
  assert.equal(state.conflictState, null);
  assert.deepEqual(state.draft, draftBefore);
  assert.equal(isDirty(state), true);

  const conflictAgain = await saveMemory(state, jsonFetch(() => fail(409, "replication_conflict", "Replication conflict.")));
  assert.equal(conflictAgain.ok, false);
  const reloadFetch = jsonFetch((url) => {
    assert.equal(url, "/braindump/api/get");
    return ok({ memory: memory({ revision: 10, content: "canonical current" }), has_unresolved_conflict: true });
  });
  await resolveConflict(state, "reload", reloadFetch);
  assert.equal(state.loadedMemory.revision, 10);
  assert.equal(state.draft.content, "canonical current");
  assert.deepEqual(state.conflictState.savedDraft, draftBefore);
  await resolveConflict(state, "cancel");
  assert.deepEqual(state.draft, draftBefore);
  assert.equal(isDirty(state), true);

  const uncertainState = setupState();
  uncertainState.loadedMemory = memory();
  uncertainState.draft = { content: "maybe saved remotely", title: "Original title", titleCleared: false, kind: "fact", tags: ["one", "two"], confidence: 0.8, importance: 0.5, expires_at: "2030-01-01T00:00:00Z", expiresAtCleared: false };
  let updateCalls = 0;
  const uncertain = await saveMemory(uncertainState, jsonFetch(() => {
    updateCalls += 1;
    return fail(504, "mutation_timeout_uncertain", "The save outcome is uncertain.");
  }));
  assert.equal(uncertain.ok, false);
  assert.equal(uncertainState.updateUncertainty.outcomeUncertain, true);
  assert.equal(uncertainState.updateUncertainty.expectedRevision, 4);
  assert.equal(uncertainState.draft.content, "maybe saved remotely");
  const blockedRetry = await saveMemory(uncertainState, async () => { throw new Error("An uncertain save must not be blindly replayed."); });
  assert.equal(blockedRetry.ok, false);
  assert.equal(blockedRetry.error.code, "inspection_required");
  const inspectedCurrent = await inspectCurrentState(uncertainState, jsonFetch((url, _init, body) => {
    assert.equal(url, "/braindump/api/get");
    assert.deepEqual(body, { namespace: "personal", memory_id: "memory-1" });
    return ok({ memory: memory({ revision: 5, content: "maybe saved remotely" }), has_unresolved_conflict: false });
  }));
  assert.equal(inspectedCurrent.revisionAdvanced, true);
  assert.equal(uncertainState.loadedMemory.revision, 4);
  assert.equal(uncertainState.updateUncertainty.observedMemory.revision, 5);
  assert.equal(updateCalls, 1);
});

test("w09_transfer_requires_clean_saved_source_confirms_copy_vs_move_and_retains_same_request_id_on_timeout_uncertainty", async () => {
  const transportState = setupState();
  transportState.loadedMemory = memory();
  transportState.draft = { content: "original content", title: "Original title", titleCleared: false, kind: "fact", tags: ["one", "two"], confidence: 0.8, importance: 0.5, expires_at: "2030-01-01T00:00:00Z", expiresAtCleared: false };
  openTransferDialog(transportState, "copy");
  setTransferDestination(transportState, "archive");
  const transportKey = transportState.transferDialog.clientRequestId;
  const transportFailure = await confirmTransfer(transportState, async () => { throw new Error("connection lost"); });
  assert.equal(transportFailure.uncertain, true);
  assert.equal(transportState.transferDialog.uncertainTimeout, true);
  assert.equal(transportState.transferDialog.clientRequestId, transportKey);

  const state = setupState();
  state.loadedMemory = memory();
  state.selectedMemoryId = "memory-1";
  state.draft = { content: "changed but unsaved", title: "Original title", titleCleared: false, kind: "fact", tags: ["one", "two"], confidence: 0.8, importance: 0.5, expires_at: "2030-01-01T00:00:00Z", expiresAtCleared: false };
  assert.equal(openTransferDialog(state, "duplicate").guarded, true);
  assert.equal(state.transferDialog, null);
  await resolveDirtyTransition(state, "discard");
  assert.equal(state.transferDialog.mode, "duplicate");
  assert.equal(state.transferDialog.operation, "copy");
  assert.equal(state.transferDialog.destinationNamespace, "personal");
  const duplicateMemory = memory({ id: "duplicate-id", namespace: "personal", revision: 1 });
  let duplicatePayload;
  const duplicate = await confirmTransfer(state, jsonFetch((url, _init, body) => {
    if (url.endsWith("/transfer")) {
      duplicatePayload = body;
      return ok({ operation: "copy", source_memory_id: "memory-1", source_namespace: "personal", destination_namespace: "personal", source_deleted_at_commit: false, replayed: false, memory: duplicateMemory });
    }
    if (url.endsWith("/namespaces")) return ok({ namespaces: [{ name: "personal", active_count: 3, conflict_count: 1 }, { name: "archive", active_count: 0, conflict_count: 2 }, { name: "shared", active_count: 0, conflict_count: 0 }] });
    if (url.endsWith("/get")) return ok({ memory: duplicateMemory, has_unresolved_conflict: false });
    if (url.endsWith("/catalog")) return ok({ items: [{ ...duplicateMemory, content_preview: duplicateMemory.content }], next_cursor: null, total_count: 3 });
    throw new Error(`Unexpected URL ${url}`);
  }));
  assert.equal(duplicate.ok, true);
  assert.equal(duplicatePayload.operation, "copy");
  assert.equal(duplicatePayload.source_namespace, "personal");
  assert.equal(duplicatePayload.destination_namespace, "personal");
  assert.equal("confirm_move" in duplicatePayload, false);
  openTransferDialog(state, "move");
  const initialMoveKey = state.transferDialog.clientRequestId;
  assert.equal(state.transferDialog.operation, "move");
  assert.equal(setTransferDestination(state, "personal").ok, false);
  assert.equal((await confirmTransfer(state, async () => { throw new Error("Move must wait for explicit acknowledgment."); })).ok, false);
  assert.equal(state.transferDialog.uncertainTimeout, false);
  setTransferDestination(state, "shared");
  const changedDestinationKey = state.transferDialog.clientRequestId;
  assert.equal(setTransferDestination(state, "archive").ok, true);
  const originalKey = state.transferDialog.clientRequestId;
  assert.notEqual(changedDestinationKey, initialMoveKey);
  assert.notEqual(originalKey, changedDestinationKey);
  setTransferAcknowledged(state, true);
  let firstPayload;
  const timeoutResult = await confirmTransfer(state, jsonFetch((url, _init, body) => {
    assert.equal(url, "/braindump/api/transfer");
    firstPayload = body;
    return fail(504, "mutation_timeout_uncertain", "The transfer outcome is uncertain.");
  }));
  assert.equal(timeoutResult.ok, false);
  assert.equal(timeoutResult.uncertain, true);
  assert.equal(state.transferDialog.clientRequestId, originalKey);
  assert.equal(state.transferDialog.uncertainTimeout, true);
  assert.equal(firstPayload.operation, "move");
  assert.equal(firstPayload.confirm_move, true);
  assert.equal(firstPayload.client_request_id, originalKey);
  assert.equal(firstPayload.memory_id, "duplicate-id");
  assert.equal(setTransferDestination(state, "shared").ok, false);
  assert.equal((await requestNamespaceSwitch(state, "shared")).ok, false);
  assert.equal((await requestMemorySelection(state, "memory-1")).ok, false);
  assert.equal(openTransferDialog(state, "copy").ok, false);
  assert.equal(state.transferDialog.clientRequestId, originalKey);
  const retryPayloads = [];
  const fresh = memory({ id: "destination-id", namespace: "archive", revision: 1, content: "original content" });
  const retry = await confirmTransfer(state, jsonFetch((url, _init, body) => {
    retryPayloads.push({ url, body });
    if (url.endsWith("/transfer")) return ok({ operation: "move", source_memory_id: "duplicate-id", source_namespace: "personal", destination_namespace: "archive", source_deleted_at_commit: true, replayed: true, memory: fresh });
    if (url.endsWith("/namespaces")) return ok({ namespaces: [{ name: "personal", active_count: 1, conflict_count: 1 }, { name: "archive", active_count: 1, conflict_count: 0 }] });
    if (url.endsWith("/get")) return ok({ memory: fresh, has_unresolved_conflict: false });
    if (url.endsWith("/catalog")) return ok({ items: [{ ...fresh, content_preview: fresh.content }], next_cursor: null, total_count: 1 });
    throw new Error(`Unexpected URL ${url}`);
  }));
  assert.equal(retry.ok, true);
  assert.equal(retry.replayed, true);
  assert.equal(retryPayloads[0].body.client_request_id, originalKey);
  assert.equal(state.transferDialog, null);
  assert.equal(state.activeNamespace, "archive");
  assert.equal(state.loadedMemory.id, "destination-id");
  assert.equal(retryPayloads.some((entry) => entry.url.endsWith("/get") && entry.body.memory_id === "destination-id"), true);
});

test("w09_replayed_transfer_fetches_fresh_current_destination_detail_instead_of_trusting_historical_receipt", async () => {
  const state = setupState();
  state.loadedMemory = memory();
  state.selectedMemoryId = "memory-1";
  state.draft = { content: "original content", title: "Original title", titleCleared: false, kind: "fact", tags: ["one", "two"], confidence: 0.8, importance: 0.5, expires_at: "2030-01-01T00:00:00Z", expiresAtCleared: false };
  openTransferDialog(state, "copy");
  setTransferDestination(state, "archive");
  const historical = memory({ id: "destination-id", namespace: "archive", revision: 1, content: "at transfer time" });
  const current = memory({ id: "destination-id", namespace: "archive", revision: 3, content: "edited later" });
  const calls = [];
  const result = await confirmTransfer(state, jsonFetch((url, _init, body) => {
    calls.push({ url, body });
    if (url.endsWith("/transfer")) return ok({ operation: "copy", source_memory_id: "memory-1", source_namespace: "personal", destination_namespace: "archive", source_deleted_at_commit: false, replayed: true, memory: historical });
    if (url.endsWith("/namespaces")) return ok({ namespaces: [{ name: "personal", active_count: 2, conflict_count: 1 }, { name: "archive", active_count: 1, conflict_count: 0 }] });
    if (url.endsWith("/get")) return ok({ memory: current, has_unresolved_conflict: false });
    if (url.endsWith("/catalog")) return ok({ items: [{ ...current, content_preview: current.content }], next_cursor: null, total_count: 1 });
    throw new Error(`Unexpected URL ${url}`);
  }));
  assert.equal(result.ok, true);
  assert.equal(result.replayed, true);
  assert.equal(calls.some((call) => call.url.endsWith("/get") && call.body.memory_id === "destination-id"), true);
  assert.equal(state.loadedMemory.revision, 3);
  assert.equal(state.loadedMemory.content, "edited later");
  assert.notEqual(state.loadedMemory.content, state.lastTransfer.memory.content);
});
