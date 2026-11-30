import {
  confirmTransfer,
  createInitialState,
  describeReplication,
  inspectCurrentState,
  isDirty,
  loadList,
  loadReplicationLog,
  login,
  logout,
  nextPage,
  normalizeTags,
  openTransferDialog,
  previousPage,
  requestMemorySelection,
  requestNamespaceSwitch,
  discardConflictDraft,
  resolveConflict,
  resolveDirtyTransition,
  restoreSession,
  saveMemory,
  setFilters,
  setSearchMode,
  setSearchQuery,
  setTransferAcknowledged,
  setTransferDestination,
  updateDraft,
} from "./state.mjs";

const byId = (doc, id) => doc.getElementById(id);
const setText = (element, value) => {
  if (element) element.textContent = value == null ? "" : String(value);
};
const setHidden = (element, hidden) => {
  if (element) element.hidden = Boolean(hidden);
};

function createTextElement(doc, tag, className, text) {
  const node = doc.createElement(tag);
  if (className) node.className = className;
  node.textContent = text == null ? "" : String(text);
  return node;
}

function safeError(error, fallback = "Something went wrong.") {
  return typeof error?.message === "string" && error.message ? error.message : fallback;
}

function selectedValues(container) {
  return [...(container?.querySelectorAll('input[type="checkbox"]:checked') ?? [])].map((input) => input.value);
}

function setBusy(element, busy) {
  if (!element) return;
  element.disabled = Boolean(busy);
  element.setAttribute("aria-busy", busy ? "true" : "false");
}

const KIND_LABELS = { fact: "Fact", preference: "Preference", goal: "Goal", project: "Project", procedure: "Procedure", event: "Event", other: "Other" };
const dateTimeFormat = new Intl.DateTimeFormat(undefined, { dateStyle: "medium", timeStyle: "short" });
const dateTimeSecondsFormat = new Intl.DateTimeFormat(undefined, { day: "numeric", month: "short", hour: "2-digit", minute: "2-digit", second: "2-digit" });
const shortDateFormat = new Intl.DateTimeFormat(undefined, { day: "numeric", month: "short" });

function formatWith(format, iso) {
  const at = new Date(iso ?? "");
  return Number.isNaN(at.getTime()) ? "" : format.format(at);
}

/** Stored expiry is an ISO instant; the date-time field edits it in the viewer's time zone. */
function isoToLocalInput(iso) {
  const at = new Date(iso || "");
  if (!iso || Number.isNaN(at.getTime())) return "";
  const pad = (value) => String(value).padStart(2, "0");
  return `${at.getFullYear()}-${pad(at.getMonth() + 1)}-${pad(at.getDate())}T${pad(at.getHours())}:${pad(at.getMinutes())}:${pad(at.getSeconds())}`;
}

function localInputToIso(value) {
  const at = new Date(value || "");
  if (!value || Number.isNaN(at.getTime())) return "";
  return at.toISOString().replace(/\.\d{3}Z$/, "Z");
}

function percent(value) {
  const number = Number(value);
  return Number.isFinite(number) ? `${Math.round(number * 100)}%` : "";
}

function renderNamespaces(doc, state) {
  const list = byId(doc, "namespace-list");
  if (!list) return;
  list.replaceChildren();
  setText(byId(doc, "namespace-count"), state.authorizedNamespaces.length);
  for (const item of state.authorizedNamespaces) {
    const li = doc.createElement("li");
    const button = doc.createElement("button");
    button.type = "button";
    button.className = "namespace-button";
    button.dataset.namespace = item.name;
    button.setAttribute("aria-current", item.name === state.activeNamespace ? "true" : "false");
    const name = createTextElement(doc, "span", "namespace-name", item.name);
    const counts = doc.createElement("span");
    counts.className = "namespace-counts";
    const active = createTextElement(doc, "span", "active-count", item.active_count);
    active.setAttribute("aria-label", `${item.active_count} active memories`);
    // Conflict counts stay visible whenever there are any, even for an otherwise empty namespace.
    if (item.conflict_count > 0) {
      const conflicts = createTextElement(doc, "span", "conflict-count", `${item.conflict_count} ${item.conflict_count === 1 ? "conflict" : "conflicts"}`);
      conflicts.setAttribute("aria-label", `${item.conflict_count} unresolved conflicts`);
      counts.append(conflicts);
    }
    counts.append(active);
    button.append(name, counts);
    li.append(button);
    list.append(li);
  }
  if (state.authorizedNamespaces.length === 0) {
    list.append(createTextElement(doc, "li", "empty-hint", "No namespaces are available for this session."));
  }
}

function renderTags(doc, list, tags, onRemove, className = "chip-list") {
  if (!list) return;
  list.replaceChildren();
  list.className = className;
  for (const tag of normalizeTags(tags)) {
    const li = doc.createElement("li");
    li.className = "chip";
    li.append(createTextElement(doc, "span", "", tag));
    if (onRemove) {
      const remove = createTextElement(doc, "button", "chip-remove", "×");
      remove.type = "button";
      remove.setAttribute("aria-label", `Remove tag ${tag}`);
      remove.addEventListener("click", () => onRemove(tag));
      li.append(remove);
    }
    list.append(li);
  }
}

function renderList(doc, state, onSelect) {
  const list = byId(doc, "memory-list");
  if (!list) return;
  list.replaceChildren();
  if (state.listItems.length === 0) {
    const message = state.listError ? "No results could be loaded." : "No memories match this view.";
    const empty = createTextElement(doc, "li", "empty-hint", message);
    empty.setAttribute("role", "option");
    empty.setAttribute("aria-selected", "false");
    list.append(empty);
  }
  for (const item of state.listItems) {
    if (!item || typeof item.id !== "string") continue;
    const li = doc.createElement("li");
    li.setAttribute("role", "option");
    li.setAttribute("aria-selected", item.id === state.selectedMemoryId ? "true" : "false");
    li.tabIndex = 0;
    li.className = "memory-item-button";
    const preview = item.content_preview ?? item.content ?? "";
    const head = doc.createElement("span");
    head.className = "memory-head";
    head.append(
      createTextElement(doc, "span", item.title ? "memory-title" : "memory-title is-untitled", item.title || "Untitled"),
      createTextElement(doc, "span", "memory-date", formatWith(shortDateFormat, item.updated_at)),
    );
    const meta = doc.createElement("span");
    meta.className = "memory-meta";
    const dot = doc.createElement("span");
    dot.className = `kind-dot kind-${KIND_LABELS[item.kind] ? item.kind : "other"}`;
    dot.setAttribute("aria-hidden", "true");
    meta.append(
      dot,
      createTextElement(doc, "span", "memory-kind", KIND_LABELS[item.kind] ?? item.kind ?? ""),
      createTextElement(doc, "span", "memory-tags", normalizeTags(item.tags).join(", ")),
    );
    if (item.has_unresolved_conflict) meta.append(createTextElement(doc, "span", "conflict-pill", "Conflict"));
    li.append(head, createTextElement(doc, "span", "memory-preview", preview), meta);
    li.addEventListener("click", () => onSelect(item.id));
    li.addEventListener("keydown", (event) => {
      if (event.key === "Enter" || event.key === " ") {
        event.preventDefault();
        onSelect(item.id);
      }
    });
    list.append(li);
  }
  setText(byId(doc, "total-count-label"), `${state.totalCount} ${state.totalCount === 1 ? "memory" : "memories"}`);
  const previous = byId(doc, "pagination-prev");
  const next = byId(doc, "pagination-next");
  if (previous) previous.disabled = !state.pagination.hasPrevious;
  if (next) next.disabled = !state.pagination.hasNext;
  const feedback = byId(doc, "search-feedback-banner");
  if (feedback) {
    const content = state.listError && state.searchFeedback.error !== state.listError
      ? safeError(state.listError, state.searchFeedback.message)
      : state.searchFeedback.message;
    setText(feedback, content || "Catalog browse");
    feedback.dataset.degraded = state.searchFeedback.isDegraded ? "true" : "false";
    feedback.dataset.error = state.searchFeedback.error || state.listError ? "true" : "false";
  }
}

function renderEditor(doc, state, handlers) {
  const form = byId(doc, "editor-form");
  const empty = byId(doc, "editor-empty-state");
  const memory = state.loadedMemory;
  const draft = state.draft;
  setHidden(form, !memory || !draft);
  setHidden(empty, Boolean(memory && draft));
  if (!memory || !draft) {
    const emptyMessage = empty?.querySelector("p");
    setText(emptyMessage, state.statusMessage || "Choose an item from the list to inspect or edit it.");
    setText(byId(doc, "editor-status-banner"), state.statusMessage);
    return;
  }
  const titleInput = byId(doc, "editor-title-input");
  const titleClear = byId(doc, "editor-title-clear");
  const contentInput = byId(doc, "editor-content-input");
  const kindInput = byId(doc, "editor-kind-select");
  const confidenceInput = byId(doc, "editor-confidence-input");
  const importanceInput = byId(doc, "editor-importance-input");
  const expiresInput = byId(doc, "editor-expires-input");
  const expiresClear = byId(doc, "editor-expires-clear");
  if (titleInput && doc.activeElement !== titleInput) titleInput.value = draft.titleCleared ? "" : draft.title;
  if (titleClear) titleClear.checked = Boolean(draft.titleCleared);
  if (titleInput) titleInput.disabled = Boolean(draft.titleCleared);
  if (contentInput && doc.activeElement !== contentInput) contentInput.value = draft.content;
  if (kindInput && doc.activeElement !== kindInput) kindInput.value = draft.kind;
  if (confidenceInput && doc.activeElement !== confidenceInput) confidenceInput.value = String(draft.confidence);
  if (importanceInput && doc.activeElement !== importanceInput) importanceInput.value = String(draft.importance);
  if (expiresInput && doc.activeElement !== expiresInput) expiresInput.value = draft.expiresAtCleared ? "" : isoToLocalInput(draft.expires_at);
  setText(byId(doc, "editor-confidence-output"), percent(draft.confidence));
  setText(byId(doc, "editor-importance-output"), percent(draft.importance));
  if (expiresClear) expiresClear.checked = Boolean(draft.expiresAtCleared);
  if (expiresInput) expiresInput.disabled = Boolean(draft.expiresAtCleared);
  setText(byId(doc, "editor-kind-badge"), draft.kind);
  setText(byId(doc, "meta-id"), memory.id);
  setText(byId(doc, "meta-namespace"), memory.namespace);
  setText(byId(doc, "meta-revision"), memory.revision);
  setText(byId(doc, "meta-provenance"), memory.provenance);
  setText(byId(doc, "meta-source-client"), memory.source_client);
  setText(byId(doc, "meta-created-at"), formatWith(dateTimeFormat, memory.created_at) || memory.created_at);
  setText(byId(doc, "meta-updated-at"), formatWith(dateTimeFormat, memory.updated_at) || memory.updated_at);
  setText(byId(doc, "meta-conflict-badge"), memory.has_unresolved_conflict ? "Unresolved conflict" : "No unresolved conflict");
  const dirty = isDirty(state);
  const save = byId(doc, "save-button");
  if (save && save.getAttribute("aria-busy") !== "true") save.disabled = !dirty;
  const discard = byId(doc, "discard-button");
  if (discard) discard.disabled = !dirty;
  const dirtyStatus = byId(doc, "editor-dirty-status");
  if (dirtyStatus) {
    setText(dirtyStatus, dirty ? "Unsaved changes" : `Saved, revision ${memory.revision}`);
    dirtyStatus.dataset.dirty = dirty ? "true" : "false";
  }
  const errorBox = byId(doc, "editor-status-banner");
  const fieldErrors = Object.entries(state.fieldErrors);
  const errorFields = {
    content: "editor-content-input",
    title: "editor-title-input",
    kind: "editor-kind-select",
    tags: "editor-tag-input",
    confidence: "editor-confidence-input",
    importance: "editor-importance-input",
    expires_at: "editor-expires-input",
  };
  for (const [field, controlId] of Object.entries(errorFields)) {
    const control = byId(doc, controlId);
    if (!control) continue;
    const errorId = `validation-${field}`;
    let note = byId(doc, errorId);
    if (!note) {
      note = doc.createElement("p");
      note.id = errorId;
      note.className = "field-error";
      note.setAttribute("role", "alert");
      control.insertAdjacentElement("afterend", note);
    }
    const message = state.fieldErrors[field];
    setText(note, message || "");
    setHidden(note, !message);
    if (message) {
      control.setAttribute("aria-invalid", "true");
      control.setAttribute("aria-describedby", errorId);
    } else {
      control.removeAttribute("aria-invalid");
      control.removeAttribute("aria-describedby");
    }
  }
  const message = fieldErrors.map(([field, text]) => `${field}: ${text}`).join(" ")
    || state.statusMessage
    || state.updateUncertainty?.message;
  setText(errorBox, message);
  setHidden(errorBox, !message);
  const conflictActions = byId(doc, "conflict-actions");
  setHidden(conflictActions, !state.conflictState);
  setHidden(byId(doc, "conflict-discard-draft-button"), !state.conflictState?.reloadedMemory);
  const comparison = byId(doc, "conflict-draft-comparison");
  if (comparison) {
    setHidden(comparison, !state.conflictState?.reloadedMemory);
    comparison.textContent = state.conflictState?.reloadedMemory
      ? JSON.stringify({ savedDraft: state.conflictState.savedDraft, currentRecord: state.conflictState.reloadedMemory }, null, 2)
      : "";
  }
  if (state.conflictState) {
    const description = conflictActions?.querySelector("p");
    const current = state.conflictState.currentRevision == null ? "unknown" : state.conflictState.currentRevision;
    setText(description, `${state.conflictState.message} Current revision: ${current}. Your draft is preserved; nothing will be overwritten automatically.`);
  }
  const uncertaintyAction = byId(doc, "uncertainty-inspect-button");
  if (uncertaintyAction) setHidden(uncertaintyAction, !state.updateUncertainty?.outcomeUncertain);
  renderTags(doc, byId(doc, "editor-tags-chips"), draft.tags, (tag) => {
    updateDraft(state, { tags: draft.tags.filter((item) => item !== tag) });
    handlers.render();
  }, "chip-list");
}

function renderTransferDialog(doc, state) {
  const dialog = byId(doc, "transfer-dialog");
  const transfer = state.transferDialog;
  setHidden(dialog, !transfer);
  if (!transfer) return;
  setText(byId(doc, "transfer-source-namespace"), transfer.sourceNamespace);
  const requestId = byId(doc, "transfer-request-id");
  if (requestId) requestId.value = transfer.clientRequestId;
  const select = byId(doc, "transfer-destination-select");
  if (select) {
    const current = transfer.destinationNamespace;
    select.disabled = transfer.mode === "duplicate";
    select.replaceChildren();
    for (const item of state.authorizedNamespaces) {
      if (transfer.mode === "move" && item.name === transfer.sourceNamespace) continue;
      const option = doc.createElement("option");
      option.value = item.name;
      option.textContent = item.name;
      select.append(option);
    }
    if (current && state.authorizedNamespaces.some((item) => item.name === current)) select.value = current;
  }
  const explanation = byId(doc, "transfer-operation-explanation");
  if (explanation) {
    let message;
    if (transfer.mode === "duplicate") message = `The original stays in ${transfer.sourceNamespace}. A new UUIDv7 copy will be created in the same namespace.`;
    else if (transfer.mode === "move") message = `Move tombstones the source in ${transfer.sourceNamespace} and creates a new UUIDv7 destination record at revision 1.`;
    else message = `The original remains in ${transfer.sourceNamespace}. A new UUIDv7 record will be created in ${transfer.destinationNamespace || "the selected namespace"}; no existing record is overwritten.`;
    if (transfer.uncertainTimeout) message += ` ${transfer.message} Retry uses the same request ID.`;
    setText(explanation, message);
  }
  let acknowledgement = byId(doc, "transfer-move-acknowledgement");
  if (!acknowledgement && dialog) {
    acknowledgement = doc.createElement("label");
    acknowledgement.id = "transfer-move-acknowledgement";
    acknowledgement.className = "inline-check";
    const checkbox = doc.createElement("input");
    checkbox.type = "checkbox";
    checkbox.id = "transfer-move-acknowledged";
    const label = doc.createElement("span");
    label.textContent = "I understand the source will be tombstoned and a new destination ID created.";
    acknowledgement.append(checkbox, label);
    const actions = dialog.querySelector(".dialog-actions");
    if (actions) dialog.insertBefore(acknowledgement, actions);
    checkbox.addEventListener("change", () => setTransferAcknowledged(state, checkbox.checked));
  }
  setHidden(acknowledgement, transfer.mode !== "move");
  const ackInput = byId(doc, "transfer-move-acknowledged");
  if (ackInput) ackInput.checked = Boolean(transfer.acknowledged);
  const confirm = byId(doc, "transfer-confirm-button");
  if (confirm) {
    confirm.textContent = transfer.uncertainTimeout ? "Retry same operation" : "Confirm transfer";
    confirm.disabled = !transfer.destinationNamespace || (transfer.mode === "move" && !transfer.acknowledged);
  }
}

function renderReplication(doc, state) {
  const view = describeReplication(state.replication);
  const button = byId(doc, "replication-button");
  if (button) {
    setText(byId(doc, "replication-button-label"), view.buttonLabel);
    button.setAttribute("aria-label", `${view.buttonLabel}. Open the replication log.`);
    button.dataset.tone = view.buttonTone;
  }
  const dialog = byId(doc, "replication-dialog");
  setHidden(dialog, !state.replication.open);
  if (!dialog || !state.replication.open) return;
  setText(byId(doc, "replication-error"), view.error);
  setHidden(byId(doc, "replication-error"), !view.error);
  const refresh = byId(doc, "replication-refresh-button");
  if (refresh) {
    refresh.disabled = state.replication.loading;
    setText(refresh, state.replication.loading ? "Refreshing…" : "Refresh");
  }
  setText(byId(doc, "replication-last-value"), view.lastValue);
  setText(byId(doc, "replication-last-detail"), [formatWith(dateTimeSecondsFormat, view.lastAt), view.lastDetail].filter(Boolean).join(" · "));
  setText(byId(doc, "replication-sent-label"), view.sentLabel);
  setText(byId(doc, "replication-received-label"), view.receivedLabel);
  setText(byId(doc, "replication-sent-column"), view.sentLabel);
  setText(byId(doc, "replication-received-column"), view.receivedLabel);
  setText(byId(doc, "replication-sent-value"), view.sentValue);
  setText(byId(doc, "replication-received-value"), view.receivedValue);
  setText(byId(doc, "replication-sent-detail"), view.totalsDetail);
  setText(byId(doc, "replication-received-detail"), view.totalsDetail);
  setText(byId(doc, "replication-footnote"), view.footnote);
  setHidden(byId(doc, "replication-footnote"), !view.footnote);
  const body = byId(doc, "replication-rows");
  if (body) {
    body.replaceChildren();
    for (const row of view.rows) {
      const tr = doc.createElement("tr");
      const when = formatWith(dateTimeSecondsFormat, row.at);
      const since = formatWith(dateTimeSecondsFormat, row.since);
      const number = (value) => {
        const cell = createTextElement(doc, "td", value > 0 ? "num" : "num is-zero", row.failed ? "–" : value);
        return cell;
      };
      const conflicts = number(row.conflicts);
      if (row.conflicts > 0) conflicts.className = "num has-conflicts";
      const result = doc.createElement("td");
      const label = createTextElement(doc, "span", "run-result", row.result);
      label.dataset.tone = row.tone;
      result.append(label);
      tr.append(createTextElement(doc, "td", "", since ? `${since} to ${when}` : when), number(row.sent), number(row.received), conflicts, result);
      body.append(tr);
    }
  }
  const empty = byId(doc, "replication-empty");
  setHidden(empty, view.rows.length > 0);
  setText(empty, view.available ? "No changes have been copied yet." : state.replication.loading ? "Loading the replication log…" : "The replication log is not available.");
}

export function renderApp(doc, state, handlers = { render: () => {}, loadList: () => {}, selectMemory: () => {} }) {
  setHidden(byId(doc, "login-view"), state.authenticated);
  setHidden(byId(doc, "workspace-view"), !state.authenticated);
  setText(byId(doc, "active-namespace-badge"), state.activeNamespace || "Choose a namespace");
  setText(byId(doc, "session-status"), state.authenticated ? "Signed in" : "Signed out");
  renderNamespaces(doc, state);
  const kinds = byId(doc, "filter-kinds");
  if (kinds) {
    for (const input of kinds.querySelectorAll('input[type="checkbox"]')) {
      input.checked = state.filters.kinds.includes(input.value);
    }
  }
  const includeExpired = byId(doc, "filter-include-expired");
  if (includeExpired) includeExpired.checked = state.filters.includeExpired;
  renderTags(doc, byId(doc, "active-tag-filters"), state.filters.tags, (tag) => {
    setFilters(state, { tags: state.filters.tags.filter((item) => item !== tag) });
    handlers.render();
    handlers.loadList();
  });
  for (const input of byId(doc, "search-mode-select")?.querySelectorAll('input[type="radio"]') ?? []) {
    input.checked = input.value === state.searchMode;
  }
  const query = byId(doc, "search-query-input");
  if (query && doc.activeElement !== query) query.value = state.searchQuery;
  renderList(doc, state, handlers.selectMemory);
  renderEditor(doc, state, handlers);
  renderTransferDialog(doc, state);
  renderReplication(doc, state);
  const dirtyDialog = byId(doc, "dirty-draft-dialog");
  setHidden(dirtyDialog, !state.pendingTransition);
  const banner = byId(doc, "search-feedback-banner");
  if (banner) banner.setAttribute("aria-live", "polite");
}

function ensureConflictDiscardButton(doc) {
  const panel = byId(doc, "conflict-actions");
  if (!panel || byId(doc, "conflict-discard-draft-button")) return;
  const button = createTextElement(doc, "button", "button", "Discard saved draft");
  button.id = "conflict-discard-draft-button";
  button.type = "button";
  button.hidden = true;
  byId(doc, "conflict-cancel-button")?.insertAdjacentElement("beforebegin", button);
}

export function createController(doc, fetchImpl = globalThis.fetch) {
  if (!doc || typeof doc.getElementById !== "function") return null;
  const state = createInitialState();
  let tagFilterDraft = "";
  let editorTagDraft = "";
  let activeModal = null;
  let focusBeforeModal = null;
  if (!byId(doc, "filter-include-expired")) {
    const aside = byId(doc, "sidebar-pane");
    const section = doc.createElement("section");
    section.className = "filter-section";
    const heading = createTextElement(doc, "h2", "", "Expiry");
    const label = doc.createElement("label");
    const checkbox = doc.createElement("input");
    checkbox.id = "filter-include-expired";
    checkbox.type = "checkbox";
    label.append(checkbox, doc.createTextNode(" Include expired memories"));
    section.append(heading, label);
    aside?.append(section);
  }
  const render = () => {
    renderApp(doc, state, handlers);
    const nextModal = state.pendingTransition ? "dirty-draft-dialog"
      : state.transferDialog ? "transfer-dialog"
      : state.replication.open ? "replication-dialog" : null;
    if (nextModal !== activeModal) {
      if (nextModal) {
        if (!activeModal) focusBeforeModal = doc.activeElement;
        const modal = byId(doc, nextModal);
        const first = modal?.querySelector("button:not([disabled]), input:not([disabled]), select:not([disabled])");
        first?.focus();
      } else if (focusBeforeModal?.isConnected) {
        focusBeforeModal.focus();
        focusBeforeModal = null;
      }
      activeModal = nextModal;
    }
  };
  const loadCurrentList = async () => {
    render();
    try {
      await loadList(state, fetchImpl);
    } finally {
      render();
    }
  };
  const selectMemory = async (memoryId) => {
    const result = await requestMemorySelection(state, memoryId, fetchImpl);
    if (result.guarded) {
      render();
      return;
    }
    if (result.ok && result.unchanged) return;
    render();
  };
  const handlers = { render, loadList: loadCurrentList, selectMemory };

  doc.addEventListener("keydown", async (event) => {
    if (!activeModal) return;
    const modal = byId(doc, activeModal);
    if (event.key === "Escape") {
      event.preventDefault();
      if (activeModal === "dirty-draft-dialog") {
        await resolveDirtyTransition(state, "cancel", fetchImpl);
      } else if (activeModal === "replication-dialog") {
        state.replication.open = false;
      } else if (state.transferDialog?.uncertainTimeout) {
        state.statusMessage = "Retry the original transfer before closing this dialog.";
      } else {
        state.transferDialog = null;
      }
      render();
      return;
    }
    if (event.key !== "Tab" || !modal) return;
    const focusable = [...modal.querySelectorAll('button:not([disabled]), input:not([disabled]):not([type="hidden"]), select:not([disabled]), a[href], [tabindex]:not([tabindex="-1"])')]
      .filter((element) => !element.hidden && element.getAttribute("aria-hidden") !== "true");
    if (!focusable.length) {
      event.preventDefault();
      modal.focus?.();
      return;
    }
    const first = focusable[0];
    const last = focusable[focusable.length - 1];
    if (event.shiftKey && (doc.activeElement === first || !modal.contains(doc.activeElement))) {
      event.preventDefault();
      last.focus();
    } else if (!event.shiftKey && (doc.activeElement === last || !modal.contains(doc.activeElement))) {
      event.preventDefault();
      first.focus();
    }
  });

  let uncertaintyButton = byId(doc, "uncertainty-inspect-button");
  if (!uncertaintyButton) {
    uncertaintyButton = doc.createElement("button");
    uncertaintyButton.id = "uncertainty-inspect-button";
    uncertaintyButton.type = "button";
    uncertaintyButton.className = "button";
    uncertaintyButton.textContent = "Inspect current version";
    byId(doc, "editor-status-banner")?.insertAdjacentElement("afterend", uncertaintyButton);
  }
  uncertaintyButton.addEventListener("click", async () => {
    await inspectCurrentState(state, fetchImpl);
    render();
  });

  byId(doc, "login-form")?.addEventListener("submit", async (event) => {
    event.preventDefault();
    const secret = byId(doc, "login-secret-input")?.value ?? "";
    const button = event.currentTarget.querySelector('button[type="submit"]');
    setBusy(button, true);
    setHidden(byId(doc, "login-error"), true);
    const result = await login(state, secret, fetchImpl);
    if (byId(doc, "login-secret-input")) byId(doc, "login-secret-input").value = "";
    setBusy(button, false);
    if (!result.ok) {
      setText(byId(doc, "login-error"), safeError(result.error, "Sign-in failed."));
      setHidden(byId(doc, "login-error"), false);
      return;
    }
    if (!state.activeNamespace && state.authorizedNamespaces.length) {
      await requestNamespaceSwitch(state, state.authorizedNamespaces[0].name, fetchImpl);
      await loadCurrentList();
    }
    render();
    byId(doc, "search-query-input")?.focus();
    void refreshReplication();
  });

  byId(doc, "logout-button")?.addEventListener("click", async () => {
    if (state.transferDialog?.uncertainTimeout) {
      state.statusMessage = "Retry the original transfer before signing out so its operation ID is not lost.";
      render();
      return;
    }
    const button = byId(doc, "logout-button");
    setBusy(button, true);
    try {
      await logout(state, fetchImpl);
    } catch (error) {
      state.statusMessage = safeError(error, "Sign out failed.");
    }
    setBusy(button, false);
    render();
    byId(doc, "login-secret-input")?.focus();
  });

  byId(doc, "namespace-list")?.addEventListener("click", async (event) => {
    const button = event.target.closest("button[data-namespace]");
    if (!button) return;
    const result = await requestNamespaceSwitch(state, button.dataset.namespace, fetchImpl);
    if (result.guarded) {
      render();
      return;
    }
    if (result.ok && !result.unchanged) await loadCurrentList();
    else render();
  });

  byId(doc, "filter-kinds")?.addEventListener("change", () => {
    setFilters(state, { kinds: selectedValues(byId(doc, "filter-kinds")) });
    void loadCurrentList();
  });
  byId(doc, "filter-include-expired")?.addEventListener("change", (event) => {
    setFilters(state, { includeExpired: event.currentTarget.checked });
    void loadCurrentList();
  });

  const tagInput = byId(doc, "filter-tags-input");
  const addFilterTag = () => {
    const tag = tagFilterDraft.trim();
    if (!tag) return;
    setFilters(state, { tags: [...state.filters.tags, tag] });
    tagFilterDraft = "";
    if (tagInput) tagInput.value = "";
    void loadCurrentList();
  };
  tagInput?.addEventListener("input", () => { tagFilterDraft = tagInput.value; });
  tagInput?.addEventListener("keydown", (event) => {
    if (event.key === "Enter") { event.preventDefault(); addFilterTag(); }
  });
  byId(doc, "add-filter-tag-button")?.addEventListener("click", addFilterTag);
  byId(doc, "clear-filters-button")?.addEventListener("click", () => {
    setFilters(state, { kinds: [], tags: [], includeExpired: false });
    for (const input of byId(doc, "filter-kinds")?.querySelectorAll('input[type="checkbox"]') ?? []) input.checked = false;
    if (byId(doc, "filter-include-expired")) byId(doc, "filter-include-expired").checked = false;
    void loadCurrentList();
  });

  byId(doc, "search-form")?.addEventListener("submit", (event) => {
    event.preventDefault();
    setSearchQuery(state, byId(doc, "search-query-input")?.value ?? "");
    void loadCurrentList();
  });
  byId(doc, "search-query-input")?.addEventListener("input", (event) => {
    setSearchQuery(state, event.currentTarget.value);
  });
  byId(doc, "search-mode-select")?.addEventListener("change", (event) => {
    setSearchMode(state, event.target.value);
    void loadCurrentList();
  });
  byId(doc, "clear-search-button")?.addEventListener("click", () => {
    setSearchQuery(state, "");
    if (byId(doc, "search-query-input")) byId(doc, "search-query-input").value = "";
    void loadCurrentList();
  });

  byId(doc, "pagination-next")?.addEventListener("click", () => {
    if (nextPage(state)) void loadCurrentList();
  });
  byId(doc, "pagination-prev")?.addEventListener("click", () => {
    if (previousPage(state)) void loadCurrentList();
  });

  const editorBindings = [
    ["editor-title-input", "title"], ["editor-content-input", "content"], ["editor-kind-select", "kind"],
    ["editor-confidence-input", "confidence"], ["editor-importance-input", "importance"], ["editor-expires-input", "expires_at"],
  ];
  const draftValue = (field, raw) => {
    if (field === "confidence" || field === "importance") return Number(raw);
    if (field === "expires_at") return localInputToIso(raw);
    return raw;
  };
  for (const [id, field] of editorBindings) {
    for (const type of ["input", "change"]) {
      byId(doc, id)?.addEventListener(type, (event) => {
        updateDraft(state, { [field]: draftValue(field, event.currentTarget.value) });
        state.fieldErrors = {};
        render();
      });
    }
  }
  for (const [id, field, clearFlag] of [
    ["editor-title-input", "title", "titleCleared"],
    ["editor-expires-input", "expires_at", "expiresAtCleared"],
  ]) {
    byId(doc, id)?.addEventListener("blur", () => {
      const value = state.draft?.[field];
      if (state.draft && !state.draft[clearFlag] && typeof value === "string" && value.trim() === "") {
        const canonical = state.loadedMemory?.[field] ?? "";
        updateDraft(state, { [field]: canonical });
        render();
      }
    });
  }
  byId(doc, "editor-title-clear")?.addEventListener("change", (event) => {
    updateDraft(state, { titleCleared: event.currentTarget.checked });
    if (byId(doc, "editor-title-input")) byId(doc, "editor-title-input").value = event.currentTarget.checked ? "" : state.loadedMemory?.title ?? "";
    render();
  });
  byId(doc, "editor-expires-clear")?.addEventListener("change", (event) => {
    updateDraft(state, { expiresAtCleared: event.currentTarget.checked });
    if (byId(doc, "editor-expires-input")) byId(doc, "editor-expires-input").value = event.currentTarget.checked ? "" : isoToLocalInput(state.loadedMemory?.expires_at);
    render();
  });
  byId(doc, "editor-clear-tags-button")?.addEventListener("click", () => {
    updateDraft(state, { tags: [] });
    render();
  });
  const editorTagInput = byId(doc, "editor-tag-input");
  const addEditorTag = () => {
    const tag = editorTagDraft.trim();
    if (!tag) return;
    updateDraft(state, { tags: [...(state.draft?.tags ?? []), tag] });
    editorTagDraft = "";
    if (editorTagInput) editorTagInput.value = "";
    render();
  };
  editorTagInput?.addEventListener("input", () => { editorTagDraft = editorTagInput.value; });
  editorTagInput?.addEventListener("keydown", (event) => {
    if (event.key === "Enter") { event.preventDefault(); addEditorTag(); }
  });
  byId(doc, "editor-add-tag-button")?.addEventListener("click", addEditorTag);

  byId(doc, "editor-form")?.addEventListener("submit", async (event) => {
    event.preventDefault();
    const button = byId(doc, "save-button");
    setBusy(button, true);
    await saveMemory(state, fetchImpl);
    setBusy(button, false);
    render();
  });
  byId(doc, "discard-button")?.addEventListener("click", () => {
    if (!state.loadedMemory) return;
    state.draft = {
      content: state.loadedMemory.content ?? "", title: state.loadedMemory.title ?? "", titleCleared: false,
      kind: state.loadedMemory.kind ?? "fact", tags: normalizeTags(state.loadedMemory.tags),
      confidence: state.loadedMemory.confidence ?? 1, importance: state.loadedMemory.importance ?? 0,
      expires_at: state.loadedMemory.expires_at ?? "", expiresAtCleared: false,
    };
    state.fieldErrors = {};
    state.conflictState = null;
    state.updateUncertainty = null;
    state.statusMessage = "Draft changes discarded.";
    render();
  });

  byId(doc, "dirty-save-button")?.addEventListener("click", async () => {
    const result = await resolveDirtyTransition(state, "save", fetchImpl);
    if (!result.ok) state.statusMessage = safeError(result.error, "Save failed; the transition was cancelled.");
    render();
    if (result.ok) {
      if (state.pendingTransition == null && state.activeNamespace) await loadCurrentList();
    }
  });
  byId(doc, "dirty-discard-button")?.addEventListener("click", async () => {
    await resolveDirtyTransition(state, "discard", fetchImpl);
    render();
    if (state.activeNamespace) await loadCurrentList();
  });
  byId(doc, "dirty-cancel-button")?.addEventListener("click", async () => {
    await resolveDirtyTransition(state, "cancel", fetchImpl);
    render();
  });

  byId(doc, "conflict-reload-button")?.addEventListener("click", async () => {
    await resolveConflict(state, "reload", fetchImpl);
    render();
  });
  byId(doc, "conflict-inspect-button")?.addEventListener("click", async () => {
    const result = await resolveConflict(state, "inspect", fetchImpl);
    if (result.ok) {
      const panel = byId(doc, "conflict-actions");
      let comparison = byId(doc, "conflict-draft-comparison");
      if (!comparison && panel) {
        comparison = doc.createElement("pre");
        comparison.id = "conflict-draft-comparison";
        comparison.setAttribute("aria-label", "Saved draft for comparison");
        panel.append(comparison);
      }
      if (comparison) comparison.textContent = JSON.stringify({ savedDraft: result.savedDraft, currentRecord: state.loadedMemory }, null, 2);
    }
    render();
  });
  byId(doc, "conflict-cancel-button")?.addEventListener("click", async () => {
    await resolveConflict(state, "cancel", fetchImpl);
    state.statusMessage = "Conflict dismissed. Your draft is unchanged.";
    render();
  });
  ensureConflictDiscardButton(doc);
  byId(doc, "conflict-discard-draft-button")?.addEventListener("click", () => {
    const result = discardConflictDraft(state);
    if (!result.ok) state.statusMessage = result.error;
    render();
  });
  const openTransfer = (mode) => {
    const result = openTransferDialog(state, mode);
    if (result.guarded) {
      render();
      return;
    }
    if (!result.ok) state.statusMessage = result.error;
    render();
  };
  byId(doc, "duplicate-button")?.addEventListener("click", () => openTransfer("duplicate"));
  byId(doc, "copy-namespace-button")?.addEventListener("click", () => openTransfer("copy"));
  byId(doc, "move-namespace-button")?.addEventListener("click", () => openTransfer("move"));
  byId(doc, "transfer-destination-select")?.addEventListener("change", (event) => {
    const result = setTransferDestination(state, event.currentTarget.value);
    if (!result.ok) state.statusMessage = result.error;
    render();
  });
  byId(doc, "transfer-cancel-button")?.addEventListener("click", () => {
    if (state.transferDialog?.uncertainTimeout) {
      state.statusMessage = "Retry the original request with its existing ID before closing this dialog.";
      render();
      return;
    }
    state.transferDialog = null;
    render();
  });
  byId(doc, "transfer-confirm-button")?.addEventListener("click", async (event) => {
    setBusy(event.currentTarget, true);
    const result = await confirmTransfer(state, fetchImpl);
    setBusy(event.currentTarget, false);
    if (!result.ok) state.statusMessage = safeError(result.error, "Transfer did not complete.");
    render();
  });

  const refreshReplication = async () => {
    if (!state.authenticated) return;
    const pending = loadReplicationLog(state, fetchImpl);
    render();
    await pending;
    render();
  };
  byId(doc, "replication-button")?.addEventListener("click", () => {
    state.replication.open = true;
    void refreshReplication();
  });
  byId(doc, "replication-refresh-button")?.addEventListener("click", () => void refreshReplication());
  byId(doc, "replication-close-button")?.addEventListener("click", () => {
    state.replication.open = false;
    render();
  });
  byId(doc, "replication-dialog")?.addEventListener("click", (event) => {
    if (event.target !== event.currentTarget) return;
    state.replication.open = false;
    render();
  });

  byId(doc, "new-memory-button")?.addEventListener("click", () => {
    state.statusMessage = "New-memory creation is not available in this editing flow.";
    render();
  });

  const initialize = async () => {
    const result = await restoreSession(state, fetchImpl);
    if (result.ok && result.authenticated) {
      if (!state.activeNamespace && state.authorizedNamespaces.length > 0) {
        await requestNamespaceSwitch(state, state.authorizedNamespaces[0].name, fetchImpl);
        await loadCurrentList();
      }
    }
    render();
    if (!state.authenticated) byId(doc, "login-secret-input")?.focus();
    void refreshReplication();
    // Keep the "replicated … ago" label honest without a reload; skip while the tab is hidden.
    globalThis.setInterval?.(() => {
      if (doc.visibilityState === "hidden") return;
      void refreshReplication();
    }, 60_000);
  };
  render();
  return { state, initialize, render, loadList: loadCurrentList };
}

if (typeof document !== "undefined") {
  const initializeBrowserApp = () => {
    const controller = createController(document);
    if (controller) void controller.initialize();
  };
  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", initializeBrowserApp, { once: true });
  else initializeBrowserApp();
}
