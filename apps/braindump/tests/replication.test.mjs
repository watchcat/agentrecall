import test from "node:test";
import assert from "node:assert/strict";
import {
  createInitialState,
  describeReplication,
  formatRelativeTime,
  loadReplicationLog,
} from "../static/js/state.mjs";

const NOW = Date.parse("2026-11-30T13:36:00.000Z");

function logResponse(overrides = {}) {
  return {
    replica_id: "cloud-a",
    peer_replica_id: "local-a",
    last_successful_sync_at: "2026-11-30T13:35:58.000Z",
    sent_last_24h: 18,
    received_last_24h: 63,
    unresolved_conflicts: 1,
    runs: [
      { started_at: "2026-11-30T13:32:00.000Z", finished_at: "2026-11-30T13:32:00.000Z", peer_replica_id: "local-a", role: "responder", outcome: "completed", sent_count: 5, received_count: 18, conflict_count: 0, error_kind: null, repeat_count: 1 },
      { started_at: "2026-11-30T13:02:00.000Z", finished_at: "2026-11-30T13:02:00.000Z", peer_replica_id: "local-a", role: "responder", outcome: "completed", sent_count: 0, received_count: 3, conflict_count: 1, error_kind: null, repeat_count: 1 },
      { started_at: "2026-11-30T12:40:00.000Z", finished_at: "2026-11-30T12:47:00.000Z", peer_replica_id: "local-a", role: "initiator", outcome: "failed", sent_count: 0, received_count: 0, conflict_count: 0, error_kind: "peer_timeout", repeat_count: 84 },
    ],
    ...overrides,
  };
}

function fetchReturning(status, payload, calls = []) {
  return async (path, init) => {
    calls.push({ path, method: init.method, headers: init.headers });
    return { ok: status >= 200 && status < 300, status, json: async () => payload };
  };
}

test("relative_time_is_coarse_and_rejects_bad_input", () => {
  assert.equal(formatRelativeTime("2026-11-30T13:35:58.000Z", NOW), "just now");
  assert.equal(formatRelativeTime("2026-11-30T13:32:00.000Z", NOW), "4 min ago");
  assert.equal(formatRelativeTime("2026-11-30T10:36:00.000Z", NOW), "3 h ago");
  assert.equal(formatRelativeTime("2026-11-28T13:36:00.000Z", NOW), "2 days ago");
  assert.equal(formatRelativeTime("2026-11-30T14:00:00.000Z", NOW), "just now");
  assert.equal(formatRelativeTime("not a date", NOW), null);
  assert.equal(formatRelativeTime(null, NOW), null);
});

test("replication_log_is_read_with_a_plain_get_and_described_by_direction", async () => {
  const state = createInitialState();
  const calls = [];
  const result = await loadReplicationLog(state, fetchReturning(200, logResponse(), calls));
  assert.equal(result.ok, true);
  assert.deepEqual(calls.map((call) => [call.method, call.path]), [["GET", "/braindump/api/replication"]]);
  assert.equal(calls[0].headers["X-CSRF-Token"], undefined);

  const view = describeReplication(state.replication, NOW);
  assert.equal(view.buttonLabel, "Replicated just now");
  assert.equal(view.buttonTone, "ok");
  assert.equal(view.sentLabel, "cloud-a → local-a");
  assert.equal(view.receivedLabel, "local-a → cloud-a");
  assert.equal(view.sentValue, "18 changes");
  assert.equal(view.receivedValue, "63 changes");
  assert.equal(view.lastDetail, "Changes last copied 4 min ago");
  assert.deepEqual(view.rows.map((row) => [row.sent, row.received, row.tone]), [[5, 18, "ok"], [0, 3, "warn"], [0, 0, "fail"]]);
  assert.equal(view.rows[1].result, "Completed, 1 conflict kept for review");
  assert.equal(view.rows[2].result, "Failed: the other replica did not answer in time (84 attempts in a row)");
  assert.equal(view.rows[2].since, "2026-11-30T12:40:00.000Z");
  assert.match(view.footnote, /1 unresolved conflict\./);
});

test("replication_button_warns_when_failing_or_silent_and_says_so_when_never_replicated", async () => {
  const failing = createInitialState();
  await loadReplicationLog(failing, fetchReturning(200, logResponse({
    last_successful_sync_at: "2026-11-30T12:39:55.000Z",
    runs: [logResponse().runs[2]],
  })));
  const failingView = describeReplication(failing.replication, NOW);
  assert.equal(failingView.buttonLabel, "Replication failing, last 56 min ago");
  assert.equal(failingView.buttonTone, "warn");

  const silent = createInitialState();
  await loadReplicationLog(silent, fetchReturning(200, logResponse({ last_successful_sync_at: "2026-11-30T13:00:00.000Z", runs: [] })));
  const silentView = describeReplication(silent.replication, NOW);
  assert.equal(silentView.buttonLabel, "Replicated 36 min ago");
  assert.equal(silentView.buttonTone, "warn");
  assert.equal(silentView.lastDetail, "No changes copied yet");

  const fresh = createInitialState();
  await loadReplicationLog(fresh, fetchReturning(200, logResponse({ last_successful_sync_at: null, sent_last_24h: 0, received_last_24h: 0, runs: [] })));
  assert.equal(describeReplication(fresh.replication, NOW).buttonLabel, "Not replicated yet");

  const solo = createInitialState();
  await loadReplicationLog(solo, fetchReturning(200, logResponse({ peer_replica_id: null, last_successful_sync_at: null, runs: [] })));
  const soloView = describeReplication(solo.replication, NOW);
  assert.equal(soloView.buttonLabel, "Replication not configured");
  assert.equal(soloView.sentLabel, "Sent to peer");
});

test("replication_load_failure_keeps_the_last_good_log_and_malformed_counts_become_zero", async () => {
  const state = createInitialState();
  const empty = describeReplication(state.replication, NOW);
  assert.equal(empty.available, false);
  assert.equal(empty.buttonLabel, "Replication");

  const failed = await loadReplicationLog(state, fetchReturning(503, { error: { code: "upstream_unavailable", message: "unavailable" } }));
  assert.equal(failed.ok, false);
  assert.equal(describeReplication(state.replication, NOW).buttonLabel, "Replication status unavailable");

  await loadReplicationLog(state, fetchReturning(200, logResponse({ sent_last_24h: "many", runs: [{ outcome: "completed", sent_count: -4, received_count: null }, null] })));
  assert.equal(state.replication.log.sentLast24h, 0);
  assert.deepEqual(state.replication.log.runs.map((run) => [run.sent, run.received, run.repeatCount]), [[0, 0, 1]]);

  await loadReplicationLog(state, fetchReturning(503, {}));
  const stale = describeReplication(state.replication, NOW);
  assert.equal(stale.available, true);
  assert.match(stale.error, /could not be refreshed/);
});
