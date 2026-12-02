// AR-001: concurrent resolutions create a second-order conflict (store.rs apply_event
// Resolve Case 2b, audit action `concurrent_resolve`); same-base concurrent resolutions
// converge (Case 2a); an unaudited base is rejected atomically (Case 2c).
use super::{SyncRequest, receive_exchange};
use crate::auth::AuthContext;
use crate::domain::{AppError, Memory, MutationEvent, MutationOperation, now_rfc3339};
use crate::store::{Store, UpdatePatch};
use std::collections::HashSet;
use uuid::Uuid;

const NAMESPACE: &str = "ar001-replication";
const OWNER_ID: &str = "ar001-owner";

struct Fixture {
    _dir: tempfile::TempDir,
    a: Store,
    b: Store,
    auth_a: AuthContext,
    auth_b: AuthContext,
    memory_id: String,
    a_branch: String,
    b_branch: String,
}

fn auth(client_id: &str) -> AuthContext {
    AuthContext {
        owner_id: OWNER_ID.into(),
        client_id: client_id.into(),
        scopes: HashSet::from(["memory:read".into(), "memory:write".into()]),
        allowed_namespaces: HashSet::from([NAMESPACE.into()]),
        token_fingerprint: format!("{client_id}-ar001"),
    }
}

fn memory(id: &str, content: &str, client_id: &str) -> Memory {
    let now = now_rfc3339();
    Memory {
        id: id.into(),
        namespace: NAMESPACE.into(),
        content: content.into(),
        title: None,
        kind: Default::default(),
        tags: vec![],
        confidence: 1.0,
        importance: 0.5,
        provenance: Default::default(),
        source_client: client_id.into(),
        created_at: now.clone(),
        updated_at: now,
        expires_at: None,
        revision: 1,
        deleted_at: None,
        version_event_id: None,
    }
}

fn save(store: &Store, ctx: &AuthContext, value: Memory) -> Memory {
    let fingerprint = format!("ar001-save-{}", value.id);
    store
        .save_record(ctx, value, None, &fingerprint)
        .expect("save memory")
        .0
}

fn patch(content: &str) -> UpdatePatch {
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

fn update(store: &Store, ctx: &AuthContext, id: &str, content: &str) {
    store
        .update_record(ctx, id, NAMESPACE, 1, patch(content))
        .expect("update revision 1");
}

fn exchange(source: &Store, receiver: &Store) -> Result<(), AppError> {
    let request = SyncRequest {
        source_replica_id: source.replica_id().into(),
        remote_cursor: source
            .inbound_cursor(receiver.replica_id())
            .expect("inbound cursor"),
        events: source
            .pending_events(receiver.replica_id(), 128)
            .expect("pending events"),
    };
    let response = receive_exchange(receiver, request)?;
    source.apply_replication_response(
        receiver.replica_id(),
        response.accepted_through,
        &response.events,
    )?;
    Ok(())
}

fn pending_save_seq(store: &Store, peer: &str, memory_id: &str) -> i64 {
    let pending = store.pending_events(peer, 128).expect("pending events");
    pending
        .iter()
        .find(|e| e.memory_id == memory_id && matches!(&e.operation, MutationOperation::Save))
        .expect("save event")
        .origin_seq
}

fn pending_update_id(store: &Store, peer: &str) -> String {
    let pending = store.pending_events(peer, 128).expect("pending events");
    pending
        .iter()
        .find(|e| matches!(&e.operation, MutationOperation::Update))
        .expect("update event")
        .event_id
        .clone()
}

fn branch_ids(store: &Store) -> Vec<String> {
    assert_eq!(store.conflict_count().expect("conflict count"), 1);
    let conflicts = store.list_conflicts().expect("list conflicts");
    assert_eq!(conflicts.len(), 1);
    let conflict = &conflicts[0];
    assert_eq!(conflict["owner_id"], OWNER_ID);
    assert_eq!(conflict["namespace"], NAMESPACE);
    let branches: Vec<MutationEvent> = serde_json::from_value(conflict["branches"].clone())
        .expect("retained branches use the canonical MutationEvent contract");
    branches.into_iter().map(|event| event.event_id).collect()
}

fn conflict_branches(store: &Store) -> Vec<MutationEvent> {
    assert_eq!(store.conflict_count().expect("conflict count"), 1);
    let conflicts = store.list_conflicts().expect("list conflicts");
    assert_eq!(conflicts.len(), 1);
    serde_json::from_value(conflicts[0]["branches"].clone())
        .expect("retained branches use the canonical MutationEvent contract")
}

fn assert_no_conflicts(store: &Store) {
    assert_eq!(store.conflict_count().expect("conflict count"), 0);
    assert!(store.list_conflicts().expect("list conflicts").is_empty());
}

fn assert_current(store: &Store, ctx: &AuthContext, id: &str, content: &str, revision: i64) {
    let record = store
        .get_record(ctx, id, NAMESPACE)
        .expect("read current record")
        .expect("current record remains live");
    assert_eq!(record.content, content);
    assert_eq!(record.revision, revision);
}

/// Second-order conflict (Case 2b): branches are exactly the two Resolve events,
/// the local current version is kept unchanged by the receiving node.
fn assert_second_order_conflict(store: &Store, ar: &MutationEvent, br: &MutationEvent) {
    let branches = conflict_branches(store);
    assert_eq!(branches.len(), 2);
    let mut ids: Vec<&str> = branches.iter().map(|e| e.event_id.as_str()).collect();
    ids.sort_unstable();
    let mut expected = vec![ar.event_id.as_str(), br.event_id.as_str()];
    expected.sort_unstable();
    assert_eq!(ids, expected, "branches are the two Resolve events");
    assert!(
        branches
            .iter()
            .all(|e| matches!(&e.operation, MutationOperation::Resolve)),
        "second-order branches must both be Resolve events"
    );
    let mut bases: Vec<&str> = branches
        .iter()
        .map(|e| e.base_event_id.as_deref().expect("resolve base"))
        .collect();
    bases.sort_unstable();
    let mut expected_bases = vec![
        ar.base_event_id.as_deref().expect("A resolve base"),
        br.base_event_id.as_deref().expect("B resolve base"),
    ];
    expected_bases.sort_unstable();
    assert_eq!(bases, expected_bases);
}

fn setup() -> Fixture {
    let dir = tempfile::tempdir().expect("temp dir");
    let a = Store::open(&dir.path().join("a.duckdb"), "replica-a", 1024).expect("open A");
    let b = Store::open(&dir.path().join("b.duckdb"), "replica-b", 1024).expect("open B");
    let auth_a = auth("client-a");
    let auth_b = auth("client-b");
    let memory_id = Uuid::now_v7().to_string();
    let saved = save(&a, &auth_a, memory(&memory_id, "base", &auth_a.client_id));
    assert_eq!(saved.revision, 1);
    exchange(&a, &b).expect("replicate base to B");
    let mirrored = b
        .get_record(&auth_b, &memory_id, NAMESPACE)
        .expect("read base")
        .expect("base on B");
    assert_eq!(mirrored.revision, 1);

    update(&a, &auth_a, &memory_id, "branch-from-a");
    update(&b, &auth_b, &memory_id, "branch-from-b");
    let a_branch = pending_update_id(&a, b.replica_id());
    let b_branch = pending_update_id(&b, a.replica_id());
    exchange(&a, &b).expect("exchange A update");
    exchange(&b, &a).expect("exchange B update");
    let mut a_ids = branch_ids(&a);
    let mut b_ids = branch_ids(&b);
    a_ids.sort();
    b_ids.sort();
    assert_eq!(a_ids.len(), 2);
    assert_eq!(a_ids, b_ids);
    assert!(a_ids.contains(&a_branch));
    assert!(a_ids.contains(&b_branch));
    Fixture {
        _dir: dir,
        a,
        b,
        auth_a,
        auth_b,
        memory_id,
        a_branch,
        b_branch,
    }
}

#[derive(Clone)]
struct ExchangeAttempt {
    source_replica_id: String,
    remote_cursor: i64,
    events: Vec<MutationEvent>,
}
impl ExchangeAttempt {
    fn capture(source: &Store, peer: &str) -> Self {
        Self {
            source_replica_id: source.replica_id().into(),
            remote_cursor: source.inbound_cursor(peer).expect("inbound cursor"),
            events: source.pending_events(peer, 128).expect("pending events"),
        }
    }
    fn request(&self) -> SyncRequest {
        SyncRequest {
            source_replica_id: self.source_replica_id.clone(),
            remote_cursor: self.remote_cursor,
            events: self.events.clone(),
        }
    }
}

fn expect_unavailable(receiver: &Store, attempt: &ExchangeAttempt, label: &str) {
    let cursor = receiver
        .inbound_cursor(&attempt.source_replica_id)
        .expect("cursor before failed exchange");
    let queued_ids = |store: &Store| {
        store
            .pending_events(&attempt.source_replica_id, 128)
            .expect("queued events around failed exchange")
            .into_iter()
            .map(|event| event.event_id)
            .collect::<Vec<_>>()
    };
    let before_queue = queued_ids(receiver);
    match receive_exchange(receiver, attempt.request()) {
        Err(AppError::TemporarilyUnavailable) => {}
        Err(other) => panic!("{label}: expected TemporarilyUnavailable, got {other:?}"),
        Ok(_) => panic!("{label}: expected TemporarilyUnavailable, got success"),
    }
    assert_eq!(
        receiver
            .inbound_cursor(&attempt.source_replica_id)
            .expect("cursor after failed exchange"),
        cursor,
        "{label}: rejected exchange must not advance the inbound cursor"
    );
    assert_eq!(
        queued_ids(receiver),
        before_queue,
        "failed exchange must not acknowledge queued events"
    );
}

fn concurrent_resolutions(f: &Fixture) -> (MutationEvent, MutationEvent) {
    let ar =
        f.a.resolve_conflict(OWNER_ID, &f.memory_id, &f.a_branch, &f.auth_a.client_id)
            .expect("A resolve");
    let br =
        f.b.resolve_conflict(OWNER_ID, &f.memory_id, &f.b_branch, &f.auth_b.client_id)
            .expect("B resolve");
    assert_ne!(ar.event_id, br.event_id);
    assert!(matches!(&ar.operation, MutationOperation::Resolve));
    assert!(matches!(&br.operation, MutationOperation::Resolve));
    assert_eq!(ar.base_event_id.as_deref(), Some(f.a_branch.as_str()));
    assert_eq!(br.base_event_id.as_deref(), Some(f.b_branch.as_str()));
    assert_current(&f.a, &f.auth_a, &f.memory_id, "branch-from-a", 3);
    assert_current(&f.b, &f.auth_b, &f.memory_id, "branch-from-b", 3);
    assert_no_conflicts(&f.a);
    assert_no_conflicts(&f.b);
    (ar, br)
}

fn exercise_delivery_order(f: &Fixture, a_to_b_first: bool) {
    let (ar, br) = concurrent_resolutions(f);
    let al = save(
        &f.a,
        &f.auth_a,
        memory(
            &Uuid::now_v7().to_string(),
            "later-from-a",
            &f.auth_a.client_id,
        ),
    );
    let bl = save(
        &f.b,
        &f.auth_b,
        memory(
            &Uuid::now_v7().to_string(),
            "later-from-b",
            &f.auth_b.client_id,
        ),
    );
    let al_seq = pending_save_seq(&f.a, f.b.replica_id(), &al.id);
    let bl_seq = pending_save_seq(&f.b, f.a.replica_id(), &bl.id);
    let ac_before = f.a.inbound_cursor(f.b.replica_id()).expect("A cursor");
    let bc_before = f.b.inbound_cursor(f.a.replica_id()).expect("B cursor");
    assert_eq!(ac_before, br.origin_seq - 1);
    assert_eq!(bc_before, ar.origin_seq - 1);

    // Both delivery orders succeed: each Resolve is accepted as a second-order
    // conflict (Case 2b), the cursor advances, and the later save in the same
    // batch is applied instead of stalling behind the resolution.
    if a_to_b_first {
        exchange(&f.a, &f.b).expect("A->B creates second-order conflict on B");
        exchange(&f.b, &f.a).expect("B->A creates second-order conflict on A");
    } else {
        exchange(&f.b, &f.a).expect("B->A creates second-order conflict on A");
        exchange(&f.a, &f.b).expect("A->B creates second-order conflict on B");
    }
    assert_second_order_conflict(&f.a, &ar, &br);
    assert_second_order_conflict(&f.b, &ar, &br);
    // Local currents are kept unchanged on both nodes.
    assert_current(&f.a, &f.auth_a, &f.memory_id, "branch-from-a", 3);
    assert_current(&f.b, &f.auth_b, &f.memory_id, "branch-from-b", 3);
    assert!(
        f.b.get_record(&f.auth_b, &al.id, NAMESPACE)
            .expect("read A later on B")
            .is_some(),
        "unrelated A save replicates despite the second-order conflict"
    );
    assert!(
        f.a.get_record(&f.auth_a, &bl.id, NAMESPACE)
            .expect("read B later on A")
            .is_some(),
        "unrelated B save replicates despite the second-order conflict"
    );
    assert_eq!(
        f.a.inbound_cursor(f.b.replica_id()).expect("A cursor"),
        bl_seq
    );
    assert_eq!(
        f.b.inbound_cursor(f.a.replica_id()).expect("B cursor"),
        al_seq
    );

    // A second resolution on ONE node, choosing one Resolve branch, then
    // exchanging both ways converges both nodes with no conflict.
    let second =
        f.a.resolve_conflict(OWNER_ID, &f.memory_id, &ar.event_id, &f.auth_a.client_id)
            .expect("A second resolution choosing its Resolve branch");
    assert!(matches!(&second.operation, MutationOperation::Resolve));
    assert_eq!(second.base_event_id.as_deref(), Some(ar.event_id.as_str()));
    assert_no_conflicts(&f.a);
    assert_eq!(f.b.conflict_count().expect("B conflicts"), 1);
    exchange(&f.a, &f.b).expect("second resolution replicates A->B");
    exchange(&f.b, &f.a).expect("exchange back B->A");
    assert_no_conflicts(&f.a);
    assert_no_conflicts(&f.b);
    assert_current(&f.a, &f.auth_a, &f.memory_id, "branch-from-a", 4);
    assert_current(&f.b, &f.auth_b, &f.memory_id, "branch-from-a", 4);
    assert_eq!(
        f.b.inbound_cursor(f.a.replica_id()).expect("B cursor"),
        second.origin_seq
    );

    // Unrelated saves made after that second resolution replicate both ways.
    let al2 = save(
        &f.a,
        &f.auth_a,
        memory(
            &Uuid::now_v7().to_string(),
            "post-resolution-from-a",
            &f.auth_a.client_id,
        ),
    );
    let bl2 = save(
        &f.b,
        &f.auth_b,
        memory(
            &Uuid::now_v7().to_string(),
            "post-resolution-from-b",
            &f.auth_b.client_id,
        ),
    );
    let al2_seq = pending_save_seq(&f.a, f.b.replica_id(), &al2.id);
    let bl2_seq = pending_save_seq(&f.b, f.a.replica_id(), &bl2.id);
    exchange(&f.a, &f.b).expect("replicate A post-resolution save");
    exchange(&f.b, &f.a).expect("replicate B post-resolution save");
    assert!(
        f.b.get_record(&f.auth_b, &al2.id, NAMESPACE)
            .expect("read A post-resolution save on B")
            .is_some()
    );
    assert!(
        f.a.get_record(&f.auth_a, &bl2.id, NAMESPACE)
            .expect("read B post-resolution save on A")
            .is_some()
    );
    assert_eq!(
        f.a.inbound_cursor(f.b.replica_id()).expect("A cursor"),
        bl2_seq
    );
    assert_eq!(
        f.b.inbound_cursor(f.a.replica_id()).expect("B cursor"),
        al2_seq
    );
}

#[test]
fn ar001_concurrent_resolutions_a_to_b_first() {
    let f = setup();
    exercise_delivery_order(&f, true);
}

#[test]
fn ar001_concurrent_resolutions_b_to_a_first() {
    let f = setup();
    exercise_delivery_order(&f, false);
}

#[test]
fn ar001_same_branch_concurrent_resolutions_converge() {
    let f = setup();
    // Both nodes resolve the original conflict to the SAME branch (a_branch).
    let ar =
        f.a.resolve_conflict(OWNER_ID, &f.memory_id, &f.a_branch, &f.auth_a.client_id)
            .expect("A resolve to a_branch");
    let br =
        f.b.resolve_conflict(OWNER_ID, &f.memory_id, &f.a_branch, &f.auth_b.client_id)
            .expect("B resolve to a_branch");
    assert_eq!(ar.base_event_id.as_deref(), Some(f.a_branch.as_str()));
    assert_eq!(br.base_event_id.as_deref(), Some(f.a_branch.as_str()));
    assert_current(&f.a, &f.auth_a, &f.memory_id, "branch-from-a", 3);
    assert_current(&f.b, &f.auth_b, &f.memory_id, "branch-from-a", 3);

    // Case 2a: same base and equivalent payload (revision/updated_at ignored)
    // is a convergent duplicate: accepted, no overwrite, no new conflict.
    exchange(&f.a, &f.b).expect("convergent resolution A->B");
    exchange(&f.b, &f.a).expect("convergent resolution B->A");
    assert_no_conflicts(&f.a);
    assert_no_conflicts(&f.b);
    assert_current(&f.a, &f.auth_a, &f.memory_id, "branch-from-a", 3);
    assert_current(&f.b, &f.auth_b, &f.memory_id, "branch-from-a", 3);
    assert_eq!(
        f.a.inbound_cursor(f.b.replica_id()).expect("A cursor"),
        br.origin_seq
    );
    assert_eq!(
        f.b.inbound_cursor(f.a.replica_id()).expect("B cursor"),
        ar.origin_seq
    );

    let al = save(
        &f.a,
        &f.auth_a,
        memory(
            &Uuid::now_v7().to_string(),
            "converged-later-from-a",
            &f.auth_a.client_id,
        ),
    );
    let bl = save(
        &f.b,
        &f.auth_b,
        memory(
            &Uuid::now_v7().to_string(),
            "converged-later-from-b",
            &f.auth_b.client_id,
        ),
    );
    exchange(&f.a, &f.b).expect("replicate A later after convergence");
    exchange(&f.b, &f.a).expect("replicate B later after convergence");
    assert!(
        f.b.get_record(&f.auth_b, &al.id, NAMESPACE)
            .expect("read A later on B")
            .is_some()
    );
    assert!(
        f.a.get_record(&f.auth_a, &bl.id, NAMESPACE)
            .expect("read B later on A")
            .is_some()
    );
}

#[test]
fn ar001_exact_replay_is_idempotent() {
    let f = setup();
    let (ar, br) = concurrent_resolutions(&f);
    let attempt = ExchangeAttempt::capture(&f.a, f.b.replica_id());
    assert_eq!(attempt.events.len(), 1);
    assert_eq!(attempt.events[0].event_id, ar.event_id);

    receive_exchange(&f.b, attempt.request()).expect("first delivery A->B");
    assert_second_order_conflict(&f.b, &ar, &br);
    assert_current(&f.b, &f.auth_b, &f.memory_id, "branch-from-b", 3);
    let cursor_after_first =
        f.b.inbound_cursor(f.a.replica_id())
            .expect("B cursor after first delivery");
    assert_eq!(cursor_after_first, ar.origin_seq);
    let branches_after_first: Vec<String> = {
        let mut ids: Vec<String> = conflict_branches(&f.b)
            .into_iter()
            .map(|e| e.event_id)
            .collect();
        ids.sort();
        ids
    };

    // Exact replay of the same request: no duplicate conflict, no cursor or
    // current-version change (already-applied sequences are skipped).
    receive_exchange(&f.b, attempt.request()).expect("exact replay A->B");
    receive_exchange(&f.b, attempt.request()).expect("second exact replay A->B");
    assert_eq!(
        f.b.inbound_cursor(f.a.replica_id()).expect("B cursor"),
        cursor_after_first
    );
    assert_second_order_conflict(&f.b, &ar, &br);
    let branches_after_replay: Vec<String> = {
        let mut ids: Vec<String> = conflict_branches(&f.b)
            .into_iter()
            .map(|e| e.event_id)
            .collect();
        ids.sort();
        ids
    };
    assert_eq!(branches_after_replay, branches_after_first);
    assert_current(&f.b, &f.auth_b, &f.memory_id, "branch-from-b", 3);
    assert_no_conflicts(&f.a);
    assert_current(&f.a, &f.auth_a, &f.memory_id, "branch-from-a", 3);
}

#[test]
fn ar001_unknown_branch_resolve_rejected_atomically() {
    // Constructible via store APIs only: a third replica creates a branch (c)
    // that never co-appeared with A's chosen branch in A's conflict audit.
    // B legitimately resolves its (grown) conflict to c via resolve_conflict;
    // delivering that Resolve to A hits Case 2c on A.
    let dir = tempfile::tempdir().expect("temp dir");
    let a = Store::open(&dir.path().join("a.duckdb"), "replica-a", 1024).expect("open A");
    let b = Store::open(&dir.path().join("b.duckdb"), "replica-b", 1024).expect("open B");
    let c = Store::open(&dir.path().join("c.duckdb"), "replica-c", 1024).expect("open C");
    let auth_a = auth("client-a");
    let auth_b = auth("client-b");
    let auth_c = auth("client-c");
    let memory_id = Uuid::now_v7().to_string();
    save(&a, &auth_a, memory(&memory_id, "base", &auth_a.client_id));
    exchange(&a, &b).expect("replicate base to B");
    exchange(&a, &c).expect("replicate base to C");

    update(&a, &auth_a, &memory_id, "branch-from-a");
    update(&b, &auth_b, &memory_id, "branch-from-b");
    update(&c, &auth_c, &memory_id, "branch-from-c");
    let a_branch = pending_update_id(&a, b.replica_id());
    let c_branch = pending_update_id(&c, b.replica_id());

    exchange(&a, &b).expect("exchange A update");
    exchange(&b, &a).expect("exchange B update");
    assert_eq!(branch_ids(&a).len(), 2);
    // B's conflict grows to retain c as a third branch; A never sees c.
    exchange(&c, &b).expect("exchange C update to B");
    assert_eq!(branch_ids(&b).len(), 3);

    let ar = a
        .resolve_conflict(OWNER_ID, &memory_id, &a_branch, &auth_a.client_id)
        .expect("A resolve to its branch");
    assert_eq!(ar.base_event_id.as_deref(), Some(a_branch.as_str()));
    // A latest conflict audit (action=resolve) covers only {a_branch, b_branch}.
    assert_no_conflicts(&a);
    assert_current(&a, &auth_a, &memory_id, "branch-from-a", 3);

    let bc = b
        .resolve_conflict(OWNER_ID, &memory_id, &c_branch, &auth_b.client_id)
        .expect("B resolve to the unaudited c branch");
    assert!(matches!(&bc.operation, MutationOperation::Resolve));
    assert_eq!(bc.base_event_id.as_deref(), Some(c_branch.as_str()));
    assert_no_conflicts(&b);

    let attempt = ExchangeAttempt::capture(&b, a.replica_id());
    assert_eq!(attempt.events.len(), 1);
    assert_eq!(attempt.events[0].event_id, bc.event_id);
    let cursor_before = a.inbound_cursor(b.replica_id()).expect("A cursor");
    assert_eq!(bc.origin_seq, cursor_before + 1);

    expect_unavailable(&a, &attempt, "unknown-branch Resolve");
    // Atomic rollback: cursor, current version and (absence of) conflict unchanged.
    assert_eq!(
        a.inbound_cursor(b.replica_id()).expect("A cursor"),
        cursor_before
    );
    assert_no_conflicts(&a);
    assert_current(&a, &auth_a, &memory_id, "branch-from-a", 3);
}

#[test]
fn ar001_single_resolver_progresses() {
    let f = setup();
    assert_eq!(branch_ids(&f.b).len(), 2);
    f.a.resolve_conflict(OWNER_ID, &f.memory_id, &f.a_branch, &f.auth_a.client_id)
        .expect("A resolve only");
    assert_no_conflicts(&f.a);
    assert_eq!(f.b.conflict_count().expect("B conflicts"), 1);
    let ac =
        f.a.inbound_cursor(f.b.replica_id())
            .expect("read replication cursor");
    let bc =
        f.b.inbound_cursor(f.a.replica_id())
            .expect("read replication cursor");
    exchange(&f.a, &f.b).expect("B accepts A resolution");
    assert_no_conflicts(&f.b);
    let resolved =
        f.b.get_record(&f.auth_b, &f.memory_id, NAMESPACE)
            .expect("read resolved")
            .expect("resolved record");
    assert_eq!(resolved.content, "branch-from-a");
    let al = save(
        &f.a,
        &f.auth_a,
        memory(
            &Uuid::now_v7().to_string(),
            "control-later-from-a",
            &f.auth_a.client_id,
        ),
    );
    let bl = save(
        &f.b,
        &f.auth_b,
        memory(
            &Uuid::now_v7().to_string(),
            "control-later-from-b",
            &f.auth_b.client_id,
        ),
    );
    exchange(&f.a, &f.b).expect("replicate A later");
    exchange(&f.b, &f.a).expect("replicate B later");
    assert!(
        f.b.get_record(&f.auth_b, &al.id, NAMESPACE)
            .expect("read A later on B")
            .is_some()
    );
    assert!(
        f.a.get_record(&f.auth_a, &bl.id, NAMESPACE)
            .expect("read B later on A")
            .is_some()
    );
    assert!(
        f.a.inbound_cursor(f.b.replica_id())
            .expect("read replication cursor")
            > ac
    );
    assert!(
        f.b.inbound_cursor(f.a.replica_id())
            .expect("read replication cursor")
            > bc
    );
}
