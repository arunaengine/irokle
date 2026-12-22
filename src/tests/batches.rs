//! Batches of several topics commit in one transaction or not at all.

use crate::oplog::Oplog;
use crate::storage::{AdmittedBatch, MemoryLimits, TopicView};
use crate::tests::support::*;

fn note(text: &str) -> EventEnvelope {
    EventEnvelope::encode_event(&Note { text: text.into() }).unwrap()
}

fn view<S: Storage>(storage: &S, topic: TopicId) -> Option<TopicView> {
    storage.topic_view(&topic, None).unwrap()
}

/// A new topic in `storage`, and the batch that would append the next event to it.
fn next_batch<S: Storage>(storage: &S, seed: u8) -> AdmittedBatch {
    let topic_id = TopicId::hash([seed]);
    let (source, signer, genesis, event) =
        forked_side(MemoryStorage::new(), topic_id, seed, [], "first");
    Oplog::with_storage(storage.clone())
        .receive_ops(vec![genesis, event])
        .unwrap();
    let state = storage.topic_state(&topic_id).unwrap().unwrap();
    let actor = actor_id_for(topic_id, signer.peer_id());
    let op = source
        .create_event_op(topic_id, actor, note("second"), &signer)
        .unwrap();
    let meta = source.storage().get_meta(&op.id).unwrap().unwrap();
    AdmittedBatch {
        topic_id,
        expected_heads: state.heads.clone(),
        expected_topic_state: Some(state),
        heads: [op.id].into(),
        entries: vec![(op, meta)],
        topic_state: None,
        effects: Default::default(),
    }
}

/// Batches that a store refuses together leave every topic as it was.
fn refused_together<S: Storage>(storage: &S, batches: Vec<AdmittedBatch>) -> Error {
    let topics = batches.iter().map(|batch| batch.topic_id);
    let topics = topics.collect::<Vec<_>>();
    let views = || topics.iter().map(|topic| view(storage, *topic));
    let before = views().collect::<Vec<_>>();
    let error = storage.put_admitted_batches(batches).unwrap_err();
    assert!(
        views().eq(before),
        "a refused joint admission changed a topic"
    );
    error
}

#[test]
fn joint_admission_atomic() {
    let storage = MemoryStorage::new();
    let (fresh, stale) = (next_batch(&storage, 1), next_batch(&storage, 2));
    storage.put_admitted_batch(stale.clone()).unwrap();
    let error = refused_together(&storage, vec![fresh.clone(), stale]);
    assert!(matches!(error, Error::AdmissionConflict));
    let error = refused_together(&storage, vec![fresh.clone(), fresh.clone()]);
    assert!(matches!(error, Error::AdmissionConflict));

    let batches = vec![fresh, next_batch(&storage, 3)];
    storage.put_admitted_batches(batches.clone()).unwrap();
    for batch in &batches {
        assert_eq!(storage.heads(&batch.topic_id).unwrap(), batch.heads);
        assert!(storage.dep_resolvable(&batch.entries[0].0.id).unwrap());
    }
}

/// Memory for one of two batches admits neither, gives back what was charged and still
/// admits the first alone.
#[test]
fn pressure_refuses_all() {
    let measured = MemoryStorage::new();
    let held = |storage: &MemoryStorage| {
        let reserved = storage.memory_usage().unwrap().reserved;
        let domains = [
            crate::storage::MemoryDomain::Operations,
            crate::storage::MemoryDomain::Metadata,
            crate::storage::MemoryDomain::SharedNodes,
        ];
        domains.map(|domain| reserved[&domain])
    };
    let total = |storage: &MemoryStorage| held(storage).iter().sum::<u64>();
    let batches = [next_batch(&measured, 1), next_batch(&measured, 2)];
    let start = total(&measured);
    let [first, second] = batches.map(|batch| {
        let before = total(&measured);
        measured.put_admitted_batch(batch).unwrap();
        total(&measured) - before
    });

    let storage = MemoryStorage::new();
    let batches = vec![next_batch(&storage, 1), next_batch(&storage, 2)];
    assert_eq!(total(&storage), start);
    let limits = MemoryLimits {
        retained_bytes: MemoryLimits::default().control_bytes + start + first + second / 2,
        ..MemoryLimits::default()
    };
    let storage = storage.with_memory_limits(limits).unwrap();
    let before = held(&storage);
    let error = refused_together(&storage, batches.clone());
    assert!(matches!(error, Error::MemoryPressure { .. }), "{error}");
    assert_eq!(held(&storage), before, "a refused admission kept memory");
    storage.put_admitted_batches(batches[..1].to_vec()).unwrap();
}
