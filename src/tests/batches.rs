//! Batches of several topics commit in one transaction or not at all, and the events
//! appended that way are the ones single publishes would append.

use crate::BoundEvent;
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

/// Three topics of `owner`: one with two heads, one whose head is another writer's op, and
/// one with its genesis only.
struct Shapes {
    owner: Ed25519Signer,
    geneses: [Op; 3],
    ops: Vec<Op>,
}

impl Shapes {
    fn new() -> Self {
        let owner = Ed25519Signer::from_bytes(&[41; 32]);
        let writer = Ed25519Signer::from_bytes(&[42; 32]);
        let log = Oplog::new();
        let geneses = [b"two-heads", b"other-tip", b"unwritten"].map(|name| {
            let topic = TopicId::hash(name);
            let actor = actor_id_for(topic, owner.peer_id());
            let genesis = TopicGenesis::new(Note::TYPE_ID, [writer.peer_id()]);
            log.create_topic_genesis(topic, actor, genesis, &owner)
                .unwrap()
        });
        let mut ops = geneses.to_vec();
        for (genesis, concurrent) in geneses.iter().zip([true, false]) {
            let topic = genesis.signed.body.topic_id;
            let own = actor_id_for(topic, owner.peer_id());
            let event = log.create_event_op(topic, own, note("own"), &owner);
            let event = event.unwrap();
            let other = Oplog::new();
            other.receive_op(genesis.clone()).unwrap();
            if !concurrent {
                other.receive_op(event.clone()).unwrap();
            }
            let actor = actor_id_for(topic, writer.peer_id());
            let theirs = other.create_event_op(topic, actor, note("theirs"), &writer);
            ops.extend([event, theirs.unwrap()]);
        }
        Self {
            owner,
            geneses,
            ops,
        }
    }

    fn log<S: Storage>(&self, storage: S) -> Oplog<S> {
        let log = Oplog::with_storage(storage);
        for op in &self.ops {
            log.receive_op(op.clone()).unwrap();
        }
        log
    }

    fn event(&self, index: usize, text: &str) -> BoundEvent {
        let genesis = &self.geneses[index];
        let topic_id = genesis.signed.body.topic_id;
        BoundEvent {
            topic_id,
            actor_id: actor_id_for(topic_id, self.owner.peer_id()),
            event: note(text),
            genesis: genesis.id,
        }
    }

    fn views<S: Storage>(&self, log: &Oplog<S>) -> Vec<Option<TopicView>> {
        self.geneses
            .iter()
            .map(|genesis| view(log.storage(), genesis.signed.body.topic_id))
            .collect()
    }
}

fn append_singly<S: Storage>(log: &Oplog<S>, shapes: &Shapes, events: &[BoundEvent]) -> Vec<Op> {
    events
        .iter()
        .cloned()
        .map(|event| {
            log.create_event_on(
                event.topic_id,
                event.actor_id,
                event.event,
                &shapes.owner,
                event.genesis,
            )
            .unwrap()
        })
        .collect()
}

#[test]
fn events_match_singles() {
    let shapes = Shapes::new();
    let single = shapes.log(MemoryStorage::new());
    let joint = shapes.log(StaleReadStorage::new(MemoryStorage::new()));
    assert_eq!(
        single
            .storage()
            .heads(&shapes.event(0, "").topic_id)
            .unwrap()
            .len(),
        2
    );
    joint.storage().take_admissions();
    let events = [(0, "a"), (1, "b"), (0, "c"), (2, "d"), (1, "e"), (0, "c")]
        .map(|(index, text)| shapes.event(index, text));

    let expected = append_singly(&single, &shapes, &events);
    let ops = joint.create_events(&events, &shapes.owner).unwrap();
    assert_eq!(ops, expected);
    assert_eq!(joint.storage().take_admissions(), [3]);
    assert_eq!(shapes.views(&joint), shapes.views(&single));
    for op in &ops {
        let meta = joint.storage().get_meta(&op.id).unwrap();
        assert_eq!(meta, single.storage().get_meta(&op.id).unwrap());
        assert_eq!(joint.storage().get_op(&op.id).unwrap().as_ref(), Some(op));
    }
    assert!(joint.create_events(&[], &shapes.owner).unwrap().is_empty());
}

/// One refused event keeps every event out, whatever refuses it.
#[test]
fn refused_event_blocks() {
    let shapes = Shapes::new();
    let log = shapes.log(MemoryStorage::new());
    let before = shapes.views(&log);
    let refused = |change: &dyn Fn(&mut BoundEvent), signer: &Ed25519Signer| {
        let mut last = shapes.event(1, "refused");
        change(&mut last);
        let events = [shapes.event(0, "a"), shapes.event(2, "b"), last];
        let error = log.create_events(&events, signer).unwrap_err();
        assert_eq!(shapes.views(&log), before, "{error}");
        error
    };
    let owner = &shapes.owner;
    let moved = refused(&|event| event.genesis = OpId::from_bytes([9; 32]), owner);
    assert!(matches!(moved, Error::GenesisMoved));
    let unknown = refused(&|event| event.topic_id = TopicId::hash(b"unknown"), owner);
    assert!(matches!(unknown, Error::TopicNotFound));
    let typed = refused(&|event| event.event.type_id = Other::TYPE_ID.into(), owner);
    assert!(matches!(typed, Error::EventTypeMismatch { .. }));
    let actor = refused(&|event| event.actor_id = ActorId::hash(b"other"), owner);
    assert!(matches!(actor, Error::ActorAuthorMismatch));
    let stranger = Ed25519Signer::from_bytes(&[43; 32]);
    assert!(matches!(refused(&|_| {}, &stranger), Error::NotTopicMember));
}

/// Two callers that name the same topics in opposite order never wait for each other.
#[test]
fn opposite_orders_finish() {
    const ROUNDS: u64 = 20;
    let shapes = Shapes::new();
    let log = shapes.log(MemoryStorage::new());
    let start = Barrier::new(2);
    thread::scope(|scope| {
        for order in [[0, 1], [1, 0]] {
            let (log, shapes, start) = (&log, &shapes, &start);
            scope.spawn(move || {
                start.wait();
                for _ in 0..ROUNDS {
                    let events = order.map(|index| shapes.event(index, "both"));
                    log.create_events(&events, &shapes.owner).unwrap();
                }
            });
        }
    });
    for index in [0, 1] {
        let event = shapes.event(index, "");
        let tip = log.storage().actor_tip(&event.topic_id, &event.actor_id);
        // The genesis and one event came before.
        assert_eq!(tip.unwrap().unwrap().0, 2 + 2 * ROUNDS);
    }
}

#[cfg(feature = "database")]
mod database {
    use commonstorage::{Durability, Failure};

    use crate::storage::DatabaseStorage;
    use crate::tests::batches::*;

    /// Two batches commit in one transaction with one sync. A stale one among them keeps both
    /// out, also after a reopen.
    #[test]
    fn joint_admission_atomic() {
        each_database(|place| {
            let db = place.database();
            let storage = DatabaseStorage::from_database(db.clone()).unwrap();
            let (fresh, stale) = (next_batch(&storage, 1), next_batch(&storage, 2));
            storage.put_admitted_batch(stale.clone()).unwrap();
            let error = refused_together(&storage, vec![fresh.clone(), stale]);
            assert!(matches!(error, Error::AdmissionConflict));
            let error = refused_together(&storage, vec![fresh.clone(), fresh.clone()]);
            assert!(matches!(error, Error::AdmissionConflict));
            let before = view(&storage, fresh.topic_id);
            drop((storage, db));

            let db = place.database();
            let storage = DatabaseStorage::from_database(db.clone()).unwrap();
            assert_eq!(view(&storage, fresh.topic_id), before);
            let batches = vec![fresh, next_batch(&storage, 3)];
            let attempts = storage.counters().transaction_attempts;
            let syncs = db.sync_count();
            storage.put_admitted_batches(batches.clone()).unwrap();
            storage.put_admitted_batches(Vec::new()).unwrap();
            assert_eq!(storage.counters().transaction_attempts, attempts + 1);
            assert_eq!(db.sync_count(), syncs + 1);
            drop((storage, db));
            assert_stored(&place.store(), &batches, true);
        });
    }

    fn assert_stored(storage: &DatabaseStorage, batches: &[AdmittedBatch], stored: bool) {
        for batch in batches {
            let held = storage.dep_resolvable(&batch.entries[0].0.id).unwrap();
            assert_eq!(held, stored);
            let heads = storage.heads(&batch.topic_id).unwrap();
            let expected = if stored {
                &batch.heads
            } else {
                &batch.expected_heads
            };
            assert_eq!(&heads, expected);
        }
    }

    /// After a commit with an unknown outcome a reopened store holds every batch or none.
    #[test]
    fn unknown_outcome_whole() {
        each_database(|place| {
            for (seed, failure) in [(1, Failure::BeforeChange), (3, Failure::AfterChange)] {
                let db = place.database();
                let storage = DatabaseStorage::from_database(db.clone()).unwrap();
                let batches = vec![next_batch(&storage, seed), next_batch(&storage, seed + 1)];
                db.fail_next(failure, std::io::Error::other("no disk").into());
                let error = storage.put_admitted_batches(batches.clone()).unwrap_err();
                assert!(matches!(error, Error::ReopenRequired(_)), "{error}");
                drop((storage, db));
                assert_stored(&place.store(), &batches, failure == Failure::AfterChange);
            }
        });
    }

    /// Joint events are the events single publishes append, in one commit, after a reopen too.
    #[test]
    fn events_survive_reopen() {
        let shapes = Shapes::new();
        let events =
            [(0, "a"), (1, "b"), (0, "c"), (2, "d")].map(|(index, text)| shapes.event(index, text));
        let single = shapes.log(MemoryStorage::new());
        let expected = append_singly(&single, &shapes, &events);
        each_database(|place| {
            let db = place.database();
            let log = shapes.log(DatabaseStorage::from_database(db.clone()).unwrap());
            let syncs = db.sync_count();
            assert_eq!(log.create_events(&events, &shapes.owner).unwrap(), expected);
            assert_eq!(db.sync_count(), syncs + 1);
            drop((log, db));
            let reopened = Oplog::with_storage(place.store());
            assert_eq!(shapes.views(&reopened), shapes.views(&single));
            for op in &expected {
                let meta = reopened.storage().get_meta(&op.id).unwrap();
                assert_eq!(meta, single.storage().get_meta(&op.id).unwrap());
            }
        });
    }

    /// Only a store whose commits wait for a real disk sync says that sharing them helps.
    #[test]
    fn sharing_follows_syncs() {
        each_database(|place| {
            let db = place.database();
            let cheap = db.strengths().cheap_syncs;
            let shares = |durability| {
                let storage = DatabaseStorage::from_database_durability(db.clone(), durability);
                storage.unwrap().shares_syncs()
            };
            assert!(!shares(Durability::Buffer));
            assert_eq!(shares(Durability::SyncData), !cheap);
            assert_eq!(shares(Durability::SyncAll), !cheap);
        });
    }
}
