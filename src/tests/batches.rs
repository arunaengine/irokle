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
pub(super) mod database {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use commonstorage::{Database, Durability, ErrorKind, Failure};

    use crate::storage::{DatabaseStorage, Hook};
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

    /// Runs `test` on every database whose commits wait for a disk sync.
    pub(crate) fn each_sharing(test: impl Fn(&Place, Database, DatabaseStorage)) {
        each_database(|place| {
            let db = place.database();
            let storage = DatabaseStorage::from_database(db.clone()).unwrap();
            if storage.shares_syncs() {
                test(place, db, storage);
            }
        });
    }

    /// Holds `first` before its commit until each of `members` waits behind it, and returns
    /// their answers. `later` runs at each step of the commits after the first one.
    pub(crate) fn waiting_answers(
        storage: &DatabaseStorage,
        first: AdmittedBatch,
        members: &[Vec<AdmittedBatch>],
        later: impl Fn(Hook) + Send + Sync + 'static,
    ) -> Vec<thread::Result<Result<(), Error>>> {
        let gate = Arc::new(Gate::default());
        let release = gate.releaser();
        let (paused, passed) = (Arc::clone(&gate), AtomicBool::new(false));
        storage.set_hook(move |at| {
            match (at, passed.load(Ordering::SeqCst)) {
                (Hook::AdmissionCommit, false) => paused.pass(),
                (Hook::AdmissionCommitted, false) => passed.store(true, Ordering::SeqCst),
                (at, true) => later(at),
                _ => {}
            }
            Ok(())
        });
        let admit = |batches: Vec<AdmittedBatch>| {
            let storage = storage.clone();
            thread::spawn(move || storage.put_admitted_batches(batches))
        };
        let leader = admit(vec![first]);
        gate.expect_arrival("the first commit");
        let mut waiting = Vec::new();
        for batches in members {
            waiting.push(admit(batches.clone()));
            let deadline = Instant::now() + Duration::from_secs(60);
            while storage.waiting_admissions() < waiting.len() {
                assert!(Instant::now() < deadline, "an admission never waited");
                thread::yield_now();
            }
        }
        drop(release);
        leader.join().unwrap().unwrap();
        let answers = waiting.into_iter().map(|member| member.join()).collect();
        storage.set_hook(|_| Ok(()));
        answers
    }

    pub(crate) fn single_members(
        storage: &DatabaseStorage,
        seeds: std::ops::Range<u8>,
    ) -> Vec<Vec<AdmittedBatch>> {
        seeds.map(|seed| vec![next_batch(storage, seed)]).collect()
    }

    /// Whoever waits for one sync shares the next one. No op can be read before its own sync,
    /// and at the first moment it can be read that sync is done.
    #[test]
    fn waiting_admissions_share() {
        each_sharing(|_, db, storage| {
            let mut members = single_members(&storage, 1..8);
            members.push(vec![next_batch(&storage, 8), next_batch(&storage, 9)]);
            let batches = members.concat();
            let first = next_batch(&storage, 100);
            let (syncs, attempts) = (db.sync_count(), storage.counters().transaction_attempts);
            let checked = Arc::new(AtomicUsize::new(0));
            let answers = waiting_answers(&storage, first, &members, {
                let (db, storage) = (db.clone(), storage.clone());
                let (batches, checked) = (batches.clone(), Arc::clone(&checked));
                move |at| {
                    let committed = at == Hook::AdmissionCommitted;
                    assert_eq!(db.sync_count(), syncs + 1 + u64::from(committed));
                    assert_stored(&storage, &batches, committed);
                    checked.fetch_add(1, Ordering::SeqCst);
                }
            });
            assert!(answers.into_iter().all(|answer| answer.unwrap().is_ok()));
            assert_eq!(checked.load(Ordering::SeqCst), 2);
            assert_eq!(db.sync_count(), syncs + 2);
            assert_eq!(storage.counters().transaction_attempts, attempts + 2);
            assert_stored(&storage, &batches, true);
        });
    }

    /// A member that lost its topic gets its own answer and nothing of it is stored. The
    /// others share their commit.
    #[test]
    fn stale_member_alone() {
        each_sharing(|_, db, storage| {
            let mut members = single_members(&storage, 1..5);
            storage.put_admitted_batch(members[1][0].clone()).unwrap();
            storage.put_admitted_batch(members[2][0].clone()).unwrap();
            let partner = next_batch(&storage, 5);
            members[2].insert(0, partner.clone());
            let first = next_batch(&storage, 100);
            let syncs = db.sync_count();
            let answers = waiting_answers(&storage, first, &members, |_| {});
            let conflicts = answers.into_iter().map(|answer| match answer.unwrap() {
                Ok(()) => false,
                Err(Error::AdmissionConflict) => true,
                Err(error) => panic!("{error}"),
            });
            assert_eq!(conflicts.collect::<Vec<_>>(), [false, true, true, false]);
            assert_eq!(db.sync_count(), syncs + 2);
            assert_stored(
                &storage,
                &[members[0].clone(), members[3].clone()].concat(),
                true,
            );
            assert_stored(&storage, &[partner], false);
        });
    }

    /// A member that needs more than the reservation fails alone.
    #[test]
    fn large_member_alone() {
        each_sharing(|_, _, storage| {
            let mut members = single_members(&storage, 1..4);
            let (op, meta) = &mut members[1][0].entries[0];
            let mut body = op.signed.body.clone();
            body.payload = TopicPayload::Event(note(&"x".repeat(400 * 1024)));
            *op = Op::sign(body, &Ed25519Signer::from_bytes(&[2; 32])).unwrap();
            meta.id = op.id;
            members[1][0].heads = [members[1][0].entries[0].0.id].into();
            let mut pressure = crate::storage::StoragePressure::default();
            pressure.buffer_bytes = 512 * 1024;
            let storage = storage.with_storage_pressure(pressure).unwrap();
            let first = next_batch(&storage, 100);
            let mut answers = waiting_answers(&storage, first, &members, |_| {}).into_iter();
            assert!(answers.next().unwrap().unwrap().is_ok());
            let refused = answers.next().unwrap().unwrap();
            assert!(
                matches!(refused, Err(Error::StorageBuffer { .. })),
                "{refused:?}"
            );
            assert!(answers.next().unwrap().unwrap().is_ok());
            assert_stored(&storage, &members[1], false);
        });
    }

    /// Everyone in a commit with an unknown outcome learns that the store must be reopened,
    /// which then holds all of their ops or none.
    #[test]
    fn failed_commit_shared() {
        for failure in [Failure::BeforeChange, Failure::AfterChange] {
            each_sharing(|place, db, storage| {
                let members = single_members(&storage, 1..5);
                let first = next_batch(&storage, 100);
                let failing = db.clone();
                let answers = waiting_answers(&storage, first, &members, move |at| {
                    if at == Hook::AdmissionCommit {
                        failing.fail_next(failure, std::io::Error::other("no disk").into());
                    }
                });
                for answer in answers {
                    let error = answer.unwrap().unwrap_err();
                    assert!(matches!(error, Error::Shared(_)), "{error}");
                    assert!(matches!(error.cause(), Error::ReopenRequired(_)), "{error}");
                }
                assert!(storage.storage_usage().unwrap().requires_reopen);
                drop((storage, db));
                let stored = failure == Failure::AfterChange;
                assert_stored(&place.store(), &members.concat(), stored);
            });
        }
    }

    /// A commit that certainly changed nothing may fail for the sake of one member, so each
    /// commits alone then.
    #[test]
    fn refused_commit_splits() {
        each_sharing(|_, db, storage| {
            let members = single_members(&storage, 1..4);
            let first = next_batch(&storage, 100);
            let (failing, failed) = (db.clone(), AtomicBool::new(false));
            let answers = waiting_answers(&storage, first, &members, move |at| {
                if at == Hook::AdmissionCommit && !failed.swap(true, Ordering::SeqCst) {
                    let error = commonstorage::Error::new(ErrorKind::Invalid, "a bad row");
                    failing.fail_next(Failure::BeforeChange, error);
                }
            });
            assert!(answers.into_iter().all(|answer| answer.unwrap().is_ok()));
            assert_stored(&storage, &members.concat(), true);
        });
    }

    /// A commit that keeps losing a race is split up, and only the member whose topic another
    /// writer changes has lost.
    #[test]
    fn lost_race_splits() {
        each_sharing(|_, _, storage| {
            let members = single_members(&storage, 1..4);
            let first = next_batch(&storage, 100);
            storage.race_heads(&members[1][0].topic_id);
            let answers = waiting_answers(&storage, first, &members, |_| {});
            let results = answers.into_iter().map(|answer| answer.unwrap());
            let results = results.collect::<Vec<_>>();
            assert!(results[0].is_ok() && results[2].is_ok(), "{results:?}");
            assert!(matches!(results[1], Err(Error::AdmissionConflict)));
            assert_stored(&storage, &members[1], false);
        });
    }

    /// A leader that panics fails the callers it took, and the store goes on.
    #[test]
    fn panicking_leader_answers() {
        each_sharing(|_, _, storage| {
            let members = single_members(&storage, 1..4);
            let first = next_batch(&storage, 100);
            let mut answers =
                waiting_answers(&storage, first, &members, |_| panic!("a broken leader"));
            assert!(answers.remove(0).is_err());
            for answer in answers {
                assert!(matches!(answer.unwrap(), Err(Error::Storage(_))));
            }
            assert_stored(&storage, &members.concat(), false);
            storage.put_admitted_batches(members.concat()).unwrap();
            assert_stored(&storage, &members.concat(), true);
        });
    }

    /// Without a disk sync to share, an admission takes the way it always took.
    #[test]
    fn buffered_store_direct() {
        each_database(|place| {
            let storage =
                DatabaseStorage::from_database_durability(place.database(), Durability::Buffer);
            let storage = storage.unwrap();
            let batch = next_batch(&storage, 1);
            storage.set_hook(|at| panic!("{at:?}"));
            storage.put_admitted_batch(batch.clone()).unwrap();
            assert_stored(&storage, &[batch], true);
        });
    }
}
