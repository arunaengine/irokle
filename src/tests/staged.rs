//! Changes that a caller commits together with rows of its own, and what is held in memory
//! while many of them run at once.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use commonstorage::{
    Database, Durability, ErrorKind, Failure, Keyspace, KeyspaceOptions, Readable,
};

use crate::storage::{DatabaseStorage, StoragePressure, SyncStatusUpdate, TopicView};
use crate::sync::SyncData;
use crate::tests::support::*;
use crate::{BoundEvent, MAX_EVENT_BYTES, PayloadBatch, StagedChange, TopicEviction};

type Node = Irokle<DatabaseStorage>;

/// A node over `db`, and the keyspace in which its owner keeps rows of its own.
fn shared_node(db: &Database, seed: u8) -> (Node, Keyspace) {
    durable_node(db, seed, Durability::Buffer)
}

fn durable_node(db: &Database, seed: u8, durability: Durability) -> (Node, Keyspace) {
    let pressure = StoragePressure::default();
    let storage = DatabaseStorage::open_shared(db.clone(), "sync/", durability, pressure);
    let config = NodeConfig {
        signer: Ed25519Signer::from_bytes(&[seed; 32]),
        ..NodeConfig::default()
    };
    let rows = db.keyspace("owner", KeyspaceOptions::default()).unwrap();
    (
        Irokle::with_storage(storage.unwrap(), config).unwrap(),
        rows,
    )
}

/// A topic of `node` with `writers` as its other members.
fn note_topic(node: &Node, writers: &[Irokle]) -> (TopicId, OpId) {
    let config = TopicConfig {
        initial_peers: writers.iter().map(|writer| writer.peer_id()).collect(),
        ..TopicConfig::default()
    };
    let topic = node.create_topic::<Note>(config).unwrap().id();
    (topic, genesis_of(node.storage(), &topic).unwrap())
}

fn note_event(node: &Node, (topic_id, genesis): (TopicId, OpId), text: &str) -> BoundEvent {
    BoundEvent {
        topic_id,
        actor_id: actor_id_for(topic_id, node.peer_id()),
        event: EventEnvelope::encode_event(&Note { text: text.into() }).unwrap(),
        genesis,
    }
}

fn view(storage: &DatabaseStorage, topic: TopicId) -> TopicView {
    storage.topic_view(&topic, None).unwrap().unwrap()
}

/// What is held in memory says the same as the rows of the database.
fn assert_held(storage: &DatabaseStorage, topic: TopicId) {
    for _ in 0..2 {
        assert_eq!(view(storage, topic), view(&storage.unheld(), topic));
        let generation = storage.max_generation(&topic).unwrap();
        assert_eq!(generation, storage.unheld().max_generation(&topic).unwrap());
    }
}

/// `count` notes that `writer` adds to `history`, a topic from its genesis on.
fn remote_notes(writer: &Irokle, history: &[Op], count: usize) -> Vec<Op> {
    let topic = history[0].signed.body.topic_id;
    let log = oplog::Oplog::with_storage(MemoryStorage::new());
    log.receive_ops(history.to_vec()).unwrap();
    let actor = actor_id_for(topic, writer.peer_id());
    let note = |index: usize| {
        let text = format!("{}-{index}", writer.peer_id());
        let event = EventEnvelope::encode_event(&Note { text }).unwrap();
        log.create_event_op(topic, actor, event, writer.signer())
            .unwrap()
    };
    (0..count).map(note).collect()
}

fn history(node: &Node, topic: TopicId) -> Vec<Op> {
    oplog::topological(node.storage(), &topic).unwrap()
}

/// Created and received events and the caller's rows are there together or not at all, and
/// nobody sees any of them before the commit.
#[test]
fn change_commits_whole() {
    each_database(|place| {
        let db = place.database();
        let (node, rows) = shared_node(&db, 1);
        let writers = [crate::tests::support::node(2)];
        let topic = note_topic(&node, &writers);
        let notes = remote_notes(&writers[0], &history(&node, topic.0), 2);
        let before = view(node.storage(), topic.0);
        let run = |commit: bool| {
            let mut change = node.begin_change([topic.0]).unwrap();
            let mut tx = db.transaction().unwrap();
            let events = ["a", "b"].map(|text| note_event(&node, topic, text));
            let created = change.create_events(&mut tx, &events).unwrap();
            let data = SyncData {
                topic_id: topic.0,
                ops: notes.clone(),
            };
            let source = writers[0].peer_id();
            let received = change.receive_data(&mut tx, source, data, |tx, admitted| {
                assert_eq!(admitted, notes);
                for op in admitted {
                    tx.insert(&rows, op.id.as_ref(), b"applied".as_slice());
                }
                Ok(())
            });
            received.unwrap();
            assert_eq!(
                view(node.storage(), topic.0),
                before,
                "seen before the commit"
            );
            if !commit {
                return Vec::new();
            }
            tx.commit().unwrap();
            let published = change.publish();
            published.follow_up();
            let ack = published.sign_ack(&published.received[0]).unwrap();
            ack.verify_signature().unwrap();
            assert_eq!(ack.accepted, notes.iter().map(|op| op.id).collect());
            assert_eq!(published.created, created);
            created
        };
        run(false);
        assert_held(node.storage(), topic.0);
        assert_eq!(view(node.storage(), topic.0), before);
        let created = run(true);
        assert_held(node.storage(), topic.0);
        let snapshot = db.snapshot();
        for op in created.iter().chain(&notes) {
            assert_eq!(node.storage().get_op(&op.id).unwrap().as_ref(), Some(op));
        }
        for op in &notes {
            assert!(snapshot.contains_key(&rows, op.id).unwrap());
        }
        assert_eq!(
            history(&node, topic.0).len(),
            1 + created.len() + notes.len()
        );
    });
}

/// A transaction that began before another admission of the topic does not commit, and one whose
/// staging failed halfway cannot.
#[test]
fn stale_change_refused() {
    each_database(|place| {
        let db = place.database();
        let (node, rows) = shared_node(&db, 1);
        let topic = note_topic(&node, &[]);
        let old = || db.transaction().unwrap();
        let mut tx = old();
        node.create_events(&[note_event(&node, topic, "first")])
            .unwrap();
        let mut change = node.begin_change([topic.0]).unwrap();
        let events = [note_event(&node, topic, "second")];
        let staged = change.create_events(&mut tx, &events);
        let refused = staged.is_err() || tx.commit().unwrap_err().is_conflict();
        assert!(refused, "a change on old heads was committed");
        drop(change);

        let writers = [crate::tests::support::node(2)];
        let topic = note_topic(&node, &writers);
        let notes = remote_notes(&writers[0], &history(&node, topic.0), 1);
        let before = view(node.storage(), topic.0);
        let mut change = node.begin_change([topic.0]).unwrap();
        let mut tx = db.transaction().unwrap();
        tx.insert(&rows, b"own".as_slice(), b"row".as_slice());
        let data = SyncData {
            topic_id: topic.0,
            ops: notes,
        };
        let failed = change.receive_data(&mut tx, writers[0].peer_id(), data, |_, _| {
            Err(Error::Storage("the caller cannot apply it".into()))
        });
        assert!(failed.is_err());
        assert_eq!(tx.commit().unwrap_err().kind(), ErrorKind::Invalid);
        drop(change);
        assert_eq!(view(node.storage(), topic.0), before);
        assert_held(node.storage(), topic.0);
        let other = [note_event(&node, topic, "third")];
        let mut change = node.begin_change([]).unwrap();
        let mut tx = db.transaction().unwrap();
        assert!(change.create_events(&mut tx, &other).is_err());
    });
}

/// A commit whose publication never comes is found in the database by the next readers, without
/// another commit, and the topic takes new changes.
#[test]
fn missing_publication_recovers() {
    each_database(|place| {
        let db = place.database();
        let (node, _) = shared_node(&db, 1);
        let topic = note_topic(&node, &[]);
        let mut change = node.begin_change([topic.0]).unwrap();
        let mut tx = db.transaction().unwrap();
        let events = [note_event(&node, topic, "lost")];
        let created = change.create_events(&mut tx, &events).unwrap();
        drop(change);
        assert_held(node.storage(), topic.0);
        tx.commit().unwrap();
        assert_eq!(
            view(node.storage(), topic.0).state.heads,
            [created[0].id].into()
        );
        assert_held(node.storage(), topic.0);
        assert!(node.storage().holds_topic(&topic.0), "read again each time");
        node.create_events(&[note_event(&node, topic, "next")])
            .unwrap();
        assert_held(node.storage(), topic.0);
    });
}

/// Two stores of one database decide the same append at once: only the first commit stands. Changes
/// that are published in another order than they were committed leave the newer rows.
#[test]
fn publish_order_free() {
    each_database(|place| {
        let db = place.database();
        let (first, _) = shared_node(&db, 1);
        let (second, _) = shared_node(&db, 1);
        let topic = note_topic(&first, &[]);
        let stage = |node: &Node, text: &str| {
            let mut change = node.begin_change([topic.0]).unwrap();
            let mut tx = db.transaction().unwrap();
            let events = [note_event(node, topic, text)];
            change.create_events(&mut tx, &events).unwrap();
            (change, tx)
        };
        let (early, early_tx) = stage(&first, "early");
        let (late, late_tx) = stage(&second, "late");
        early_tx.commit().unwrap();
        let refused = late_tx.commit().unwrap_err();
        assert!(refused.is_conflict());
        late.refuse(&refused);
        let (late, late_tx) = stage(&second, "late");
        late_tx.commit().unwrap();
        let _ = late.publish();
        assert_held(first.storage(), topic.0);
        let _ = early.publish();
        assert_held(first.storage(), topic.0);
        assert_held(second.storage(), topic.0);
        assert_eq!(history(&first, topic.0).len(), 3);
    });
}

/// After a refused commit the store holds the rows of the topic again. A change that was only
/// dropped may still be committed, so its topic is read from the database until the next append.
#[test]
fn refused_change_frees() {
    each_database(|place| {
        let db = place.database();
        let (node, rows) = shared_node(&db, 1);
        let topic = note_topic(&node, &[]);
        for told in [true, false] {
            let mut change = node.begin_change([topic.0]).unwrap();
            let mut tx = db.transaction().unwrap();
            assert!(tx.get(&rows, b"own").unwrap().is_none() || !told);
            let events = [note_event(&node, topic, "refused")];
            change.create_events(&mut tx, &events).unwrap();
            rows.insert(b"own".as_slice(), b"changed".as_slice())
                .unwrap();
            let refused = tx.commit().unwrap_err();
            assert!(refused.is_conflict());
            match told {
                true => change.refuse(&refused),
                false => drop(change),
            }
            assert_held(node.storage(), topic.0);
            assert_eq!(node.storage().holds_topic(&topic.0), told);
        }
        node.create_events(&[note_event(&node, topic, "next")])
            .unwrap();
        assert_held(node.storage(), topic.0);
        assert!(node.storage().holds_topic(&topic.0));
        assert_eq!(history(&node, topic.0).len(), 2);
    });
}

/// A genesis that wins resets the topic within the change, with the discarded payloads in the
/// journal of the same commit. A change that already names ops of the topic cannot take it.
#[test]
fn reset_joins_change() {
    each_database(|place| {
        let db = place.database();
        let topic = TopicId::hash(b"staged-reset");
        let peers = [1, 2].map(|seed| Ed25519Signer::from_bytes(&[seed; 32]).peer_id());
        let sides = [1_u8, 2].map(|seed| {
            let peers = peers.into_iter();
            let (log, _, genesis, event) =
                forked_side(MemoryStorage::new(), topic, seed, peers, "note");
            (seed, log, vec![genesis, event])
        });
        let [first, second] = sides;
        let (winner, loser) = match first.2[0].id < second.2[0].id {
            true => (first, second),
            false => (second, first),
        };
        let (node, rows) = shared_node(&db, loser.0);
        node.oplog().receive_ops(loser.2.clone()).unwrap();
        let data = SyncData {
            topic_id: topic,
            ops: winner.2.clone(),
        };
        let source = peers[usize::from(winner.0) - 1];
        let told = SyncStatusUpdate {
            failed_attempts: 1,
            ..SyncStatusUpdate::default()
        };
        (node.storage().update_sync_status(&source, &topic, &told)).unwrap();
        let known = node.storage().sync_statuses(&topic).unwrap();
        assert_eq!(known.len(), 1);
        let mut change = node.begin_change([topic]).unwrap();
        let mut tx = db.transaction().unwrap();
        let own = [note_event(&node, (topic, loser.2[0].id), "own")];
        change.create_events(&mut tx, &own).unwrap();
        let refused = change.receive_data(&mut tx, source, data.clone(), |_, _| Ok(()));
        let refused = refused.unwrap_err().to_string();
        assert!(refused.contains("in a change of its own"), "{refused}");
        assert_eq!(tx.commit().unwrap_err().kind(), ErrorKind::Invalid);
        drop(change);
        assert_eq!(node.storage().sync_statuses(&topic).unwrap(), known);
        assert_held(node.storage(), topic);
        assert!(node.storage().holds_topic(&topic));

        let mut change = node.begin_change([topic]).unwrap();
        let mut tx = db.transaction().unwrap();
        let add = |tx: &mut commonstorage::WriteTransaction, admitted: &[Op]| {
            tx.insert(&rows, admitted[1].id.as_ref(), b"applied".as_slice());
            Ok(())
        };
        change.receive_data(&mut tx, source, data, add).unwrap();
        assert!(node.pending_evictions().unwrap().is_empty());
        tx.commit().unwrap();
        let published = change.publish();
        let eviction: &TopicEviction = published.received[0].eviction.as_ref().unwrap();
        assert_eq!(
            node.pending_evictions().unwrap(),
            std::slice::from_ref(eviction)
        );
        assert_eq!(eviction.evicted.len(), 1);
        assert_eq!(genesis_of(node.storage(), &topic), Some(winner.2[0].id));
        assert_held(node.storage(), topic);
    });
}

/// An op whose dependency is missing is buffered by the change, and the one that brings the
/// dependency lets it follow.
#[test]
fn waiting_ops_follow() {
    each_database(|place| {
        let db = place.database();
        let (node, _) = shared_node(&db, 1);
        let writers = [crate::tests::support::node(2)];
        let topic = note_topic(&node, &writers);
        let notes = remote_notes(&writers[0], &history(&node, topic.0), 2);
        for (ops, stored) in [(&notes[1..], 1), (&notes[..1], 3)] {
            let mut change = node.begin_change([topic.0]).unwrap();
            let mut tx = db.transaction().unwrap();
            let data = SyncData {
                topic_id: topic.0,
                ops: ops.to_vec(),
            };
            let source = writers[0].peer_id();
            change
                .receive_data(&mut tx, source, data, |_, _| Ok(()))
                .unwrap();
            tx.commit().unwrap();
            change.publish().follow_up();
            assert_eq!(history(&node, topic.0).len(), stored);
            assert_held(node.storage(), topic.0);
        }
        assert!(
            node.storage()
                .pending_missing_deps(&topic.0)
                .unwrap()
                .is_empty()
        );
    });
}

/// An event that carries many documents.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct Documents(PayloadBatch);

impl Event for Documents {
    const TYPE_ID: &'static str = "test.documents";
}

/// 500 documents of 2 KB are one op with one signature. A receiver applies them by position, and
/// one that it cannot apply yet does not hold back the others.
#[test]
fn batch_applies_partly() {
    each_database(|place| {
        const COUNT: usize = 500;
        let db = place.database();
        let (node, rows) = shared_node(&db, 1);
        let writer = crate::tests::support::node(2);
        let config = TopicConfig {
            initial_peers: [node.peer_id()].into(),
            ..TopicConfig::default()
        };
        let topic = writer.create_topic::<Documents>(config).unwrap();
        let sent = |ops: Vec<Op>| SyncData {
            topic_id: topic.id(),
            ops,
        };
        let history = oplog::topological(writer.storage(), &topic.id()).unwrap();
        node.receive_sync_data_from(writer.peer_id(), sent(history))
            .unwrap();
        let document = |index: usize| Bytes::from(vec![index as u8; 2048]);
        let mut batches = PayloadBatch::pack((0..COUNT).map(document), MAX_EVENT_BYTES).unwrap();
        assert_eq!(batches.len(), 1);
        let batch = batches.remove(0);
        assert!(batch.encoded_len().unwrap() < COUNT * 2048 + 2048);
        topic.publish(Documents(batch)).unwrap();
        let ops = oplog::topological(writer.storage(), &topic.id()).unwrap();
        let checks = || crate::op::VERIFICATIONS.with(|count| count.get());

        let before = checks();
        let mut change = node.begin_change([topic.id()]).unwrap();
        let mut tx = db.transaction().unwrap();
        let add = |tx: &mut commonstorage::WriteTransaction, admitted: &[Op]| {
            let [op] = admitted else {
                panic!("{} ops", admitted.len());
            };
            let TopicPayload::Event(event) = &op.signed.body.payload else {
                panic!("no event");
            };
            let Documents(batch) = event.decode_event()?;
            for (position, document) in batch.payloads().iter().enumerate() {
                let key = [op.id.as_ref(), &(position as u32).to_be_bytes()].concat();
                let applies = position != 7;
                let state = [&[u8::from(applies)], document.as_ref()].concat();
                tx.insert(&rows, key, state);
            }
            Ok(())
        };
        let data = sent(ops[1..].to_vec());
        change
            .receive_data(&mut tx, writer.peer_id(), data, add)
            .unwrap();
        assert_eq!(checks(), before + 1);
        tx.commit().unwrap();
        change.publish().follow_up();
        let snapshot = db.snapshot();
        let states = snapshot
            .prefix(&rows, ops[1].id)
            .map(|row| row.value().unwrap()[0]);
        let states = states.collect::<Vec<_>>();
        assert_eq!((states.len(), states[7]), (COUNT, 0));
        assert_eq!(
            states.iter().filter(|state| **state == 1).count(),
            COUNT - 1
        );
    });
}

/// Data that reaches a node with a receiver is stored together with the application's rows. The
/// receiver leaves the history of an unknown topic to the node it is given.
#[test]
fn receiver_joins_rows() {
    each_database(|place| {
        let db = place.database();
        let (node, rows) = shared_node(&db, 1);
        let applied = rows.clone();
        let node = node.with_receiver(move |node, source, data| {
            if node.storage().topic_state(&data.topic_id)?.is_none() {
                return node.receive_sync_outcome(source, data);
            }
            let mut change = node.begin_change([data.topic_id])?;
            let mut tx = node.storage().database().transaction()?;
            change.receive_data(&mut tx, source, data, |tx, admitted| {
                for op in admitted {
                    tx.insert(&applied, op.id.as_ref(), b"applied".as_slice());
                }
                Ok(())
            })?;
            tx.commit()?;
            let published = change.publish();
            published.follow_up();
            let received = &published.received[0];
            Ok(crate::ReceiveOutcome::Acked {
                ack: Box::new(published.sign_ack(received)?),
                evictions: received.eviction.iter().cloned().collect(),
            })
        });
        let writer = crate::tests::support::node(2);
        let config = TopicConfig {
            initial_peers: [node.peer_id()].into(),
            ..TopicConfig::default()
        };
        let topic = writer.create_topic::<Note>(config).unwrap().id();
        let mut ops = oplog::topological(writer.storage(), &topic).unwrap();
        ops.extend(remote_notes(&writer, &ops, 2));
        for (part, applied) in [(&ops[..1], 0), (&ops[1..], 2), (&ops[..], 2)] {
            let data = SyncData {
                topic_id: topic,
                ops: part.to_vec(),
            };
            let (ack, _) = node.receive_sync_data_from(writer.peer_id(), data).unwrap();
            ack.verify_signature().unwrap();
            assert_eq!(ack.clock, node.storage().actor_clock(&topic).unwrap());
            assert_eq!(db.snapshot().iter(&rows).count(), applied);
        }
        assert_held(node.storage(), topic);
    });
}

/// The clones of a node share its first receiver, also one made before, like the one the transport
/// keeps. The node that the receiver is given admits by itself.
#[test]
fn clones_share_receiver() {
    let earlier = crate::tests::support::node(1);
    let calls = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&calls);
    let node = earlier.clone().with_receiver(move |node, source, data| {
        assert!(counted.fetch_add(1, Ordering::SeqCst) < 2, "called again");
        node.receive_sync_outcome(source, data)
    });
    let node = node.with_receiver(|_, _, _| panic!("a second receiver was called"));
    let writer = crate::tests::support::node(2);
    let config = TopicConfig {
        initial_peers: [node.peer_id()].into(),
        ..TopicConfig::default()
    };
    let topic = writer.create_topic::<Note>(config).unwrap().id();
    let ops = oplog::topological(writer.storage(), &topic).unwrap();
    for (count, node) in [(1, &earlier), (2, &node)] {
        let data = SyncData {
            topic_id: topic,
            ops: ops.clone(),
        };
        node.receive_sync_data_from(writer.peer_id(), data).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), count);
    }
}

/// Numbers that differ from call to call but not from run to run.
struct Choices(u64);

impl Choices {
    fn new(seed: u64) -> Self {
        Self(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15))
    }

    fn next(&mut self, below: u64) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0 % below
    }
}

/// Appends one event in a change of its own, whose commit or publication may fail or be missing.
fn append_joined(node: &Node, db: &Database, event: &BoundEvent, choices: &mut Choices) -> bool {
    let mut change: StagedChange = node.begin_change([event.topic_id]).unwrap();
    let mut tx = db.transaction().unwrap();
    let staged = change.create_events(&mut tx, std::slice::from_ref(event));
    let fate = choices.next(8);
    if staged.is_err() || fate == 0 {
        return false;
    }
    if fate == 1 {
        drop(change);
        return tx.commit().is_ok();
    }
    let committed = tx.commit().is_ok();
    if committed && fate != 2 {
        change.publish().follow_up();
    }
    committed
}

/// Receives, appends, joint changes and failed commits of few topics run at once, with a sync per
/// commit and without. The end state is the one that the stored ops give one by one, and what is
/// held is never another one.
#[test]
fn parallel_changes_agree() {
    each_database(|place| {
        const EVENTS: usize = 24;
        let durabilities = [Durability::Buffer, Durability::SyncAll];
        for durability in durabilities {
            let folder = tempfile::tempdir().unwrap();
            parallel_changes(&Place::new(place.kind, folder.path()), durability, EVENTS);
        }
    });
}

fn parallel_changes(place: &Place, durability: Durability, events: usize) {
    let db = place.database();
    let (node, _) = durable_node(&db, 1, durability);
    let commits = std::sync::atomic::AtomicUsize::new(0);
    node.storage().set_hook(move |step| {
        let fails = step == crate::storage::Hook::AdmissionCommit
            && commits.fetch_add(1, Ordering::SeqCst) % 11 == 10;
        match fails {
            true => Err(Error::Storage("injected commit failure".into())),
            false => Ok(()),
        }
    });
    let writers = [2, 3].map(crate::tests::support::node);
    let topics = [(); 2].map(|()| note_topic(&node, &writers));
    let done = AtomicBool::new(false);
    let appended = std::thread::scope(|scope| {
        let mut receivers = Vec::new();
        for (lane, writer) in writers.iter().enumerate() {
            for (index, topic) in topics.iter().enumerate() {
                let notes = remote_notes(writer, &history(&node, topic.0), events);
                let (node, seed) = (&node, (lane * 2 + index + 1) as u64);
                receivers.push(scope.spawn(move || {
                    let mut choices = Choices::new(seed);
                    let mut left = notes;
                    while !left.is_empty() {
                        let count = left.len().min(1 + choices.next(4) as usize);
                        // Now and then an op comes before the one it depends on.
                        let skip = usize::from(left.len() > count && choices.next(3) == 0);
                        let ops = left[skip..skip + count].to_vec();
                        let data = SyncData {
                            topic_id: ops[0].signed.body.topic_id,
                            ops,
                        };
                        if node.receive_sync_data_from(writer.peer_id(), data).is_ok() {
                            left.drain(skip..skip + count);
                        }
                    }
                }));
            }
        }
        let mut appenders = Vec::new();
        for lane in 0..3_u64 {
            let (node, db, topics) = (&node, &db, &topics);
            appenders.push(scope.spawn(move || {
                let mut choices = Choices::new(lane + 11);
                let mut appended = 0;
                for index in 0..events {
                    let topic = topics[choices.next(2) as usize];
                    let event = note_event(node, topic, &format!("{lane}-{index}"));
                    if choices.next(6) == 0 {
                        let busy = commonstorage::Error::new(ErrorKind::Locked, "held");
                        db.fail_next(Failure::BeforeChange, busy);
                    }
                    appended += usize::from(match lane {
                        0 => node.create_events(&[event]).is_ok(),
                        _ => append_joined(node, db, &event, &mut choices),
                    });
                }
                appended
            }));
        }
        let (node, done) = (&node, &done);
        let reader = scope.spawn(move || {
            while !done.load(Ordering::SeqCst) {
                for topic in &topics {
                    let view = view(node.storage(), topic.0);
                    // Heads, clock and tips of one commit fit together.
                    let tips = view.tips.iter().map(|(actor, (seq, _))| (*actor, *seq));
                    let clock = view.clock.iter().map(|(actor, seq)| (*actor, *seq));
                    assert!(tips.eq(clock.collect::<std::collections::BTreeMap<_, _>>()));
                    for head in &view.state.heads {
                        let position = node.storage().get_position(head).unwrap().unwrap();
                        assert!(view.clock.get(&position.actor_id) >= position.actor_seq);
                    }
                }
            }
        });
        receivers.into_iter().for_each(|lane| lane.join().unwrap());
        let appended = appenders.into_iter().map(|lane| lane.join().unwrap());
        let appended = appended.sum::<usize>();
        done.store(true, Ordering::SeqCst);
        reader.join().unwrap();
        appended
    });
    // A failed write leaves its op buffered for a later pass, so the last one meets no failure.
    node.storage().set_hook(|_| Ok(()));
    node.oplog().reconcile_pending_ops().unwrap();
    let mut stored = 0;
    for topic in &topics {
        assert_held(node.storage(), topic.0);
        let ops = history(&node, topic.0);
        stored += ops.len() - 1;
        let single = MemoryStorage::new();
        let log = oplog::Oplog::with_storage(single.clone());
        ops.into_iter().for_each(|op| log.receive_op(op).unwrap());
        let expected = single.topic_view(&topic.0, None).unwrap().unwrap();
        assert_eq!(view(node.storage(), topic.0), expected);
    }
    assert_eq!(stored, appended + writers.len() * topics.len() * events);
}

/// A restored node signs nothing for its earlier series, neither at once nor in a change.
#[test]
fn rejects_stale_series() {
    let db = Database::memory();
    let (before, _) = shared_node(&db, 1);
    let topic = note_topic(&before, &[]);
    let events = [note_event(&before, topic, "stale")];
    let restored = Irokle::builder()
        .with_storage(before.storage().clone())
        .with_signer(before.signer().clone())
        .with_author_series(7)
        .build()
        .unwrap();
    let batch = restored.create_events(&events);
    assert!(matches!(batch, Err(Error::ActorAuthorMismatch)));

    let mut change = restored.begin_change([topic.0]).unwrap();
    let mut tx = db.transaction().unwrap();
    let staged = change.create_events(&mut tx, &events);
    assert!(matches!(staged, Err(Error::ActorAuthorMismatch)));
}
