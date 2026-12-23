//! Changes that a caller commits together with rows of its own, and what is held in memory
//! while many of them run at once.

use std::sync::atomic::{AtomicBool, Ordering};

use commonstorage::{
    Database, Durability, ErrorKind, Failure, Keyspace, KeyspaceOptions, Readable,
};

use crate::storage::{DatabaseStorage, StoragePressure, TopicView};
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

/// A genesis that wins resets the topic within the change, with the discarded payloads in the
/// journal of the same commit.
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
        let mut change = node.begin_change([topic]).unwrap();
        let mut tx = db.transaction().unwrap();
        let data = SyncData {
            topic_id: topic,
            ops: winner.2.clone(),
        };
        let source = peers[usize::from(winner.0) - 1];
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

