//! Topic rows held in memory: they follow every commit of every facade, and leave with a commit
//! whose outcome nobody knows.

use commonstorage::{ErrorKind, Failure};

use crate::oplog::Oplog;
use crate::storage::{DatabaseStorage, TopicView};
use crate::tests::support::*;

fn note(text: &str) -> EventEnvelope {
    EventEnvelope::encode_event(&Note { text: text.into() }).unwrap()
}

fn view(storage: &DatabaseStorage, topic: TopicId) -> Option<TopicView> {
    storage.topic_view(&topic, None).unwrap()
}

/// Every single read and the view give what the rows of the database say.
fn assert_equal_reads(storage: &DatabaseStorage, topic: TopicId, actors: &[ActorId]) {
    let stored = storage.unheld();
    for _ in 0..2 {
        assert_eq!(view(storage, topic), view(&stored, topic));
        assert_eq!(
            storage.heads(&topic).unwrap(),
            stored.heads(&topic).unwrap()
        );
        assert_eq!(
            storage.topic_state(&topic).unwrap(),
            stored.topic_state(&topic).unwrap()
        );
        assert_eq!(
            storage.actor_clock(&topic).unwrap(),
            stored.actor_clock(&topic).unwrap()
        );
        assert_eq!(
            storage.max_generation(&topic).unwrap(),
            stored.max_generation(&topic).unwrap()
        );
        let fingerprint = storage.topic_fingerprint(&topic).unwrap();
        assert_eq!(fingerprint, stored.topic_fingerprint(&topic).unwrap());
        let missing = storage.pending_missing_deps(&topic).unwrap();
        assert_eq!(missing, stored.pending_missing_deps(&topic).unwrap());
        for actor in actors {
            let tip = storage.actor_tip(&topic, actor).unwrap();
            assert_eq!(tip, stored.actor_tip(&topic, actor).unwrap());
            for seq in 0..=tip.map_or(1, |(seq, _)| seq + 1) {
                let id = storage.actor_index(&topic, actor, seq).unwrap();
                assert_eq!(id, stored.actor_index(&topic, actor, seq).unwrap());
            }
        }
        for head in storage.heads(&topic).unwrap() {
            let observed = storage.get_observation(&head).unwrap();
            assert!(observed.is_some());
            assert_eq!(observed, stored.get_observation(&head).unwrap());
            assert_eq!(
                storage.get_header(&head).unwrap(),
                stored.get_header(&head).unwrap()
            );
        }
    }
}

/// Appends, controls, buffered ops, repairs and resets by either of two facades leave rows that
/// both read alike, and an append leaves them in memory.
#[test]
fn rows_follow_commits() {
    each_database(|place| {
        let db = place.database();
        let stores = [(); 2].map(|()| DatabaseStorage::from_database(db.clone()).unwrap());
        let topic = TopicId::hash(b"held-rows");
        let [other, late] = [2, 3].map(|seed| Ed25519Signer::from_bytes(&[seed; 32]));
        let (log, signer, genesis, first) =
            forked_side(stores[0].clone(), topic, 1, [other.peer_id()], "first");
        let twin = Oplog::with_storage(stores[1].clone());
        let actor = |signer: &Ed25519Signer| actor_id_for(topic, signer.peer_id());
        let actors = [actor(&signer), actor(&other), actor(&late)];
        let agree = || {
            stores
                .each_ref()
                .map(|store| assert_equal_reads(store, topic, &actors))
        };
        agree();
        twin.create_event_op(topic, actor(&other), note("second"), &other)
            .unwrap();
        assert!(
            stores[0].holds_topic(&topic),
            "an append left nothing in memory"
        );
        agree();
        let add = TopicControl::AddPeer {
            peer: late.peer_id(),
        };
        log.create_control_op(topic, actor(&signer), add, &signer)
            .unwrap();
        agree();

        let remote = Oplog::new();
        remote
            .receive_ops(oplog::topological(&stores[0], &topic).unwrap())
            .unwrap();
        let late_ops = ["third", "fourth"].map(|text| {
            remote
                .create_event_op(topic, actor(&late), note(text), &late)
                .unwrap()
        });
        twin.receive_op(late_ops[1].clone()).unwrap();
        assert_eq!(
            view(&stores[0], topic).unwrap().pending_missing,
            [late_ops[0].id].into()
        );
        agree();
        log.receive_op(late_ops[0].clone()).unwrap();
        assert_eq!(stores[1].heads(&topic).unwrap(), [late_ops[1].id].into());
        agree();

        damage_op(&stores[1], &first.id, Damage::Op);
        assert!(!stores[0].dep_resolvable(&first.id).unwrap());
        log.receive_op(first.clone()).unwrap();
        agree();
        let remove = TopicControl::RemovePeer {
            peer: late.peer_id(),
        };
        twin.create_control_op(topic, actor(&signer), remove, &signer)
            .unwrap();
        agree();
        stores[1].reset_topic(&topic).unwrap();
        assert!(view(&stores[0], topic).is_none());
        log.receive_ops(vec![genesis, first]).unwrap();
        assert_eq!(view(&stores[1], topic).unwrap().epoch, 1);
        agree();
    });
}

/// A snapshot keeps showing its own commit, whatever is held by the time it reads the topic.
#[test]
fn snapshots_stay_old() {
    each_database(|place| {
        let storage = place.store();
        let topic = TopicId::hash(b"held-snapshot");
        let (log, signer, ..) = forked_side(storage.clone(), topic, 1, [], "first");
        let before = view(&storage, topic);
        let actor = actor_id_for(topic, signer.peer_id());
        let read = storage.read_snapshot(|read| {
            log.create_event_op(topic, actor, note("second"), &signer)
                .unwrap();
            assert_ne!(view(&storage, topic), before);
            read.topic_view(&topic, None)
        });
        assert_eq!(read.unwrap(), before);
        assert_equal_reads(&storage, topic, &[actor]);
    });
}

/// After a failed commit the old rows are read again. After one that may have happened, nothing
/// of its topic is held, and reads show what the database holds.
#[test]
fn unknown_commit_forgets() {
    each_database(|place| {
        let db = place.database();
        let storage = DatabaseStorage::from_database(db.clone()).unwrap();
        let topic = TopicId::hash(b"held-unknown");
        let (log, signer, ..) = forked_side(storage.clone(), topic, 1, [], "first");
        let actor = actor_id_for(topic, signer.peer_id());
        let before = view(&storage, topic);
        let append = |text| log.create_event_op(topic, actor, note(text), &signer);
        let fail = |failure, kind| db.fail_next(failure, commonstorage::Error::new(kind, "test"));
        fail(Failure::BeforeChange, ErrorKind::Locked);
        append("unapplied").unwrap_err();
        assert_eq!(view(&storage, topic), before);
        assert!(storage.holds_topic(&topic));
        fail(Failure::AfterChange, ErrorKind::Io);
        append("unknown").unwrap_err();
        assert!(!storage.holds_topic(&topic), "rows of an unknown outcome");
        assert_ne!(view(&storage, topic), before);
        assert_equal_reads(&storage, topic, &[actor]);
    });
}
