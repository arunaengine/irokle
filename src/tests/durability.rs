//! Which writes wait for a disk sync of their own, and what a reopen finds of the others.

use commonstorage::Durability;

use crate::oplog::Oplog;
use crate::storage::{PeerAck, SyncObligation, SyncPeerStatus, SyncStatusUpdate};
use crate::tests::batches::database::each_sharing;
use crate::tests::support::*;

/// A topic with one event in `storage`, and the two events that follow it elsewhere.
fn followed_topic<S: Storage>(storage: &S, peer: PeerId) -> (Oplog<S>, Op, [Op; 2]) {
    let topic = TopicId::hash(b"durability");
    let (log, signer, genesis, event) = forked_side(storage.clone(), topic, 1, [peer], "first");
    let source = Oplog::new();
    source.receive_ops(vec![genesis.clone(), event]).unwrap();
    let later = ["second", "third"].map(|text| {
        let note = EventEnvelope::encode_event(&Note { text: text.into() }).unwrap();
        let actor = actor_id_for(topic, signer.peer_id());
        source.create_event_op(topic, actor, note, &signer).unwrap()
    });
    (log, genesis, later)
}

/// Acks, statuses and buffered ops come back by themselves, so they cost no sync. A reopen
/// still finds them, and the next synced commit takes them to the disk.
#[test]
fn relearned_records_unsynced() {
    each_sharing(|place, db, storage| {
        let [peer, other] = [2, 3].map(|seed| Ed25519Signer::from_bytes(&[seed; 32]).peer_id());
        let (log, genesis, [_, late]) = followed_topic(&storage, peer);
        let topic = genesis.signed.body.topic_id;
        let clock = storage.actor_clock(&topic).unwrap();
        let owed = SyncObligation::clock(peer, topic, clock.clone());
        storage.put_sync_obligation(owed, Some(genesis.id)).unwrap();
        let staged = TopicId::hash(b"staged");
        let provisional = storage.open_provisional(peer, staged, genesis.id, 1);
        let provisional = provisional.unwrap();
        let ack = PeerAck {
            peer_id: peer,
            topic_id: topic,
            genesis: Some(genesis.id),
            heads: storage.heads(&topic).unwrap(),
            clock,
        };

        let syncs = db.sync_count();
        log.receive_op(late.clone()).unwrap();
        assert!(storage.is_pending(&late.id).unwrap());
        let update = SyncStatusUpdate {
            failed_attempts: 1,
            ..SyncStatusUpdate::default()
        };
        storage.update_sync_status(&peer, &topic, &update).unwrap();
        let status = SyncPeerStatus {
            peer_id: other,
            topic_id: topic,
            ..SyncPeerStatus::default()
        };
        storage.put_sync_status(status).unwrap();
        assert_eq!(storage.apply_peer_ack(ack.clone()).unwrap(), 1);
        storage.apply_peer_acks(vec![ack.clone()]).unwrap();
        storage.touch_provisional(&provisional, 9).unwrap();
        assert_eq!(storage.expire_pending(1, 10).unwrap(), 0);
        assert_eq!(db.sync_count(), syncs);
        drop((log, storage, db));

        let db = place.database();
        let storage = crate::storage::DatabaseStorage::from_database(db.clone()).unwrap();
        assert!(storage.is_pending(&late.id).unwrap());
        assert_eq!(storage.peer_ack(&peer, &topic).unwrap(), Some(ack));
        assert!(storage.all_sync_obligations().unwrap().is_empty());
        assert_eq!(storage.sync_statuses(&topic).unwrap().len(), 2);
        assert_eq!(storage.provisional_topics().unwrap()[0].updated_ms, 9);
        let syncs = db.sync_count();
        assert_eq!(storage.expire_pending(100, 10).unwrap(), 1);
        storage.remove_pending_op(&late.id).unwrap();
        assert_eq!(db.sync_count(), syncs);

        storage.next_attempt_epoch().unwrap();
        db.sync(Durability::SyncAll).unwrap();
        assert_eq!(db.sync_count(), syncs + 1, "the epoch left rows behind");
    });
}

/// What a peer or this node relies on later is on disk before the call returns.
#[test]
fn promises_stay_synced() {
    each_sharing(|_, db, storage| {
        let peer = Ed25519Signer::from_bytes(&[2; 32]).peer_id();
        let (log, genesis, [next, _]) = followed_topic(&storage, peer);
        let topic = genesis.signed.body.topic_id;
        let synced = |what: &str, write: &dyn Fn()| {
            let before = db.sync_count();
            write();
            assert_eq!(db.sync_count(), before + 1, "{what}");
        };
        synced("op", &|| log.receive_op(next.clone()).unwrap());
        let owed = SyncObligation::repair(peer, topic, [next.id].into());
        synced("sync work", &|| {
            let owed = owed.clone();
            storage.put_sync_obligation(owed, Some(genesis.id)).unwrap()
        });
        synced("seal", &|| assert!(storage.seal_topic(&topic).unwrap()));
        synced("end of a seal", &|| {
            assert!(storage.unseal_topic(&topic).unwrap())
        });
        synced("epoch", &|| {
            assert_eq!(storage.next_attempt_epoch().unwrap(), 1)
        });
        let staged = TopicId::hash(b"staged");
        synced("staging", &|| {
            let opened = storage.open_provisional(peer, staged, genesis.id, 1);
            opened.map(drop).unwrap()
        });
    });
}
