// SPDX-License-Identifier: MIT OR Apache-2.0

use std::time::Instant;

use commonstorage::Failure;

use crate::storage::database::statuses::{MAX_UNSAVED, MAX_WAIT, MIN_WAIT};
use crate::storage::{DatabaseStorage, Storage, SyncStatusUpdate};
use crate::tests::support::each_database;
use crate::{PeerId, TopicId};

fn attempt(sequence: u64) -> SyncStatusUpdate {
    SyncStatusUpdate {
        failed_attempts: 1,
        attempt: Some((1, sequence)),
        ..SyncStatusUpdate::default()
    }
}

fn keys(index: usize) -> (PeerId, TopicId) {
    let topic = TopicId::hash(b"statuses");
    (PeerId::hash(index.to_le_bytes()), topic)
}

/// Attempts cost no commit until something else commits, which then stores them, and every
/// facade of the store sees them at once.
#[test]
fn next_commit_stores() {
    each_database(|place| {
        let db = place.database();
        let storage = DatabaseStorage::from_database(db.clone()).unwrap();
        let other = DatabaseStorage::from_database(db.clone()).unwrap();
        let (peer, topic) = keys(0);
        let before = db.sequence().unwrap();
        for sequence in 1..=5 {
            let status = storage.update_sync_status(&peer, &topic, &attempt(sequence));
            assert_eq!(status.unwrap().failed_attempts, sequence);
        }
        assert_eq!(db.sequence().unwrap(), before, "an attempt was committed");
        assert_eq!(other.sync_statuses(&topic).unwrap()[0].failed_attempts, 5);
        let book = storage.statuses.as_ref().unwrap();
        storage.next_attempt_epoch().unwrap();
        assert_eq!(
            book.waiting(),
            1,
            "a status went along that had just changed"
        );
        book.age(MIN_WAIT);
        storage.next_attempt_epoch().unwrap();
        assert_eq!(book.waiting(), 0);
        drop(storage);
        let (_, third) = (other, DatabaseStorage::from_database(db).unwrap());
        assert_eq!(third.sync_statuses(&topic).unwrap()[0].failed_attempts, 5);
    });
}

/// A failed commit stores nothing, so what it took along waits for the next one.
#[test]
fn failed_commit_keeps() {
    each_database(|place| {
        let db = place.database();
        let storage = DatabaseStorage::from_database(db.clone()).unwrap();
        let (peer, topic) = keys(0);
        storage
            .update_sync_status(&peer, &topic, &attempt(1))
            .unwrap();
        let busy = commonstorage::Error::new(commonstorage::ErrorKind::Locked, "held");
        db.fail_next(Failure::BeforeChange, busy);
        let book = storage.statuses.as_ref().unwrap();
        book.age(MIN_WAIT);
        assert!(storage.next_attempt_epoch().is_err());
        assert_eq!(book.waiting(), 1);
        storage.save_statuses().unwrap();
        assert_eq!(book.waiting(), 0);
    });
}

/// Nothing waits longer than its time, and too many changes do not wait at all.
#[test]
fn waiting_is_bounded() {
    each_database(|place| {
        let storage = place.store();
        let book = storage.statuses.as_ref().unwrap();
        for index in 0..MAX_UNSAVED {
            let (peer, topic) = keys(index);
            storage
                .update_sync_status(&peer, &topic, &attempt(1))
                .unwrap();
        }
        assert!(book.is_due(Instant::now() + MAX_WAIT));
        storage.save_statuses().unwrap();
        assert!(!book.is_due(Instant::now() + MAX_WAIT));
        for index in 0..=MAX_UNSAVED {
            let (peer, topic) = keys(index);
            storage
                .update_sync_status(&peer, &topic, &attempt(2))
                .unwrap();
        }
        assert!(book.waiting() <= MAX_UNSAVED);
        assert_eq!(
            storage.sync_statuses(&keys(0).1).unwrap().len(),
            MAX_UNSAVED + 1
        );
    });
}

/// A reset removes statuses that were never stored too, and one read before it is not brought
/// back by a later save.
#[test]
fn reset_removes_unsaved() {
    each_database(|place| {
        let storage = place.store();
        let (peer, topic) = keys(0);
        storage
            .update_sync_status(&peer, &topic, &attempt(1))
            .unwrap();
        storage.statuses.as_ref().unwrap().age(MIN_WAIT);
        storage.reset_topic(&topic).unwrap();
        assert!(storage.sync_statuses(&topic).unwrap().is_empty());
        storage.save_statuses().unwrap();
        assert!(storage.sync_statuses(&topic).unwrap().is_empty());
        let status = storage
            .update_sync_status(&peer, &topic, &attempt(1))
            .unwrap();
        assert_eq!(status.failed_attempts, 1, "counts of before the reset");
        storage.clear_peer_sync_state(&peer, &topic, None).unwrap();
        assert!(storage.sync_statuses(&topic).unwrap().is_empty());
    });
}

/// Commits that run at once never take the same status along, so none voids another one, and a
/// change made meanwhile waits for a later commit.
#[test]
fn commits_share_nothing() {
    each_database(|place| {
        let storage = place.store();
        let (peer, topic) = keys(0);
        storage
            .update_sync_status(&peer, &topic, &attempt(1))
            .unwrap();
        let book = storage.statuses.as_ref().unwrap();
        let (first, statuses) = book.take_unsaved(8, Instant::now(), &[]);
        assert_eq!(statuses.len(), 1);
        storage
            .update_sync_status(&peer, &topic, &attempt(2))
            .unwrap();
        let (second, others) = book.take_unsaved(8, Instant::now(), &[]);
        assert!(others.is_empty(), "a second commit took the status");
        drop(second);
        first.stored();
        assert_eq!(book.waiting(), 1, "the later change is lost");
        let (dropped, _) = book.take_unsaved(8, Instant::now(), &[]);
        drop(dropped);
        assert_eq!(book.waiting(), 1);
        storage.save_statuses().unwrap();
        assert_eq!(book.waiting(), 0);
        assert_eq!(storage.sync_statuses(&topic).unwrap()[0].failed_attempts, 2);
    });
}
