//! Shared storage admission leaves reserved room for namespace recovery.

use std::sync::atomic::{AtomicU64, Ordering};

use crate::storage::{DatabaseStorage, StorageDomain, StoragePressure};
use crate::tests::ownership::{bytes, history, stage};
use crate::tests::support::*;

#[test]
fn pressure_preserves_recovery() {
    each_database(assert_recovery_room);
}

fn assert_recovery_room(place: &Place) {
    let db = place.database();
    let available = Arc::new(AtomicU64::new(1024 * 1024 * 1024));
    let free = Arc::clone(&available);
    let storage = DatabaseStorage::from_database(db.clone())
        .unwrap()
        .with_storage_pressure(
            StoragePressure::default().with_probe(move |_| Ok(free.load(Ordering::SeqCst))),
        )
        .unwrap();
    let other = DatabaseStorage::from_database(db).unwrap();
    let (source, topic, ops) = history(171, 4, 128);
    let provisional = storage
        .open_provisional(source.peer_id(), topic, ops[0].id, 1000)
        .unwrap();
    stage(&storage, &provisional, &ops[..2]).unwrap();
    let before = other.provisional_topics().unwrap();
    available.store(4 * 1024 * 1024, Ordering::SeqCst);
    assert!(matches!(
        stage(&other, &provisional, &ops[2..]),
        Err(Error::StoragePressure(_))
    ));
    assert_eq!(storage.provisional_topics().unwrap(), before);
    assert_eq!(
        storage
            .storage_usage()
            .unwrap()
            .reserved
            .values()
            .sum::<u64>(),
        0
    );
    other.discard_provisional(&before[0]).unwrap();
    assert!(storage.provisional_topics().unwrap().is_empty());
    available.store(1024 * 1024 * 1024, Ordering::SeqCst);
    let fresh = storage
        .open_provisional(source.peer_id(), topic, ops[0].id, 2000)
        .unwrap();
    stage(&other, &fresh, &ops).unwrap();
    assert_eq!(storage.provisional_topics().unwrap()[0].bytes, bytes(&ops));
    let usage = other.storage_usage().unwrap();
    assert!(usage.committed_bytes[&StorageDomain::Operations] > 0);
    assert!(usage.committed_bytes[&StorageDomain::Recovery] > 0);
    assert!(!usage.requires_reopen);
}

#[test]
fn metadata_nodes_charged() {
    each_database(assert_nodes_charged);
}

fn assert_nodes_charged(place: &Place) {
    let source = crate::tests::progress::reverse_chain(MemoryStorage::new(), 33);
    let ops = oplog::topological(source.log.storage(), &source.topic_id).unwrap();
    let storage = place.store();
    let (provisional, state) = crate::tests::ownership::fjall::staged(
        &storage,
        source.genesis.signed.body.author,
        source.topic_id,
        &ops,
    );
    let usage = storage.storage_usage().unwrap();
    assert!(usage.committed_bytes[&StorageDomain::Metadata] > 0);
    assert!(usage.committed_bytes[&StorageDomain::ClockNodes] > 0);
    storage
        .activate_provisional(
            &provisional,
            &state,
            crate::storage::AdmissionEffects::default(),
        )
        .unwrap();
    let usage = storage.storage_usage().unwrap();
    assert!(usage.committed_bytes[&StorageDomain::Activation] > 0);
    assert_eq!(usage.reserved.values().sum::<u64>(), 0);
    assert!(usage.database_bytes >= usage.journal_bytes);
}

#[test]
fn small_buffers_progress() {
    each_database(assert_buffers_progress);
}

fn assert_buffers_progress(place: &Place) {
    let source = crate::tests::progress::reverse_chain(MemoryStorage::new(), 129);
    let topic = source.topic_id;
    let ops = oplog::topological(source.log.storage(), &topic).unwrap();
    let storage = place.store();
    let (provisional, state) =
        crate::tests::ownership::fjall::staged(&storage, ops[0].signed.body.author, topic, &ops);
    let mut pressure = StoragePressure::default();
    pressure.buffer_bytes = 96 * 1024;
    pressure.recovery_buffer_bytes = 96 * 1024;
    let storage = storage.with_storage_pressure(pressure).unwrap();
    storage
        .activate_provisional(
            &provisional,
            &state,
            crate::storage::AdmissionEffects::default(),
        )
        .unwrap();
    assert_eq!(
        storage.list_op_ids(&topic).unwrap(),
        source.log.storage().list_op_ids(&topic).unwrap()
    );
    assert_eq!(
        storage.actor_clock(&topic).unwrap(),
        source.log.storage().actor_clock(&topic).unwrap()
    );
    assert!(storage.slot_bytes().unwrap().is_empty());
    let usage = storage.storage_usage().unwrap();
    assert_eq!(usage.reserved.values().sum::<u64>(), 0);
    assert!(usage.peak_reserved[&StorageDomain::Activation] <= 96 * 1024);
    drop(storage);
    let reopened = place.store();
    for op in ops {
        assert_eq!(reopened.get_op(&op.id).unwrap(), Some(op.clone()));
        assert_eq!(
            reopened.get_meta(&op.id).unwrap(),
            source.log.storage().get_meta(&op.id).unwrap()
        );
    }
}

#[test]
fn small_migration_progress() {
    each_database(assert_migration_progress);
}

fn assert_migration_progress(place: &Place) {
    let source = crate::tests::progress::reverse_chain(MemoryStorage::new(), 129);
    let topic = source.topic_id;
    let ops = oplog::topological(source.log.storage(), &topic).unwrap();
    {
        let db = place.database();
        let storage = DatabaseStorage::from_database(db.clone()).unwrap();
        oplog::Oplog::with_storage(storage)
            .receive_ops(ops.clone())
            .unwrap();
        let records = db
            .keyspace("records", commonstorage::KeyspaceOptions::default())
            .unwrap();
        let mut tx = db.transaction().unwrap();
        crate::storage::write_legacy_metas(&mut tx, &records).unwrap();
        tx.insert(&records, b"sv", postcard::to_allocvec(&1_u32).unwrap());
        tx.commit().unwrap();
        db.sync(commonstorage::Durability::SyncAll).unwrap();
    }
    let mut pressure = StoragePressure::default();
    pressure.recovery_buffer_bytes = 256 * 1024;
    let storage = DatabaseStorage::from_database_pressure(place.database(), pressure).unwrap();
    assert!(!storage.migrating().unwrap());
    assert!(storage.topic_state(&topic).unwrap().is_some());
    for op in ops {
        assert_eq!(
            storage.get_meta(&op.id).unwrap(),
            source.log.storage().get_meta(&op.id).unwrap()
        );
    }
    assert_eq!(
        storage
            .storage_usage()
            .unwrap()
            .reserved
            .values()
            .sum::<u64>(),
        0
    );
}
