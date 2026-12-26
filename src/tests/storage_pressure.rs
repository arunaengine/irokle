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

/// A store in a shared database leaves room for the upkeep of its own rows, or for what the
/// owner names, and not for the rows that others keep there.
#[test]
fn foreign_rows_uncounted() {
    each_database(|place| {
        let db = place.database();
        let others = db.keyspace("others", Default::default()).unwrap();
        for index in 0..64_u32 {
            // Text that no database makes much smaller.
            let row = blake3::Hasher::new_keyed(&[7; 32])
                .update(&index.to_le_bytes())
                .clone();
            let mut bytes = vec![0; 64 * 1024];
            row.finalize_xof().fill(&mut bytes);
            others
                .insert(index.to_be_bytes().as_slice(), bytes)
                .unwrap();
        }
        others.flush().unwrap();
        let foreign = others.disk_bytes();
        // Rows in the log or in memory still move and need room then. A reopened database has none.
        drop((db, others));
        let db = place.database();
        let free = 64 * 1024 * 1024 + 3 * 1024 * 1024;
        let policy = StoragePressure::default().with_probe(move |_| Ok(free));
        let open = |prefix: &str, policy: StoragePressure| {
            let durability = commonstorage::Durability::Buffer;
            let storage = DatabaseStorage::open_shared(db.clone(), prefix, durability, policy);
            storage.unwrap()
        };
        let create = |storage: &DatabaseStorage, name: &[u8]| {
            let log = oplog::Oplog::with_storage(storage.clone());
            let owner = Ed25519Signer::from_bytes(&[1; 32]);
            let topic = TopicId::hash(name);
            let actor = actor_id_for(topic, owner.peer_id());
            let genesis = TopicGenesis::new(Note::TYPE_ID, []);
            let created = log.create_topic_genesis(topic, actor, genesis, &owner);
            created.map(|_| storage.topic_state(&topic).unwrap().unwrap())
        };
        let shared = open("sync/", policy.clone());
        create(&shared, b"own rows").unwrap();
        let upkeep = policy.clone().with_upkeep(|| Ok(4 * 1024 * 1024));
        let strict = open("sync/", upkeep);
        let refused = create(&strict, b"named room");
        assert!(
            matches!(refused, Err(Error::StoragePressure(_))),
            "{refused:?}"
        );
        strict
            .next_attempt_epoch()
            .expect("recovery has room of its own");
        let roomy = open("sync/", policy.clone().with_upkeep(|| Ok(0)));
        create(&roomy, b"no upkeep").unwrap();

        // Without a prefix the whole database is the store's own.
        if foreign > 3 * 1024 * 1024 {
            let whole = open("", policy);
            assert!(matches!(
                create(&whole, b"whole"),
                Err(Error::StoragePressure(_))
            ));
            assert!(whole.list_topics().unwrap().is_empty());
        }
        assert!(!roomy.list_topics().unwrap().is_empty());
    });
}

/// A staged change keeps its reservation until its outcome is known, with the rows that the
/// caller charged for the same commit.
#[test]
fn staged_rows_reserved() {
    each_database(|place| {
        let db = place.database();
        let storage = DatabaseStorage::from_database(db.clone()).unwrap();
        let node = Irokle::with_storage(storage.clone(), NodeConfig::default()).unwrap();
        let topic = node
            .create_topic::<Note>(TopicConfig::default())
            .unwrap()
            .id();
        let reserved = || {
            let usage = storage.storage_usage().unwrap();
            usage.reserved.values().sum::<u64>()
        };
        for publishes in [false, true] {
            assert_eq!(reserved(), 0);
            let mut change = node.begin_change([topic]).unwrap();
            let mut tx = db.transaction().unwrap();
            assert!(change.charge_rows(1).is_err(), "nothing was staged");
            let event = crate::BoundEvent {
                topic_id: topic,
                actor_id: actor_id_for(topic, node.peer_id()),
                event: EventEnvelope::encode_event(&Note { text: "x".into() }).unwrap(),
                genesis: genesis_of(&storage, &topic).unwrap(),
            };
            change.create_events(&mut tx, &[event]).unwrap();
            let staged = reserved();
            assert!(staged > 0);
            change.charge_rows(1024 * 1024).unwrap();
            let caller = storage.storage_usage().unwrap().reserved[&StorageDomain::Caller];
            assert_eq!(caller, 2 * 1024 * 1024);
            assert_eq!(reserved(), staged + caller);
            let too_much = change.charge_rows(1024 * 1024 * 1024);
            assert!(matches!(too_much, Err(Error::StorageBuffer { .. })));
            if publishes {
                tx.commit().unwrap();
                change.publish().follow_up();
            }
        }
        assert_eq!(reserved(), 0);
        let committed = storage.storage_usage().unwrap().committed_bytes;
        assert_eq!(committed[&StorageDomain::Caller], 1024 * 1024);
    });
}
