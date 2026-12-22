//! Actual write faults in a child process, isolated from the suite's resource limits. The
//! database in memory writes no file, so there the fault is an injected error.

use std::io::Write;
use std::process::Command;

use commonstorage::{Database, DatabaseKind, ErrorKind, Failure};

use crate::storage::DatabaseStorage;
use crate::tests::support::*;

#[repr(C)]
struct Limits {
    soft: u64,
    hard: u64,
}

unsafe extern "C" {
    fn getrlimit(resource: i32, limits: *mut Limits) -> i32;
    fn setrlimit(resource: i32, limits: *const Limits) -> i32;
    fn signal(number: i32, handler: usize) -> usize;
}

struct FileLimit {
    limits: Limits,
    handler: usize,
}

impl FileLimit {
    fn zero() -> Self {
        let mut limits = Limits { soft: 0, hard: 0 };
        // Linux RLIMIT_FSIZE and SIGXFSZ; only this child changes them.
        assert_eq!(unsafe { getrlimit(1, &mut limits) }, 0);
        let handler = unsafe { signal(25, 1) };
        assert_ne!(handler, usize::MAX);
        let blocked = Limits {
            soft: 0,
            hard: limits.hard,
        };
        assert_eq!(unsafe { setrlimit(1, &blocked) }, 0);
        Self { limits, handler }
    }
}

impl Drop for FileLimit {
    fn drop(&mut self) {
        assert_eq!(unsafe { setrlimit(1, &self.limits) }, 0);
        assert_ne!(unsafe { signal(25, self.handler) }, usize::MAX);
    }
}

/// Linux EFBIG, which a write above RLIMIT_FSIZE returns.
const FILE_TOO_LARGE: i32 = 27;

/// Makes writes of `db` fail until the limit drops, or its next commit where it has no files.
fn start_fault(db: &Database) -> Option<FileLimit> {
    if db.path().is_some() {
        return Some(FileLimit::zero());
    }
    let error = std::io::Error::from_raw_os_error(FILE_TOO_LARGE);
    db.fail_next(Failure::BeforeChange, error.into());
    None
}

fn fault_child(place: &Place) {
    let config = || NodeConfig {
        signer: Ed25519Signer::from_bytes(&[177; 32]),
        ..NodeConfig::default()
    };
    let db = place.database();
    let storage = DatabaseStorage::from_database(db.clone()).unwrap();
    let node = Irokle::with_storage(storage.clone(), config()).unwrap();
    let topic = node.create_topic::<Note>(TopicConfig::default()).unwrap();
    topic
        .publish(Note {
            text: "durable".into(),
        })
        .unwrap();
    let id = topic.id();
    let before = storage.list_op_ids(&id).unwrap();
    let clock = storage.actor_clock(&id).unwrap();
    let peer = node.peer_id();
    let obligation = crate::storage::SyncObligation::repair(
        peer,
        id,
        [OpId::hash(b"outstanding repair")].into(),
    );
    storage
        .put_sync_obligation(obligation.clone(), genesis_of(&storage, &id))
        .unwrap();
    let attempts = storage.counters().transaction_attempts;
    let failed = {
        let _limit = start_fault(&db);
        topic.publish(Note {
            text: "failed write".into(),
        })
    };
    assert!(
        matches!(&failed, Err(Error::ReopenRequired(error)) if error.kind() == ErrorKind::Io
            && os_error(error).is_none_or(|code| code == FILE_TOO_LARGE)),
        "{failed:?}"
    );
    assert_eq!(storage.counters().transaction_attempts, attempts + 1);
    assert!(storage.storage_usage().unwrap().requires_reopen);
    assert_eq!(storage.list_op_ids(&id).unwrap(), before);
    assert_eq!(storage.actor_clock(&id).unwrap(), clock);
    assert_eq!(
        storage.sync_obligations(&peer, &id).unwrap(),
        vec![obligation.clone()]
    );
    let refused = topic.publish(Note {
        text: "still poisoned".into(),
    });
    assert!(
        matches!(
            refused,
            Err(Error::ReopenRequired(ref error)) if error.kind() == ErrorKind::Refused
        ),
        "{refused:?}"
    );
    assert_eq!(storage.counters().transaction_attempts, attempts + 2);
    drop((topic, node, storage, db));
    let storage = place.store();
    let recovered = storage.list_op_ids(&id).unwrap();
    assert!(!storage.storage_usage().unwrap().requires_reopen);
    assert_eq!(
        storage.sync_obligations(&peer, &id).unwrap(),
        vec![obligation.clone()]
    );
    assert!(before.is_subset(&recovered));
    assert!(recovered.len() == before.len() || recovered.len() == before.len() + 1);
    let mut expected = clock.clone();
    for added in recovered.difference(&before) {
        let op = storage.get_op(added).unwrap().unwrap();
        op.validate().unwrap();
        let TopicPayload::Event(event) = &op.signed.body.payload else {
            panic!("unexpected recovered operation")
        };
        assert_eq!(event.decode_event::<Note>().unwrap().text, "failed write");
        let meta = storage.get_meta(added).unwrap().unwrap();
        assert_eq!(meta.observed_clock, clock);
        assert_eq!(meta.deps, op.signed.body.deps);
        assert_eq!(
            storage
                .actor_index(&id, &meta.actor_id, meta.actor_seq)
                .unwrap(),
            Some(*added)
        );
        expected.observe(meta.actor_id, meta.actor_seq);
    }
    assert_eq!(storage.actor_clock(&id).unwrap(), expected);
    let node = Irokle::with_storage(storage.clone(), config()).unwrap();
    node.open_topic::<Note>(id)
        .unwrap()
        .publish(Note {
            text: "recovered".into(),
        })
        .unwrap();
    assert_eq!(storage.list_op_ids(&id).unwrap().len(), recovered.len() + 1);
    assert_eq!(
        storage.sync_obligations(&peer, &id).unwrap(),
        vec![obligation]
    );
    println!(
        "fault_recovered prior_ops={} recovered_ops={} final_ops={}",
        before.len(),
        recovered.len(),
        recovered.len() + 1
    );
}

#[test]
fn write_fault_recovers() {
    isolated("write_fault_recovers", fault_child);
}

/// A real write fault in the commit of several waiting admissions reaches each of them, and
/// the reopened store holds the ops of all or of none.
#[test]
fn group_fault_recovers() {
    use crate::tests::batches::database::{single_members, waiting_answers};

    isolated("group_fault_recovers", |place| {
        let db = place.database();
        let storage = DatabaseStorage::from_database(db.clone()).unwrap();
        // The database in memory has no sync to share.
        if !storage.shares_syncs() {
            return;
        }
        let mut members = single_members(&storage, 1..6);
        let first = members.pop().unwrap().remove(0);
        let limit = Arc::new(std::sync::Mutex::new(None));
        let (armed, failing) = (Arc::clone(&limit), db.clone());
        let answers = waiting_answers(&storage, first.clone(), &members, move |at| {
            if at == crate::storage::Hook::AdmissionCommit {
                *armed.lock().unwrap() = start_fault(&failing);
            }
        });
        drop(limit.lock().unwrap().take());
        for answer in answers {
            let error = answer.unwrap().unwrap_err();
            assert!(matches!(error, Error::Shared(_)), "{error}");
            assert!(
                matches!(error.cause(), Error::ReopenRequired(error) if error.kind() == ErrorKind::Io),
                "{error}"
            );
        }
        drop((storage, db));
        let storage = place.store();
        let held = |batch: &crate::storage::AdmittedBatch| {
            let id = batch.entries[0].0.id;
            storage.dep_resolvable(&id).unwrap()
        };
        assert!(held(&first), "the commit before the fault was lost");
        let stored = members.concat().iter().filter(|batch| held(batch)).count();
        assert!(stored == 0 || stored == members.len(), "{stored} stored");
        println!("fault_recovered group stored={stored}");
    });
}

/// The system error behind a database error, if the database passes it on.
fn os_error(error: &commonstorage::Error) -> Option<i32> {
    let mut source = std::error::Error::source(error);
    while let Some(cause) = source {
        if let Some(cause) = cause.downcast_ref::<std::io::Error>() {
            return cause.raw_os_error();
        }
        source = cause.source();
    }
    None
}

fn isolated(name: &str, child: impl Fn(&Place)) {
    if let Some(path) = std::env::var_os("IROKLE_WRITE_CHILD") {
        let kind = std::env::var("IROKLE_WRITE_KIND").unwrap().parse().unwrap();
        child(&Place::new(kind, std::path::Path::new(&path)));
        return;
    }
    for kind in built_kinds() {
        match kind {
            DatabaseKind::Memory => child(&Place::new(kind, std::path::Path::new(""))),
            durable => run_child(name, durable),
        }
    }
}

fn run_child(name: &str, kind: DatabaseKind) {
    let directory = tempfile::tempdir().unwrap();
    let output = Command::new(std::env::current_exe().unwrap())
        .arg(format!("tests::storage_full::{name}"))
        .args(["--exact", "--nocapture", "--test-threads=1"])
        .env("IROKLE_WRITE_CHILD", directory.path())
        .env("IROKLE_WRITE_KIND", kind.label())
        .output()
        .unwrap();
    if let Some(path) = std::env::var_os("IROKLE_FAULT_LOG") {
        let mut log = std::fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(path)
            .unwrap();
        log.write_all(&output.stdout).unwrap();
        log.write_all(&output.stderr).unwrap();
    }
    if !output.status.success() {
        let preserved = directory.keep();
        panic!(
            "{kind} fault child failed; database retained at {preserved:?}: {} {}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }
    assert!(String::from_utf8_lossy(&output.stdout).contains("fault_recovered"));
}

fn namespace_fault(place: &Place, point: crate::storage::Hook) {
    use crate::storage::{AdmissionEffects, Hook};
    use crate::tests::clock_staging::{assert_clocks, clock_nodes};
    use crate::tests::ownership::fjall::{assert_hidden, staged};
    use std::sync::atomic::{AtomicUsize, Ordering};

    let source = crate::tests::progress::reverse_chain(MemoryStorage::new(), 1300);
    let topic = source.topic_id;
    let ops = oplog::topological(source.log.storage(), &topic).unwrap();
    let db = place.database();
    let storage = DatabaseStorage::from_database(db.clone()).unwrap();
    let (provisional, state) = staged(&storage, source.genesis.signed.body.author, topic, &ops);
    assert!(clock_nodes(&db, "bootstrap-0", topic) > 4096);
    let nth = if point == Hook::CopyChunk { 1 } else { 0 };
    let seen = Arc::new(AtomicUsize::new(0));
    let limit = Arc::new(std::sync::Mutex::new(None));
    let (entered, armed, failing) = (Arc::clone(&seen), Arc::clone(&limit), db.clone());
    storage.set_hook(move |at| {
        if at == point && entered.fetch_add(1, Ordering::SeqCst) == nth {
            *armed.lock().unwrap() = start_fault(&failing);
        }
        Ok(())
    });
    let failed = if point == Hook::DeleteChunk {
        storage.discard_provisional(&provisional).map(|_| ())
    } else {
        storage.activate_provisional(&provisional, &state, AdmissionEffects::default())
    };
    drop(limit.lock().unwrap().take());
    storage.set_hook(|_| Ok(()));
    assert_eq!(seen.load(Ordering::SeqCst), nth + 1);
    assert!(
        matches!(failed, Err(Error::ReopenRequired(_))),
        "{failed:?}"
    );
    assert_hidden(&storage, topic, ops[0].signed.body.actor_id, &ops);
    assert!(matches!(
        storage.persist(commonstorage::Durability::SyncAll),
        Err(Error::ReopenRequired(error)) if error.kind() == ErrorKind::Refused
    ));
    drop((storage, db));
    let storage = place.store();
    if point == Hook::DeleteChunk {
        assert_hidden(&storage, topic, ops[0].signed.body.actor_id, &ops);
    } else {
        if storage.topic_state(&topic).unwrap().is_none() {
            assert_hidden(&storage, topic, ops[0].signed.body.actor_id, &ops);
            let current = storage.provisional_topics().unwrap().pop().unwrap();
            let view = storage.provisional_store(&current).unwrap().unwrap();
            assert_clocks(&source, &view, &ops);
            storage
                .activate_provisional(&current, &state, AdmissionEffects::default())
                .unwrap();
        }
        assert_clocks(&source, &storage, &ops);
    }
    let other = crate::tests::progress::reverse_chain(MemoryStorage::new(), 1);
    storage
        .open_provisional(other.reader, other.topic_id, other.genesis.id, 2_000)
        .unwrap();
    drop(storage);
    let db = place.database();
    assert_eq!(clock_nodes(&db, "bootstrap-0", topic), 0);
    println!("fault_recovered namespace={point:?}");
}

#[test]
fn copy_fault_recovers() {
    isolated("copy_fault_recovers", |place| {
        namespace_fault(place, crate::storage::Hook::CopyChunk)
    });
}

#[test]
fn publish_fault_recovers() {
    isolated("publish_fault_recovers", |place| {
        namespace_fault(place, crate::storage::Hook::Publish)
    });
}

#[test]
fn clearing_fault_recovers() {
    isolated("clearing_fault_recovers", |place| {
        namespace_fault(place, crate::storage::Hook::DeleteChunk)
    });
}
