//! The data of one stream is admitted together when commits wait for disk syncs, and the
//! peer gets the acks and failures it would get without that.

use std::sync::atomic::Ordering;
use std::time::Duration;

use crate::net::SyncResponses;
use crate::oplog::Oplog;
use crate::sync::{SyncData, SyncMessage};
use crate::tests::iroh::ready_addr;
use crate::tests::support::*;

const ALICE: u8 = 51;
const BOB: u8 = 52;
const CAROL: u8 = 53;

type Store = StaleReadStorage<MemoryStorage>;

fn signer(seed: u8) -> Ed25519Signer {
    Ed25519Signer::from_iroh_secret_key(&iroh::SecretKey::from_bytes(&[seed; 32]))
}

/// Bob's node with `known` admitted, sharing syncs if `shares`, and its transport.
async fn bob(known: &[Op], shares: bool) -> (net::IrohNet<Store>, Store) {
    let storage = StaleReadStorage::new(MemoryStorage::new());
    let net = bob_over(storage.clone(), known).await;
    storage.syncs.store(shares, Ordering::SeqCst);
    storage.take_admissions();
    (net, storage)
}

async fn bob_over<S: Storage>(storage: S, known: &[Op]) -> net::IrohNet<S> {
    let log = Oplog::with_storage(storage.clone());
    for op in known {
        log.receive_op(op.clone()).unwrap();
    }
    let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::N0DisableRelay)
        .secret_key(iroh::SecretKey::from_bytes(&[BOB; 32]))
        .bind()
        .await
        .unwrap();
    let config = NodeConfig {
        signer: signer(BOB),
        default_write_concern: WriteConcern::Local,
        peer_whitelist: None,
        author_series: 0,
    };
    let node = Irokle::with_storage(storage, config).unwrap();
    net::IrohNet::new(endpoint, node).unwrap()
}

/// The op of `author` that follows its own `prev` and depends on `deps` as well.
fn follow(author: &Ed25519Signer, prev: Option<&Op>, deps: &[&Op], text: &str) -> Op {
    let known = deps.iter().copied().chain(prev);
    let topic_id = deps[0].signed.body.topic_id;
    let body = OpBody {
        topic_id,
        author: author.peer_id(),
        actor_id: actor_id_for(topic_id, author.peer_id()),
        actor_seq: prev.map_or(1, |op| op.signed.body.actor_seq + 1),
        actor_prev: prev.map(|op| op.id),
        deps: known.clone().map(|op| op.id).collect(),
        generation: known.map(|op| op.signed.body.generation + 1).max().unwrap(),
        payload: TopicPayload::Event(
            EventEnvelope::encode_event(&Note { text: text.into() }).unwrap(),
        ),
    };
    Op::sign(body, author).unwrap()
}

/// A genesis of `founder` with `peers`, then `len` events of `founder`.
fn chain(founder: u8, peers: &[u8], name: &str, len: usize) -> Vec<Op> {
    let author = signer(founder);
    let topic_id = TopicId::hash(name);
    let peers = peers.iter().map(|seed| signer(*seed).peer_id());
    let genesis = Oplog::new()
        .create_topic_genesis(
            topic_id,
            actor_id_for(topic_id, author.peer_id()),
            TopicGenesis::new(Note::TYPE_ID, peers),
            &author,
        )
        .unwrap();
    let mut ops = vec![genesis];
    for index in 0..len {
        let last = ops.last().unwrap();
        ops.push(follow(&author, Some(last), &[last], &index.to_string()));
    }
    ops
}

fn topic_of(ops: &[Op]) -> TopicId {
    ops[0].signed.body.topic_id
}

fn data(topic_id: TopicId, ops: &[Op]) -> SyncMessage {
    SyncMessage::Data(SyncData {
        topic_id,
        ops: ops.to_vec(),
    })
}

fn open(topic_id: TopicId) -> SyncMessage {
    SyncMessage::Open(sync::SyncEngine::<MemoryStorage>::open(
        topic_id,
        signer(ALICE).peer_id(),
        None,
    ))
}

/// What a stream of `messages` from alice does to bob, with and without shared syncs. The
/// acks, failures and stored topics must be the same; the admission writes are returned.
async fn both_ways(known: &[Op], messages: &[SyncMessage]) -> (SyncResponses, Store, Vec<usize>) {
    let alice = iroh::EndpointId::from_bytes(signer(ALICE).peer_id().as_bytes()).unwrap();
    let (joint_net, joint) = bob(known, true).await;
    let (single_net, single) = bob(known, false).await;
    let replies = joint_net.handle_messages(alice, messages.to_vec()).unwrap();
    let expected = single_net
        .handle_messages(alice, messages.to_vec())
        .unwrap();
    // The answer to an open already covers the stream's own ops when they were admitted ahead.
    assert_eq!(replies.messages().len(), expected.messages().len());
    for (reply, expected) in replies.iter().zip(expected.iter()) {
        match (reply, expected) {
            (SyncMessage::Summary(reply), SyncMessage::Summary(expected)) => {
                assert_eq!(reply.topic_id, expected.topic_id);
                assert!(reply.actor_clock.dominates(&expected.actor_clock));
            }
            _ => assert_eq!(reply, expected),
        }
    }
    for message in messages {
        let SyncMessage::Data(data) = message else {
            continue;
        };
        let topic = data.topic_id;
        assert_eq!(
            joint.topic_view(&topic, None).unwrap(),
            single.topic_view(&topic, None).unwrap()
        );
        assert_eq!(
            joint.list_op_ids(&topic).unwrap(),
            single.list_op_ids(&topic).unwrap()
        );
        for peer in [ALICE, CAROL].map(|seed| signer(seed).peer_id()) {
            assert_eq!(
                joint.sync_obligations(&peer, &topic).unwrap(),
                single.sync_obligations(&peer, &topic).unwrap()
            );
        }
        assert_eq!(
            joint.sync_statuses(&topic).unwrap(),
            single.sync_statuses(&topic).unwrap()
        );
    }
    assert!(single.take_admissions().iter().all(|count| *count == 1));
    joint_net.shutdown().await;
    single_net.shutdown().await;
    let admissions = joint.take_admissions();
    (replies, joint, admissions)
}

fn accepted(replies: &SyncResponses, topic_id: TopicId) -> Option<BTreeSet<OpId>> {
    replies.iter().find_map(|reply| match reply {
        SyncMessage::Ack(ack) if ack.topic_id == topic_id => {
            ack.verify_signature().unwrap();
            Some(ack.accepted.clone())
        }
        _ => None,
    })
}

fn failed(replies: &SyncResponses, topic_id: TopicId) -> bool {
    replies
        .iter()
        .any(|reply| matches!(reply, SyncMessage::Failure(failure) if failure.topic_id == topic_id))
}

fn ids(ops: &[Op]) -> BTreeSet<OpId> {
    ops.iter().map(|op| op.id).collect()
}

/// Three topics, one of them in two messages, take one admission write. Each ack names the
/// ops of its topic, and the third member is owed them.
#[tokio::test]
async fn stream_admits_together() {
    let topics = ["one", "two", "three"].map(|name| chain(ALICE, &[BOB, CAROL], name, 4));
    let known = topics.iter().map(|ops| ops[0].clone()).collect::<Vec<_>>();
    let mut messages = Vec::new();
    for ops in &topics {
        messages.extend([open(topic_of(ops)), data(topic_of(ops), &ops[1..3])]);
    }
    messages.extend([
        open(topic_of(&topics[0])),
        data(topic_of(&topics[0]), &topics[0][3..]),
    ]);

    let (replies, store, admissions) = both_ways(&known, &messages).await;
    assert_eq!(admissions, [3]);
    let carol = signer(CAROL).peer_id();
    for (ops, sent) in topics.iter().zip([5, 3, 3]) {
        let topic = topic_of(ops);
        assert_eq!(accepted(&replies, topic), Some(ids(&ops[1..sent])));
        assert!(store.has_sync_obligations(&carol, &topic).unwrap());
    }
}

/// On a database that syncs its commits, the data of several topics costs one sync.
#[cfg(feature = "database")]
#[test]
fn stream_costs_sync() {
    let topics = ["first", "second", "third"].map(|name| chain(ALICE, &[BOB], name, 3));
    let known = topics.iter().map(|ops| ops[0].clone()).collect::<Vec<_>>();
    let messages = topics
        .iter()
        .flat_map(|ops| [open(topic_of(ops)), data(topic_of(ops), &ops[1..])])
        .collect::<Vec<_>>();
    let alice = iroh::EndpointId::from_bytes(signer(ALICE).peer_id().as_bytes()).unwrap();
    each_database(|place| {
        let db = place.database();
        let storage = crate::storage::DatabaseStorage::from_database(db.clone()).unwrap();
        if !storage.shares_syncs() {
            return;
        }
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let net = runtime.block_on(bob_over(storage.clone(), &known));
        let syncs = db.sync_count();
        let replies = net.handle_messages(alice, messages.clone()).unwrap();
        assert_eq!(db.sync_count(), syncs + 1);
        for ops in &topics {
            assert_eq!(accepted(&replies, topic_of(ops)), Some(ids(&ops[1..])));
        }
        runtime.block_on(net.shutdown());
    });
}

/// One commit takes all sound topics of a stream, also where commits wait for no sync. A topic
/// with a fork is refused, and one whose genesis loses is replaced and journalled, each for itself.
#[cfg(feature = "database")]
#[test]
fn mixed_stream_apart() {
    let sound = ["sound", "whole", "third"].map(|name| chain(ALICE, &[BOB], name, 3));
    let forked = chain(ALICE, &[BOB], "forked", 2);
    let fork = follow(
        &signer(ALICE),
        Some(&forked[0]),
        &[&forked[0]],
        "another first event",
    );
    let (winning, losing) = (0..)
        .map(|index| format!("replaced-{index}"))
        .map(|name| {
            (
                chain(ALICE, &[BOB], &name, 2),
                chain(BOB, &[ALICE], &name, 2),
            )
        })
        .find(|(alice, bob)| alice[0].id < bob[0].id)
        .unwrap();
    let mut known = sound.iter().map(|ops| ops[0].clone()).collect::<Vec<_>>();
    known.extend(forked.iter().chain(&losing).cloned());
    let mut messages = vec![
        open(topic_of(&forked)),
        data(topic_of(&forked), std::slice::from_ref(&fork)),
    ];
    messages.extend([open(topic_of(&winning)), data(topic_of(&winning), &winning)]);
    for ops in &sound {
        messages.extend([open(topic_of(ops)), data(topic_of(ops), &ops[1..])]);
    }
    let alice = iroh::EndpointId::from_bytes(signer(ALICE).peer_id().as_bytes()).unwrap();
    for durability in [
        commonstorage::Durability::Buffer,
        commonstorage::Durability::SyncAll,
    ] {
        each_database(|place| {
            let options = || {
                let db = place.database();
                crate::storage::DatabaseStorage::open_shared(
                    db.clone(),
                    "",
                    durability,
                    crate::storage::StoragePressure::default(),
                )
                .unwrap()
            };
            let storage = options();
            let runtime = tokio::runtime::Runtime::new().unwrap();
            let net = runtime.block_on(bob_over(storage.clone(), &known));
            let before = storage.counters().transaction_attempts;
            let replies = net.handle_messages(alice, messages.clone()).unwrap();
            // The sound topics share one, and the replaced topic takes its own.
            assert_eq!(storage.counters().transaction_attempts - before, 2);
            for ops in &sound {
                assert_eq!(accepted(&replies, topic_of(ops)), Some(ids(&ops[1..])));
            }
            assert!(failed(&replies, topic_of(&forked)));
            assert_eq!(accepted(&replies, topic_of(&winning)), Some(ids(&winning)));
            runtime.block_on(net.shutdown());
            drop((net, storage));

            let storage = options();
            for ops in &sound {
                assert_eq!(storage.list_op_ids(&topic_of(ops)).unwrap(), ids(ops));
            }
            let held = storage.list_op_ids(&topic_of(&forked)).unwrap();
            assert_eq!(held, ids(&forked));
            let held = storage.list_op_ids(&topic_of(&winning)).unwrap();
            assert_eq!(held, ids(&winning));
            let journal = storage.pending_evictions().unwrap();
            let journalled = journal.iter().flat_map(|eviction| &eviction.evicted);
            let journalled = journalled.map(|op| op.op_id).collect::<BTreeSet<_>>();
            assert_eq!(journalled, ids(&losing[1..]));
        });
    }
}

/// A stream that arrives again costs no signature check for the ops held already.
#[tokio::test]
async fn held_ops_unchecked() {
    let topics = ["again", "twice"].map(|name| chain(ALICE, &[BOB], name, 3));
    let known = topics.iter().map(|ops| ops[0].clone()).collect::<Vec<_>>();
    let messages = topics
        .iter()
        .flat_map(|ops| [open(topic_of(ops)), data(topic_of(ops), &ops[1..])])
        .collect::<Vec<_>>();
    let alice = iroh::EndpointId::from_bytes(signer(ALICE).peer_id().as_bytes()).unwrap();
    let checks = || crate::op::VERIFICATIONS.with(std::cell::Cell::get);
    for joins in [true, false] {
        let (net, _) = bob(&known, joins).await;
        let before = checks();
        net.handle_messages(alice, messages.clone()).unwrap();
        assert_eq!(checks() - before, 6);
        let replies = net.handle_messages(alice, messages.clone()).unwrap();
        assert_eq!(checks() - before, 6);
        for ops in &topics {
            assert!(accepted(&replies, topic_of(ops)).is_some());
        }
        // The id of a held op does not let other content in.
        let mut borrowed = messages.clone();
        let SyncMessage::Data(changed) = &mut borrowed[1] else {
            panic!("the second message is data");
        };
        changed.ops[0].signed.body.generation += 1;
        let replies = net.handle_messages(alice, borrowed).unwrap();
        assert!(failed(&replies, topic_of(&topics[0])));
        net.shutdown().await;
    }
}

/// Every signature of a stream is checked once, though its ops are handled twice.
#[tokio::test]
async fn signatures_checked_once() {
    let topics = ["checked", "beside"].map(|name| chain(ALICE, &[BOB], name, 3));
    let known = topics.iter().map(|ops| ops[0].clone()).collect::<Vec<_>>();
    let (net, storage) = bob(&known, true).await;
    let mut messages = Vec::new();
    for ops in &topics {
        messages.extend([open(topic_of(ops)), data(topic_of(ops), &ops[1..])]);
    }
    let alice = iroh::EndpointId::from_bytes(signer(ALICE).peer_id().as_bytes()).unwrap();
    let checks = || crate::op::VERIFICATIONS.with(std::cell::Cell::get);
    let before = checks();
    net.handle_messages(alice, messages).unwrap();
    assert_eq!(checks() - before, 6);
    assert_eq!(storage.take_admissions(), [2]);
    net.shutdown().await;
}

/// Topics that fail, wait or are closed to the peer are left out of the joint write. They
/// answer for themselves and store what they would store alone.
#[tokio::test]
async fn unfit_topics_apart() {
    let (alice, carol) = (signer(ALICE), signer(CAROL));
    let good = ["good", "fine"].map(|name| chain(ALICE, &[BOB], name, 2));
    // The second event is missing, so the third one waits for it.
    let gap = chain(ALICE, &[BOB], "gap", 3);
    let mut unsigned = chain(ALICE, &[BOB], "unsigned", 1);
    let foreign = unsigned[1].signed.signature;
    let mut tampered = follow(&alice, Some(&unsigned[1]), &[&unsigned[1]], "tampered");
    tampered.signed.signature = foreign;
    unsigned.push(Op::new(tampered.signed).unwrap());
    let closed = chain(CAROL, &[BOB], "closed", 2);
    let mut removed = chain(CAROL, &[BOB, ALICE], "removed", 0);
    let removal = Oplog::new();
    removal.receive_op(removed[0].clone()).unwrap();
    let topic = topic_of(&removed);
    let control = TopicControl::RemovePeer {
        peer: alice.peer_id(),
    };
    let actor = actor_id_for(topic, carol.peer_id());
    removed.push(
        removal
            .create_control_op(topic, actor, control, &carol)
            .unwrap(),
    );
    removed.push(follow(&alice, None, &[&removed[1]], "after the removal"));
    let unknown = chain(ALICE, &[BOB], "unknown", 1);

    let mut known = [&good[0], &good[1], &gap, &unsigned, &closed]
        .map(|ops| ops[0].clone())
        .to_vec();
    known.extend_from_slice(&removed[..2]);
    let sent = [
        (&good[0], &good[0][1..]),
        (&gap, &gap[2..]),
        (&unsigned, &unsigned[1..]),
        (&closed, &closed[1..]),
        (&removed, &removed[2..]),
        (&unknown, &unknown[..]),
        (&good[1], &good[1][1..]),
    ];
    let messages = sent
        .iter()
        .flat_map(|(ops, sent)| [open(topic_of(ops)), data(topic_of(ops), sent)])
        .collect::<Vec<_>>();

    let (replies, store, admissions) = both_ways(&known, &messages).await;
    assert_eq!(admissions[0], 2, "{admissions:?}");
    for ops in &good {
        assert_eq!(accepted(&replies, topic_of(ops)), Some(ids(&ops[1..])));
    }
    assert!(store.is_pending(&gap[2].id).unwrap() || store.is_pending(&gap[3].id).unwrap());
    for ops in [&unsigned, &closed, &removed] {
        assert!(failed(&replies, topic_of(ops)));
        assert!(!store.dep_resolvable(&ops.last().unwrap().id).unwrap());
    }
    assert_eq!(accepted(&replies, topic_of(&unknown)), Some(ids(&unknown)));
}

/// An op that carries the id of a valid op of another topic is still refused, although the
/// signature under that id was checked before.
#[tokio::test]
async fn borrowed_id_refused() {
    let mut topics = ["left", "right", "middle"].map(|name| chain(ALICE, &[BOB], name, 1));
    topics.sort_by_key(|ops| topic_of(ops));
    let known = topics.iter().map(|ops| ops[0].clone()).collect::<Vec<_>>();
    let borrowed = topics[0][1].id;
    // Checked in topic order, the borrowed id is known when this op is met.
    topics[2][1].id = borrowed;
    topics[2][1].signed.body.payload =
        TopicPayload::Event(EventEnvelope::encode_event(&Note { text: "bad".into() }).unwrap());
    let messages = topics
        .iter()
        .flat_map(|ops| [open(topic_of(ops)), data(topic_of(ops), &ops[1..])])
        .collect::<Vec<_>>();
    let (replies, store, admissions) = both_ways(&known, &messages).await;
    assert_eq!(admissions, [2]);
    assert!(failed(&replies, topic_of(&topics[2])));
    let held = store.list_op_ids(&topic_of(&topics[2])).unwrap();
    assert_eq!(held, ids(&topics[2][..1]));
}

/// A joint write that fails leaves every topic to its own write, so only the topic that
/// cannot be written fails.
#[tokio::test]
async fn failed_write_splits() {
    let topics = ["broken", "whole", "sound"].map(|name| chain(ALICE, &[BOB], name, 1));
    let known = topics.iter().map(|ops| ops[0].clone()).collect::<Vec<_>>();
    let (net, storage) = bob(&known, true).await;
    storage.fail_writes(topic_of(&topics[0]));
    let messages = topics
        .iter()
        .flat_map(|ops| [open(topic_of(ops)), data(topic_of(ops), &ops[1..])])
        .collect::<Vec<_>>();
    let alice = iroh::EndpointId::from_bytes(signer(ALICE).peer_id().as_bytes()).unwrap();
    let replies = net.handle_messages(alice, messages).unwrap();
    assert_eq!(storage.take_admissions(), [1, 1]);
    assert!(failed(&replies, topic_of(&topics[0])));
    assert!(!storage.dep_resolvable(&topics[0][1].id).unwrap());
    for ops in &topics[1..] {
        assert_eq!(accepted(&replies, topic_of(ops)), Some(ids(&ops[1..])));
    }
    net.shutdown().await;
}

/// Data behind a message that ends the stream is not admitted, as without shared syncs.
#[tokio::test]
async fn broken_stream_ends() {
    let topics = ["first", "second", "third"].map(|name| chain(ALICE, &[BOB], name, 1));
    let known = topics.iter().map(|ops| ops[0].clone()).collect::<Vec<_>>();
    let (net, storage) = bob(&known, true).await;
    let [first, second, third] = &topics;
    let messages = vec![
        open(topic_of(first)),
        data(topic_of(first), &first[1..]),
        open(topic_of(second)),
        data(topic_of(second), &second[1..]),
        // Another topic than the open one.
        data(topic_of(third), &third[1..]),
        open(topic_of(third)),
        data(topic_of(third), &third[1..]),
    ];
    let alice = iroh::EndpointId::from_bytes(signer(ALICE).peer_id().as_bytes()).unwrap();
    assert!(net.handle_messages(alice, messages).is_err());
    assert_eq!(storage.take_admissions(), [2]);
    assert!(!storage.dep_resolvable(&third[1].id).unwrap());
    net.shutdown().await;
}

/// The data that answers an own request is admitted together too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn answers_admit_together() {
    let topics = ["pulled", "asked", "wanted"].map(|name| chain(ALICE, &[BOB], name, 3));
    let known = topics.iter().map(|ops| ops[0].clone()).collect::<Vec<_>>();
    let (bob_net, storage) = bob(&known, true).await;
    let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::N0DisableRelay)
        .secret_key(iroh::SecretKey::from_bytes(&[ALICE; 32]))
        .alpns(vec![crate::net::IROKLE_SYNC_ALPN.to_vec()])
        .bind()
        .await
        .unwrap();
    let alice = Irokle::with_storage(
        MemoryStorage::new(),
        NodeConfig {
            signer: signer(ALICE),
            default_write_concern: WriteConcern::Local,
            peer_whitelist: None,
            author_series: 0,
        },
    )
    .unwrap();
    for ops in &topics {
        alice.oplog().receive_ops(ops.clone()).unwrap();
    }
    let alice_net = Arc::new(net::IrohNet::new(endpoint, alice).unwrap());
    alice_net.start_accept_loop().unwrap();
    let address = ready_addr(alice_net.endpoint()).await;
    let wanted = topics.each_ref().map(|ops| topic_of(ops));
    let results = tokio::time::timeout(
        Duration::from_secs(120),
        bob_net.sync_topics_now(address, &wanted),
    )
    .await
    .expect("the pull never finished");
    for (topic, result) in results {
        result.unwrap_or_else(|error| panic!("pull of {topic} failed: {error}"));
    }
    assert_eq!(storage.take_admissions(), [3]);
    for ops in &topics {
        assert_eq!(storage.list_op_ids(&topic_of(ops)).unwrap(), ids(ops));
    }
    alice_net.shutdown().await;
    bob_net.shutdown().await;
}

/// A round ends before its ops pass the byte limit of one transaction.
#[tokio::test]
async fn rounds_stay_bounded() {
    let author = signer(ALICE);
    let text = "x".repeat(3 * 1024 * 1024);
    let topics = ["large", "larger", "largest"].map(|name| {
        let mut ops = chain(ALICE, &[BOB], name, 0);
        ops.push(follow(&author, Some(&ops[0]), &[&ops[0]], &text));
        ops
    });
    let known = topics.iter().map(|ops| ops[0].clone()).collect::<Vec<_>>();
    let (net, storage) = bob(&known, true).await;
    let messages = topics
        .iter()
        .flat_map(|ops| [open(topic_of(ops)), data(topic_of(ops), &ops[1..])])
        .collect::<Vec<_>>();
    let alice = iroh::EndpointId::from_bytes(author.peer_id().as_bytes()).unwrap();
    net.handle_messages(alice, messages).unwrap();
    assert_eq!(storage.take_admissions(), [2, 1]);
    net.shutdown().await;
}
