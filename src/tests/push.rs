//! A push brings a peer what this node wrote in one exchange, proofs outlive later writes, and
//! received ops are forwarded only where their source does not bring them itself.

use super::scheduler_tests::{Lookup, client, publish, server, shared_topic};
use crate::net::iroh::*;
use crate::sync::SyncData;
use crate::tests::support::Note;
use crate::{Ed25519Signer, ReplicationPolicy, Signer, TopicGenesis, TopicId};

const TOPICS: usize = 5;

struct Pair {
    alice: Irokle,
    net: Arc<IrohNet>,
    bob: Irokle,
    bob_net: Arc<IrohNet>,
    bob_addr: iroh::EndpointAddr,
    topics: Vec<TopicId>,
    fetched: tokio::sync::mpsc::UnboundedReceiver<BTreeSet<TopicId>>,
}

/// Alice asks and bob answers; both hold the same topics, and alice knows that.
async fn pair() -> Pair {
    let lookup = Lookup::new();
    let (alice, net) = client(&lookup, StreamLimits::default()).await;
    let (sink, fetched) = tokio::sync::mpsc::unbounded_channel();
    let net = Arc::into_inner(net).unwrap().with_received_sink(sink);
    let net = Arc::new(net.unwrap());
    let storage = MemoryStorage::new();
    let limits = StreamLimits::default();
    let (bob, bob_net) = server(storage, &lookup, alice.peer_id(), limits).await;
    let topics = (0..TOPICS).map(|_| shared_topic(&alice, &bob));
    let topics = topics.collect::<Vec<_>>();
    let bob_addr = super::scheduler_tests::ready_addr(bob_net.endpoint()).await;
    let pair = Pair {
        alice,
        net,
        bob,
        bob_net,
        bob_addr,
        topics,
        fetched,
    };
    pair.push().await;
    pair
}

impl Pair {
    async fn push(&self) {
        let pushed = (self.net)
            .push_topics_now(self.bob_addr.clone(), &self.topics)
            .await;
        assert_eq!(pushed.len(), self.topics.len());
        for (topic_id, result) in pushed {
            result.unwrap_or_else(|error| panic!("push of {topic_id} failed: {error}"));
        }
    }

    fn proven(&self, topic_id: TopicId) -> crate::ActorClock {
        let ack = self
            .alice
            .storage()
            .peer_ack(&self.bob.peer_id(), &topic_id);
        ack.unwrap().expect("bob proved something").clock
    }

    async fn shutdown(self) {
        self.net.shutdown().await;
        self.bob_net.shutdown().await;
    }
}

fn clock(node: &Irokle, topic_id: TopicId) -> crate::ActorClock {
    node.storage().actor_clock(&topic_id).unwrap()
}

/// New ops of all topics take one exchange, and a push of what is confirmed takes none. Ops of
/// the peer stay where they are until somebody asks for them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_takes_exchange() {
    let mut pair = pair().await;
    for topic_id in &pair.topics {
        publish(&pair.alice, *topic_id, 3, 10);
    }
    let behind = pair.topics[0];
    publish(&pair.bob, behind, 1, 10);
    let streams = pair.net.outbound_sync_streams();
    pair.push().await;
    assert_eq!(pair.net.outbound_sync_streams() - streams, 1);
    let own = |topic_id| crate::actor_id_for(topic_id, pair.alice.peer_id());
    for topic_id in pair.topics.iter().copied() {
        let written = clock(&pair.alice, topic_id).get(&own(topic_id));
        assert_eq!(clock(&pair.bob, topic_id).get(&own(topic_id)), written);
        assert_eq!(pair.proven(topic_id).get(&own(topic_id)), written);
    }
    assert!(!clock(&pair.alice, behind).dominates(&clock(&pair.bob, behind)));

    pair.push().await;
    assert_eq!(pair.net.outbound_sync_streams() - streams, 1);

    let synced = (pair.net)
        .sync_topics_now(pair.bob_addr.clone(), &pair.topics)
        .await;
    assert!(synced.values().all(Result::is_ok), "{synced:?}");
    assert_eq!(clock(&pair.alice, behind), clock(&pair.bob, behind));
    // Only what was asked for is told, and a push asks for nothing.
    assert_eq!(pair.fetched.try_recv().unwrap(), [behind].into());
    assert!(pair.fetched.try_recv().is_err());
    pair.shutdown().await;
}

/// An op of a third node that bob does not hold yet keeps alice's op back at first. The same push
/// brings both.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_brings_dependencies() {
    let pair = pair().await;
    let topic_id = pair.topics[0];
    let carol = Irokle::builder().build().unwrap();
    pair.alice
        .open_topic::<Note>(topic_id)
        .unwrap()
        .add_peer(carol.peer_id())
        .unwrap();
    pair.push().await;
    let ops = crate::oplog::topological(pair.alice.storage(), &topic_id).unwrap();
    let data = |ops| SyncData { topic_id, ops };
    carol.set_peer_whitelist(None).unwrap();
    (carol.receive_sync_data_from(pair.alice.peer_id(), data(ops))).unwrap();
    publish(&carol, topic_id, 1, 10);
    let ops = crate::oplog::topological(carol.storage(), &topic_id).unwrap();
    (pair
        .alice
        .receive_sync_data_from(carol.peer_id(), data(ops)))
    .unwrap();
    publish(&pair.alice, topic_id, 1, 10);

    pair.push().await;
    assert_eq!(clock(&pair.bob, topic_id), clock(&pair.alice, topic_id));
    pair.shutdown().await;
}

/// An equal fingerprint proves the state it was made of, also when an op was written since.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proof_outlives_write() {
    let pair = pair().await;
    let (topic_id, bob) = (pair.topics[0], pair.bob.peer_id());
    publish(&pair.alice, topic_id, 1, 10);
    let mut room = FIRST_OPS_BYTES;
    let (messages, first) = pair.net.first_messages(bob, topic_id, &mut room).unwrap();
    let alice = endpoint_addr(pair.alice.peer_id()).unwrap().id;
    let answers = pair.bob_net.handle_messages(alice, messages).unwrap();
    assert!(
        matches!(answers.messages(), [SyncMessage::Fingerprint(_)]),
        "{:?}",
        answers.messages()
    );
    let compared = clock(&pair.alice, topic_id);
    publish(&pair.alice, topic_id, 1, 10);
    let (firsts, equal) = ([(topic_id, first)].into(), [topic_id].into());
    let settled = pair.net.settle_firsts(bob, firsts, &equal, &[], false);
    assert!(matches!(settled[..], [(settled, Ok(()))] if settled == topic_id));
    assert_eq!(pair.proven(topic_id), compared);
    pair.shutdown().await;
}

/// Received ops wait a moment before they go on to a peer that their source syncs with itself.
/// A peer that the source does not reach gets them at once.
#[tokio::test]
async fn forwards_wait_direct() {
    let source = Ed25519Signer::from_bytes(&[1; 32]);
    let others = [2, 3, 4].map(|seed| Ed25519Signer::from_bytes(&[seed; 32]).peer_id());
    let mut seen = BTreeSet::new();
    for index in 0..200 {
        let (node, net) = client(&Lookup::new(), StreamLimits::default()).await;
        let topic_id = TopicId::hash(format!("forwards-{index}"));
        let members = others.into_iter().chain([source.peer_id(), node.peer_id()]);
        let mut genesis = TopicGenesis::new(<Note as crate::Event>::TYPE_ID, members);
        genesis.replication_policy = ReplicationPolicy::all().with_max_sync_peers(1);
        let actor = crate::actor_id_for(topic_id, source.peer_id());
        let written = crate::oplog::Oplog::new();
        written
            .create_topic_genesis(topic_id, actor, genesis, &source)
            .unwrap();
        let ops = crate::oplog::topological(written.storage(), &topic_id).unwrap();
        node.oplog().receive_ops(ops).unwrap();
        let state = node.storage().topic_state(&topic_id).unwrap().unwrap();
        let target = node.sync_peers(topic_id, &state)[0];
        let direct = node.peer_targets(topic_id, source.peer_id(), &state);
        let waits = target == source.peer_id() || direct.contains(&target);
        net.schedule_forwards(source.peer_id(), topic_id).unwrap();
        let due = net.resync_scheduler.next_due().unwrap();
        assert_eq!(due > tokio::time::Instant::now(), waits);
        net.shutdown().await;
        if !seen.insert(waits) || seen.len() < 2 {
            continue;
        }
        return;
    }
    panic!("only one kind of target was found: {seen:?}");
}

/// Ops that a change could only buffer wait for a dependency that another member may hold, so the
/// change wakes the exchange with it.
#[cfg(feature = "database")]
#[tokio::test]
async fn buffered_change_wakes() {
    let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::N0DisableRelay);
    let endpoint = endpoint.bind().await.unwrap();
    let db = commonstorage::Database::memory();
    let alice = Irokle::builder().with_database(db.clone()).unwrap();
    let alice = alice.with_iroh_secret_key(endpoint.secret_key());
    let alice = alice.build().unwrap();
    let [bob, carol] = [2, 3].map(crate::tests::support::node);
    let config = crate::TopicConfig {
        initial_peers: [bob.peer_id(), carol.peer_id()].into(),
        ..crate::TopicConfig::default()
    };
    let topic_id = alice.create_topic::<Note>(config).unwrap().id();
    let ops = crate::oplog::topological(alice.storage(), &topic_id).unwrap();
    bob.oplog().receive_ops(ops).unwrap();
    publish(&bob, topic_id, 2, 10);
    let mut ops = crate::oplog::topological(bob.storage(), &topic_id).unwrap();
    let net = Arc::new(IrohNet::new(endpoint, alice.clone()).unwrap());
    let alice = alice.with_net(Arc::clone(&net));

    let mut change = alice.begin_change([topic_id]).unwrap();
    let mut tx = db.transaction().unwrap();
    let ops = ops.split_off(2);
    let data = SyncData { topic_id, ops };
    let received = change.receive_data(&mut tx, bob.peer_id(), data, |_, _| Ok(()));
    received.unwrap();
    tx.commit().unwrap();
    let published = change.publish();
    assert!(published.received[0].accepted.is_empty());
    let asked = || net.resync_scheduler.target_state(carol.peer_id(), topic_id);
    assert!(asked().is_none());
    published.follow_up();
    assert!(asked().is_some(), "nobody is asked for the dependency");
    net.shutdown().await;
}

/// Work asked for during an attempt keeps its own time, so a steady stream of received ops does
/// not turn into a steady stream of exchanges.
#[test]
fn asked_time_kept() {
    let (peer_id, topic_id) = (PeerId::hash(b"asked"), TopicId::hash(b"asked"));
    let wait = Duration::from_secs(60);
    for (later, clean) in [(true, true), (true, false), (false, true), (false, false)] {
        let scheduler = ResyncScheduler::default();
        scheduler.schedule_now(peer_id, topic_id, false);
        let (_, claims) = scheduler.due_targets(1, 1).pop().unwrap();
        scheduler.schedule_after(peer_id, topic_id, wait, false);
        if !later {
            scheduler.schedule_now(peer_id, topic_id, false);
        }
        match clean {
            true => scheduler.complete_clean(claims[0]),
            false => scheduler.complete_dirty(claims[0], wait * 2),
        }
        let due = scheduler.next_due().expect("the new work is kept");
        assert_eq!(due > tokio::time::Instant::now(), later, "clean: {clean}");
    }
}

/// A node restored from a backup owes its peer an op of its earlier series. A push brings it,
/// although the new series has none yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_after_restore() {
    let mut pair = pair().await;
    let topic_id = pair.topics[0];
    publish(&pair.alice, topic_id, 1, 10);
    let endpoint = pair.net.endpoint().clone();
    pair.alice = Irokle::builder()
        .with_storage(pair.alice.storage().clone())
        .with_iroh_secret_key(endpoint.secret_key())
        .with_author_series(7)
        .build()
        .unwrap();
    pair.net = Arc::new(IrohNet::new(endpoint, pair.alice.clone()).unwrap());

    pair.push().await;
    assert_eq!(clock(&pair.alice, topic_id), clock(&pair.bob, topic_id));
    // Now that bob has shown it, the next push needs no exchange.
    let streams = pair.net.outbound_sync_streams();
    pair.push().await;
    assert_eq!(pair.net.outbound_sync_streams(), streams);
    pair.shutdown().await;
}
