//! Whole exchanges over real endpoints: pages in either direction, both at
//! once, under concurrent writes, and a peer that cannot deliver what it claims.

use crate::tests::support::*;

use std::time::Duration;

struct Pair {
    alice: Irokle,
    bob: Irokle,
    bob_addr: iroh::EndpointAddr,
    topic_id: TopicId,
}

async fn endpoint() -> iroh::Endpoint {
    iroh::Endpoint::builder(iroh::endpoint::presets::N0DisableRelay)
        .alpns(vec![crate::net::IROKLE_SYNC_ALPN.to_vec()])
        .bind()
        .await
        .unwrap()
}

async fn ready_addr(endpoint: &iroh::Endpoint) -> iroh::EndpointAddr {
    use futures::StreamExt;
    use iroh::Watcher;
    let addr = endpoint.addr();
    if !addr.addrs.is_empty() {
        return addr;
    }
    let mut stream = endpoint.watch_addr().stream();
    tokio::time::timeout(Duration::from_secs(5), async move {
        loop {
            let addr = stream.next().await.expect("address stream");
            if !addr.addrs.is_empty() {
                return addr;
            }
        }
    })
    .await
    .expect("dialable address")
}

/// Two local-writing nodes that both hold the topic's genesis.
async fn pair() -> Pair {
    let alice = Irokle::builder()
        .with_write_concern(WriteConcern::Local)
        .with_net(endpoint().await)
        .without_auto_accept()
        .build()
        .unwrap();
    let bob = Irokle::builder()
        .with_peer_whitelist([alice.peer_id()])
        .with_write_concern(WriteConcern::Local)
        .with_net(endpoint().await)
        .build()
        .unwrap();
    let bob_addr = ready_addr(bob.endpoint().unwrap()).await;
    let topic = alice
        .create_topic::<Note>(TopicConfig {
            initial_peers: [bob.peer_id()].into(),
            ..TopicConfig::default()
        })
        .unwrap();
    let genesis = oplog::topological(alice.storage(), &topic.id()).unwrap();
    bob.receive_sync_data_from(
        alice.peer_id(),
        sync::SyncData {
            topic_id: topic.id(),
            ops: genesis,
        },
    )
    .unwrap();
    Pair {
        alice,
        bob,
        bob_addr,
        topic_id: topic.id(),
    }
}

fn publish(node: &Irokle, topic_id: TopicId, count: usize) {
    let topic = node.open_topic::<Note>(topic_id).unwrap();
    for index in 0..count {
        topic
            .publish(Note {
                text: format!("{index}"),
            })
            .unwrap();
    }
}

fn frontier(node: &Irokle, topic_id: TopicId) -> BTreeSet<OpId> {
    node.storage().heads(&topic_id).unwrap()
}

/// Sync until `sync_addr_now` completes, treating an exhausted page budget as
/// progress. Each call either completes, advances or fails; none may hang.
async fn sync_until_done(pair: &Pair) {
    for _ in 0..16 {
        match pair
            .alice
            .sync_addr_now(pair.bob_addr.clone(), pair.topic_id)
            .await
        {
            Ok(()) => return,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {}
            Err(error) => panic!("sync failed: {error}"),
        }
    }
    panic!("sync never completed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pull_pages() {
    let pair = pair().await;
    publish(&pair.bob, pair.topic_id, 5000);
    sync_until_done(&pair).await;
    assert_eq!(
        frontier(&pair.alice, pair.topic_id),
        frontier(&pair.bob, pair.topic_id)
    );
    pair.alice.shutdown_iroh().await;
    pair.bob.shutdown_iroh().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn push_pages() {
    let pair = pair().await;
    publish(&pair.alice, pair.topic_id, 5000);
    sync_until_done(&pair).await;
    assert_eq!(
        frontier(&pair.alice, pair.topic_id),
        frontier(&pair.bob, pair.topic_id)
    );
    assert!(
        pair.alice
            .storage()
            .peer_reached_op(
                &pair.bob.peer_id(),
                &frontier(&pair.alice, pair.topic_id)
                    .into_iter()
                    .next()
                    .unwrap()
            )
            .unwrap(),
        "the pushed frontier is certified by the peer"
    );
    pair.alice.shutdown_iroh().await;
    pair.bob.shutdown_iroh().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn mixed_pages() {
    let pair = pair().await;
    publish(&pair.alice, pair.topic_id, 3000);
    publish(&pair.bob, pair.topic_id, 3000);
    sync_until_done(&pair).await;
    let alice_clock = pair.alice.storage().actor_clock(&pair.topic_id).unwrap();
    let bob_clock = pair.bob.storage().actor_clock(&pair.topic_id).unwrap();
    assert!(alice_clock.dominates(&bob_clock) && bob_clock.dominates(&alice_clock));
    pair.alice.shutdown_iroh().await;
    pair.bob.shutdown_iroh().await;
}

/// Writes that keep arriving while pages move are later work: every call
/// returns, and a final sync after the writes stop completes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn writes_during_pages() {
    let pair = pair().await;
    publish(&pair.bob, pair.topic_id, 4500);
    let writer = {
        let bob = pair.bob.clone();
        let topic_id = pair.topic_id;
        tokio::task::spawn_blocking(move || publish(&bob, topic_id, 2000))
    };
    for _ in 0..3 {
        let result = pair
            .alice
            .sync_addr_now(pair.bob_addr.clone(), pair.topic_id)
            .await;
        assert!(
            result.is_ok()
                || result
                    .as_ref()
                    .is_err_and(|error| error.kind() == std::io::ErrorKind::WouldBlock),
            "a sync under concurrent writes failed: {result:?}"
        );
    }
    writer.await.unwrap();
    sync_until_done(&pair).await;
    assert_eq!(
        frontier(&pair.alice, pair.topic_id),
        frontier(&pair.bob, pair.topic_id)
    );
    pair.alice.shutdown_iroh().await;
    pair.bob.shutdown_iroh().await;
}

/// A peer whose clock claims ops it cannot serve yields a truthful failure,
/// not success and not a spin: each call returns an error promptly.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn unserved_claim_blocks() {
    let pair = pair().await;
    publish(&pair.bob, pair.topic_id, 20);
    let ops = oplog::topological(pair.bob.storage(), &pair.topic_id).unwrap();
    pair.bob.storage().drop_op_record(&ops[3].id);
    pair.bob.recheck_topics().unwrap();
    for _ in 0..3 {
        let result = pair
            .alice
            .sync_addr_now(pair.bob_addr.clone(), pair.topic_id)
            .await;
        assert!(result.is_err(), "an incomplete peer must not look synced");
    }
    assert!(
        pair.alice.storage().actor_clock(&pair.topic_id).unwrap()
            != pair.bob.storage().actor_clock(&pair.topic_id).unwrap()
    );
    pair.alice.shutdown_iroh().await;
    pair.bob.shutdown_iroh().await;
}

/// Equal fingerprints of one exchange are stored in one commit. A topic that differs, or whose
/// member the peer is not, keeps nothing from the others.
#[cfg(feature = "database")]
#[test]
fn fingerprints_share_commit() {
    each_database(|place| {
        let storage = place.store();
        let config = NodeConfig {
            signer: Ed25519Signer::from_bytes(&[1; 32]),
            ..NodeConfig::default()
        };
        let node = Irokle::with_storage(storage.clone(), config).unwrap();
        let peer = Ed25519Signer::from_bytes(&[2; 32]).peer_id();
        let topics = [true, true, true, false].map(|member| {
            let config = TopicConfig {
                initial_peers: member.then_some(peer).into_iter().collect(),
                ..TopicConfig::default()
            };
            node.create_topic::<Note>(config).unwrap().id()
        });
        let mut fingerprints = topics
            .map(|topic| (topic, storage.topic_fingerprint(&topic).unwrap()))
            .into_iter()
            .collect::<std::collections::BTreeMap<_, _>>();
        fingerprints.insert(topics[2], [0; 32]);
        let attempts = storage.counters().transaction_attempts;
        let mut recorded = node.record_fingerprints(peer, fingerprints);
        assert_eq!(storage.counters().transaction_attempts, attempts + 1);
        for (topic, stored) in [(topics[0], true), (topics[1], true), (topics[2], false)] {
            assert_eq!(recorded.remove(&topic).unwrap().unwrap(), stored);
            assert_eq!(storage.peer_ack(&peer, &topic).unwrap().is_some(), stored);
        }
        let stranger = recorded.remove(&topics[3]).unwrap();
        assert!(matches!(stranger, Err(Error::NotTopicMember)));
    });
}

/// Events of a change that the caller committed reach a peer once the change was followed up.
#[cfg(feature = "database")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn staged_change_syncs() {
    for kind in built_kinds() {
        println!("database {kind}");
        let folder = tempfile::tempdir().unwrap();
        sync_staged(Place::new(kind, folder.path()).database()).await;
    }
}

#[cfg(feature = "database")]
async fn sync_staged(db: commonstorage::Database) {
    let lookup = iroh::address_lookup::memory::MemoryLookup::new();
    let bind = || {
        iroh::Endpoint::builder(iroh::endpoint::presets::N0DisableRelay)
            .address_lookup(lookup.clone())
            .alpns(vec![crate::net::IROKLE_SYNC_ALPN.to_vec()])
            .bind()
    };
    let endpoints = [bind().await.unwrap(), bind().await.unwrap()];
    for endpoint in &endpoints {
        lookup.add_endpoint_info(ready_addr(endpoint).await);
    }
    let [first, second] = endpoints;
    let bob = Irokle::builder().without_peer_whitelist().with_net(second);
    let bob = bob.build().unwrap();
    let alice = Irokle::builder().with_database(db.clone()).unwrap();
    let alice = alice
        .without_peer_whitelist()
        .with_net(first)
        .build()
        .unwrap();
    let config = TopicConfig {
        initial_peers: [bob.peer_id()].into(),
        ..TopicConfig::default()
    };
    let topic = alice.create_topic::<Note>(config).unwrap().id();
    let reaches = async |id: OpId| {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        while bob.storage().get_op(&id).unwrap().is_none() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "the op never reached the peer"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    let genesis = genesis_of(alice.storage(), &topic).unwrap();
    reaches(genesis).await;
    let event = crate::BoundEvent {
        topic_id: topic,
        actor_id: actor_id_for(topic, alice.peer_id()),
        event: EventEnvelope::encode_event(&Note {
            text: "staged".into(),
        })
        .unwrap(),
        genesis,
    };
    let events = [event];
    // The answer of the peer to the genesis may be stored before the commit, which then conflicts.
    let published = loop {
        let mut change = alice.begin_change([topic]).unwrap();
        let mut tx = db.transaction().unwrap();
        change.create_events(&mut tx, &events).unwrap();
        match tx.commit() {
            Ok(()) => break change.publish(),
            Err(error) if error.is_conflict() => change.refuse(&error),
            Err(error) => panic!("{error}"),
        }
    };
    let id = published.created[0].id;
    let owed = alice
        .storage()
        .has_sync_obligations(&bob.peer_id(), &topic)
        .unwrap();
    // An exchange that still runs may have brought the op already.
    assert!(owed || bob.storage().get_op(&id).unwrap().is_some());
    published.follow_up();
    reaches(id).await;
    alice.shutdown_iroh().await;
    bob.shutdown_iroh().await;
}
