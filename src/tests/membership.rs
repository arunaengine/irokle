use crate::tests::support::*;

#[test]
fn introduced_peer_rejects() {
    let alice = node(89);
    let bob = node(90);
    let topic = alice
        .create_topic::<Note>(TopicConfig {
            initial_peers: [bob.peer_id()].into(),
            ..TopicConfig::default()
        })
        .unwrap();
    topic
        .publish(Note {
            text: "invite".into(),
        })
        .unwrap();

    let bob_summary = bob.sync_summary(topic.id()).unwrap();
    let data = alice.plan_sync_data(bob.peer_id(), &bob_summary).unwrap();
    bob.receive_sync_data_from(alice.peer_id(), data).unwrap();
    assert_eq!(bob.list_topics().unwrap().len(), 1);

    bob.reject_topic(topic.id()).unwrap();
    assert!(matches!(
        bob.open_topic::<Note>(topic.id()),
        Err(Error::NotTopicMember)
    ));

    let alice_summary = alice.sync_summary(topic.id()).unwrap();
    let rejection = bob.plan_sync_data(alice.peer_id(), &alice_summary).unwrap();
    alice
        .receive_sync_data_from(bob.peer_id(), rejection)
        .unwrap();
    assert!(
        !alice
            .storage()
            .topic_state(&topic.id())
            .unwrap()
            .unwrap()
            .members
            .contains(&bob.peer_id())
    );
}

#[test]
fn late_batch_accepted() {
    let alice = node(107);
    let bob = node(108);
    let charlie = node(109);
    let topic = alice
        .create_topic::<Note>(TopicConfig {
            initial_peers: [bob.peer_id()].into(),
            ..TopicConfig::default()
        })
        .unwrap();
    topic
        .publish(Note {
            text: "before join".into(),
        })
        .unwrap();
    topic.add_peer(charlie.peer_id()).unwrap();
    topic
        .publish(Note {
            text: "after join".into(),
        })
        .unwrap();

    let charlie_summary = charlie.sync_summary(topic.id()).unwrap();
    let data = alice
        .plan_sync_data(charlie.peer_id(), &charlie_summary)
        .unwrap();
    let ack = charlie
        .receive_sync_data_from(alice.peer_id(), data)
        .unwrap()
        .0;
    alice.apply_sync_ack(&ack).unwrap();

    let charlie_topic = charlie.open_topic::<Note>(topic.id()).unwrap();
    assert_eq!(
        charlie_topic
            .history(history::HistoryOrder::OldestFirst)
            .unwrap()
            .len(),
        2
    );
    assert!(
        charlie
            .storage()
            .topic_state(&topic.id())
            .unwrap()
            .unwrap()
            .members
            .contains(&charlie.peer_id())
    );
}

#[test]
fn controls_any_order() {
    let alice = node(21);
    let bob = node(22);
    let target = PeerId::hash(b"target-peer");
    let topic = alice
        .create_topic::<Note>(TopicConfig {
            initial_peers: [bob.peer_id()].into(),
            ..TopicConfig::default()
        })
        .unwrap();
    let genesis = oplog::topological(alice.storage(), &topic.id()).unwrap()[0].clone();

    bob.receive_sync_data_from(
        alice.peer_id(),
        sync::SyncData {
            topic_id: topic.id(),
            ops: vec![genesis.clone()],
        },
    )
    .unwrap();
    let bob_topic = bob.open_topic::<Note>(topic.id()).unwrap();

    topic.add_peer(target).unwrap();
    bob_topic.remove_peer(target).unwrap();

    let add = oplog::topological(alice.storage(), &topic.id())
        .unwrap()
        .into_iter()
        .find(|op| matches!(&op.signed.body.payload, TopicPayload::Control(TopicControl::AddPeer { peer }) if *peer == target))
        .unwrap();
    let remove = oplog::topological(bob.storage(), &topic.id())
        .unwrap()
        .into_iter()
        .find(|op| matches!(&op.signed.body.payload, TopicPayload::Control(TopicControl::RemovePeer { peer }) if *peer == target))
        .unwrap();

    let replica_a = node(23);
    let replica_b = node(24);
    for replica in [&replica_a, &replica_b] {
        replica
            .receive_sync_data_as_local(sync::SyncData {
                topic_id: topic.id(),
                ops: vec![genesis.clone()],
            })
            .unwrap();
    }
    replica_a
        .receive_sync_data_as_local(sync::SyncData {
            topic_id: topic.id(),
            ops: vec![add.clone(), remove.clone()],
        })
        .unwrap();
    replica_b
        .receive_sync_data_as_local(sync::SyncData {
            topic_id: topic.id(),
            ops: vec![remove, add],
        })
        .unwrap();

    let members_a = replica_a
        .storage()
        .topic_state(&topic.id())
        .unwrap()
        .unwrap()
        .members;
    let members_b = replica_b
        .storage()
        .topic_state(&topic.id())
        .unwrap()
        .unwrap()
        .members;
    assert_eq!(members_a, members_b);
}

#[test]
fn rejects_unknown_nonmember() {
    let a = node(10);
    let topic = a.create_topic::<Note>(TopicConfig::default()).unwrap();
    let outsider = node(11);
    let raw_data = sync::SyncData {
        topic_id: topic.id(),
        ops: oplog::topological(a.storage(), &topic.id()).unwrap(),
    };

    let err = outsider
        .receive_sync_data_from(a.peer_id(), raw_data)
        .unwrap_err();
    assert!(matches!(err, Error::BootstrapPending { .. }));
    assert!(
        outsider
            .storage()
            .topic_state(&topic.id())
            .unwrap()
            .is_none()
    );
}

#[test]
fn cannot_backdate_join() {
    let alice = node(13);
    let bob_signer = Ed25519Signer::from_bytes(&[14; 32]);
    let topic = alice.create_topic::<Note>(TopicConfig::default()).unwrap();
    let genesis = oplog::topological(alice.storage(), &topic.id()).unwrap()[0].clone();
    topic.add_peer(bob_signer.peer_id()).unwrap();

    let op = Op::sign(
        OpBody {
            topic_id: topic.id(),
            author: bob_signer.peer_id(),
            actor_id: actor_id_for(topic.id(), bob_signer.peer_id()),
            actor_seq: 1,
            actor_prev: None,
            deps: [genesis.id].into(),
            generation: genesis.signed.body.generation + 1,
            payload: TopicPayload::Event(
                EventEnvelope::encode_event(&Note {
                    text: "backdated".into(),
                })
                .unwrap(),
            ),
        },
        &bob_signer,
    )
    .unwrap();
    let oplog = oplog::Oplog::with_storage(alice.storage().clone());

    assert!(matches!(oplog.receive_op(op), Err(Error::NotTopicMember)));
}

#[test]
fn event_before_remove() {
    let alice = node(15);
    let bob = node(16);
    let topic = alice
        .create_topic::<Note>(TopicConfig {
            initial_peers: [bob.peer_id()].into(),
            ..TopicConfig::default()
        })
        .unwrap();
    let genesis = oplog::topological(alice.storage(), &topic.id()).unwrap()[0].clone();
    bob.receive_sync_data_from(
        alice.peer_id(),
        sync::SyncData {
            topic_id: topic.id(),
            ops: vec![genesis.clone()],
        },
    )
    .unwrap();
    let bob_topic = bob.open_topic::<Note>(topic.id()).unwrap();
    bob_topic
        .publish(Note {
            text: "before remove".into(),
        })
        .unwrap();
    let bob_event = oplog::topological(bob.storage(), &topic.id()).unwrap()[1].clone();

    topic.remove_peer(bob.peer_id()).unwrap();
    let alice_oplog = oplog::Oplog::with_storage(alice.storage().clone());

    assert!(alice_oplog.receive_op(bob_event).is_ok());
}

#[test]
fn rejects_wrong_actor() {
    let alice = node(17);
    let bob_signer = Ed25519Signer::from_bytes(&[18; 32]);
    let topic = alice
        .create_topic::<Note>(TopicConfig {
            initial_peers: [bob_signer.peer_id()].into(),
            ..TopicConfig::default()
        })
        .unwrap();
    let genesis = oplog::topological(alice.storage(), &topic.id()).unwrap()[0].clone();
    let op = Op::sign(
        OpBody {
            topic_id: topic.id(),
            author: bob_signer.peer_id(),
            actor_id: actor_id_for(topic.id(), alice.peer_id()),
            actor_seq: 2,
            actor_prev: Some(genesis.id),
            deps: [genesis.id].into(),
            generation: genesis.signed.body.generation + 1,
            payload: TopicPayload::Event(
                EventEnvelope::encode_event(&Note {
                    text: "impersonate".into(),
                })
                .unwrap(),
            ),
        },
        &bob_signer,
    )
    .unwrap();
    let oplog = oplog::Oplog::with_storage(alice.storage().clone());

    assert!(matches!(
        oplog.receive_op(op),
        Err(Error::ActorAuthorMismatch)
    ));
}

#[test]
fn catchup_reads_bounded() {
    use std::sync::atomic::Ordering;

    const HISTORY: usize = 128;
    const BACKLOG: usize = 32;
    for removed in [false, true] {
        let alice = node(110);
        let bob = node(111);
        let topic = alice
            .create_topic::<Note>(TopicConfig {
                initial_peers: [bob.peer_id()].into(),
                ..TopicConfig::default()
            })
            .unwrap();
        for i in 0..HISTORY {
            topic
                .publish(Note {
                    text: i.to_string(),
                })
                .unwrap();
        }
        let summary = bob.sync_summary(topic.id()).unwrap();
        bob.receive_sync_data_from(
            alice.peer_id(),
            alice.plan_sync_data(bob.peer_id(), &summary).unwrap(),
        )
        .unwrap();
        let bob_topic = bob.open_topic::<Note>(topic.id()).unwrap();
        if removed {
            bob_topic.remove_peer(alice.peer_id()).unwrap();
        } else {
            bob_topic
                .publish(Note {
                    text: "local divergence".into(),
                })
                .unwrap();
        }
        for i in 0..BACKLOG {
            topic
                .publish(Note {
                    text: format!("backlog {i}"),
                })
                .unwrap();
        }
        let summary = bob.sync_summary(topic.id()).unwrap();
        let data = alice.plan_sync_data(bob.peer_id(), &summary).unwrap();
        assert_eq!(data.ops.len(), BACKLOG);
        let storage = StaleReadStorage::new(bob.storage().clone());
        let receiver = oplog::Oplog::with_storage(storage.clone());
        receiver.receive_ops(data.ops).unwrap();
        let reads = storage.op_reads.load(Ordering::Relaxed);
        assert!(
            reads <= 16 * (HISTORY + BACKLOG),
            "catch-up reread history per event: removed={removed}, reads={reads}"
        );
        assert_eq!(
            storage
                .actor_clock(&topic.id())
                .unwrap()
                .get(&actor_id_for(topic.id(), alice.peer_id())),
            (HISTORY + BACKLOG + 1) as u64
        );
        assert_eq!(
            storage
                .topic_state(&topic.id())
                .unwrap()
                .unwrap()
                .members
                .contains(&alice.peer_id()),
            !removed
        );
    }
}

/// Writers that see each other's ops make ops with several dependencies, which
/// the projection cache does not keep, so a member check must not reread history.
#[test]
fn concurrent_reads_bounded() {
    use std::sync::atomic::Ordering;

    const HISTORY: usize = 256;
    const ROUNDS: usize = 8;
    let alice = node(112);
    let bob = node(113);
    let topic = alice
        .create_topic::<Note>(TopicConfig {
            initial_peers: [bob.peer_id()].into(),
            ..TopicConfig::default()
        })
        .unwrap();
    topic.add_peer(PeerId::hash(b"later-peer")).unwrap();
    for i in 0..HISTORY {
        topic
            .publish(Note {
                text: i.to_string(),
            })
            .unwrap();
    }
    let summary = bob.sync_summary(topic.id()).unwrap();
    bob.receive_sync_data_from(
        alice.peer_id(),
        alice.plan_sync_data(bob.peer_id(), &summary).unwrap(),
    )
    .unwrap();
    let bob_topic = bob.open_topic::<Note>(topic.id()).unwrap();
    let storage = StaleReadStorage::new(bob.storage().clone());
    let receiver = oplog::Oplog::with_storage(storage.clone());
    let sender = oplog::Oplog::with_storage(alice.storage().clone());
    for i in 0..ROUNDS {
        let ours = bob_topic
            .publish(Note {
                text: format!("bob {i}"),
            })
            .unwrap();
        let theirs = topic
            .publish(Note {
                text: format!("alice {i}"),
            })
            .unwrap();
        let theirs = alice.storage().get_op(&theirs.meta.op_id).unwrap().unwrap();
        assert_eq!(theirs.signed.body.deps.len(), if i == 0 { 1 } else { 2 });
        receiver.receive_op(theirs).unwrap();
        sender
            .receive_op(bob.storage().get_op(&ours.meta.op_id).unwrap().unwrap())
            .unwrap();
    }
    let reads = storage.op_reads.load(Ordering::Relaxed);
    assert!(
        reads < HISTORY,
        "member checks reread history: reads={reads}"
    );
    assert_eq!(
        storage
            .actor_clock(&topic.id())
            .unwrap()
            .get(&actor_id_for(topic.id(), alice.peer_id())),
        (HISTORY + ROUNDS + 2) as u64
    );
}

/// A peer may number its ops in any of its series, but never in one of another peer.
#[test]
fn series_keep_owner() {
    let (alice, bob) = (node(112).peer_id(), node(113).peer_id());
    let topic = TopicId::hash(b"series");
    let first = actor_id_for(topic, alice);
    assert_eq!(first.in_series(0), first);
    for series in [1, 0x0100_0000, u32::MAX] {
        let actor = first.in_series(series);
        assert_ne!(actor, first);
        assert!(actor.belongs_to(topic, alice));
        assert!(!actor.belongs_to(topic, bob));
        assert!(!actor.belongs_to(TopicId::hash(b"other"), alice));
    }
}
