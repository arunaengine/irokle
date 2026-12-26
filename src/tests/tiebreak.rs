use crate::tests::support::*;

use crate::TopicEviction;
use crate::oplog::Oplog;
use crate::sync::SyncEngine;

/// One forked topic after both sides have exchanged chains, normalized so
/// `winner_*` refers to the side whose genesis id is the lexicographically
/// smaller one (the side that must keep its chain).
struct Fork {
    topic_id: TopicId,
    a_won: bool,
    winner_oplog: Oplog,
    winner_signer: Ed25519Signer,
    winner_genesis: Op,
    winner_event: Op,
    winner_result: crate::Admitted,
    loser_oplog: Oplog,
    loser_signer: Ed25519Signer,
    loser_genesis: Op,
    loser_event: Op,
    loser_result: crate::Admitted,
}

fn seed_side(
    topic_id: TopicId,
    seed: u8,
    peer_seed: u8,
    text: &str,
) -> (Oplog, Ed25519Signer, Op, Op) {
    let peer = Ed25519Signer::from_bytes(&[peer_seed; 32]).peer_id();
    forked_side(MemoryStorage::new(), topic_id, seed, [peer], text)
}

fn build_fork(seed_a: u8, seed_b: u8) -> Fork {
    let topic_id = TopicId::hash(b"genesis-fork-topic");
    let (oplog_a, signer_a, g_a, e_a) = seed_side(topic_id, seed_a, seed_b, "a-branch");
    let (oplog_b, signer_b, g_b, e_b) = seed_side(topic_id, seed_b, seed_a, "b-branch");

    let result_a = oplog_a
        .receive_ops_from_peer_evicting(Some(signer_b.peer_id()), vec![g_b.clone(), e_b.clone()])
        .unwrap();
    let result_b = oplog_b
        .receive_ops_from_peer_evicting(Some(signer_a.peer_id()), vec![g_a.clone(), e_a.clone()])
        .unwrap();

    let a_won = g_a.id < g_b.id;
    if a_won {
        Fork {
            topic_id,
            a_won,
            winner_oplog: oplog_a,
            winner_signer: signer_a,
            winner_genesis: g_a,
            winner_event: e_a,
            winner_result: result_a,
            loser_oplog: oplog_b,
            loser_signer: signer_b,
            loser_genesis: g_b,
            loser_event: e_b,
            loser_result: result_b,
        }
    } else {
        Fork {
            topic_id,
            a_won,
            winner_oplog: oplog_b,
            winner_signer: signer_b,
            winner_genesis: g_b,
            winner_event: e_b,
            winner_result: result_b,
            loser_oplog: oplog_a,
            loser_signer: signer_a,
            loser_genesis: g_a,
            loser_event: e_a,
            loser_result: result_a,
        }
    }
}

fn admitted_ids(oplog: &Oplog, topic_id: &TopicId) -> BTreeSet<OpId> {
    oplog.storage().list_op_ids(topic_id).unwrap()
}

fn assert_fork_converged(fork: &Fork) {
    // Exactly one side reset: only the loser evicts.
    assert!(fork.winner_result.evictions.is_empty());
    assert_eq!(fork.loser_result.evictions.len(), 1);

    // Both sides now agree on the winning genesis and the same admitted ops.
    let winner_genesis = fork.winner_genesis.id;
    let expected: BTreeSet<OpId> = [winner_genesis, fork.winner_event.id].into();
    assert_eq!(
        fork.winner_oplog
            .storage()
            .topic_state(&fork.topic_id)
            .unwrap()
            .unwrap()
            .genesis,
        winner_genesis
    );
    assert_eq!(
        fork.loser_oplog
            .storage()
            .topic_state(&fork.topic_id)
            .unwrap()
            .unwrap()
            .genesis,
        winner_genesis
    );
    assert_eq!(admitted_ids(&fork.winner_oplog, &fork.topic_id), expected);
    assert_eq!(admitted_ids(&fork.loser_oplog, &fork.topic_id), expected);
}

#[test]
fn smaller_genesis_wins() {
    let fork = build_fork(1, 2);
    assert_fork_converged(&fork);

    // The loser's eviction carries its pre-reset payloads in order.
    let eviction: &TopicEviction = &fork.loser_result.evictions[0];
    assert_eq!(eviction.topic_id, fork.topic_id);
    assert_eq!(eviction.losing_genesis, fork.loser_genesis.id);
    assert_eq!(eviction.winning_genesis, fork.winner_genesis.id);
    assert_eq!(eviction.evicted.len(), 1);
    assert_eq!(eviction.evicted[0].op_id, fork.loser_event.id);
    assert_eq!(
        eviction.evicted[0].actor_id,
        fork.loser_event.signed.body.actor_id
    );
    assert_eq!(eviction.evicted[0].author, fork.loser_signer.peer_id());
    assert_eq!(eviction.evicted[0].actor_seq, 2);
    assert_eq!(
        eviction.evicted[0].payload,
        fork.loser_event.signed.body.payload
    );
}

/// A tie-break paused inside its resolution on one store must not hold up a
/// tie-break on an unrelated store.
#[test]
fn unrelated_genesis_proceeds() {
    let topic_id = TopicId::hash(b"slow-genesis-topic");
    let peer = |seed: u8| Ed25519Signer::from_bytes(&[seed; 32]).peer_id();
    let stale = || StaleReadStorage::new(MemoryStorage::new());
    let (log_a, signer_a, g_a, e_a) = forked_side(stale(), topic_id, 5, [peer(6)], "a");
    let (log_b, signer_b, g_b, e_b) = forked_side(stale(), topic_id, 6, [peer(5)], "b");
    let (loser, loser_event, winner_peer, winner_ops) = if g_a.id < g_b.id {
        (log_b, e_b, signer_a.peer_id(), vec![g_a, e_a])
    } else {
        (log_a, e_a, signer_b.peer_id(), vec![g_b, e_b])
    };

    // The loser reads its discarded event while resolving, and waits there.
    let gate = Arc::new(Gate::default());
    let release = gate.releaser();
    loser
        .storage()
        .arm_read(GatePoint::Meta(loser_event.id), Arc::clone(&gate));
    let skip = gate.skipper();
    let slow = thread::spawn(move || {
        let _skip = skip;
        loser.receive_ops_from_peer_evicting(Some(winner_peer), winner_ops)
    });
    gate.expect_arrival("the paused tie-break");

    let (sender, receiver) = std::sync::mpsc::channel();
    let unrelated = thread::spawn(move || sender.send(build_fork(7, 8)).unwrap());
    let fork = receiver
        .recv_timeout(std::time::Duration::from_secs(30))
        .expect("an unrelated store's tie-break waited behind a paused one");
    assert_fork_converged(&fork);
    unrelated.join().unwrap();

    drop(release);
    let slow = slow.join().unwrap().unwrap();
    assert_eq!(slow.evictions.len(), 1);
}

#[test]
fn receive_genesis_eviction() {
    let topic_id = TopicId::hash(b"genesis-fork-sync-receive");
    let (oplog_a, signer_a, g_a, e_a) = seed_side(topic_id, 1, 2, "a-branch");
    let (oplog_b, signer_b, g_b, e_b) = seed_side(topic_id, 2, 1, "b-branch");
    let (
        loser_oplog,
        loser_peer,
        winner_peer,
        loser_genesis,
        loser_event,
        winner_genesis,
        winner_event,
    ) = if g_a.id < g_b.id {
        (
            oplog_b,
            signer_b.peer_id(),
            signer_a.peer_id(),
            g_b,
            e_b,
            g_a,
            e_a,
        )
    } else {
        (
            oplog_a,
            signer_a.peer_id(),
            signer_b.peer_id(),
            g_a,
            e_a,
            g_b,
            e_b,
        )
    };

    let engine = SyncEngine::new(loser_oplog, loser_peer);
    let (ack, evictions) = engine
        .receive_data(
            winner_peer,
            loser_peer,
            sync::SyncData {
                topic_id,
                ops: vec![winner_genesis.clone(), winner_event],
            },
        )
        .unwrap();

    assert!(ack.accepted.contains(&winner_genesis.id));
    assert_eq!(evictions.len(), 1);
    assert_eq!(evictions[0].losing_genesis, loser_genesis.id);
    assert_eq!(evictions[0].winning_genesis, winner_genesis.id);
    assert_eq!(evictions[0].evicted[0].op_id, loser_event.id);
}

#[test]
fn node_reports_eviction() {
    let topic_id = TopicId::hash(b"genesis-fork-node-receive");
    let (_, signer_a, g_a, e_a) = seed_side(topic_id, 1, 2, "a-branch");
    let (_, signer_b, g_b, e_b) = seed_side(topic_id, 2, 1, "b-branch");
    let (loser_signer, loser_genesis, loser_event, winner_signer, winner_genesis, winner_event) =
        if g_a.id < g_b.id {
            (signer_b, g_b, e_b, signer_a, g_a, e_a)
        } else {
            (signer_a, g_a, e_a, signer_b, g_b, e_b)
        };
    let node = Irokle::new(NodeConfig {
        signer: loser_signer.clone(),
        default_write_concern: WriteConcern::Local,
        ..NodeConfig::default()
    })
    .unwrap();
    node.receive_sync_data_from(
        loser_signer.peer_id(),
        sync::SyncData {
            topic_id,
            ops: vec![loser_genesis.clone(), loser_event.clone()],
        },
    )
    .unwrap();

    let (ack, evictions) = node
        .receive_sync_data_from(
            winner_signer.peer_id(),
            sync::SyncData {
                topic_id,
                ops: vec![winner_genesis.clone(), winner_event],
            },
        )
        .unwrap();

    assert!(ack.accepted.contains(&winner_genesis.id));
    assert_eq!(evictions.len(), 1);
    assert_eq!(evictions[0].losing_genesis, loser_genesis.id);
    assert_eq!(evictions[0].winning_genesis, winner_genesis.id);
    assert_eq!(evictions[0].evicted[0].op_id, loser_event.id);
}

#[test]
fn nonmember_no_reset() {
    let topic_id = TopicId::hash(b"genesis-fork-topic");
    // Local chain with no other members, so its membership is exactly {local}.
    let local_signer = Ed25519Signer::from_bytes(&[1; 32]);
    let local = Oplog::with_storage(MemoryStorage::new());
    let local_actor = actor_id_for(topic_id, local_signer.peer_id());
    let local_genesis = local
        .create_topic_genesis(
            topic_id,
            local_actor,
            TopicGenesis {
                event_type_id: Note::TYPE_ID.into(),
                initial_peers: BTreeSet::new(),
                replication_policy: ReplicationPolicy::default(),
            },
            &local_signer,
        )
        .unwrap();
    let local_event = local
        .create_event_op(
            topic_id,
            local_actor,
            EventEnvelope::encode_event(&Note {
                text: "local".into(),
            })
            .unwrap(),
            &local_signer,
        )
        .unwrap();

    // A non-member foreign genesis whose id is smaller than the local one, so
    // only the membership gate (not id ordering) keeps the local chain.
    let (foreign_signer, foreign_genesis) = (2..=255_u8)
        .find_map(|seed| {
            let signer = Ed25519Signer::from_bytes(&[seed; 32]);
            let source = Oplog::with_storage(MemoryStorage::new());
            let actor = actor_id_for(topic_id, signer.peer_id());
            let genesis = source
                .create_topic_genesis(
                    topic_id,
                    actor,
                    TopicGenesis {
                        event_type_id: Note::TYPE_ID.into(),
                        initial_peers: BTreeSet::new(),
                        replication_policy: ReplicationPolicy::default(),
                    },
                    &signer,
                )
                .unwrap();
            (genesis.id < local_genesis.id).then_some((signer, genesis))
        })
        .expect("a smaller-id non-member genesis seed exists");

    let members = local
        .storage()
        .topic_state(&topic_id)
        .unwrap()
        .unwrap()
        .members;
    assert!(!members.contains(&foreign_signer.peer_id()));

    let result = local
        .receive_ops_from_peer_evicting(
            Some(foreign_signer.peer_id()),
            vec![foreign_genesis.clone()],
        )
        .unwrap();
    assert!(result.evictions.is_empty());
    assert!(result.accepted.is_empty());

    // The local chain survives untouched despite the smaller foreign id.
    assert_eq!(
        local
            .storage()
            .topic_state(&topic_id)
            .unwrap()
            .unwrap()
            .genesis,
        local_genesis.id
    );
    assert_eq!(
        admitted_ids(&local, &topic_id),
        [local_genesis.id, local_event.id].into()
    );
}

/// A removal of an initial peer and that peer's smaller genesis reach two
/// replicas in opposite orders. Initial peers of the replaced genesis decide,
/// not current membership, so both replicas keep the same genesis.
#[test]
fn removal_order_converges() {
    let topic_id = TopicId::hash(b"removal-order-converges");
    let owner = Ed25519Signer::from_bytes(&[91; 32]);
    let peer = Ed25519Signer::from_bytes(&[92; 32]);
    let genesis_of = |signer: &Ed25519Signer, peers: [PeerId; 1], max_sync_peers: usize| {
        let created = TopicGenesis {
            event_type_id: Note::TYPE_ID.into(),
            initial_peers: peers.into(),
            replication_policy: ReplicationPolicy::all().with_max_sync_peers(max_sync_peers),
        };
        Oplog::new()
            .create_topic_genesis(
                topic_id,
                actor_id_for(topic_id, signer.peer_id()),
                created,
                signer,
            )
            .unwrap()
    };
    let original = genesis_of(&owner, [peer.peer_id()], 1);
    let smaller = (2..4096)
        .map(|nonce| genesis_of(&peer, [owner.peer_id()], nonce))
        .find(|genesis| genesis.id < original.id)
        .expect("a smaller genesis nonce exists");
    let first = Oplog::new();
    let second = Oplog::new();
    first.receive_op(original.clone()).unwrap();
    second.receive_op(original).unwrap();
    let removal = first
        .create_control_op(
            topic_id,
            actor_id_for(topic_id, owner.peer_id()),
            TopicControl::RemovePeer {
                peer: peer.peer_id(),
            },
            &owner,
        )
        .unwrap();
    first.receive_op(smaller.clone()).unwrap();
    second.receive_op(smaller.clone()).unwrap();
    let _ = second.receive_op(removal);
    let genesis = |log: &Oplog| {
        log.storage()
            .topic_state(&topic_id)
            .unwrap()
            .unwrap()
            .genesis
    };
    assert_eq!(genesis(&first), smaller.id);
    assert_eq!(genesis(&second), smaller.id);
}

/// Geneses naming A, B and C, a smaller one by C without B, and a still smaller
/// one by B naming all three. Every arrival order keeps the smallest, since only
/// a genesis naming the same initial peers may replace another.
#[test]
fn successive_geneses_agree() {
    let topic_id = TopicId::hash(b"successive-geneses-agree");
    let [a, b, c] = [93_u8, 94, 95].map(|seed| Ed25519Signer::from_bytes(&[seed; 32]));
    let genesis_of = |signer: &Ed25519Signer, peers: &[&Ed25519Signer], nonce: usize| {
        let created = TopicGenesis {
            event_type_id: Note::TYPE_ID.into(),
            initial_peers: peers.iter().map(|peer| peer.peer_id()).collect(),
            replication_policy: ReplicationPolicy::all().with_max_sync_peers(nonce),
        };
        Oplog::new()
            .create_topic_genesis(
                topic_id,
                actor_id_for(topic_id, signer.peer_id()),
                created,
                signer,
            )
            .unwrap()
    };
    let first = genesis_of(&a, &[&b, &c], 1);
    let narrower = (2..4096)
        .map(|nonce| genesis_of(&c, &[&a], nonce))
        .find(|genesis| genesis.id < first.id)
        .expect("a smaller genesis nonce exists");
    let smallest = (2..4096)
        .map(|nonce| genesis_of(&b, &[&a, &c], nonce))
        .find(|genesis| genesis.id < narrower.id)
        .expect("a smaller genesis nonce exists");
    for order in [
        [&narrower, &smallest, &narrower],
        [&smallest, &narrower, &smallest],
    ] {
        let log = Oplog::new();
        log.receive_op(first.clone()).unwrap();
        for genesis in order {
            let _ = log.receive_op(genesis.clone());
        }
        let state = log.storage().topic_state(&topic_id).unwrap().unwrap();
        assert_eq!(state.genesis, smallest.id);
    }
}

#[test]
fn fork_symmetric() {
    // Deterministic ed25519 signing makes genesis ids stable, so scanning seed
    // pairs surfaces both orderings (each physical side wins at least once).
    let mut saw_a_win = false;
    let mut saw_b_win = false;
    for peer_seed in 2..=16_u8 {
        let fork = build_fork(1, peer_seed);
        assert_fork_converged(&fork);
        if fork.a_won {
            saw_a_win = true;
        } else {
            saw_b_win = true;
        }
    }
    assert!(
        saw_a_win && saw_b_win,
        "expected the winner to fall on each physical side across seeds"
    );
}

#[test]
fn reset_acks_converge() {
    let fork = build_fork(1, 2);
    assert_fork_converged(&fork);

    let topic_id = fork.topic_id;
    let winner_peer = fork.winner_signer.peer_id();
    let loser_peer = fork.loser_signer.peer_id();
    let sync_winner = SyncEngine::new(fork.winner_oplog.clone(), winner_peer);
    let sync_loser = SyncEngine::new(fork.loser_oplog.clone(), loser_peer);

    // A normal sync round in both directions. Fingerprints already match after
    // resolution, so no ops move; the point is that the signed acks validate
    // and each clock dominates the other's.
    let loser_summary = sync_loser.summary(topic_id).unwrap();
    let data_for_loser = sync_winner.plan_data(loser_peer, &loser_summary).unwrap();
    assert!(data_for_loser.ops.is_empty());
    let (mut ack_from_loser, _) = sync_loser
        .receive_data(winner_peer, loser_peer, data_for_loser)
        .unwrap();
    ack_from_loser.sign(&fork.loser_signer).unwrap();
    sync_winner.apply_ack(&ack_from_loser).unwrap();

    let winner_summary = sync_winner.summary(topic_id).unwrap();
    let data_for_winner = sync_loser.plan_data(winner_peer, &winner_summary).unwrap();
    assert!(data_for_winner.ops.is_empty());
    let (mut ack_from_winner, _) = sync_winner
        .receive_data(loser_peer, winner_peer, data_for_winner)
        .unwrap();
    ack_from_winner.sign(&fork.winner_signer).unwrap();
    sync_loser.apply_ack(&ack_from_winner).unwrap();

    // target_needs_sync is false in both directions: no obligations and each
    // stored ack clock dominates the local clock.
    let winner_clock = fork.winner_oplog.storage().actor_clock(&topic_id).unwrap();
    let loser_clock = fork.loser_oplog.storage().actor_clock(&topic_id).unwrap();
    let ack_of_loser = fork
        .winner_oplog
        .storage()
        .peer_ack(&loser_peer, &topic_id)
        .unwrap()
        .unwrap();
    let ack_of_winner = fork
        .loser_oplog
        .storage()
        .peer_ack(&winner_peer, &topic_id)
        .unwrap()
        .unwrap();
    assert!(ack_of_loser.clock.dominates(&winner_clock));
    assert!(ack_of_winner.clock.dominates(&loser_clock));
    assert_eq!(winner_clock, loser_clock);
    assert!(
        fork.winner_oplog
            .storage()
            .all_sync_obligations()
            .unwrap()
            .is_empty()
    );
    assert!(
        fork.loser_oplog
            .storage()
            .all_sync_obligations()
            .unwrap()
            .is_empty()
    );
}

#[test]
fn winner_purges_pending() {
    // `build_fork` feeds the loser's [genesis, event] in one batch.
    // The winner filters the loser genesis, so its event waits on an id that never arrives.
    // Resolution must purge that pending event.
    let fork = build_fork(1, 2);
    assert_fork_converged(&fork);

    assert!(
        fork.winner_oplog
            .storage()
            .pending_waiters(&fork.loser_genesis.id)
            .unwrap()
            .is_empty()
    );
    assert!(
        fork.winner_oplog
            .storage()
            .pending_waiters(&fork.loser_event.id)
            .unwrap()
            .is_empty()
    );
    // No pending op references the topic at all: the loser event is gone.
    assert!(
        fork.winner_oplog
            .storage()
            .ready_pending_ops()
            .unwrap()
            .is_empty()
    );
    assert!(
        fork.winner_oplog
            .storage()
            .get_op(&fork.loser_event.id)
            .unwrap()
            .is_none()
    );
}

#[test]
fn adoption_partial_pending() {
    // The winning chain can arrive partially: a descendant whose parent is not
    // in the batch must survive in pending through the adoption reset instead
    // of being wiped by it.
    let topic_id = TopicId::hash(b"genesis-fork-topic");
    let seed_three = |seed: u8, peer_seed: u8| {
        let signer = Ed25519Signer::from_bytes(&[seed; 32]);
        let peer = Ed25519Signer::from_bytes(&[peer_seed; 32]).peer_id();
        let oplog = Oplog::with_storage(MemoryStorage::new());
        let actor = actor_id_for(topic_id, signer.peer_id());
        let g = oplog
            .create_topic_genesis(
                topic_id,
                actor,
                TopicGenesis {
                    event_type_id: Note::TYPE_ID.into(),
                    initial_peers: [peer].into(),
                    replication_policy: ReplicationPolicy::default(),
                },
                &signer,
            )
            .unwrap();
        let e1 = oplog
            .create_event_op(
                topic_id,
                actor,
                EventEnvelope::encode_event(&Note { text: "e1".into() }).unwrap(),
                &signer,
            )
            .unwrap();
        let e2 = oplog
            .create_event_op(
                topic_id,
                actor,
                EventEnvelope::encode_event(&Note { text: "e2".into() }).unwrap(),
                &signer,
            )
            .unwrap();
        (signer, oplog, g, e1, e2)
    };

    let (a_signer, a_oplog, a_g, a_e1, a_e2) = seed_three(1, 2);
    let (b_signer, b_oplog, b_g, b_e1, b_e2) = seed_three(2, 1);

    // The loser adopts the winner (smaller) genesis; feed it the winner's
    // partial batch [genesis, e2], omitting e1.
    let (winner_g, winner_e1, winner_e2, winner_peer, loser_oplog) = if a_g.id < b_g.id {
        (a_g, a_e1, a_e2, a_signer.peer_id(), b_oplog)
    } else {
        (b_g, b_e1, b_e2, b_signer.peer_id(), a_oplog)
    };

    let result = loser_oplog
        .receive_ops_from_peer_evicting(
            Some(winner_peer),
            vec![winner_g.clone(), winner_e2.clone()],
        )
        .unwrap();

    // The loser reset and adopted the winner genesis; only the genesis admits.
    assert_eq!(result.evictions.len(), 1);
    assert_eq!(result.accepted, [winner_g.id].into());
    assert_eq!(
        loser_oplog
            .storage()
            .topic_state(&topic_id)
            .unwrap()
            .unwrap()
            .genesis,
        winner_g.id
    );
    // The partial descendant survived the reset, still waiting on its parent.
    assert!(
        loser_oplog
            .storage()
            .get_op(&winner_e2.id)
            .unwrap()
            .is_none()
    );
    let waiters = loser_oplog
        .storage()
        .pending_waiters(&winner_e1.id)
        .unwrap();
    assert_eq!(waiters.len(), 1);
    assert_eq!(waiters[0].1.id, winner_e2.id);
}

#[test]
fn winner_genesis_noop() {
    let fork = build_fork(1, 2);
    let before = admitted_ids(&fork.winner_oplog, &fork.topic_id);
    let again = fork
        .winner_oplog
        .receive_ops_from_peer_evicting(
            Some(fork.winner_signer.peer_id()),
            vec![fork.winner_genesis.clone()],
        )
        .unwrap();
    assert!(again.accepted.is_empty());
    assert!(again.evictions.is_empty());
    assert_eq!(admitted_ids(&fork.winner_oplog, &fork.topic_id), before);
}

#[test]
fn fresh_genesis_admits() {
    let signer = Ed25519Signer::from_bytes(&[1; 32]);
    let topic_id = TopicId::hash(b"fresh-topic");
    let actor = actor_id_for(topic_id, signer.peer_id());
    let source = Oplog::with_storage(MemoryStorage::new());
    let genesis = source
        .create_topic_genesis(
            topic_id,
            actor,
            TopicGenesis {
                event_type_id: Note::TYPE_ID.into(),
                initial_peers: BTreeSet::new(),
                replication_policy: ReplicationPolicy::default(),
            },
            &signer,
        )
        .unwrap();

    let receiver = Oplog::with_storage(MemoryStorage::new());
    let admitted = receiver
        .receive_ops_from_peer_evicting(Some(signer.peer_id()), vec![genesis.clone()])
        .unwrap();
    assert_eq!(admitted.accepted, [genesis.id].into());
    assert!(admitted.evictions.is_empty());
    assert_eq!(
        receiver
            .storage()
            .topic_state(&topic_id)
            .unwrap()
            .unwrap()
            .genesis,
        genesis.id
    );
}

#[test]
fn invalid_genesis_unchanged() {
    let fork = build_fork(1, 2);
    let winner_genesis = fork.winner_genesis.id;

    // A genesis payload with actor_seq 2 is not a structural genesis, so it can
    // never win the tie-break; admission must reject it and leave the topic.
    let intruder = Ed25519Signer::from_bytes(&[9; 32]);
    let bogus = Op::sign(
        OpBody {
            topic_id: fork.topic_id,
            author: intruder.peer_id(),
            actor_id: actor_id_for(fork.topic_id, intruder.peer_id()),
            actor_seq: 2,
            actor_prev: None,
            deps: BTreeSet::new(),
            generation: 0,
            payload: TopicPayload::Genesis(TopicGenesis {
                event_type_id: Note::TYPE_ID.into(),
                initial_peers: BTreeSet::new(),
                replication_policy: ReplicationPolicy::default(),
            }),
        },
        &intruder,
    )
    .unwrap();

    let result = fork
        .loser_oplog
        .receive_ops_from_peer_evicting(Some(intruder.peer_id()), vec![bogus]);
    assert!(matches!(result, Err(Error::InvalidGenesis)));
    assert_eq!(
        fork.loser_oplog
            .storage()
            .topic_state(&fork.topic_id)
            .unwrap()
            .unwrap()
            .genesis,
        winner_genesis
    );
}

/// Every admitted op in `topic_id` must be able to resolve its dependencies.
fn assert_dag_whole(oplog: &Oplog, topic_id: &TopicId) {
    for op_id in oplog.storage().list_op_ids(topic_id).unwrap() {
        let meta = oplog.storage().get_meta(&op_id).unwrap().unwrap();
        for dep in &meta.deps {
            assert!(
                oplog.storage().dep_resolvable(dep).unwrap(),
                "admitted {op_id} references dependency {dep} that is not fully stored"
            );
        }
    }
}

#[test]
fn reset_defers_dependents() {
    // The reset path reads dep presence before it wipes the topic. An op whose
    // dependency only exists in the chain about to be discarded must be
    // buffered, never admitted against storage that is one step from empty.
    let fork = build_fork(11, 12);
    let (loser_seed, winner_seed) = if fork.a_won { (12, 11) } else { (11, 12) };
    let (loser, _, _, loser_event) = seed_side(fork.topic_id, loser_seed, winner_seed, "replay");
    let stale_dependent = Op::sign(
        OpBody {
            topic_id: fork.topic_id,
            author: fork.winner_signer.peer_id(),
            actor_id: actor_id_for(fork.topic_id, fork.winner_signer.peer_id()),
            actor_seq: 3,
            actor_prev: Some(fork.winner_event.id),
            deps: [fork.winner_event.id, loser_event.id].into(),
            generation: 2,
            payload: TopicPayload::Event(
                EventEnvelope::encode_event(&Note {
                    text: "straddles both chains".into(),
                })
                .unwrap(),
            ),
        },
        &fork.winner_signer,
    )
    .unwrap();

    loser
        .receive_ops_from_peer_evicting(
            Some(fork.winner_signer.peer_id()),
            vec![
                fork.winner_genesis.clone(),
                fork.winner_event.clone(),
                stale_dependent.clone(),
            ],
        )
        .unwrap();

    let admitted = admitted_ids(&loser, &fork.topic_id);
    assert!(!admitted.contains(&stale_dependent.id));
    assert_dag_whole(&loser, &fork.topic_id);
}

#[test]
fn reset_preserves_dag() {
    let fork = build_fork(13, 14);
    assert_dag_whole(&fork.winner_oplog, &fork.topic_id);
    assert_dag_whole(&fork.loser_oplog, &fork.topic_id);
}

#[test]
fn reset_ignores_tips() {
    // Adopting a winning genesis judges the batch against a fresh topic: the
    // actor slots and tips it would otherwise read belong to the chain the same
    // transaction removes, so a re-emitted op must not read as a fork.
    let fork = build_fork(21, 22);
    let reemitted = fork
        .loser_oplog
        .create_event_op(
            fork.topic_id,
            actor_id_for(fork.topic_id, fork.loser_signer.peer_id()),
            EventEnvelope::encode_event(&Note {
                text: "re-emitted under the winner".into(),
            })
            .unwrap(),
            &fork.loser_signer,
        )
        .unwrap();

    let late = Oplog::with_storage(MemoryStorage::new());
    late.receive_ops(vec![fork.loser_genesis.clone(), fork.loser_event.clone()])
        .unwrap();
    late.receive_ops_from_peer_evicting(
        Some(fork.winner_signer.peer_id()),
        vec![
            fork.winner_genesis.clone(),
            fork.winner_event.clone(),
            reemitted.clone(),
        ],
    )
    .unwrap();

    assert_eq!(
        late.storage()
            .topic_state(&fork.topic_id)
            .unwrap()
            .unwrap()
            .genesis,
        fork.winner_genesis.id
    );
    assert_eq!(
        admitted_ids(&late, &fork.topic_id),
        [fork.winner_genesis.id, fork.winner_event.id, reemitted.id].into()
    );
}

/// Rebuild the store the pre-`reset_topic_and_admit` genesis reset could leave:
/// the winning genesis installed while a descendant of the replaced chain stays
/// admitted with its ancestry gone.
fn assert_quarantines_orphan<S: Corrupt>(storage: S) {
    let topic_id = TopicId::hash(b"legacy-reset-topic");
    let keeper = Ed25519Signer::from_bytes(&[203; 32]);
    let peer = |seed: u8| Ed25519Signer::from_bytes(&[seed; 32]).peer_id();
    let (_, sign_a, g_a, e_a) = forked_side(
        MemoryStorage::new(),
        topic_id,
        201,
        [peer(202), keeper.peer_id()],
        "a-branch",
    );
    let (_, sign_b, g_b, e_b) = forked_side(
        MemoryStorage::new(),
        topic_id,
        202,
        [peer(201), keeper.peer_id()],
        "b-branch",
    );
    let a_won = g_a.id < g_b.id;
    let (won_genesis, won_event) = if a_won {
        (g_a.clone(), e_a.clone())
    } else {
        (g_b.clone(), e_b.clone())
    };
    let (lost_genesis, lost_event) = if a_won { (g_b, e_b) } else { (g_a, e_a) };
    let (won_signer, lost_signer) = if a_won {
        (sign_a, sign_b)
    } else {
        (sign_b, sign_a)
    };

    // A peer that never saw the collision still serves the replaced chain.
    let keeper_store = MemoryStorage::new();
    Oplog::with_storage(keeper_store.clone())
        .receive_ops(vec![lost_genesis.clone(), lost_event.clone()])
        .unwrap();
    let keeper_node = Irokle::with_storage(
        keeper_store.clone(),
        NodeConfig {
            signer: keeper,
            default_write_concern: WriteConcern::Local,
            ..NodeConfig::default()
        },
    )
    .unwrap();

    let holder_log = oplog::Oplog::with_storage(storage.clone());
    holder_log
        .receive_ops(vec![lost_genesis.clone(), lost_event.clone()])
        .unwrap();
    holder_log
        .receive_ops_from_peer_evicting(
            Some(won_signer.peer_id()),
            vec![won_genesis.clone(), won_event.clone()],
        )
        .unwrap();
    let orphan_meta = keeper_store.get_meta(&lost_event.id).unwrap().unwrap();
    storage.orphan_op(&lost_event, &orphan_meta);

    let holder = Irokle::with_storage(
        storage.clone(),
        NodeConfig {
            signer: lost_signer.clone(),
            default_write_concern: WriteConcern::Local,
            ..NodeConfig::default()
        },
    )
    .unwrap();
    let lost_actor = actor_id_for(topic_id, lost_signer.peer_id());
    assert_eq!(
        storage.actor_tip(&topic_id, &lost_actor).unwrap(),
        Some((orphan_meta.actor_seq, lost_event.id))
    );
    assert_eq!(
        holder.topic_unresolved(topic_id).unwrap(),
        [lost_genesis.id].into()
    );

    // Anti-entropy against the peer that still holds the replaced chain offers
    // the winning branch and asks nothing of the loser; even a served explicit
    // want of the replaced genesis must not merge it back into the winner.
    let plan = holder
        .negotiate_sync(
            keeper_node.peer_id(),
            &keeper_node.sync_summary(topic_id).unwrap(),
        )
        .unwrap();
    assert!(plan.need.is_empty() && plan.actor_range_hints.is_empty());
    assert_eq!(plan.send[0].id, won_genesis.id);
    let data = keeper_node
        .plan_sync_response_data(
            holder.peer_id(),
            &crate::sync::SyncRequest {
                topic_id,
                known: BTreeSet::new(),
                wants: [lost_genesis.id].into(),
                actor_range_hints: Vec::new(),
                genesis: None,
                credit: Default::default(),
                window: crate::sync::ActorWindow::default(),
            },
        )
        .unwrap();
    holder
        .receive_sync_data_from(keeper_node.peer_id(), data)
        .unwrap();
    assert_eq!(
        storage.topic_state(&topic_id).unwrap().unwrap().genesis,
        won_genesis.id
    );
    assert!(storage.get_op(&lost_genesis.id).unwrap().is_none());
    assert_eq!(
        holder.topic_unresolved(topic_id).unwrap(),
        [lost_genesis.id].into()
    );

    // A hole the frontier does reach is repair work, not quarantine work.
    damage_op(&storage, &won_event.id, Damage::Op);
    assert!(holder.quarantine_orphans(topic_id).unwrap().is_none());
    assert_eq!(
        storage.get_op(&lost_event.id).unwrap(),
        Some(lost_event.clone())
    );
    holder_log.receive_ops(vec![won_event.clone()]).unwrap();

    let eviction = holder
        .quarantine_orphans(topic_id)
        .unwrap()
        .expect("the orphan closure no peer can repair must be quarantined");
    assert_eq!(eviction.topic_id, topic_id);
    assert_eq!(eviction.losing_genesis, won_genesis.id);
    assert_eq!(eviction.winning_genesis, won_genesis.id);
    assert_eq!(
        eviction
            .evicted
            .iter()
            .map(|op| op.op_id)
            .collect::<Vec<_>>(),
        vec![lost_event.id]
    );
    assert_eq!(eviction.evicted[0].payload, lost_event.signed.body.payload);

    // The rebuild journalled its payloads in the transaction that discarded
    // them, so losing the returned copy is not losing the payloads.
    assert!(storage.pending_evictions().unwrap().contains(&eviction));
    storage.clear_eviction(&eviction.key()).unwrap();
    assert!(!storage.pending_evictions().unwrap().contains(&eviction));

    assert!(holder.topic_unresolved(topic_id).unwrap().is_empty());
    assert!(storage.get_op(&lost_event.id).unwrap().is_none());
    assert!(storage.get_meta(&lost_event.id).unwrap().is_none());
    assert_eq!(
        storage.list_op_ids(&topic_id).unwrap(),
        [won_genesis.id, won_event.id].into()
    );
    assert_eq!(storage.heads(&topic_id).unwrap(), [won_event.id].into());
    let state = storage.topic_state(&topic_id).unwrap().unwrap();
    assert_eq!(state.genesis, won_genesis.id);
    assert_eq!(state.heads, [won_event.id].into());
    assert_eq!(storage.actor_tip(&topic_id, &lost_actor).unwrap(), None);
    assert_eq!(
        storage
            .actor_index(&topic_id, &lost_actor, orphan_meta.actor_seq)
            .unwrap(),
        None
    );
    assert_eq!(storage.actor_clock(&topic_id).unwrap().get(&lost_actor), 0);
    assert!(storage.children(&lost_genesis.id).unwrap().is_empty());
    assert_eq!(
        oplog::topological(&storage, &topic_id)
            .unwrap()
            .iter()
            .map(|op| op.id)
            .collect::<Vec<_>>(),
        vec![won_genesis.id, won_event.id]
    );
    assert!(holder.quarantine_orphans(topic_id).unwrap().is_none());
}

#[test]
fn memory_quarantines_orphan() {
    assert_quarantines_orphan(MemoryStorage::new());
}

#[cfg(feature = "fjall")]
#[test]
fn fjall_quarantines_orphan() {
    let dir = tempfile::tempdir().unwrap();
    assert_quarantines_orphan(crate::storage::DatabaseStorage::open(dir.path()).unwrap());
}

/// Evidence signed on a branch that genesis replacement discarded must not
/// certify the replacement branch, even though the actor keeps its identity and
/// reaches the same sequence numbers there.
#[test]
fn rejects_stale_incarnation() {
    let topic_id = TopicId::hash(b"genesis-fork-topic");
    let (oplog_a, signer_a, g_a, e_a) = seed_side(topic_id, 1, 2, "a-branch");
    let (oplog_b, signer_b, g_b, e_b) = seed_side(topic_id, 2, 1, "b-branch");

    // The loser is the side whose genesis loses the tie-break and resets.
    let a_won = g_a.id < g_b.id;
    let (loser_oplog, loser_signer, loser_genesis, loser_event, winner_signer, winner_ops) =
        if a_won {
            (oplog_b, signer_b, g_b, e_b, signer_a, vec![g_a, e_a])
        } else {
            (oplog_a, signer_a, g_a, e_a, signer_b, vec![g_b, e_b])
        };
    let loser_peer = loser_signer.peer_id();
    let winner_peer = winner_signer.peer_id();
    let loser_actor = actor_id_for(topic_id, loser_peer);

    // The winner acknowledges the loser's old branch at actor sequence two.
    let mut old_clock = ActorClock::new();
    old_clock.observe(loser_actor, 2);
    let mut stale_ack = sync::SyncAck {
        topic_id,
        peer_id: winner_peer,
        genesis: Some(loser_genesis.id),
        accepted: BTreeSet::new(),
        heads: [loser_event.id].into(),
        clock: old_clock,
        signature: None,
    };
    stale_ack.sign(&winner_signer).unwrap();

    // Genesis replacement discards that branch.
    let sync_loser = SyncEngine::new(loser_oplog.clone(), loser_peer);
    loser_oplog
        .receive_ops_from_peer_evicting(Some(winner_peer), winner_ops)
        .unwrap();
    assert_ne!(
        loser_oplog
            .storage()
            .topic_state(&topic_id)
            .unwrap()
            .unwrap()
            .genesis,
        loser_genesis.id
    );

    // The loser reaches actor sequence two again on the replacement branch.
    let mut replacement = Vec::new();
    for text in ["new-one", "new-two"] {
        replacement.push(
            loser_oplog
                .create_event_op(
                    topic_id,
                    loser_actor,
                    EventEnvelope::encode_event(&Note { text: text.into() }).unwrap(),
                    &loser_signer,
                )
                .unwrap(),
        );
    }
    let newest = replacement.last().unwrap().id;
    assert_eq!(
        loser_oplog
            .storage()
            .actor_clock(&topic_id)
            .unwrap()
            .get(&loser_actor),
        2
    );
    sync_loser
        .put_obligation(winner_peer, topic_id, [newest].into())
        .unwrap();

    // Replaying the old-branch acknowledgement must not satisfy that work.
    let replayed = sync_loser.apply_ack(&stale_ack);
    assert!(
        replayed.is_err(),
        "old-branch ack was accepted on the replacement branch"
    );
    let obligations = loser_oplog.storage().all_sync_obligations().unwrap();
    assert!(
        obligations
            .iter()
            .any(|obligation| obligation.peer_id == winner_peer
                && obligation_covers(
                    loser_oplog.storage(),
                    std::slice::from_ref(obligation),
                    &newest
                )),
        "replayed old-branch ack cleared work owed on the replacement branch"
    );
}

/// A topic holding one op no head reaches, the shape quarantine removes.
fn orphaned_topic<S: Corrupt>(storage: &S, seed: u8) -> TopicId {
    let topic_id = TopicId::hash([b"orphaned-topic".as_slice(), &[seed]].concat());
    let (source, _, genesis, event) = forked_side(MemoryStorage::new(), topic_id, seed, [], "lost");
    Oplog::with_storage(storage.clone())
        .receive_ops(vec![genesis])
        .unwrap();
    let meta = source.storage().get_meta(&event.id).unwrap().unwrap();
    storage.orphan_op(&event, &meta);
    topic_id
}

/// A maintenance pass returns the evictions of the topics before a failing
/// one, and their journal records survive a restart: a later pass neither
/// drops nor repeats them, and only `clear_eviction` releases one.
fn assert_eviction_recovers<S: Corrupt>(storage: S, reopen: impl FnOnce(S) -> S) {
    let config = NodeConfig {
        signer: Ed25519Signer::from_bytes(&[211; 32]),
        default_write_concern: WriteConcern::Local,
        ..NodeConfig::default()
    };
    let mut topics = [orphaned_topic(&storage, 212), orphaned_topic(&storage, 213)];
    topics.sort();
    let [first, failing] = topics;
    assert!(storage.seal_topic(&failing).unwrap());

    let holder = Irokle::with_storage(storage.clone(), config.clone()).unwrap();
    let evictions = holder.quarantine_topics().unwrap();
    assert_eq!(evictions.len(), 1);
    assert_eq!(evictions[0].topic_id, first);
    let eviction = evictions[0].clone();
    assert_eq!(storage.pending_evictions().unwrap(), vec![eviction.clone()]);
    drop(holder);

    let storage = reopen(storage);
    let holder = Irokle::with_storage(storage.clone(), config).unwrap();
    assert_eq!(holder.pending_evictions().unwrap(), vec![eviction.clone()]);
    assert!(holder.quarantine_topics().unwrap().is_empty());
    assert_eq!(holder.pending_evictions().unwrap(), vec![eviction.clone()]);

    assert!(holder.unseal_topic(failing).unwrap());
    let later = holder.quarantine_topics().unwrap();
    assert_eq!(later.len(), 1);
    assert_eq!(later[0].topic_id, failing);
    assert_eq!(holder.pending_evictions().unwrap().len(), 2);
    holder.clear_eviction(&eviction.key()).unwrap();
    assert_eq!(holder.pending_evictions().unwrap(), later);
}

#[test]
fn memory_eviction_recovers() {
    assert_eviction_recovers(MemoryStorage::new(), |storage| storage);
}

#[cfg(feature = "fjall")]
#[test]
fn fjall_eviction_recovers() {
    let dir = tempfile::tempdir().unwrap();
    let storage = crate::storage::DatabaseStorage::open(dir.path()).unwrap();
    assert_eviction_recovers(storage, |storage| {
        drop(storage);
        crate::storage::DatabaseStorage::open(dir.path()).unwrap()
    });
}

/// A quarantine rebuild retried after a lost commit checks each surviving
/// op's signature once.
#[test]
fn quarantine_retry_once() {
    let storage = StaleReadStorage::new(MemoryStorage::new());
    let topic_id = orphaned_topic(&storage, 214);
    let log = Oplog::with_storage(storage.clone());
    let survivors = log.storage().list_op_ids(&topic_id).unwrap().len() - 1;
    storage.conflict_writes(2);
    let before = crate::op::VERIFICATIONS.with(std::cell::Cell::get);
    assert!(log.quarantine_orphans(&topic_id).unwrap().is_some());
    assert_eq!(
        storage.conflicts.load(std::sync::atomic::Ordering::SeqCst),
        0
    );
    let checks = crate::op::VERIFICATIONS.with(std::cell::Cell::get) - before;
    assert_eq!(checks, survivors);
}
