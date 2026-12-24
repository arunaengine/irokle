// SPDX-License-Identifier: MIT OR Apache-2.0
//! Evidence of what peers hold: signed acknowledgements, fingerprint matches,
//! forwarding obligations and reports.

#[cfg(feature = "iroh")]
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::storage::{PeerAck, SnapshotRead, Storage, SyncObligation, TopicState};
use crate::{ActorClock, Error, OpId, PeerId, Result, TopicId, actor_id_for};

use crate::sync::{SyncAck, SyncEngine, SyncReport};

impl<S: Storage> SyncEngine<S> {
    /// Heads and clock an ack may certify, read from one view with their genesis. A topic
    /// whose admitted history holds an unresolvable id certifies nothing until repair
    /// completes, so the source keeps its obligation and this node stays visibly behind.
    pub(super) fn ack_frontier(
        &self,
        topic_id: &TopicId,
    ) -> Result<(TopicState, BTreeSet<OpId>, ActorClock)> {
        let (view, whole) = self
            .oplog
            .whole_view(topic_id)?
            .ok_or(Error::TopicNotFound)?;
        if !whole {
            tracing::debug!(%topic_id, "withholding ack frontier for an incomplete topic");
            return Ok((view.state, BTreeSet::new(), ActorClock::new()));
        }
        let heads = view.state.heads.clone();
        Ok((view.state, heads, view.clock))
    }

    /// An unsigned ack of `peer_id` for everything this store holds of `topic_id` now.
    #[cfg(feature = "database")]
    pub(crate) fn ack_received(&self, topic_id: TopicId, peer_id: PeerId) -> Result<SyncAck> {
        let (state, heads, clock) = self.ack_frontier(&topic_id)?;
        Ok(SyncAck {
            topic_id,
            peer_id,
            genesis: Some(state.genesis),
            accepted: BTreeSet::new(),
            heads,
            clock,
            signature: None,
        })
    }

    /// Store what a valid ack certifies: the ancestry of the heads it names that
    /// this node holds, whatever clock the ack claims beyond them.
    pub fn apply_ack(&self, ack: &SyncAck) -> Result<()> {
        ack.verify_signature()?;
        let Some(evidence) = self.validate_ack(ack)? else {
            return Ok(());
        };
        // Storage repeats the identity and membership checks in the writing
        // transaction, so a reset or removal in between refuses the commit.
        self.oplog.storage().apply_peer_ack(evidence)?;
        Ok(())
    }

    /// Apply many acks with the storage writes batched into one operation.
    /// Each ack is verified and validated individually so a bad ack does not
    /// block the others. Returns one result per input ack, in order.
    pub fn apply_acks(&self, acks: &[SyncAck]) -> Vec<Result<()>> {
        self.settle_evidence(acks, Vec::new()).0
    }

    /// [`Self::apply_acks`], with other `proofs` of what peers hold in the same commit. The
    /// results of the acks come first, then those of the proofs.
    pub(crate) fn settle_evidence(
        &self,
        acks: &[SyncAck],
        proofs: Vec<PeerAck>,
    ) -> (Vec<Result<()>>, Vec<Result<()>>) {
        let mut results = Vec::with_capacity(acks.len() + proofs.len());
        let mut validated = Vec::new();
        let mut peer_acks = Vec::new();
        for (index, ack) in acks.iter().enumerate() {
            match ack.verify_signature().and_then(|()| self.validate_ack(ack)) {
                Ok(Some(evidence)) => {
                    validated.push(index);
                    peer_acks.push(evidence);
                    results.push(Ok(()));
                }
                Ok(None) => results.push(Ok(())),
                Err(err) => results.push(Err(err)),
            }
        }
        for proof in proofs {
            validated.push(results.len());
            peer_acks.push(proof);
            results.push(Ok(()));
        }
        if peer_acks.is_empty() {
            return (results, Vec::new());
        }
        // One uncertifiable record is reported against its own ack; only a
        // backend failure covering the whole batch fails the rest.
        match self.oplog.storage().apply_peer_acks(peer_acks) {
            Ok(applied) => {
                for (index, outcome) in validated.into_iter().zip(applied) {
                    if let Err(err) = outcome {
                        results[index] = Err(err);
                    }
                }
            }
            Err(err) => {
                let source = std::sync::Arc::new(err);
                for index in validated {
                    results[index] = Err(Error::Shared(std::sync::Arc::clone(&source)));
                }
            }
        }
        let proven = results.split_off(acks.len());
        (results, proven)
    }

    pub fn record_peer_synced(&self, peer_id: PeerId, topic_id: TopicId) -> Result<()> {
        let (state, heads, clock) = self.ack_frontier(&topic_id)?;
        if !state.members.contains(&peer_id) {
            return Err(Error::NotTopicMember);
        }
        let peer_ack = PeerAck {
            peer_id,
            topic_id,
            genesis: Some(state.genesis),
            heads,
            clock,
        };
        self.oplog.storage().apply_peer_ack(peer_ack)?;
        Ok(())
    }

    /// Record that `peer_id` matched this topic's fingerprint. The compared
    /// fingerprint and the certified frontier come from the same view, so a
    /// reset after the comparison cannot swap in the replacement branch.
    #[cfg(feature = "iroh")]
    pub(crate) fn record_fingerprint(
        &self,
        peer_id: PeerId,
        topic_id: TopicId,
        fingerprint: [u8; 32],
    ) -> Result<bool> {
        let matched = self.record_fingerprints(peer_id, [(topic_id, fingerprint)].into());
        matched.into_values().next().unwrap_or(Ok(false))
    }

    /// [`Self::record_fingerprint`] for every topic of one exchange, in one commit.
    #[cfg(feature = "iroh")]
    pub(crate) fn record_fingerprints(
        &self,
        peer_id: PeerId,
        fingerprints: BTreeMap<TopicId, [u8; 32]>,
    ) -> BTreeMap<TopicId, Result<bool>> {
        let mut results = BTreeMap::new();
        let mut evidence = Vec::new();
        for (topic_id, fingerprint) in fingerprints {
            match self.match_fingerprint(peer_id, topic_id, fingerprint) {
                Ok(Some(proof)) => evidence.push(proof),
                Ok(None) => drop(results.insert(topic_id, Ok(false))),
                Err(error) => drop(results.insert(topic_id, Err(error))),
            }
        }
        let topics = evidence.iter().map(|proof| proof.topic_id);
        let topics = topics.collect::<Vec<_>>();
        let stored = self.store_evidence(evidence);
        results.extend((topics.into_iter()).zip(stored.into_iter().map(|one| one.map(|()| true))));
        results
    }

    /// Stores proofs of one exchange in one commit, with one result for each. Only a failure of
    /// the store is shared by all.
    #[cfg(feature = "iroh")]
    pub(crate) fn store_evidence(&self, evidence: Vec<PeerAck>) -> Vec<Result<()>> {
        let count = evidence.len();
        if count == 0 {
            return Vec::new();
        }
        match self.oplog.storage().apply_peer_acks(evidence) {
            Ok(stored) => stored.into_iter().map(|one| one.map(drop)).collect(),
            Err(error) => {
                let source = std::sync::Arc::new(error);
                let shared = || Err(Error::Shared(std::sync::Arc::clone(&source)));
                std::iter::repeat_with(shared).take(count).collect()
            }
        }
    }

    /// What `peer_id` proves by a fingerprint equal to that of this topic now.
    #[cfg(feature = "iroh")]
    fn match_fingerprint(
        &self,
        peer_id: PeerId,
        topic_id: TopicId,
        fingerprint: [u8; 32],
    ) -> Result<Option<PeerAck>> {
        let (state, heads, clock) = self.ack_frontier(&topic_id)?;
        if !state.members.contains(&peer_id) {
            return Err(Error::NotTopicMember);
        }
        if crate::storage::topic_fingerprint_for(&heads, &clock)? != fingerprint {
            return Ok(None);
        }
        Ok(Some(PeerAck {
            peer_id,
            topic_id,
            genesis: Some(state.genesis),
            heads,
            clock,
        }))
    }

    fn validate_ack(&self, ack: &SyncAck) -> Result<Option<PeerAck>> {
        self.oplog
            .storage()
            .read_snapshot(|read| self.validate_ack_in(read, ack))
    }

    /// Refuse an invalid ack, and return what a valid one certifies: the clock of the
    /// held heads' ancestry, never the claimed clock beyond it. A head not held may
    /// be an actor fork, whose equal sequence must not prove the op held here.
    fn validate_ack_in(&self, read: &dyn SnapshotRead, ack: &SyncAck) -> Result<Option<PeerAck>> {
        let view = read
            .topic_view(&ack.topic_id, None)?
            .ok_or(Error::TopicNotFound)?;
        let state = &view.state;
        match ack.genesis {
            Some(genesis) if genesis == state.genesis => {}
            Some(_) => return Err(Error::StaleIncarnation),
            None => {
                return Err(Error::InvalidSyncAck(
                    "acknowledgement does not name the topic incarnation it certifies".into(),
                ));
            }
        }
        if !state.members.contains(&ack.peer_id) {
            return Err(Error::NotTopicMember);
        }

        // Only our own actor is locally bounded: we author all of its ops, so
        // no peer can hold more. Other actors reach a peer through a third
        // member before they reach us, so their entries stay unchecked.
        let local_actor = actor_id_for(ack.topic_id, self.peer_id).in_series(self.series);
        let local_seq = view.clock.get(&local_actor);
        let claimed_seq = ack.clock.get(&local_actor);
        if claimed_seq > local_seq {
            return Err(Error::InvalidSyncAck(format!(
                "clock for actor {local_actor} claims seq {claimed_seq}, local seq is {local_seq}"
            )));
        }

        let mut held = BTreeSet::new();
        for op_id in ack.accepted.iter().chain(ack.heads.iter()) {
            // History we have not learned yet makes no locally checkable claim.
            let Some(meta) = read.get_position(op_id)? else {
                continue;
            };
            if ack.heads.contains(op_id) {
                held.insert(*op_id);
            }
            if meta.topic_id != ack.topic_id {
                return Err(Error::TopicMismatch);
            }
            if ack.heads.contains(op_id) && ack.clock.get(&meta.actor_id) < meta.actor_seq {
                return Err(Error::InvalidSyncAck(format!(
                    "head {op_id} is not represented by ack clock"
                )));
            }
        }
        if held.is_empty() {
            return Ok(None);
        }
        let mut clock = ActorClock::new();
        for head in &held {
            let (header, observed) = read
                .get_observation(head)?
                .ok_or(Error::MissingDependency(*head))?;
            clock.merge(&observed);
            clock.observe(header.actor_id, header.actor_seq);
        }
        Ok(Some(PeerAck {
            heads: held,
            clock,
            ..Self::peer_ack_for(ack)
        }))
    }

    /// The stored record for a validated acknowledgement. One constructor means
    /// no evidence path can forget the incarnation the proof was signed for.
    fn peer_ack_for(ack: &SyncAck) -> PeerAck {
        PeerAck {
            peer_id: ack.peer_id,
            topic_id: ack.topic_id,
            genesis: ack.genesis,
            heads: ack.heads.clone(),
            clock: ack.clock.clone(),
        }
    }

    pub fn put_obligation(
        &self,
        peer_id: PeerId,
        topic_id: TopicId,
        op_ids: BTreeSet<OpId>,
    ) -> Result<()> {
        if op_ids.is_empty() {
            return Ok(());
        }
        // Ids are resolved against this branch, so the writes are conditioned on it.
        let genesis = self
            .oplog
            .storage()
            .topic_state(&topic_id)?
            .map(|state| state.genesis);
        let mut resolved = BTreeSet::new();
        let mut unresolved = BTreeSet::new();
        let mut target_clock = ActorClock::new();
        for op_id in &op_ids {
            if let Some(meta) = self.oplog.storage().get_position(op_id)?
                && meta.topic_id == topic_id
            {
                target_clock.observe(meta.actor_id, meta.actor_seq);
                resolved.insert(*op_id);
            } else {
                unresolved.insert(*op_id);
            }
        }
        if !resolved.is_empty() {
            self.oplog.storage().put_sync_obligation(
                SyncObligation::clock(peer_id, topic_id, target_clock),
                genesis,
            )?;
        }
        // An id with no trustworthy actor position becomes an explicit repair
        // want, so the positions that did resolve still coalesce by clock.
        if !unresolved.is_empty() {
            self.oplog.storage().put_sync_obligation(
                SyncObligation::repair(peer_id, topic_id, unresolved),
                genesis,
            )?;
        }
        Ok(())
    }

    pub fn report(&self, peer_id: PeerId, topic_id: TopicId) -> Result<SyncReport> {
        Ok(SyncReport {
            topic_id,
            peer_id,
            obligations: self.oplog.storage().sync_obligations(&peer_id, &topic_id)?,
        })
    }
}
