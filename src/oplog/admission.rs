// SPDX-License-Identifier: MIT OR Apache-2.0

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;

use crate::storage::{AdmissionEffects, AdmittedBatch, OpMeta, TopicState};
use crate::{Error, Op, OpBody, OpId, Result, TopicControl, TopicId, TopicPayload, actor_id_for};

use crate::oplog::membership::{apply_control, materialize_topic_state, merge_states};
use crate::oplog::pending::{PendingVerdict, pending_meta_for};
use crate::oplog::topology::topological_ops;
use crate::oplog::{
    Admitted, BatchOverlay, MAX_ADMISSION_RETRIES, MAX_CACHED_PROJECTIONS, MAX_PROJECTION_BYTES,
    MembershipCache, OpAdmission, Oplog, ReceiveEffects, ResetPlan, TopicEviction, conflict_pause,
    is_structural_genesis,
};

/// Buffered ops one admission call visits without admitting any, and how many
/// it reads at once. A window that admits something starts another.
const MAX_DRAIN_OPS: usize = 4096;
const READY_SLICE: usize = 256;

/// How much of an op the local store holds. `Repair` means its id is already in
/// the chain but records are incomplete; refilling it is not an append.
enum StoredOp {
    Absent,
    Repair,
    Complete,
}

/// A validated admission not yet committed, with what follows its commit.
pub(super) struct BuiltBatch {
    accepted: BTreeSet<OpId>,
    pub(super) batch: AdmittedBatch,
    pub(super) pending: Vec<(Op, BTreeSet<OpId>)>,
    pub(super) projection_epoch: Arc<()>,
    pub(super) projections: BTreeMap<OpId, Arc<TopicState>>,
    pub(super) projection_tips: BTreeSet<OpId>,
}

impl<S: crate::oplog::Storage> Oplog<S> {
    pub(super) fn receive_ops_admission(
        &self,
        source_peer: Option<crate::PeerId>,
        ops: Vec<Op>,
        verified: &BTreeSet<crate::OpId>,
        effects: Option<ReceiveEffects<'_>>,
    ) -> Result<Admitted> {
        let mut admitted = Admitted::default();
        let result = (|| -> Result<()> {
            let mut queue = VecDeque::new();
            if !ops.is_empty() {
                queue.push_back((source_peer, ops, false));
            }
            // Buffered ops come from the ready index in slices, so only ops
            // whose waits resolved are read, and one call does finite work.
            let mut drained = 0;
            let mut cursor = None;
            let mut pass_admitted = false;
            let mut window_admitted = false;
            // Ops retained in this call are not tried again until a later call.
            let mut held_back = BTreeSet::new();
            loop {
                if queue.is_empty() {
                    if drained >= MAX_DRAIN_OPS {
                        // Visits spent re-reading retained ops must not strand
                        // work released later: an admitting window starts another.
                        if window_admitted {
                            drained = 0;
                            window_admitted = false;
                            cursor = None;
                            pass_admitted = false;
                            continue;
                        }
                        admitted.ready_remaining =
                            !self.storage.ready_pending_after(None, 1)?.is_empty();
                        break;
                    }
                    let slice = self
                        .storage
                        .ready_pending_after(cursor.as_ref(), READY_SLICE)?;
                    let Some((_, last)) = slice.last() else {
                        if !pass_admitted {
                            break;
                        }
                        // Admissions of this pass may have readied ops the
                        // cursor already passed.
                        cursor = None;
                        pass_admitted = false;
                        continue;
                    };
                    cursor = Some(last.id);
                    drained += slice.len();
                    for (source, op) in slice {
                        if !held_back.contains(&op.id) {
                            queue.push_back((Some(source), vec![op], true));
                        }
                    }
                }
                let Some((batch_source_peer, ops, from_pending)) = queue.pop_front() else {
                    continue;
                };
                // A permanent rejection names the batch, not the op inside it,
                // so the retained copy lets one invalid record be isolated
                // without discarding the valid ops queued beside it.
                let retained = if from_pending {
                    ops.clone()
                } else {
                    Vec::new()
                };
                // Pending ops re-queued from storage are not in `verified`; they
                // get re-verified during admission like before.
                let (batch_accepted, batch_eviction) = match self.admit_with_retry(
                    batch_source_peer,
                    ops,
                    verified,
                    effects,
                ) {
                    Ok(outcome) => outcome,
                    Err(err) if from_pending && retained.len() == 1 => {
                        let op = &retained[0];
                        match self.pending_verdict(op, &err)? {
                            PendingVerdict::Reject => {
                                tracing::debug!(op_id = %op.id, error = %err, "rejecting pending subtree");
                                self.storage.reject_pending_subtree(&op.id)?;
                            }
                            // A repairable failure keeps the buffered record and
                            // must not fail the ops the caller actually sent.
                            PendingVerdict::Retain => {
                                tracing::debug!(op_id = %op.id, error = %err, "retaining pending op");
                                held_back.insert(op.id);
                                // On a busy topic each later buffered op would wait again;
                                // they stay buffered, and the caller's ops are already done.
                                if matches!(err, Error::AdmissionConflict) {
                                    admitted.ready_remaining = true;
                                    break;
                                }
                            }
                        }
                        continue;
                    }
                    // Several buffered ops failed together: judge each alone, in
                    // dependency order, so only the offending subtree goes.
                    Err(_) if from_pending => {
                        for op in retained {
                            queue.push_back((batch_source_peer, vec![op], true));
                        }
                        continue;
                    }
                    Err(err) => return Err(err),
                };
                if let Some(eviction) = batch_eviction {
                    admitted.evictions.push(eviction);
                }
                pass_admitted |= !batch_accepted.is_empty();
                window_admitted |= !batch_accepted.is_empty();
                admitted.accepted.extend(batch_accepted.iter().copied());
            }

            Ok(())
        })();
        match result {
            Ok(()) => Ok(admitted),
            Err(error) => Err(admission_failure(admitted, error)),
        }
    }

    fn admit_with_retry(
        &self,
        source_peer: Option<crate::PeerId>,
        ops: Vec<Op>,
        verified: &BTreeSet<crate::OpId>,
        effects: Option<ReceiveEffects<'_>>,
    ) -> Result<(BTreeSet<crate::OpId>, Option<TopicEviction>)> {
        if let Some((topic, genesis)) = self.receive_genesis {
            for op in ops
                .iter()
                .filter(|op| op.signed.body.topic_id == topic && is_structural_genesis(op))
            {
                if op.id != genesis {
                    return Err(Error::StaleIncarnation);
                }
            }
        }
        let has_genesis = ops.iter().any(is_structural_genesis);
        // Signatures are immutable, so each is checked once for the whole job
        // rather than again on every retry.
        let mut checked = BTreeSet::new();
        for op in &ops {
            if !verified.contains(&op.id) {
                op.validate_frame()?;
                op.validate()?;
            }
            checked.insert(op.id);
        }
        let verified = &checked;
        let topic_id = ops.first().map(|op| op.signed.body.topic_id);
        let heads = || {
            topic_id
                .map(|topic_id| self.storage.heads(&topic_id))
                .transpose()
        };
        for attempt in 0..MAX_ADMISSION_RETRIES {
            conflict_pause(attempt);
            // A wait that runs out fails the job; retrying here would only wait again.
            let _turn = topic_id.map(|topic| self.turns.take(topic)).transpose()?;
            let before = heads()?;
            if let Some((topic, genesis)) = self.receive_genesis
                && ops
                    .first()
                    .is_some_and(|op| op.signed.body.topic_id == topic)
                && self
                    .storage
                    .topic_state(&topic)?
                    .is_some_and(|state| state.genesis < genesis)
            {
                return Err(Error::StaleIncarnation);
            }
            let (ops_to_admit, reset, rejected_genesis) = if has_genesis {
                self.resolve_genesis_collision(ops.clone(), verified)?
            } else {
                (ops.clone(), None, None)
            };
            let eviction = reset.as_ref().map(|plan| plan.eviction.clone());
            if let Some(losing) = rejected_genesis {
                // A losing genesis is never admitted here, so its waiters can never become ready.
                self.storage.purge_pending_waiters(&losing)?;
            }
            // A won foreign genesis discards the local chain: admit the winner
            // batch against a fresh topic and fold the reset into the same
            // storage transaction as its admission (`reset_topic_and_admit`).
            match self.admit_ops_batch(source_peer, ops_to_admit, verified, reset, effects) {
                Err(Error::AdmissionConflict) => continue,
                // Validation reads the store op by op, so a commit landing meanwhile can
                // skip ops the store now holds and fake a gap; moved heads retry it.
                Err(err) if is_admission_race(&err) && heads()? != before => continue,
                Ok(accepted) => return Ok((accepted, eviction)),
                Err(err) => return Err(err),
            }
        }
        Err(Error::AdmissionConflict)
    }

    pub(super) fn admit_ops_batch(
        &self,
        source_peer: Option<crate::PeerId>,
        ops: Vec<Op>,
        verified: &BTreeSet<crate::OpId>,
        reset_plan: Option<ResetPlan>,
        receive_effects: Option<ReceiveEffects<'_>>,
    ) -> Result<BTreeSet<crate::OpId>> {
        if reset_plan.is_some() {
            *self.membership_cache()? = MembershipCache::default();
        }
        let listed = self.integrity.listed(&ops)?;
        let Some(BuiltBatch {
            accepted,
            batch,
            pending,
            projection_epoch,
            mut projections,
            projection_tips,
        }) = self.build_batch(
            source_peer,
            ops,
            verified,
            reset_plan.is_some(),
            receive_effects,
        )?
        else {
            self.fill_holes(listed);
            return Ok(BTreeSet::new());
        };
        let topic_id = batch.topic_id;
        if let Some(plan) = &reset_plan {
            // Reset, winner admission, and the record of the discarded payloads
            // share one storage transaction, so a crash never leaves the topic
            // empty with the winner uninstalled or the payloads unrecorded.
            self.storage.reset_topic_and_admit(
                &topic_id,
                &plan.expected_state,
                batch,
                Some(&plan.eviction),
            )?;
            if let Ok(mut cache) = self.membership_cache() {
                *cache = MembershipCache::default();
            }
        } else if !batch.entries.is_empty() {
            self.storage.put_admitted_batch(batch)?;
        }
        self.fill_holes(listed);

        // Buffer pending ops after admission, so a reset cannot wipe the descendants of a
        // partial winner batch. A pending op's missing deps are never in `entries`, so
        // ordering after admission cannot spuriously reject it.
        for (op, missing_deps) in pending {
            let source_peer = source_peer.unwrap_or(op.signed.body.author);
            let buffered = self.storage.put_pending_bound(
                source_peer,
                op.clone(),
                pending_meta_for(&op, missing_deps),
                self.receive_genesis
                    .filter(|(topic, _)| *topic == topic_id)
                    .map(|(_, genesis)| genesis),
            );
            // A descendant of a rejected op can never be admitted here.
            if let Err(Error::RejectedOp(rejected)) = &buffered {
                tracing::debug!(op_id = %op.id, %rejected, "dropping op behind a rejected op");
                continue;
            }
            buffered.map_err(|error| {
                admission_failure(
                    Admitted {
                        ready_remaining: false,
                        accepted: accepted.clone(),
                        evictions: reset_plan
                            .as_ref()
                            .map(|plan| plan.eviction.clone())
                            .into_iter()
                            .collect(),
                    },
                    error,
                )
            })?;
        }

        projections.retain(|id, _| projection_tips.contains(id));
        self.keep_projections(&projection_epoch, projections);
        Ok(accepted)
    }

    /// Admits the ops one source sent for several stored topics in one transaction and returns
    /// what it admitted of each. A topic that fails, waits for a dependency or left the genesis
    /// named here is left out without a word: the caller still receives every topic on its own.
    #[cfg(feature = "iroh")]
    pub(crate) fn receive_together(
        &self,
        source_peer: crate::PeerId,
        topics: BTreeMap<TopicId, (OpId, Vec<Op>)>,
        verified: &BTreeSet<OpId>,
        effects: ReceiveEffects<'_>,
    ) -> Result<BTreeMap<TopicId, BTreeSet<OpId>>> {
        let _turn = self.turns.take_all(topics.keys().copied().collect())?;
        let mut admitted = BTreeMap::new();
        let mut batches = Vec::new();
        let mut listed = Vec::new();
        let mut kept = Vec::new();
        for (topic_id, (genesis, ops)) in topics {
            let holes = self.integrity.listed(&ops)?;
            let built =
                match self.build_batch(Some(source_peer), ops, verified, false, Some(effects)) {
                    Ok(Some(built)) => built,
                    Ok(None) => continue,
                    Err(error) => {
                        tracing::debug!(%topic_id, %error, "left a topic to its own admission");
                        continue;
                    }
                };
            let state = built.batch.expected_topic_state.as_ref();
            if !built.pending.is_empty()
                || built.batch.entries.is_empty()
                || state.map(|state| state.genesis) != Some(genesis)
            {
                continue;
            }
            // Only the states worth caching stay, so many topics do not hold one full
            // projection budget each until the commit.
            let mut projections = built.projections;
            projections.retain(|id, _| built.projection_tips.contains(id));
            kept.push((built.projection_epoch, projections));
            listed.extend(holes);
            admitted.insert(topic_id, built.accepted);
            batches.push(built.batch);
        }
        if batches.is_empty() {
            return Ok(admitted);
        }
        self.storage.put_admitted_batches(batches)?;
        self.fill_holes(listed);
        for (epoch, projections) in kept {
            self.keep_projections(&epoch, projections);
        }
        Ok(admitted)
    }

    /// Caches membership states a committed batch computed. A reset or integrity recheck since
    /// `epoch` must also invalidate these in-flight cache writes.
    pub(super) fn keep_projections(
        &self,
        epoch: &Arc<()>,
        projections: BTreeMap<OpId, Arc<TopicState>>,
    ) {
        if let Ok(mut cache) = self.membership_cache()
            && Arc::ptr_eq(epoch, &cache.epoch)
        {
            for (id, state) in projections {
                if !cache.states.contains_key(&id) && state_bytes(&state) <= MAX_PROJECTION_BYTES {
                    while cache.states.len() >= MAX_CACHED_PROJECTIONS
                        || projection_bytes(cache.states.values()) + state_bytes(&state)
                            > MAX_PROJECTION_BYTES
                    {
                        let Some(oldest) = cache.order.pop_front() else {
                            break;
                        };
                        cache.states.remove(&oldest);
                    }
                    cache.states.insert(id, state);
                    cache.order.push_back(id);
                }
            }
        }
    }

    /// The batch that appends all of `ops`, whose signatures the caller checked, to the topic
    /// at `state`. A topic that has moved on is a conflict the caller retries.
    pub(super) fn append_batch(
        &self,
        ops: Vec<Op>,
        state: &TopicState,
        effects: Option<ReceiveEffects<'_>>,
    ) -> Result<AdmittedBatch> {
        let ids = ops.iter().map(|op| op.id).collect();
        let built = self
            .build_batch(None, ops, &ids, false, effects)?
            .ok_or(Error::AdmissionConflict)?;
        if let Some(dep) = built.pending.iter().find_map(|(_, deps)| deps.first()) {
            return Err(Error::MissingDependency(*dep));
        }
        if built.accepted != ids || built.batch.expected_topic_state.as_ref() != Some(state) {
            return Err(Error::AdmissionConflict);
        }
        Ok(built.batch)
    }

    /// Validate `ops` against the stored topic, or against a fresh topic when
    /// `reset`, and build the batch admission would commit, without writing.
    pub(super) fn build_batch(
        &self,
        source_peer: Option<crate::PeerId>,
        ops: Vec<Op>,
        verified: &BTreeSet<crate::OpId>,
        reset: bool,
        receive_effects: Option<ReceiveEffects<'_>>,
    ) -> Result<Option<BuiltBatch>> {
        let ops = topological_ops(ops)?;
        let mut accepted = BTreeSet::new();
        let Some(topic_id) = ops.first().map(|op| op.signed.body.topic_id) else {
            return Ok(None);
        };
        if ops.iter().any(|op| op.signed.body.topic_id != topic_id) {
            return Err(Error::TopicMismatch);
        }

        // On reset the wiped topic admits the self-contained winner batch atomically.
        // Heads and state come from one read: a membership verdict taken from a
        // state newer than the heads would reject an authorized op for good.
        let (expected_heads, expected_state) = if reset {
            (BTreeSet::new(), None)
        } else {
            let state = self.storage.topic_state(&topic_id)?;
            let heads = state
                .as_ref()
                .map(|state| state.heads.clone())
                .unwrap_or_default();
            (heads, state)
        };
        let mut heads = expected_heads.clone();
        let mut state = expected_state.clone();
        if let Some((topic, genesis)) = self.receive_genesis
            && topic == topic_id
            && expected_state
                .as_ref()
                .map(|state| state.genesis)
                .or_else(|| {
                    ops.iter()
                        .find(|op| is_structural_genesis(op))
                        .map(|op| op.id)
                })
                != Some(genesis)
        {
            return Err(Error::StaleIncarnation);
        }
        let mut topic_state_changed = false;
        let mut overlay_ops = BTreeMap::new();
        let mut overlay_meta = BTreeMap::new();
        let mut overlay_tips = BTreeMap::new();
        let mut overlay_index = BTreeMap::new();
        let mut admitted = Vec::new();
        let mut pending = Vec::new();
        // Reuse immutable causal states only within the current genesis.
        let (projection_epoch, mut projections) = {
            let cache = self.membership_cache()?;
            let projections = cache
                .states
                .iter()
                .filter(|(_, state)| {
                    expected_state.as_ref().is_some_and(|expected| {
                        state.topic_id == topic_id && state.genesis == expected.genesis
                    })
                })
                .map(|(id, state)| (*id, Arc::clone(state)))
                .collect();
            (Arc::clone(&cache.epoch), projections)
        };
        let mut projection_tips = BTreeSet::new();

        for op in ops {
            op.validate_frame()?;
            if !verified.contains(&op.id) {
                op.validate()?;
            }
            let stored = if reset {
                StoredOp::Absent
            } else {
                self.stored_op_state(&op, expected_state.is_some())?
            };
            if matches!(stored, StoredOp::Complete) {
                // Records of a topic without state exist only while an
                // activation is unfinished; that history is not this batch's.
                if state.is_none() {
                    return Err(Error::AdmissionConflict);
                }
                continue;
            }

            let missing_deps = self.missing_deps_projected(&op, &overlay_ops, reset)?;
            // Refilling an already-accounted id changes no head, clock entry or
            // topic state: only the records themselves are rewritten, once its
            // dependencies can be resolved again.
            if matches!(stored, StoredOp::Repair) {
                if missing_deps.is_empty() {
                    let meta = self.validate_repair(
                        &op,
                        state.as_ref(),
                        &overlay_ops,
                        &overlay_meta,
                        &mut projections,
                    )?;
                    overlay_meta.insert(op.id, meta);
                    accepted.insert(op.id);
                    admitted.push(op.id);
                    overlay_ops.insert(op.id, op);
                } else {
                    pending.push((op, missing_deps));
                }
                continue;
            }
            if !missing_deps.is_empty() {
                match self.validate_pending_op(
                    &op,
                    &missing_deps,
                    &BatchOverlay {
                        ops: &overlay_ops,
                        meta: &overlay_meta,
                        tips: &overlay_tips,
                        index: &overlay_index,
                        reset,
                    },
                    state.as_ref(),
                )? {
                    OpAdmission::Duplicate => {}
                    OpAdmission::Admit => pending.push((op, missing_deps)),
                }
                continue;
            }

            if let OpAdmission::Duplicate = self.validate_op_projected(
                &op,
                &BatchOverlay {
                    ops: &overlay_ops,
                    meta: &overlay_meta,
                    tips: &overlay_tips,
                    index: &overlay_index,
                    reset,
                },
                &heads,
                state.as_ref(),
                &mut projections,
            )? {
                continue;
            }
            projection_tips = op.signed.body.deps.clone();
            let meta = self.meta_for_projected(&op, &overlay_meta)?;
            for dep in &op.signed.body.deps {
                heads.remove(dep);
            }
            heads.insert(op.id);
            match &op.signed.body.payload {
                TopicPayload::Genesis(genesis) => {
                    state = Some(TopicState {
                        topic_id,
                        event_type_id: genesis.event_type_id.clone(),
                        genesis: op.id,
                        heads: BTreeSet::new(),
                        members: genesis.initial_peers.clone(),
                        replication_policy: genesis.replication_policy.clone(),
                        membership_controls: BTreeMap::new(),
                        replication_policy_control: None,
                    });
                    topic_state_changed = true;
                }
                TopicPayload::Event(_) => {}
                TopicPayload::Control(control) => {
                    let state = state.as_mut().ok_or(Error::TopicNotFound)?;
                    apply_control(state, &op, control);
                    topic_state_changed = true;
                }
            }

            overlay_index.insert((topic_id, meta.actor_id, meta.actor_seq), op.id);
            overlay_tips.insert((topic_id, meta.actor_id), (meta.actor_seq, op.id));
            overlay_meta.insert(op.id, meta);
            accepted.insert(op.id);
            admitted.push(op.id);
            overlay_ops.insert(op.id, op);
        }
        // Records move out of the overlay, so the batch holds one copy of each
        // op and its observed clock. Ops are unique by id, so each is there.
        let entries = admitted
            .into_iter()
            .map(|id| Some((overlay_ops.remove(&id)?, overlay_meta.remove(&id)?)))
            .collect::<Option<Vec<_>>>()
            .ok_or_else(|| Error::Storage("admitted op left the batch overlay".into()))?;

        if let Some(state) = &mut state {
            state.heads = heads.clone();
        }
        // Effects commit with the entries under the same expected state, so a
        // reset cannot slip between the ops and the work they create.
        let effects = match (receive_effects, state.as_ref()) {
            (Some(compute), Some(state)) if !entries.is_empty() => {
                compute(source_peer, &entries, state)?
            }
            _ => AdmissionEffects::default(),
        };
        Ok(Some(BuiltBatch {
            accepted,
            batch: AdmittedBatch {
                topic_id,
                expected_heads,
                expected_topic_state: expected_state,
                entries,
                heads,
                topic_state: topic_state_changed.then(|| state.clone()).flatten(),
                effects,
            },
            pending,
            projection_epoch,
            projections,
            projection_tips,
        }))
    }

    /// Validate a refill of an id the chain already accounts for, once its
    /// dependencies resolve, and return its metadata. It must match any stored copy.
    fn validate_repair(
        &self,
        op: &Op,
        state: Option<&TopicState>,
        overlay_ops: &BTreeMap<OpId, Op>,
        overlay_meta: &BTreeMap<OpId, OpMeta>,
        projections: &mut BTreeMap<OpId, Arc<TopicState>>,
    ) -> Result<OpMeta> {
        let body = &op.signed.body;
        if body.actor_id != actor_id_for(body.topic_id, body.author) {
            return Err(Error::ActorAuthorMismatch);
        }
        if self
            .storage
            .actor_index(&body.topic_id, &body.actor_id, body.actor_seq)?
            .is_some_and(|id| id != op.id)
        {
            return Err(Error::ActorFork);
        }
        match &body.payload {
            TopicPayload::Genesis(genesis) => {
                if !is_structural_genesis(op)
                    || genesis.event_type_id.len() > crate::sync::MAX_TYPE_BYTES
                    || state.is_some_and(|state| state.genesis != op.id)
                {
                    return Err(Error::InvalidGenesis);
                }
            }
            TopicPayload::Event(envelope) => {
                let state = state.ok_or(Error::TopicNotFound)?;
                ensure_event_type(&state.event_type_id, &envelope.type_id)?;
                if !self
                    .project_membership(
                        &body.topic_id,
                        &body.deps,
                        overlay_ops,
                        overlay_meta,
                        projections,
                    )?
                    .members
                    .contains(&body.author)
                {
                    return Err(Error::NotTopicMember);
                }
            }
            TopicPayload::Control(_) => {
                state.ok_or(Error::TopicNotFound)?;
                if !self
                    .project_membership(
                        &body.topic_id,
                        &body.deps,
                        overlay_ops,
                        overlay_meta,
                        projections,
                    )?
                    .members
                    .contains(&body.author)
                {
                    return Err(Error::NotTopicMember);
                }
            }
        }
        match (body.actor_seq, body.actor_prev) {
            (1, None) => {}
            (2.., Some(prev)) if body.deps.contains(&prev) => {
                let prev_meta = self.header_projected(&prev, overlay_meta)?;
                if prev_meta.topic_id != body.topic_id
                    || prev_meta.actor_id != body.actor_id
                    || checked_next(prev_meta.actor_seq)? != body.actor_seq
                {
                    return Err(Error::ActorPrevMismatch);
                }
            }
            _ => return Err(Error::ActorPrevMismatch),
        }
        let mut generation = 0;
        for id in &body.deps {
            let dep_meta = self.header_projected(id, overlay_meta)?;
            if dep_meta.topic_id != body.topic_id {
                return Err(Error::TopicMismatch);
            }
            generation = generation.max(checked_next(dep_meta.generation)?);
        }
        if body.generation != generation {
            return Err(Error::GenerationMismatch {
                expected: generation,
                actual: body.generation,
            });
        }
        let meta = self.meta_for_projected(op, overlay_meta)?;
        if self
            .storage
            .get_meta(&op.id)?
            .is_some_and(|stored| stored != meta)
        {
            return Err(Error::InvalidOpId);
        }
        Ok(meta)
    }

    /// Every admitted op is at or below the tip of its actor, so one above it is new. In a topic
    /// without state (`known` is false) an unfinished activation may have left records above it.
    fn stored_op_state(&self, op: &Op, known: bool) -> Result<StoredOp> {
        let body = &op.signed.body;
        if known
            && (self.storage.actor_tip(&body.topic_id, &body.actor_id)?)
                .is_none_or(|(seq, _)| seq < body.actor_seq)
        {
            return Ok(StoredOp::Absent);
        }
        let has_op = self.storage.get_op(&op.id)?.is_some();
        let has_meta = self.storage.get_position(&op.id)?.is_some();
        if has_op && has_meta {
            return Ok(StoredOp::Complete);
        }
        if has_op || has_meta {
            return Ok(StoredOp::Repair);
        }
        if self
            .storage
            .actor_index(&body.topic_id, &body.actor_id, body.actor_seq)?
            == Some(op.id)
            || !self.storage.children(&op.id)?.is_empty()
        {
            return Ok(StoredOp::Repair);
        }
        Ok(StoredOp::Absent)
    }

    pub(super) fn validate_op_projected(
        &self,
        op: &Op,
        overlay: &BatchOverlay<'_>,
        heads: &BTreeSet<crate::OpId>,
        state: Option<&TopicState>,
        projections: &mut BTreeMap<OpId, Arc<TopicState>>,
    ) -> Result<OpAdmission> {
        let body = &op.signed.body;
        if body.actor_id != actor_id_for(body.topic_id, body.author) {
            return Err(Error::ActorAuthorMismatch);
        }
        if let Some(prev) = body.actor_prev
            && !body.deps.contains(&prev)
        {
            return Err(Error::ActorPrevMismatch);
        }
        if let Some(existing) = self.stored_actor_index(body, overlay.reset)?.or_else(|| {
            overlay
                .index
                .get(&(body.topic_id, body.actor_id, body.actor_seq))
                .copied()
        }) {
            if existing != op.id {
                return Err(Error::ActorFork);
            }
            if self.is_admitted_duplicate(op)? {
                return Ok(OpAdmission::Duplicate);
            }
        }
        match &body.payload {
            TopicPayload::Genesis(genesis) => {
                if body.actor_seq != 1
                    || body.actor_prev.is_some()
                    || !body.deps.is_empty()
                    || genesis.event_type_id.len() > crate::sync::MAX_TYPE_BYTES
                    || state.is_some()
                {
                    return Err(Error::InvalidGenesis);
                }
            }
            TopicPayload::Event(envelope) => {
                let state = state.ok_or(Error::TopicNotFound)?;
                ensure_event_type(&state.event_type_id, &envelope.type_id)?;
                let covered =
                    body.deps == *heads || self.covers_controls(op, state, overlay.meta)?;
                let author_is_member = if covered {
                    state.members.contains(&body.author)
                } else {
                    self.project_membership(
                        &body.topic_id,
                        &body.deps,
                        overlay.ops,
                        overlay.meta,
                        projections,
                    )?
                    .members
                    .contains(&body.author)
                };
                if !author_is_member {
                    return Err(Error::NotTopicMember);
                }
            }
            TopicPayload::Control(_) => {
                let state = state.ok_or(Error::TopicNotFound)?;
                let covered =
                    body.deps == *heads || self.covers_controls(op, state, overlay.meta)?;
                let author_is_member = if covered {
                    state.members.contains(&body.author)
                } else {
                    self.project_membership(
                        &body.topic_id,
                        &body.deps,
                        overlay.ops,
                        overlay.meta,
                        projections,
                    )?
                    .members
                    .contains(&body.author)
                };
                if !author_is_member {
                    return Err(Error::NotTopicMember);
                }
            }
        }
        let expected = match overlay.tips.get(&(body.topic_id, body.actor_id)).copied() {
            Some(tip) => Some(tip),
            None => self.stored_actor_tip(body, overlay.reset)?,
        };
        let (expected_seq, expected_prev) = next_actor_position(expected)?;
        if body.actor_seq != expected_seq {
            if body.actor_seq < expected_seq && self.is_admitted_duplicate(op)? {
                return Ok(OpAdmission::Duplicate);
            }
            return Err(Error::ActorSeqGap {
                expected: expected_seq,
                actual: body.actor_seq,
            });
        }
        if body.actor_prev != expected_prev {
            return Err(Error::ActorPrevMismatch);
        }
        let mut generation = 0;
        for id in &body.deps {
            let meta = self.header_projected(id, overlay.meta)?;
            generation = generation.max(checked_next(meta.generation)?);
        }
        if body.generation != generation {
            return Err(Error::GenerationMismatch {
                expected: generation,
                actual: body.generation,
            });
        }
        Ok(OpAdmission::Admit)
    }

    /// Whether `op` depends on every control `state` applies, so the state at its
    /// dependencies is `state` without walking history. Each actor position names
    /// one admitted op, so the observed clock decides it.
    fn covers_controls(
        &self,
        op: &Op,
        state: &TopicState,
        overlay_meta: &BTreeMap<OpId, OpMeta>,
    ) -> Result<bool> {
        // Without dependencies there is no genesis to cover; the projection refuses it.
        if op.signed.body.deps.is_empty() {
            return Ok(false);
        }
        let clock = self.meta_for_projected(op, overlay_meta)?.observed_clock;
        let policy = state.replication_policy_control.iter().map(|(key, _)| key);
        Ok(state
            .membership_controls
            .values()
            .map(|(key, _)| key)
            .chain(policy)
            .all(|key| clock.get(&key.actor_id) >= key.actor_seq))
    }

    fn project_membership(
        &self,
        topic_id: &TopicId,
        deps: &BTreeSet<OpId>,
        overlay_ops: &BTreeMap<OpId, Op>,
        overlay_meta: &BTreeMap<OpId, OpMeta>,
        projections: &mut BTreeMap<OpId, Arc<TopicState>>,
    ) -> Result<Arc<TopicState>> {
        if let [dep] = deps.iter().collect::<Vec<_>>()[..]
            && let Some(state) = projections.get(dep)
        {
            return Ok(Arc::clone(state));
        }
        // Each peer and the policy take their control with the greatest key, in
        // any order, so the state at `deps` is one fold over the controls of their
        // ancestry, down to states already known. It needs no state per ancestor.
        let mut workspace = Workspace::new(&self.storage);
        let mut known = BTreeSet::new();
        let mut folded = Vec::new();
        // What the folded controls add to a state, charged before it is built.
        let mut grows = 0_u64;
        let mut seen = BTreeSet::new();
        workspace.charge(WALK_BYTES * deps.len() as u64)?;
        let mut walk = deps.iter().copied().collect::<Vec<_>>();
        while let Some(id) = walk.pop() {
            if seen.contains(&id) {
                continue;
            }
            workspace.charge(SEEN_BYTES)?;
            seen.insert(id);
            if projections.contains_key(&id) {
                known.insert(id);
                continue;
            }
            let meta = self.meta_projected(&id, overlay_meta)?;
            if meta.topic_id != *topic_id {
                return Err(Error::TopicMismatch);
            }
            workspace.charge(WALK_BYTES * meta.deps.len() as u64)?;
            walk.extend(meta.deps.iter().copied());
            let op = self.op_projected(&id, overlay_ops)?;
            if !matches!(op.signed.body.payload, TopicPayload::Event(_)) {
                // The op, the vector growth around it, and its share of the state.
                workspace.charge(3 * crate::storage::pending_op_bytes(&op)? as u64)?;
                grows = grows.saturating_add(fold_bytes(&op));
                folded.push(op);
            }
        }
        if seen.len() > LONG_WALK_OPS {
            tracing::warn!(
                %topic_id,
                visited = seen.len(),
                deps = deps.len(),
                "membership projection walked a long topic history"
            );
        }
        let state = if known.is_empty() {
            // Materializing copies the genesis peers besides the state it returns.
            workspace.charge(STATE_BASE_BYTES + 2 * grows)?;
            Arc::new(materialize_topic_state(folded, BTreeSet::new())?)
        } else {
            let merged = known
                .iter()
                .filter_map(|id| projections.get(id))
                .map(|state| state_bytes(state) as u64)
                .sum::<u64>();
            workspace.charge(merged.saturating_add(grows))?;
            let mut state = merge_states(&known, projections)?;
            for op in &folded {
                match &op.signed.body.payload {
                    TopicPayload::Genesis(_) if op.id != state.genesis => {
                        return Err(Error::InvalidGenesis);
                    }
                    TopicPayload::Control(control) => {
                        apply_control(Arc::make_mut(&mut state), op, control);
                    }
                    TopicPayload::Genesis(_) | TopicPayload::Event(_) => {}
                }
            }
            state
        };
        // Only the state of one dependency is kept, replacing the known states it
        // covers, and only within the byte budget, so a batch of late ops cannot
        // hold one large state per historical control.
        if let [dep] = deps.iter().collect::<Vec<_>>()[..] {
            for id in &known {
                projections.remove(id);
            }
            if projection_bytes(projections.values()) + state_bytes(&state) <= MAX_PROJECTION_BYTES
            {
                projections.insert(*dep, Arc::clone(&state));
            }
        }
        Ok(state)
    }

    fn meta_projected<'a>(
        &self,
        id: &crate::OpId,
        overlay_meta: &'a BTreeMap<crate::OpId, OpMeta>,
    ) -> Result<std::borrow::Cow<'a, OpMeta>> {
        match overlay_meta.get(id) {
            Some(meta) => Ok(std::borrow::Cow::Borrowed(meta)),
            None => self
                .storage
                .get_meta(id)?
                .ok_or(Error::MissingDependency(*id))
                .map(std::borrow::Cow::Owned),
        }
    }

    fn op_projected(
        &self,
        id: &crate::OpId,
        overlay_ops: &BTreeMap<crate::OpId, Op>,
    ) -> Result<Op> {
        overlay_ops.get(id).cloned().map(Ok).unwrap_or_else(|| {
            self.storage
                .get_op(id)?
                .ok_or(Error::MissingDependency(*id))
        })
    }

    pub(super) fn meta_for_projected(
        &self,
        op: &Op,
        overlay_meta: &BTreeMap<crate::OpId, OpMeta>,
    ) -> Result<OpMeta> {
        let body = &op.signed.body;
        let mut observed_clock = crate::ActorClock::new();
        for dep in &body.deps {
            let (meta, clock) = match overlay_meta.get(dep) {
                Some(meta) => (
                    crate::storage::OpHeader::from(meta),
                    meta.observed_clock.clone(),
                ),
                None => self
                    .storage
                    .get_observation(dep)?
                    .ok_or(Error::MissingDependency(*dep))?,
            };
            if meta.topic_id != body.topic_id {
                return Err(Error::TopicMismatch);
            }
            observed_clock.merge(&clock);
            observed_clock.observe(meta.actor_id, meta.actor_seq);
        }
        Ok(OpMeta {
            id: op.id,
            topic_id: body.topic_id,
            author: body.author,
            actor_id: body.actor_id,
            actor_seq: body.actor_seq,
            actor_prev: body.actor_prev,
            deps: body.deps.clone(),
            generation: body.generation,
            observed_clock,
            ready: true,
            missing_deps: BTreeSet::new(),
        })
    }

    pub(super) fn header_projected(
        &self,
        id: &OpId,
        overlay_meta: &BTreeMap<OpId, OpMeta>,
    ) -> Result<crate::storage::OpHeader> {
        match overlay_meta.get(id) {
            Some(meta) => Ok(crate::storage::OpHeader::from(meta)),
            None => self
                .storage
                .get_header(id)?
                .ok_or(Error::MissingDependency(*id)),
        }
    }

    /// Return the stored actor slot, or `None` during reset. Reset clears actor slots
    /// and tips in the same transaction, so validation must ignore the old chain.
    pub(super) fn stored_actor_index(&self, body: &OpBody, reset: bool) -> Result<Option<OpId>> {
        if reset {
            return Ok(None);
        }
        self.storage
            .actor_index(&body.topic_id, &body.actor_id, body.actor_seq)
    }

    pub(super) fn stored_actor_tip(
        &self,
        body: &OpBody,
        reset: bool,
    ) -> Result<Option<(u64, OpId)>> {
        if reset {
            return Ok(None);
        }
        self.storage.actor_tip(&body.topic_id, &body.actor_id)
    }

    /// Re-read storage after a tip or sequence mismatch. Only a fully stored op
    /// is a duplicate; half-stored data must remain repairable.
    pub(super) fn is_admitted_duplicate(&self, op: &Op) -> Result<bool> {
        self.storage.dep_resolvable(&op.id)
    }
}

fn admission_failure(mut admitted: Admitted, error: Error) -> Error {
    let source = match error {
        Error::AdmissionCommitted {
            admitted: partial,
            source,
        } => {
            admitted.accepted.extend(partial.accepted);
            admitted.evictions.extend(partial.evictions);
            source
        }
        error => Box::new(error),
    };
    if admitted.accepted.is_empty() && admitted.evictions.is_empty() {
        *source
    } else {
        Error::AdmissionCommitted {
            admitted: Box::new(admitted),
            source,
        }
    }
}

pub(super) fn next_actor_position(
    tip: Option<(u64, crate::OpId)>,
) -> Result<(u64, Option<crate::OpId>)> {
    match tip {
        Some((seq, id)) => Ok((checked_next(seq)?, Some(id))),
        None => Ok((1, None)),
    }
}

pub(super) fn checked_next(value: u64) -> Result<u64> {
    value.checked_add(1).ok_or(Error::InvalidOpId)
}

pub(super) fn ensure_event_type(expected: &str, actual: &str) -> Result<()> {
    if expected == actual {
        Ok(())
    } else {
        Err(Error::EventTypeMismatch {
            expected: expected.to_owned(),
            actual: actual.to_owned(),
        })
    }
}

/// Bytes a queued id and a seen id cost a projection walk, with vector growth and
/// B-tree nodes at their lowest occupancy.
const WALK_BYTES: u64 = 64;
const SEEN_BYTES: u64 = 80;
/// Ops one projection may visit before it warns: each visit reads an op from the
/// store, so longer walks repeated per admission keep a node busy.
const LONG_WALK_OPS: usize = 10_000;
/// Bytes a projection charges its store at once.
const HOLD_BYTES: u64 = 64 * 1024;
/// Projection workspace any store allows, so a store without a memory budget
/// still refuses a projection past it.
const MAX_WORKSPACE_BYTES: u64 = 256 * 1024 * 1024;
/// Upper bounds of one entry of a peer set and of the membership controls, with
/// B-tree nodes at their lowest occupancy, and of a state's fixed part.
const PEER_BYTES: u64 = 72;
const CONTROL_BYTES: u64 = 264;
const STATE_BASE_BYTES: u64 = 512;

/// Memory a projected state holds: members, controls, both policy peer sets and
/// the event type id, each at its upper bound.
pub(crate) fn state_bytes(state: &TopicState) -> usize {
    let peers = state.members.len()
        + state.replication_policy.selected_peers.len()
        + state
            .replication_policy_control
            .as_ref()
            .map_or(0, |(_, policy)| policy.selected_peers.len());
    (STATE_BASE_BYTES
        + state.event_type_id.len() as u64
        + PEER_BYTES * peers as u64
        + CONTROL_BYTES * state.membership_controls.len() as u64) as usize
}

/// Memory folding `op` can add to a state, at the same upper bounds.
fn fold_bytes(op: &Op) -> u64 {
    match &op.signed.body.payload {
        TopicPayload::Genesis(genesis) => {
            genesis.event_type_id.len() as u64
                + PEER_BYTES
                    * (genesis.initial_peers.len()
                        + 2 * genesis.replication_policy.selected_peers.len())
                        as u64
        }
        TopicPayload::Control(TopicControl::SetReplicationPolicy { policy }) => {
            2 * PEER_BYTES * policy.selected_peers.len() as u64
        }
        TopicPayload::Control(TopicControl::AddPeer { .. } | TopicControl::RemovePeer { .. }) => {
            CONTROL_BYTES + PEER_BYTES
        }
        TopicPayload::Event(_) => 0,
    }
}

/// Memory `states` hold together; a shared state is counted each time.
pub(super) fn projection_bytes<'a>(states: impl Iterator<Item = &'a Arc<TopicState>>) -> usize {
    states.map(|state| state_bytes(state)).sum()
}

/// Temporary projection memory charged to the store in steps, released on drop.
struct Workspace<'a, S> {
    storage: &'a S,
    holds: Vec<crate::storage::WorkspaceHold>,
    held: u64,
    used: u64,
}

impl<'a, S: crate::oplog::Storage> Workspace<'a, S> {
    fn new(storage: &'a S) -> Self {
        Self {
            storage,
            holds: Vec::new(),
            held: 0,
            used: 0,
        }
    }

    /// Account `bytes` more, refusing once the store's budget or the projection
    /// limit is exhausted.
    fn charge(&mut self, bytes: u64) -> Result<()> {
        self.used = self.used.saturating_add(bytes);
        if self.used > MAX_WORKSPACE_BYTES {
            return Err(Error::MemoryPressure {
                domain: crate::storage::MemoryDomain::Workspace,
                required: self.used,
                limit: MAX_WORKSPACE_BYTES,
            });
        }
        while self.used > self.held {
            self.holds.push(self.storage.hold_workspace(HOLD_BYTES)?);
            self.held += HOLD_BYTES;
        }
        Ok(())
    }
}

/// Failures a concurrent commit can cause by moving topic state mid-attempt.
/// Retry only when state moved: for a locally built op these failures imply it,
/// while a received batch must check that its topic heads changed.
pub(super) fn is_admission_race(err: &Error) -> bool {
    // A generation mismatch here is a concurrent admission advancing
    // max_generation between the heads read and op validation, not immutable
    // invalidity: the retry recomputes the generation from fresh state.
    matches!(
        err,
        Error::AdmissionConflict
            | Error::ActorSeqGap { .. }
            | Error::ActorPrevMismatch
            | Error::ActorFork
            | Error::InvalidOpId
            | Error::GenerationMismatch { .. }
    )
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use crate::oplog::Oplog;
    use crate::oplog::admission::{projection_bytes, state_bytes};
    use crate::storage::{MemoryLimits, MemoryStorage, Storage};
    use crate::{
        Ed25519Signer, Error, EventEnvelope, Op, OpBody, PeerId, ReplicationPolicy, Signer,
        TopicControl, TopicGenesis, TopicId, TopicPayload, actor_id_for,
    };

    /// A topic of `writers` plus 4,096 other initial peers and one policy
    /// control per writer, with each writer's first event depending on its own
    /// historical control, so every event needs a different cold projection.
    fn late_writes(writers: u8) -> (Oplog, TopicId, Vec<Op>) {
        let owner = Ed25519Signer::from_bytes(&[62; 32]);
        let signers = (0..writers)
            .map(|index| Ed25519Signer::from_bytes(&[index.wrapping_add(100); 32]))
            .collect::<Vec<_>>();
        let topic = TopicId::hash(b"late-writes");
        let actor = actor_id_for(topic, owner.peer_id());
        let peers = (0..4096_u32)
            .map(|index| PeerId::hash(index.to_le_bytes()))
            .chain(signers.iter().map(Signer::peer_id));
        let source = Oplog::new();
        let genesis = source
            .create_topic_genesis(topic, actor, TopicGenesis::new("test.note", peers), &owner)
            .unwrap();
        let mut ops = vec![genesis];
        let mut events = Vec::new();
        for (index, signer) in signers.iter().enumerate() {
            let policy = ReplicationPolicy::all().with_max_sync_peers(index + 1);
            let control = source
                .create_control_op(
                    topic,
                    actor,
                    TopicControl::SetReplicationPolicy { policy },
                    &owner,
                )
                .unwrap();
            let body = OpBody {
                topic_id: topic,
                author: signer.peer_id(),
                actor_id: actor_id_for(topic, signer.peer_id()),
                actor_seq: 1,
                actor_prev: None,
                deps: [control.id].into(),
                generation: control.signed.body.generation + 1,
                payload: TopicPayload::Event(EventEnvelope {
                    type_id: "test.note".into(),
                    payload: vec![0].into(),
                }),
            };
            events.push(Op::sign(body, signer).unwrap());
            ops.push(control);
        }
        ops.extend(events);
        (source, topic, ops)
    }

    /// Late first writes that each need a projection holding 4,096 initial
    /// peers keep the long-lived cache within its byte budget, members counted.
    #[test]
    fn cache_counts_members() {
        let (_, _, ops) = late_writes(100);
        let log = Oplog::new();
        for op in ops {
            log.receive_op(op).unwrap();
        }
        let cache = log.membership_cache().unwrap();
        assert!(!cache.states.is_empty());
        assert!(
            cache
                .states
                .values()
                .all(|state| state_bytes(state) > 4096 * 48)
        );
        assert!(projection_bytes(cache.states.values()) <= crate::oplog::MAX_PROJECTION_BYTES);
    }

    /// A cold projection charges its walk to the store's workspace budget, so a
    /// budget too small for it refuses the op instead of allocating past it.
    #[test]
    fn projection_charges_workspace() {
        // The first writer's event depends on a control that is no longer a head.
        let (_, _, ops) = late_writes(2);
        let limits = MemoryLimits {
            workspace_bytes: 128 * 1024,
            ..MemoryLimits::default()
        };
        let storage = MemoryStorage::new().with_memory_limits(limits).unwrap();
        let log = Oplog::with_storage(storage);
        let (history, event) = (&ops[..3], &ops[3]);
        log.receive_ops(history.to_vec()).unwrap();
        assert!(matches!(
            log.receive_op(event.clone()),
            Err(Error::MemoryPressure { .. })
        ));
        assert!(log.storage().get_op(&event.id).unwrap().is_none());
        Oplog::new().receive_ops(ops).unwrap();
    }

    /// A buffered op that loses its admission to conflicts ends the drain of this call,
    /// so one job does not wait again for each later op; the rest stays buffered.
    #[test]
    fn conflict_ends_drain() {
        use std::sync::atomic::Ordering;

        use crate::oplog::MAX_ADMISSION_RETRIES;
        use crate::tests::support::StaleReadStorage;

        let owner = Ed25519Signer::from_bytes(&[68; 32]);
        let writer = Ed25519Signer::from_bytes(&[69; 32]);
        let topic = TopicId::hash(b"conflict-ends-drain");
        let actor = actor_id_for(topic, owner.peer_id());
        let source = Oplog::new();
        let peers = [owner.peer_id(), writer.peer_id()];
        let genesis = source
            .create_topic_genesis(topic, actor, TopicGenesis::new("test.note", peers), &owner)
            .unwrap();
        let envelope = EventEnvelope {
            type_id: "test.note".into(),
            payload: vec![0].into(),
        };
        let base = source
            .create_event_op(topic, actor, envelope.clone(), &owner)
            .unwrap();
        let first = source
            .create_event_op(topic, actor, envelope.clone(), &owner)
            .unwrap();
        let body = OpBody {
            topic_id: topic,
            author: writer.peer_id(),
            actor_id: actor_id_for(topic, writer.peer_id()),
            actor_seq: 1,
            actor_prev: None,
            deps: [base.id].into(),
            generation: base.signed.body.generation + 1,
            payload: TopicPayload::Event(envelope),
        };
        let second = Op::sign(body, &writer).unwrap();
        let storage = StaleReadStorage::new(MemoryStorage::new());
        let log = Oplog::with_storage(storage.clone());
        log.receive_ops(vec![genesis]).unwrap();
        log.receive_ops(vec![first.clone(), second.clone()])
            .unwrap();
        *storage.failed_ops.lock().unwrap() = [first.id, second.id].into();
        log.receive_ops(vec![base]).unwrap();
        storage.failed_ops.lock().unwrap().clear();

        storage.conflict_writes(2 * MAX_ADMISSION_RETRIES);
        let pass = log
            .receive_ops_admission(None, Vec::new(), &BTreeSet::new(), None)
            .unwrap();
        assert!(pass.accepted.is_empty() && pass.ready_remaining);
        let left = storage.conflicts.load(Ordering::SeqCst);
        assert_eq!(
            left, MAX_ADMISSION_RETRIES,
            "the drain went on after a conflict"
        );
        storage.conflict_writes(0);
        assert_eq!(
            log.reconcile_pending_ops().unwrap(),
            [first.id, second.id].into()
        );
    }

    /// An event or control without dependencies is no genesis and is refused, also in
    /// a topic without controls, where no membership projection is needed.
    #[test]
    fn rejects_rootless_ops() {
        let owner = Ed25519Signer::from_bytes(&[66; 32]);
        let writer = Ed25519Signer::from_bytes(&[67; 32]);
        let topic = TopicId::hash(b"rejects-rootless-ops");
        let log = Oplog::new();
        let genesis = TopicGenesis::new("test.note", [writer.peer_id()]);
        log.create_topic_genesis(topic, actor_id_for(topic, owner.peer_id()), genesis, &owner)
            .unwrap();
        let event = TopicPayload::Event(EventEnvelope {
            type_id: "test.note".into(),
            payload: vec![0].into(),
        });
        let control = TopicPayload::Control(TopicControl::AddPeer {
            peer: PeerId::hash(b"rootless"),
        });
        for payload in [event, control] {
            let body = OpBody {
                topic_id: topic,
                author: writer.peer_id(),
                actor_id: actor_id_for(topic, writer.peer_id()),
                actor_seq: 1,
                actor_prev: None,
                deps: BTreeSet::new(),
                generation: 0,
                payload,
            };
            let op = Op::sign(body, &writer).unwrap();
            assert!(matches!(log.receive_op(op), Err(Error::TopicNotFound)));
        }
    }

    /// A received batch and a local write of a topic wait for the turn of an admission
    /// paused before its commit, so that commit is not voided and its validation redone.
    #[test]
    fn admission_waits_turn() {
        use std::sync::Arc;
        use std::time::{Duration, Instant};

        use crate::tests::support::{Gate, GatePoint, StaleReadStorage};

        let owner = Ed25519Signer::from_bytes(&[63; 32]);
        let writer = Ed25519Signer::from_bytes(&[64; 32]);
        let local = Ed25519Signer::from_bytes(&[65; 32]);
        let topic = TopicId::hash(b"admission-waits-turn");
        let actor = actor_id_for(topic, owner.peer_id());
        let source = Oplog::new();
        let peers = [owner.peer_id(), writer.peer_id(), local.peer_id()];
        let genesis = source
            .create_topic_genesis(topic, actor, TopicGenesis::new("test.note", peers), &owner)
            .unwrap();
        let envelope = EventEnvelope {
            type_id: "test.note".into(),
            payload: vec![0].into(),
        };
        let first = source
            .create_event_op(topic, actor, envelope.clone(), &owner)
            .unwrap();
        let body = OpBody {
            topic_id: topic,
            author: writer.peer_id(),
            actor_id: actor_id_for(topic, writer.peer_id()),
            actor_seq: 1,
            actor_prev: None,
            deps: [genesis.id].into(),
            generation: genesis.signed.body.generation + 1,
            payload: TopicPayload::Event(envelope.clone()),
        };
        let second = Op::sign(body, &writer).unwrap();
        let storage = StaleReadStorage::new(MemoryStorage::new());
        let log = Oplog::with_storage(storage.clone());
        log.receive_op(genesis).unwrap();
        let gate = Arc::new(Gate::default());
        let release = gate.releaser();
        storage.arm_read(GatePoint::Admit(topic), Arc::clone(&gate));
        let paused = std::thread::spawn({
            let (log, first, skip) = (log.clone(), first.clone(), gate.skipper());
            move || {
                let _skip = skip;
                log.receive_op(first)
            }
        });
        gate.expect_arrival("the paused admission");
        let waiting = std::thread::spawn({
            let (log, second) = (log.clone(), second.clone());
            move || log.receive_op(second)
        });
        let wait_for = |count: usize, what: &str| {
            let deadline = Instant::now() + Duration::from_secs(60);
            while log.turns.waiting() < count {
                assert!(Instant::now() < deadline, "{what} never waited");
                std::thread::yield_now();
            }
        };
        wait_for(1, "the second admission");
        let writing = std::thread::spawn({
            let log = log.clone();
            move || {
                log.create_event_op(
                    topic,
                    actor_id_for(topic, local.peer_id()),
                    envelope,
                    &local,
                )
            }
        });
        wait_for(2, "the local write");
        drop(release);
        paused.join().unwrap().unwrap();
        waiting.join().unwrap().unwrap();
        let written = writing.join().unwrap().unwrap();
        for id in [first.id, second.id, written.id] {
            assert!(storage.get_op(&id).unwrap().is_some());
        }
    }

    /// A cold projection over a long control chain keeps only the state it
    /// was asked for, not one growing state per historical control.
    #[test]
    fn projection_drops_ancestors() {
        let owner = Ed25519Signer::from_bytes(&[61; 32]);
        let topic = TopicId::hash(b"projection-drops-ancestors");
        let actor = actor_id_for(topic, owner.peer_id());
        let log = Oplog::new();
        log.create_topic_genesis(topic, actor, TopicGenesis::new("test.note", []), &owner)
            .unwrap();
        let controls = (0..200_u32)
            .map(|index| {
                let peer = PeerId::hash(index.to_le_bytes());
                log.create_control_op(topic, actor, TopicControl::AddPeer { peer }, &owner)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let target = BTreeSet::from([controls[149].id]);
        let mut projections = BTreeMap::new();
        let state = log
            .project_membership(
                &topic,
                &target,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &mut projections,
            )
            .unwrap();
        assert_eq!(state.members.len(), 151);
        assert!(state.members.contains(&PeerId::hash(149_u32.to_le_bytes())));
        assert!(!state.members.contains(&PeerId::hash(150_u32.to_le_bytes())));
        assert_eq!(projections.keys().collect::<Vec<_>>(), [&controls[149].id]);

        // A dependency on every control, as a wide join, folds into one state too.
        let wide = controls.iter().map(|op| op.id).collect::<BTreeSet<_>>();
        let mut projections = BTreeMap::new();
        let state = log
            .project_membership(
                &topic,
                &wide,
                &BTreeMap::new(),
                &BTreeMap::new(),
                &mut projections,
            )
            .unwrap();
        assert_eq!(state.members.len(), 201);
        assert!(projections.is_empty());
    }
}
