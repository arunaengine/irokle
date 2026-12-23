// SPDX-License-Identifier: MIT OR Apache-2.0
//! Admissions staged in a transaction of the caller: decided on what that transaction sees,
//! written into it, and published by the caller after its commit.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use commonstorage::WriteTransaction;

use crate::storage::{DatabaseStorage, StagedRows, Storage, TopicState};
use crate::{Error, Op, OpId, PeerId, Result, Signer, TopicEviction, TopicId};

use crate::oplog::pending::pending_meta_for;
use crate::oplog::turns::AdmissionTurn;
use crate::oplog::{
    BoundEvent, MembershipCache, Oplog, ReceiveEffects, integrity, is_structural_genesis,
};

type States = BTreeMap<OpId, Arc<TopicState>>;

/// The turns of the topics that a transaction of the caller changes.
pub(crate) struct StagedTopics(AdmissionTurn);

/// One admission in a transaction whose outcome only its owner learns.
pub(crate) struct StagedOps {
    /// The admitted ops, each after its dependencies.
    pub(crate) ops: Vec<Op>,
    /// Whether this node created them.
    pub(crate) creates: bool,
    pub(crate) eviction: Option<TopicEviction>,
    pub(crate) rows: StagedRows,
    listed: Vec<integrity::Listed>,
    /// Membership states the admission computed, with the cache epoch it did so in.
    projections: Option<(Arc<()>, States)>,
}

impl Oplog<DatabaseStorage> {
    /// Waits for the turns of `topics`. Taken before the transaction starts, they keep every
    /// other admission of this log from changing what the transaction sees of them.
    pub(crate) fn take_topics(&self, topics: BTreeSet<TopicId>) -> Result<StagedTopics> {
        self.turns.take_all(topics).map(StagedTopics)
    }

    /// Appends `events` in `tx` as [`Self::create_events`] does in a transaction of its own.
    pub(crate) fn stage_events(
        &self,
        tx: &mut WriteTransaction,
        topics: &StagedTopics,
        events: &[BoundEvent],
        signer: &impl Signer,
        effects: ReceiveEffects<'_>,
    ) -> Result<StagedOps> {
        let mut chains = BTreeMap::<TopicId, Vec<usize>>::new();
        for (index, event) in events.iter().enumerate() {
            topics.check(&event.topic_id)?;
            chains.entry(event.topic_id).or_default().push(index);
        }
        let mut signed = vec![None; events.len()];
        let (batches, read) = self.storage.decide_in(tx, |view| {
            let log = self.sharing_membership(view.clone());
            let chains = chains.iter().map(|(topic_id, chain)| {
                log.chain_events(
                    topic_id,
                    (events, chain),
                    signer,
                    &mut signed,
                    Some(effects),
                )
            });
            chains.collect::<Result<Vec<_>>>()
        })?;
        let ((), rows) = self.storage.stage_in(tx, read, |storage, tx| {
            (batches.iter()).try_for_each(|batch| storage.tx_admit_batch(tx, batch))
        })?;
        Ok(StagedOps {
            ops: signed.into_iter().flatten().collect(),
            creates: true,
            eviction: None,
            rows,
            listed: Vec::new(),
            projections: None,
        })
    }

    /// Admits `ops` that `source` sent for one stored topic in `tx`, with everything that
    /// [`Self::receive_preverified`] commits for them: a genesis that wins resets the topic, and
    /// ops with missing dependencies are buffered. Ops in `verified` had their signature checked.
    pub(crate) fn stage_received(
        &self,
        tx: &mut WriteTransaction,
        topics: &StagedTopics,
        (source, topic_id): (PeerId, TopicId),
        ops: Vec<Op>,
        verified: &BTreeSet<OpId>,
        effects: ReceiveEffects<'_>,
    ) -> Result<StagedOps> {
        topics.check(&topic_id)?;
        if ops.iter().any(|op| op.signed.body.topic_id != topic_id) {
            return Err(Error::TopicMismatch);
        }
        let mut checked = BTreeSet::new();
        for op in &ops {
            if !verified.contains(&op.id) {
                op.validate_frame()?;
                op.validate()?;
            }
            checked.insert(op.id);
        }
        let listed = self.integrity.listed(&ops)?;
        let ((built, reset, rejected), read) = self.storage.decide_in(tx, |view| {
            if view.topic_state(&topic_id)?.is_none() {
                return Err(Error::TopicNotFound);
            }
            let log = self.sharing_membership(view.clone());
            let (ops, reset, rejected) = match ops.iter().any(is_structural_genesis) {
                true => log.resolve_genesis_collision(ops, &checked)?,
                false => (ops, None, None),
            };
            let wins = reset.is_some();
            let built = log.build_batch(Some(source), ops, &checked, wins, Some(effects))?;
            Ok((built, reset, rejected))
        })?;
        let (batch, pending, projections) = match built {
            Some(built) => {
                let mut projections = built.projections;
                projections.retain(|id, _| built.projection_tips.contains(id));
                let kept = Some((built.projection_epoch, projections));
                (Some(built.batch), built.pending, kept)
            }
            None => (None, Vec::new(), None),
        };
        let waiting = pending
            .into_iter()
            .map(|(op, missing)| {
                let meta = pending_meta_for(&op, missing);
                (op, meta)
            })
            .collect::<Vec<_>>();
        let ((), rows) = self.storage.stage_in(tx, read, |storage, tx| {
            if let Some(losing) = &rejected {
                // A losing genesis is never admitted here, so its waiters can never be ready.
                storage.tx_drop_waiters(tx, losing)?;
            }
            match (&batch, &reset) {
                (Some(batch), Some(plan)) => {
                    let eviction = Some(&plan.eviction);
                    storage.tx_reset_admit(tx, &plan.expected_state, batch, eviction)?;
                }
                (Some(batch), None) if !batch.entries.is_empty() => {
                    storage.tx_admit_batch(tx, batch)?;
                }
                _ => {}
            }
            storage.tx_buffer_ops(tx, source, &waiting, None)
        })?;
        let entries = batch.into_iter().flat_map(|batch| batch.entries);
        Ok(StagedOps {
            ops: entries.map(|(op, _)| op).collect(),
            creates: false,
            eviction: reset.map(|plan| plan.eviction),
            rows,
            listed,
            projections,
        })
    }

    /// Publishes an admission whose transaction was committed.
    pub(crate) fn publish_staged(&self, staged: StagedOps) -> Vec<Op> {
        staged.rows.publish();
        if staged.eviction.is_some()
            && let Ok(mut cache) = self.membership_cache()
        {
            *cache = MembershipCache::default();
        }
        if let Some((epoch, projections)) = staged.projections {
            self.keep_projections(&epoch, projections);
        }
        self.fill_holes(staged.listed);
        staged.ops
    }

    /// Makes the commit of `tx` fail, after the caller could not add its own rows to it.
    pub(crate) fn spoil_staged(&self, tx: &mut WriteTransaction) {
        self.storage.spoil_commit(tx);
    }
}

impl StagedTopics {
    fn check(&self, topic_id: &TopicId) -> Result<()> {
        match self.0.covers(topic_id) {
            true => Ok(()),
            false => Err(Error::Storage(format!(
                "topic {topic_id} was not named when the change began"
            ))),
        }
    }
}
