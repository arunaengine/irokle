// SPDX-License-Identifier: MIT OR Apache-2.0
//! Created and received events in a transaction of the caller, together with the caller's rows.

use std::collections::BTreeSet;

use commonstorage::{Durability, WriteTransaction};

use crate::oplog::{BoundEvent, StagedOps, StagedTopics};
use crate::storage::{DatabaseStorage, OpMeta, TopicState};
use crate::sync::{SyncAck, SyncData};
use crate::{Error, Op, OpId, PeerId, Result, TopicEviction, TopicId};

use crate::node::Irokle;

/// Irokle's part of one transaction that the caller commits, see [`Irokle::begin_change`].
///
/// Dropped without [`Self::publish`], it publishes nothing.
#[must_use = "the change is published only after the commit of its transaction"]
pub struct StagedChange {
    node: Irokle<DatabaseStorage>,
    staged: Vec<StagedOps>,
    received: Vec<ReceivedData>,
    /// Given back last, once every row of the change is published.
    topics: StagedTopics,
}

/// What one [`StagedChange::receive_data`] admitted.
#[derive(Clone, Debug)]
pub struct ReceivedData {
    pub source: PeerId,
    pub topic_id: TopicId,
    /// Ops of the data that this change admitted.
    pub accepted: BTreeSet<OpId>,
    /// Payloads that a winning genesis discarded, which the same commit journals.
    pub eviction: Option<TopicEviction>,
}

/// A committed and published change. Its peers learn of it from [`Self::follow_up`].
#[must_use = "peers and buffered ops wait for `follow_up`"]
pub struct PublishedChange {
    node: Irokle<DatabaseStorage>,
    /// The created ops, in the order of their events.
    pub created: Vec<Op>,
    pub received: Vec<ReceivedData>,
}

impl Irokle<DatabaseStorage> {
    /// Begins a change of `topics` in a transaction the caller opens after it, and holds their
    /// turns until it is published or dropped. Then stage, commit and publish; after an error or
    /// a refused commit drop the change and the transaction, and begin again.
    pub fn begin_change(&self, topics: impl IntoIterator<Item = TopicId>) -> Result<StagedChange> {
        Ok(StagedChange {
            node: self.clone(),
            staged: Vec::new(),
            received: Vec::new(),
            topics: self.oplog.take_topics(topics.into_iter().collect())?,
        })
    }
}

impl StagedChange {
    /// Appends `events`, signed by this node, as [`Irokle::create_events`] does, and with the
    /// node's default write concern also what their topics' peers are owed. Nobody sees them
    /// before the commit of `tx`.
    pub fn create_events(
        &mut self,
        tx: &mut WriteTransaction,
        events: &[BoundEvent],
    ) -> Result<Vec<Op>> {
        let node = &self.node;
        node.check_actors(events)?;
        node.validate_concern(&node.config.default_write_concern)?;
        let owed = |source: Option<PeerId>, entries: &[(Op, OpMeta)], state: &TopicState| match node
            .config
            .default_write_concern
        {
            crate::WriteConcern::Local => Ok(Default::default()),
            crate::WriteConcern::AsyncReplication => node.forward_effects(source, entries, state),
        };
        let signer = &node.config.signer;
        let staged = (node.oplog).stage_events(tx, &self.topics, events, signer, &owed)?;
        let ops = staged.ops.clone();
        self.staged.push(staged);
        Ok(ops)
    }

    /// Admits `data` of a topic this node holds and lets `admitted` add rows of the caller for the
    /// admitted ops, each after its dependencies. Other receives never call it, so a caller also
    /// looks for ops it has not applied. [`Error::TopicNotFound`]: use `receive_sync_outcome`.
    pub fn receive_data(
        &mut self,
        tx: &mut WriteTransaction,
        source: PeerId,
        data: SyncData,
        admitted: impl FnOnce(&mut WriteTransaction, &[Op]) -> Result<()>,
    ) -> Result<()> {
        let topic_id = data.topic_id;
        let forward = |source: Option<PeerId>, entries: &[(Op, OpMeta)], state: &TopicState| {
            self.node.forward_effects(source, entries, state)
        };
        let sent = data.ops.iter().map(|op| op.id).collect::<BTreeSet<_>>();
        let staged = self.node.oplog.stage_received(
            tx,
            &self.topics,
            (source, topic_id),
            data.ops,
            &BTreeSet::new(),
            &forward,
        )?;
        let mut earlier = self.staged.iter().flat_map(|staged| &staged.ops);
        if staged.eviction.is_some() && earlier.any(|op| op.signed.body.topic_id == topic_id) {
            // The change would name ops that the reset takes back.
            self.staged.push(staged);
            self.spoil(tx);
            return Err(Error::Storage(format!(
                "receive the reset of topic {topic_id} in a change of its own"
            )));
        }
        if !staged.ops.is_empty()
            && let Err(error) = admitted(tx, &staged.ops)
        {
            self.staged.push(staged);
            self.spoil(tx);
            return Err(error);
        }
        let accepted = staged.ops.iter().map(|op| op.id);
        self.received.push(ReceivedData {
            source,
            topic_id,
            accepted: accepted.filter(|id| sent.contains(id)).collect(),
            eviction: staged.eviction.clone(),
        });
        self.staged.push(staged);
        Ok(())
    }

    /// Makes the commit of `tx` fail, which proves that nothing of this change is stored.
    fn spoil(&mut self, tx: &mut WriteTransaction) {
        self.node.oplog.spoil_staged(tx);
        for staged in self.staged.drain(..) {
            staged.rows.refuse();
        }
    }

    /// Charges `bytes` of rows that the caller adds to the same transaction to the disk budget of
    /// this store, until the change is published or dropped.
    pub fn charge_rows(&mut self, bytes: u64) -> Result<()> {
        match self.staged.last_mut() {
            Some(staged) => staged.rows.charge(bytes),
            None => Err(Error::Storage("no rows were staged before".into())),
        }
    }

    /// How durable the commit has to be at least. Buffered ops and evidence are learned again and
    /// ask for nothing, admitted ops for what the store was opened with.
    pub fn durability(&self) -> Durability {
        match self.staged.iter().any(|staged| !staged.ops.is_empty()) {
            true => self.node.storage().admission_durability(),
            false => Durability::Buffer,
        }
    }

    /// Ends the change after the commit of its transaction failed with `error`. If that proves
    /// that nothing was changed, this store may hold the rows of its topics again at once. A
    /// dropped change waits for the next append of the topic or for its op to appear.
    pub fn refuse(self, error: &commonstorage::Error) {
        if error.is_unapplied() {
            self.staged
                .into_iter()
                .for_each(|staged| staged.rows.refuse());
        }
    }

    /// Publishes the change after its transaction was committed: the rows this store holds in
    /// memory and the turns of its topics. It reads and writes no database and cannot fail, so
    /// whoever commits calls it in commit order, before anyone is answered.
    pub fn publish(self) -> PublishedChange {
        let mut created = Vec::new();
        for staged in self.staged {
            let creates = staged.creates;
            let ops = self.node.oplog.publish_staged(staged);
            if creates {
                created.extend(ops);
            }
        }
        drop(self.topics);
        PublishedChange {
            node: self.node,
            created,
            received: self.received,
        }
    }
}

impl PublishedChange {
    /// Admits buffered ops that waited for this change and wakes the peers that are owed any of it
    /// or may hold what it waits for, from any thread. Without it they wait for the next change of
    /// the topic or the sweep.
    pub fn follow_up(&self) {
        let node = &self.node;
        let forward = |source: Option<PeerId>, entries: &[(Op, OpMeta)], state: &TopicState| {
            node.forward_effects(source, entries, state)
        };
        let (none, checked) = (Vec::new(), BTreeSet::new());
        if let Err(error) = (node.oplog).receive_preverified(None, none, &checked, Some(&forward)) {
            tracing::debug!(%error, "buffered ops wait for a later pass");
        }
        let created = self.created.iter().map(|op| op.signed.body.topic_id);
        // Data that was only buffered waits for an op that another peer may hold.
        let buffered = self.received.iter().filter(|data| data.accepted.is_empty());
        let topics = created.chain(buffered.map(|data| data.topic_id));
        for topic_id in topics.collect::<BTreeSet<_>>() {
            node.recheck_topic(topic_id, "staged replication wake failed");
        }
        for data in self
            .received
            .iter()
            .filter(|data| !data.accepted.is_empty())
        {
            node.wake_forwards(data.source, data.topic_id);
            node.note_forwarded(data.source, data.topic_id);
        }
    }

    /// The signed ack that the source of `received` is owed. It speaks for what is committed now.
    pub fn sign_ack(&self, received: &ReceivedData) -> Result<SyncAck> {
        let node = &self.node;
        let mut ack = node.sync.ack_received(received.topic_id, node.peer_id())?;
        ack.accepted = received.accepted.clone();
        ack.sign(&node.config.signer)?;
        Ok(ack)
    }
}
