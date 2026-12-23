// SPDX-License-Identifier: MIT OR Apache-2.0
//! Admission of a whole stream's data in few transactions, before its messages are handled.

#[cfg(feature = "iroh")]
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use crate::{Error, Op, OpId, Result};
#[cfg(feature = "iroh")]
use crate::{
    PeerId, Storage, TopicId,
    node::Irokle,
    oplog::is_structural_genesis,
    storage::{OpMeta, TopicState, pending_op_bytes},
    sync::SyncData,
};

/// Topics and serialized op bytes one shared transaction may hold.
#[cfg(feature = "iroh")]
const ROUND_TOPICS: usize = 256;
#[cfg(feature = "iroh")]
const ROUND_BYTES: usize = 8 * 1024 * 1024;

/// What was done for a stream's data before its messages are handled.
#[derive(Default)]
pub(crate) struct Ahead {
    /// Ids whose signature was checked.
    verified: BTreeSet<OpId>,
    /// Ids admitted, which the acks of the stream still name as accepted.
    pub(super) admitted: BTreeSet<OpId>,
}

impl Ahead {
    /// Validates `op`, without its signature if that was checked ahead. Its id is always
    /// checked: only a true id proves that this is the op whose signature was checked.
    pub(super) fn validate(&self, op: &Op) -> Result<()> {
        if !self.verified.contains(&op.id) {
            return op.validate();
        }
        if op.id != Op::derive_id(&op.signed)? {
            return Err(Error::InvalidOpId);
        }
        Ok(())
    }

    /// Checks `ops` with their signatures and returns their serialized size.
    #[cfg(feature = "iroh")]
    fn check_ops(&mut self, ops: &[&Op]) -> Result<usize> {
        let mut bytes = 0;
        for op in ops {
            self.validate(op)?;
            self.verified.insert(op.id);
            bytes += pending_op_bytes(op)?;
        }
        Ok(bytes)
    }
}

#[cfg(feature = "iroh")]
impl<S: Storage> Irokle<S> {
    /// Admits the `data` that `source` sent for stored topics which `qualifies` accepts, many
    /// topics per transaction. The caller still receives every message: it finds these ops
    /// complete, and it alone decides and reports what was left out here.
    pub(crate) fn admit_ahead(
        &self,
        source: PeerId,
        data: &[&SyncData],
        qualifies: impl Fn(&TopicState) -> bool,
    ) -> Ahead {
        let mut ahead = Ahead::default();
        // A receiver of the application admits every message itself.
        if self.receiver.is_some() || !self.storage().shares_syncs() {
            return ahead;
        }
        let mut topics = BTreeMap::<TopicId, Vec<&Op>>::new();
        for data in data {
            topics.entry(data.topic_id).or_default().extend(&data.ops);
        }
        let mut stored = Vec::new();
        for (topic_id, ops) in topics {
            // A genesis may start or replace a topic, which only the topic's own receive does.
            let ordinary = !ops.is_empty()
                && ops
                    .iter()
                    .all(|op| op.signed.body.topic_id == topic_id && !is_structural_genesis(op));
            if ordinary
                && let Ok(Some(state)) = self.storage().topic_state(&topic_id)
                && qualifies(&state)
            {
                stored.push((topic_id, state.genesis, ops));
            }
        }
        if stored.len() < 2 {
            return ahead;
        }
        let mut round = BTreeMap::new();
        let mut round_bytes = 0;
        for (topic_id, genesis, ops) in stored {
            let Ok(bytes) = ahead.check_ops(&ops) else {
                continue;
            };
            if round.len() == ROUND_TOPICS || round_bytes + bytes > ROUND_BYTES {
                self.admit_round(source, std::mem::take(&mut round), &mut ahead);
                round_bytes = 0;
            }
            round_bytes += bytes;
            round.insert(topic_id, (genesis, ops.into_iter().cloned().collect()));
        }
        self.admit_round(source, round, &mut ahead);
        ahead
    }

    /// Admits one round of topics together and starts the forwarding work it committed.
    fn admit_round(
        &self,
        source: PeerId,
        round: BTreeMap<TopicId, (OpId, Vec<Op>)>,
        ahead: &mut Ahead,
    ) {
        let forward = |source: Option<PeerId>, entries: &[(Op, OpMeta)], state: &TopicState| {
            self.forward_effects(source, entries, state)
        };
        let admitted = match self
            .oplog
            .receive_together(source, round, &ahead.verified, &forward)
        {
            Ok(admitted) => admitted,
            Err(error) => {
                tracing::debug!(%error, "left a round of topics to their own admissions");
                return;
            }
        };
        for topic_id in admitted.keys() {
            self.recheck_topic(*topic_id, "forwarded replication wake failed");
        }
        for topic_id in admitted.keys() {
            self.note_forwarded(source, *topic_id);
        }
        ahead.admitted.extend(admitted.into_values().flatten());
    }
}
