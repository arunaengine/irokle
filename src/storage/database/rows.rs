// SPDX-License-Identifier: MIT OR Apache-2.0
//! Reads of topic rows, buffered waits and the pool size, from memory where it holds them.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use commonstorage::{Keyspace, Readable};

use crate::storage::database::cache::{Found, TopicRows};
use crate::storage::database::staged::Reading;
use crate::storage::database::store::{DatabaseStorage, TOPIC_EPOCH_PREFIX};
use crate::storage::pressure::Transaction;
use crate::storage::{TopicState, TopicView, topic_fingerprint_for};
use crate::{ActorId, Error, OpId, PeerId, Result, TopicId};

impl DatabaseStorage {
    /// The same store reading every row from the database, to compare with what is held.
    #[cfg(test)]
    pub(crate) fn unheld(&self) -> Self {
        self.reading(None, None)
    }

    /// Whether the rows of `topic_id` are held now.
    #[cfg(test)]
    pub(crate) fn holds_topic(&self, topic_id: &TopicId) -> bool {
        let cache = self.cache.as_ref().unwrap();
        matches!(cache.rows(topic_id, cache.mark()), Found::Rows(_))
    }

    /// A read snapshot and the cache mark taken before it. Rows held since that mark are the
    /// ones this snapshot shows.
    pub(super) fn stamped(&self) -> Result<(u64, Reading)> {
        let stamp = self.cache.as_ref().map_or(0, |cache| cache.mark());
        Ok((stamp, self.snapshot()?))
    }

    /// The rows of `topic_id` that `read`, opened after `stamp`, shows. `None` without a state,
    /// for a topic too large to hold and in a namespace: the caller reads single rows then.
    pub(super) fn rows_at(
        &self,
        (stamp, read): (u64, &impl Readable),
        topic_id: &TopicId,
    ) -> Result<Option<Arc<TopicRows>>> {
        let Some(cache) = &self.cache else {
            return Ok(None);
        };
        match cache.rows(topic_id, stamp) {
            Found::Rows(rows) => return Ok(Some(rows)),
            Found::Large => return Ok(None),
            Found::Missing => {}
        }
        let Some(rows) = Self::read_rows(read, &self.records, topic_id)?.map(Arc::new) else {
            return Ok(None);
        };
        cache.recover(topic_id, stamp, &rows);
        cache.keep_rows(topic_id, stamp, &rows);
        Ok(Some(rows))
    }

    /// [`Self::rows_at`] of the latest commit, without a snapshot if the rows are held.
    pub(super) fn current_rows(&self, topic_id: &TopicId) -> Result<Option<Arc<TopicRows>>> {
        let Some(cache) = &self.cache else {
            return Ok(None);
        };
        match cache.rows(topic_id, cache.mark()) {
            Found::Rows(rows) => Ok(Some(rows)),
            Found::Large => Ok(None),
            Found::Missing => {
                let (stamp, read) = self.stamped()?;
                self.rows_at((stamp, &read), topic_id)
            }
        }
    }

    /// The rows of `topic_id` that `tx` sees. It reads the heads in `tx`, which every commit that
    /// changes these rows writes, so a commit after its snapshot makes its own a conflict.
    pub(super) fn tx_rows(
        &self,
        tx: &Transaction,
        topic_id: &TopicId,
    ) -> Result<Option<Arc<TopicRows>>> {
        let (own, written) = tx.own_rows(topic_id);
        if own.is_some() || written {
            return Ok(own);
        }
        let Some(cache) = tx.known_rows() else {
            return Ok(None);
        };
        let Found::Rows(rows) = cache.rows(topic_id, cache.mark()) else {
            return Ok(None);
        };
        let heads: Option<BTreeSet<OpId>> =
            Self::tx_get(tx, &self.records, Self::key_id(b"h", topic_id))?;
        Ok(heads
            .is_some_and(|heads| heads == rows.state.heads)
            .then_some(rows))
    }

    fn read_rows(
        read: &impl Readable,
        records: &Keyspace,
        topic_id: &TopicId,
    ) -> Result<Option<TopicRows>> {
        let key = |prefix: &[u8]| Self::key_id(prefix, topic_id);
        let Some(mut state) = Self::tx_get::<TopicState>(read, records, key(b"ts"))? else {
            return Ok(None);
        };
        state.heads = Self::tx_get(read, records, key(b"h"))?.unwrap_or_default();
        let clock = Self::tx_get(read, records, key(b"ac"))?.unwrap_or_default();
        let mut tips = BTreeMap::new();
        for item in Readable::prefix(read, records, key(b"at")) {
            let (key, value) = item.into_inner()?;
            let actor = key
                .get(2 + TopicId::LEN..)
                .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
                .ok_or_else(|| Error::Storage("corrupt actor tip key".into()))?;
            tips.insert(
                ActorId::from_bytes(actor),
                postcard::from_bytes(value.as_ref())?,
            );
        }
        let fingerprint = match Self::tx_get(read, records, key(b"fp"))? {
            Some(fingerprint) => fingerprint,
            None => topic_fingerprint_for(&state.heads, &clock)?,
        };
        Ok(Some(TopicRows {
            clock,
            tips,
            fingerprint,
            epoch: Self::tx_get(read, records, key(TOPIC_EPOCH_PREFIX))?.unwrap_or_default(),
            generation: Self::tx_get(read, records, key(b"mg"))?.unwrap_or_default(),
            seen: BTreeMap::new(),
            state,
        }))
    }

    /// The topic as one read sees it, see [`crate::storage::Storage::topic_view`].
    pub(super) fn view_at(
        &self,
        (stamp, read): (u64, &impl Readable),
        topic_id: &TopicId,
        peer_id: Option<&PeerId>,
    ) -> Result<Option<TopicView>> {
        let rows = match self.rows_at((stamp, read), topic_id)? {
            Some(rows) => rows,
            None => match Self::read_rows(read, &self.records, topic_id)? {
                Some(rows) => Arc::new(rows),
                None => return Ok(None),
            },
        };
        let (ack, owed) = match peer_id {
            Some(peer_id) => (
                Self::tx_get(read, &self.records, Self::ack_key(topic_id, peer_id))?,
                Self::owes_work(read, &self.records, topic_id, peer_id)?,
            ),
            None => (None, false),
        };
        let pending_missing = self.waits_at((stamp, read), topic_id)?;
        let view = view_of(rows, pending_missing);
        Ok(Some(TopicView { ack, owed, ..view }))
    }

    /// [`Self::view_at`] of the latest commit without a peer's evidence, if all of it is held.
    pub(super) fn held_view(&self, topic_id: &TopicId) -> Option<TopicView> {
        let cache = self.cache.as_ref()?;
        // Both parts are unchanged since this mark, so they are of one commit.
        let stamp = cache.mark();
        let Found::Rows(rows) = cache.rows(topic_id, stamp) else {
            return None;
        };
        let waits = match cache.pool(stamp) {
            Some(0) => Arc::default(),
            _ => cache.waits(topic_id, stamp)?,
        };
        Some(view_of(rows, waits))
    }

    /// Dependencies that buffered ops of `topic_id` wait for, as `read` shows them.
    pub(super) fn waits_at(
        &self,
        (stamp, read): (u64, &impl Readable),
        topic_id: &TopicId,
    ) -> Result<Arc<BTreeSet<OpId>>> {
        let Some(cache) = &self.cache else {
            return Self::read_pending_missing(read, &self.records, topic_id).map(Arc::new);
        };
        if self.pool_at((stamp, read))? == 0 {
            return Ok(Arc::default());
        }
        if let Some(waits) = cache.waits(topic_id, stamp) {
            return Ok(waits);
        }
        let waits = Arc::new(Self::read_pending_missing(read, &self.records, topic_id)?);
        cache.keep_waits(topic_id, stamp, &waits);
        Ok(waits)
    }

    /// The number of all buffered ops, as `read` shows it.
    pub(super) fn pool_at(&self, (stamp, read): (u64, &impl Readable)) -> Result<u64> {
        if let Some(ops) = self.cache.as_ref().and_then(|cache| cache.pool(stamp)) {
            return Ok(ops);
        }
        let ops = Self::tx_pending_ops(read, &self.records)?;
        if let Some(cache) = &self.cache {
            cache.keep_pool(stamp, ops);
        }
        Ok(ops)
    }

    /// Whether `tx` sees no buffered op at all. It reads the pool size only where it is probably
    /// zero, since that row changes with every buffered op and would void the commit.
    pub(super) fn tx_pool_empty(&self, tx: &Transaction) -> Result<bool> {
        let Some(cache) = &self.cache else {
            return Ok(false);
        };
        if cache.pool(cache.mark()).is_some_and(|ops| ops > 0) {
            return Ok(false);
        }
        Ok(Self::tx_pending_ops(tx, &self.records)? == 0)
    }
}

/// A view of `rows` without a peer's evidence.
fn view_of(rows: Arc<TopicRows>, waits: Arc<BTreeSet<OpId>>) -> TopicView {
    let rows = Arc::unwrap_or_clone(rows);
    TopicView {
        state: rows.state,
        clock: rows.clock,
        tips: rows.tips,
        fingerprint: rows.fingerprint,
        epoch: rows.epoch,
        pending_missing: Arc::unwrap_or_clone(waits),
        ack: None,
        owed: false,
    }
}
