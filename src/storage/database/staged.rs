// SPDX-License-Identifier: MIT OR Apache-2.0
//! Admissions in a transaction that somebody else commits. Their whole decision is read through
//! that transaction, so whatever changes it later makes its commit a conflict.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, PoisonError};

use commonstorage::{ByteView, Keyspace, Readable, Rows, Snapshot, WriteTransaction};

use crate::storage::OpMeta;
use crate::storage::database::store::DatabaseStorage;
use crate::storage::pressure::Transaction;
use crate::{Error, Op, OpId, PeerId, Result, TopicId};

pub(crate) use crate::storage::pressure::StagedRows;

/// What a read sees: the last commit, or the transaction in which an admission is staged.
pub(super) enum Reading {
    Latest(Snapshot),
    Within(Arc<Borrow>),
}

/// The transaction of a caller while a view reads through it. Nothing is written meanwhile.
pub(super) struct Borrow {
    tx: WriteTransaction,
    /// Topics that the view has found a state of.
    shown: Mutex<BTreeSet<TopicId>>,
}

impl Borrow {
    /// Whether `topic_id` has a state, asked with `read` at most once if it has.
    pub(super) fn shows(
        &self,
        topic_id: &TopicId,
        read: impl FnOnce() -> Result<bool>,
    ) -> Result<bool> {
        let known = || self.shown.lock().unwrap_or_else(PoisonError::into_inner);
        if known().contains(topic_id) {
            return Ok(true);
        }
        let shown = read()?;
        if shown {
            known().insert(*topic_id);
        }
        Ok(shown)
    }
}

/// Gives a borrowed transaction back to its owner, also if the work in between panics.
struct Borrowed<'a> {
    owner: &'a mut WriteTransaction,
    lent: Option<Arc<Borrow>>,
}

impl Drop for Borrowed<'_> {
    fn drop(&mut self) {
        // Until then the owner holds a stand-in whose commit fails.
        if let Some(lent) = self.lent.take().and_then(Arc::into_inner) {
            *self.owner = lent.tx;
        }
    }
}

impl DatabaseStorage {
    /// Runs `decide` on a view of this store as `tx` sees it, with the writes staged before.
    /// Every row the view reads counts as read by `tx`. The view takes no writes.
    pub(crate) fn decide_in<R>(
        &self,
        tx: &mut WriteTransaction,
        decide: impl FnOnce(&Self) -> Result<R>,
    ) -> Result<R> {
        self.main_store()?;
        let mut stand_in = self.db.transaction()?;
        spoil(&mut stand_in, &self.records);
        let lent = Arc::new(Borrow {
            tx: std::mem::replace(tx, stand_in),
            shown: Mutex::default(),
        });
        let borrowed = Borrowed {
            owner: tx,
            lent: Some(Arc::clone(&lent)),
        };
        let view = self.reading(Some(lent));
        let decided = decide(&view);
        drop(view);
        drop(borrowed);
        decided
    }

    /// Runs `write` on `tx`. On an error the commit of `tx` fails if it holds a part of the writes.
    pub(crate) fn stage_in<R>(
        &self,
        tx: &mut WriteTransaction,
        write: impl FnOnce(&Self, &mut Transaction) -> Result<R>,
    ) -> Result<(R, StagedRows)> {
        let reservation = self.reserve(false)?;
        let mut lent = Transaction::lent(tx, reservation, self.cache.clone())
            .with_statuses(self.statuses.clone());
        match write(self, &mut lent) {
            Ok(written) => Ok((written, lent.hand_back())),
            Err(error) => {
                lent.spoil(&self.records);
                Err(error)
            }
        }
    }

    /// Makes the commit of `tx` fail, after the owner's own part of a change did.
    pub(crate) fn spoil_commit(&self, tx: &mut WriteTransaction) {
        spoil(tx, &self.records);
    }

    /// Drops the buffered ops that wait for `rejected`, a genesis that lost.
    pub(crate) fn tx_drop_waiters(&self, tx: &mut Transaction, rejected: &OpId) -> Result<()> {
        Self::tx_purge_waiters(tx, &self.records, rejected).map(drop)
    }

    /// Buffers ops that wait for dependencies. An op behind a rejected one is left out, since it
    /// can never be admitted here.
    pub(crate) fn tx_buffer_ops(
        &self,
        tx: &mut Transaction,
        source_peer: PeerId,
        waiting: &[(Op, OpMeta)],
        genesis: Option<OpId>,
    ) -> Result<()> {
        for (op, meta) in waiting {
            match self.tx_put_bound(tx, source_peer, op, meta, genesis) {
                Err(Error::RejectedOp(rejected)) => {
                    tracing::debug!(op_id = %op.id, %rejected, "dropping op behind a rejected op");
                }
                buffered => buffered?,
            }
        }
        Ok(())
    }
}

/// An empty key breaks the contract of the database, which the commit reports as an error.
fn spoil(tx: &mut WriteTransaction, records: &Keyspace) {
    tx.insert(records, b"".as_slice(), b"".as_slice());
}

impl Readable for Reading {
    fn get<K: AsRef<[u8]>>(
        &self,
        space: impl AsRef<Keyspace>,
        key: K,
    ) -> commonstorage::Result<Option<ByteView>> {
        match self {
            Self::Latest(read) => read.get(space, key),
            Self::Within(lent) => lent.tx.get(space, key),
        }
    }
    fn get_many<K: AsRef<[u8]>>(
        &self,
        space: impl AsRef<Keyspace>,
        keys: &[K],
    ) -> commonstorage::Result<Vec<Option<ByteView>>> {
        match self {
            Self::Latest(read) => read.get_many(space, keys),
            Self::Within(lent) => lent.tx.get_many(space, keys),
        }
    }
    fn contains_key<K: AsRef<[u8]>>(
        &self,
        space: impl AsRef<Keyspace>,
        key: K,
    ) -> commonstorage::Result<bool> {
        match self {
            Self::Latest(read) => read.contains_key(space, key),
            Self::Within(lent) => lent.tx.contains_key(space, key),
        }
    }
    fn size_of<K: AsRef<[u8]>>(
        &self,
        space: impl AsRef<Keyspace>,
        key: K,
    ) -> commonstorage::Result<Option<u32>> {
        match self {
            Self::Latest(read) => read.size_of(space, key),
            Self::Within(lent) => lent.tx.size_of(space, key),
        }
    }
    fn range<K: AsRef<[u8]>, R: std::ops::RangeBounds<K>>(
        &self,
        space: impl AsRef<Keyspace>,
        range: R,
    ) -> Rows {
        match self {
            Self::Latest(read) => read.range(space, range),
            Self::Within(lent) => lent.tx.range(space, range),
        }
    }
}
