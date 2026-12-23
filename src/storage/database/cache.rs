// SPDX-License-Identifier: MIT OR Apache-2.0
//! Rows of busy topics in memory. A commit marks what it changes before it is applied, and a
//! reader keeps only what no commit touched since its snapshot, so a hit equals a fresh read.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use crate::storage::{OpHeader, TopicState};
use crate::{ActorClock, ActorId, OpId, TopicId};

/// Topics and bytes held at most. A topic above its own limit is read from the database again.
const MAX_TOPICS: usize = 4096;
const MAX_BYTES: usize = 64 * 1024 * 1024;
const MAX_TOPIC_BYTES: usize = 1024 * 1024;
/// Reads of a topic above its limit after which its size is looked at again.
const LARGE_READS: u16 = 1024;
/// Dropped changes remembered at most. Past them nothing is held any more, which is only slower.
const MAX_DROPPED: usize = 1024;

/// What admission and views read of a topic again and again, as one commit left it.
#[derive(Clone, Debug, Eq, PartialEq)]
pub(in crate::storage) struct TopicRows {
    /// The state with its current heads.
    pub(in crate::storage) state: TopicState,
    pub(in crate::storage) clock: ActorClock,
    pub(in crate::storage) tips: BTreeMap<ActorId, (u64, OpId)>,
    pub(in crate::storage) fingerprint: [u8; 32],
    pub(in crate::storage) epoch: u64,
    /// Highest generation of the topic.
    pub(in crate::storage) generation: u64,
    /// Position and observed clock of heads that were admitted or read since the rows were.
    pub(in crate::storage) seen: BTreeMap<OpId, (OpHeader, ActorClock)>,
}

impl TopicRows {
    /// Memory the rows take, with tree nodes at their lowest occupancy.
    fn bytes(&self) -> usize {
        let clocks = self.seen.values().map(|(_, clock)| clock.len());
        let entries = clocks.fold(self.clock.len(), usize::saturating_add);
        crate::oplog::state_bytes(&self.state)
            .saturating_add(self.tips.len().saturating_mul(160))
            .saturating_add(ActorClock::allocation_bound(entries))
    }
}

/// What a transaction writes of the rows held here.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub(in crate::storage) struct Touched {
    /// Topics whose rows change, and whether that includes their heads.
    pub(in crate::storage) rows: BTreeMap<TopicId, bool>,
    /// Topics whose buffered ops change what they wait for.
    pub(in crate::storage) waits: BTreeSet<TopicId>,
    /// The number of all buffered ops changes.
    pub(in crate::storage) pool: bool,
    /// The epoch, actor and sequence of an op appended to each topic.
    pub(in crate::storage) ends: BTreeMap<TopicId, (u64, ActorId, u64)>,
}

impl Touched {
    fn is_empty(&self) -> bool {
        self.rows.is_empty() && self.waits.is_empty() && !self.pool
    }

    /// Notes a write of `key` in the keyspace of the main store.
    pub(in crate::storage) fn note(&mut self, key: &[u8]) {
        let topic = |start: usize| {
            let bytes = key.get(start..start + TopicId::LEN);
            bytes.and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
        };
        match (key.get(..2), key.len()) {
            (Some([b'h', _]), 33) => {
                self.rows.extend(topic(1).map(|id| (id.into(), true)));
            }
            (Some(b"ts" | b"ac" | b"fp" | b"mg" | b"ep"), 34) | (Some(b"at"), 66) => {
                if let Some(id) = topic(2) {
                    self.rows.entry(id.into()).or_default();
                }
            }
            (Some(b"pt"), 66) => self.waits.extend(topic(2).map(TopicId::from)),
            (Some(b"pu"), 2) => self.pool = true,
            _ => {}
        }
    }
}

/// What a finished commit leaves of the rows it changed.
#[derive(Default)]
pub(in crate::storage) struct Kept {
    pub(in crate::storage) rows: BTreeMap<TopicId, Arc<TopicRows>>,
    pub(in crate::storage) pool: Option<u64>,
}

/// One held value. While a commit that changes it is open, nobody reads or keeps it.
struct Slot<T> {
    value: Option<T>,
    /// Commits that change it and have not ended.
    open: usize,
    /// The mark when a commit on it last began or ended.
    stamp: u64,
}

impl<T: Clone> Slot<T> {
    fn new(stamp: u64) -> Self {
        Self {
            value: None,
            open: 0,
            stamp,
        }
    }

    /// The value, if a snapshot that began after mark `stamp` shows the same.
    fn read(&self, stamp: u64) -> Option<T> {
        let current = self.open == 0 && self.stamp <= stamp;
        self.value.as_ref().filter(|_| current).cloned()
    }

    fn keep(&mut self, stamp: u64, value: T) {
        if self.open == 0 && self.stamp <= stamp {
            self.value = Some(value);
        }
    }

    fn begin(&mut self, mark: u64) {
        self.open += 1;
        self.stamp = mark;
        self.value = None;
    }

    fn close(&mut self, mark: Option<u64>) {
        self.open = self.open.saturating_sub(1);
        self.stamp = mark.unwrap_or(self.stamp);
    }

    /// Ends the commit that began at `begun` and keeps `value` if no other one came near it.
    fn end(&mut self, begun: u64, mark: u64, value: Option<T>) {
        self.open = self.open.saturating_sub(1);
        let alone = self.open == 0 && self.stamp == begun;
        self.stamp = mark;
        self.value = value.filter(|_| alone);
    }
}

struct Entry {
    rows: Slot<Arc<TopicRows>>,
    waits: Slot<Arc<BTreeSet<OpId>>>,
    bytes: usize,
    /// The use after which every other entry was used last.
    used: u64,
    /// Reads left before the rows, above the limit of one topic, are read as a whole again.
    large: u16,
}

/// A change that was staged and dropped without an outcome. Its transaction may still commit
/// until another commit writes heads it has read.
struct Dropped {
    mark: u64,
    touched: Touched,
}

struct State {
    /// Counts every begin and end of a commit.
    marks: u64,
    /// The highest stamp of an entry that was removed.
    removed: u64,
    uses: u64,
    bytes: usize,
    topics: BTreeMap<TopicId, Entry>,
    /// The topic of each head in `seen`, for reads that name only an op.
    heads: BTreeMap<OpId, TopicId>,
    pool: Slot<u64>,
    dropped: Vec<Dropped>,
    /// Too many dropped changes: nothing is held any more.
    closed: bool,
}

/// What the cache knows of a topic's rows.
pub(in crate::storage) enum Found {
    Rows(Arc<TopicRows>),
    /// Reading all rows does not pay, because they are too many to be held.
    Large,
    Missing,
}

/// The rows held for one store, shared by every facade of it.
pub(in crate::storage) struct TopicCache {
    /// Name of the keyspace the rows are of.
    name: String,
    state: Mutex<State>,
}

impl TopicCache {
    /// A cache of its own, which no commit marks.
    pub(in crate::storage) fn new(name: &str) -> Self {
        Self {
            name: name.into(),
            state: Mutex::new(State {
                marks: 0,
                removed: 0,
                uses: 0,
                bytes: 0,
                topics: BTreeMap::new(),
                heads: BTreeMap::new(),
                pool: Slot::new(0),
                dropped: Vec::new(),
                closed: false,
            }),
        }
    }

    /// The cache of keyspace `name` in the open database `id`. Two facades of one store must
    /// share it, since each one's commits change what the other holds.
    pub(in crate::storage) fn shared(id: u64, name: &str) -> Arc<Self> {
        type Registry = Mutex<BTreeMap<(u64, String), Weak<TopicCache>>>;
        static REGISTRY: Registry = Mutex::new(BTreeMap::new());
        let mut registry = REGISTRY.lock().unwrap_or_else(PoisonError::into_inner);
        registry.retain(|_, cache| cache.strong_count() > 0);
        let key = (id, name.to_owned());
        if let Some(cache) = registry.get(&key).and_then(Weak::upgrade) {
            return cache;
        }
        let cache = Arc::new(Self::new(name));
        registry.insert(key, Arc::downgrade(&cache));
        cache
    }

    pub(in crate::storage) fn name(&self) -> &str {
        &self.name
    }

    /// The current mark. A reader takes it before it opens its snapshot.
    pub(in crate::storage) fn mark(&self) -> u64 {
        self.lock().marks
    }

    /// The rows of `topic_id` as a snapshot opened after `stamp` shows them.
    pub(in crate::storage) fn rows(&self, topic_id: &TopicId, stamp: u64) -> Found {
        let mut state = self.lock();
        state.uses += 1;
        let uses = state.uses;
        let Some(entry) = state.topics.get_mut(topic_id) else {
            return Found::Missing;
        };
        entry.used = uses;
        match entry.rows.read(stamp) {
            Some(rows) => Found::Rows(rows),
            None if entry.large > 0 => {
                entry.large -= 1;
                Found::Large
            }
            None => Found::Missing,
        }
    }

    /// Position and observed clock of the head `id`, as [`Self::rows`] gives rows.
    pub(in crate::storage) fn head(&self, id: &OpId, stamp: u64) -> Option<(OpHeader, ActorClock)> {
        let state = self.lock();
        let entry = state.topics.get(state.heads.get(id)?)?;
        entry.rows.read(stamp)?.seen.get(id).cloned()
    }

    /// Dependencies the buffered ops of `topic_id` wait for, as [`Self::rows`] gives rows.
    pub(in crate::storage) fn waits(
        &self,
        topic_id: &TopicId,
        stamp: u64,
    ) -> Option<Arc<BTreeSet<OpId>>> {
        self.lock().topics.get(topic_id)?.waits.read(stamp)
    }

    /// The number of all buffered ops, as [`Self::rows`] gives rows.
    pub(in crate::storage) fn pool(&self, stamp: u64) -> Option<u64> {
        self.lock().pool.read(stamp)
    }

    /// Holds `rows`, read from a snapshot opened after `stamp`, unless a commit came near them.
    pub(in crate::storage) fn keep_rows(
        &self,
        topic_id: &TopicId,
        stamp: u64,
        rows: &Arc<TopicRows>,
    ) {
        let mut state = self.lock();
        let fits = rows.bytes() <= MAX_TOPIC_BYTES;
        state.change(topic_id, |entry| match fits {
            true => entry.rows.keep(stamp, Arc::clone(rows)),
            false => entry.large = LARGE_READS,
        });
    }

    pub(in crate::storage) fn keep_waits(
        &self,
        topic_id: &TopicId,
        stamp: u64,
        waits: &Arc<BTreeSet<OpId>>,
    ) {
        let mut state = self.lock();
        if waits.len().saturating_mul(80) <= MAX_TOPIC_BYTES {
            state.change(topic_id, |entry| entry.waits.keep(stamp, Arc::clone(waits)));
        }
    }

    pub(in crate::storage) fn keep_pool(&self, stamp: u64, ops: u64) {
        let mut state = self.lock();
        if !state.closed {
            state.pool.keep(stamp, ops);
        }
    }

    /// Ends dropped changes of `topic_id` that `rows`, read from a snapshot opened after `stamp`,
    /// decide. Within an epoch tips only grow, so a store that holds the position of their op
    /// holds the op or another one in its place, and a reset has voided them.
    pub(in crate::storage) fn recover(&self, topic_id: &TopicId, stamp: u64, rows: &TopicRows) {
        let mut state = self.lock();
        let decided = |dropped: &mut Dropped| {
            let Some((epoch, actor_id, seq)) = dropped.touched.ends.get(topic_id) else {
                return false;
            };
            let tip = rows.tips.get(actor_id).map_or(0, |(tip, _)| *tip);
            dropped.mark <= stamp && (rows.epoch > *epoch || rows.epoch == *epoch && tip >= *seq)
        };
        let decided = state.dropped.extract_if(.., decided).collect::<Vec<_>>();
        if decided.is_empty() {
            return;
        }
        // An older snapshot may have missed the commit.
        state.marks += 1;
        let mark = state.marks;
        for dropped in decided {
            state.close(&dropped.touched, Some(mark));
        }
    }

    /// Marks what a transaction is about to change. Until the marks end nobody reads or keeps it.
    pub(in crate::storage) fn begin(self: &Arc<Self>, touched: Touched) -> Marks {
        let mut begun = 0;
        if !touched.is_empty() {
            let mut state = self.lock();
            state.marks += 1;
            begun = state.marks;
            for topic_id in touched.rows.keys() {
                state.change(topic_id, |entry| entry.rows.begin(begun));
            }
            for topic_id in &touched.waits {
                state.change(topic_id, |entry| entry.waits.begin(begun));
            }
            if touched.pool {
                state.pool.begin(begun);
            }
        }
        Marks {
            cache: Arc::clone(self),
            begun,
            touched: Some(touched).filter(|touched| !touched.is_empty()),
        }
    }

    /// Forgets every row, so that the next reads find what changed outside Irokle.
    pub(in crate::storage) fn clear(&self) {
        let mut state = self.lock();
        state.marks += 1;
        let mark = state.marks;
        state.removed = mark;
        state.topics.retain(|_, entry| {
            for stamp in [&mut entry.rows.stamp, &mut entry.waits.stamp] {
                *stamp = mark;
            }
            (entry.rows.value, entry.waits.value) = (None, None);
            (entry.bytes, entry.large) = (0, 0);
            entry.is_open()
        });
        state.heads.clear();
        state.bytes = 0;
        (state.pool.value, state.pool.stamp) = (None, mark);
    }

    pub(in crate::storage) fn bytes(&self) -> usize {
        self.lock().bytes
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        // Every change of the state is complete before anything in it can panic.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Entry {
    fn is_open(&self) -> bool {
        self.rows.open > 0 || self.waits.open > 0
    }

    fn weigh(&self) -> usize {
        let rows = self.rows.value.as_ref().map_or(0, |rows| rows.bytes());
        let waits = self.waits.value.as_ref().map_or(0, |waits| waits.len());
        rows.saturating_add(waits.saturating_mul(80))
    }
}

impl State {
    /// Changes the entry of `topic_id` and keeps the head index and the limits right.
    fn change(&mut self, topic_id: &TopicId, change: impl FnOnce(&mut Entry)) {
        self.uses += 1;
        let (uses, removed) = (self.uses, self.removed);
        let entry = self.topics.entry(*topic_id).or_insert_with(|| Entry {
            rows: Slot::new(removed),
            waits: Slot::new(removed),
            bytes: 0,
            used: 0,
            large: 0,
        });
        entry.used = uses;
        for id in entry.rows.value.iter().flat_map(|rows| rows.seen.keys()) {
            self.heads.remove(id);
        }
        change(entry);
        if self.closed {
            (entry.rows.value, entry.waits.value) = (None, None);
        }
        for id in entry.rows.value.iter().flat_map(|rows| rows.seen.keys()) {
            self.heads.insert(*id, *topic_id);
        }
        let bytes = entry.weigh();
        self.bytes = self.bytes + bytes - std::mem::replace(&mut entry.bytes, bytes);
        if self.topics.len() > MAX_TOPICS || self.bytes > MAX_BYTES {
            self.shrink();
        }
    }

    /// Removes the eighth of the entries that was not used for the longest time.
    fn shrink(&mut self) {
        let idle = self.topics.iter().filter(|(_, entry)| !entry.is_open());
        let mut idle = idle
            .map(|(id, entry)| (entry.used, *id))
            .collect::<Vec<_>>();
        idle.sort_unstable();
        for (_, id) in idle.iter().take(idle.len().div_ceil(8)) {
            if let Some(entry) = self.topics.remove(id) {
                self.bytes -= entry.bytes;
                self.removed = (self.removed).max(entry.rows.stamp).max(entry.waits.stamp);
                for id in entry.rows.value.iter().flat_map(|rows| rows.seen.keys()) {
                    self.heads.remove(id);
                }
            }
        }
    }

    /// Ends dropped changes that `touched`, whose commit began at `begun`, made impossible: it
    /// wrote heads that they had read before.
    fn settle_dropped(&mut self, begun: u64, touched: &Touched) {
        let voided = |dropped: &mut Dropped| {
            let mut topics = dropped.touched.rows.keys();
            dropped.mark < begun && topics.any(|id| touched.rows.get(id) == Some(&true))
        };
        for dropped in self.dropped.extract_if(.., voided).collect::<Vec<_>>() {
            self.close(&dropped.touched, None);
        }
    }

    /// Takes back the marks of a dropped change, and refuses snapshots older than `mark`.
    fn close(&mut self, touched: &Touched, mark: Option<u64>) {
        for topic_id in touched.rows.keys() {
            self.change(topic_id, |entry| entry.rows.close(mark));
        }
        for topic_id in &touched.waits {
            self.change(topic_id, |entry| entry.waits.close(mark));
        }
        if touched.pool {
            self.pool.close(mark);
        }
    }
}

/// The marks of one transaction. Dropped without an outcome they stay, since nobody knows
/// whether the transaction still commits, until a later commit makes that impossible.
pub(in crate::storage) struct Marks {
    cache: Arc<TopicCache>,
    begun: u64,
    touched: Option<Touched>,
}

impl Marks {
    /// The transaction was committed, and `kept` are the rows it left.
    pub(in crate::storage) fn applied(mut self, mut kept: Kept) {
        let Some(touched) = self.touched.take() else {
            return;
        };
        let mut state = self.cache.lock();
        state.settle_dropped(self.begun, &touched);
        state.marks += 1;
        let (begun, mark) = (self.begun, state.marks);
        for topic_id in touched.rows.keys() {
            let rows = kept.rows.remove(topic_id);
            let fitting = rows.filter(|rows| rows.bytes() <= MAX_TOPIC_BYTES);
            state.change(topic_id, |entry| entry.rows.end(begun, mark, fitting));
        }
        for topic_id in &touched.waits {
            state.change(topic_id, |entry| entry.waits.end(begun, mark, None));
        }
        if touched.pool {
            let ops = kept.pool.filter(|_| !state.closed);
            state.pool.end(begun, mark, ops);
        }
    }

    /// The transaction certainly changed nothing and is gone.
    pub(in crate::storage) fn refused(mut self) {
        let Some(touched) = self.touched.take() else {
            return;
        };
        let mut state = self.cache.lock();
        state.marks += 1;
        let (begun, mark) = (self.begun, state.marks);
        for topic_id in touched.rows.keys() {
            state.change(topic_id, |entry| entry.rows.end(begun, mark, None));
        }
        for topic_id in &touched.waits {
            state.change(topic_id, |entry| entry.waits.end(begun, mark, None));
        }
        if touched.pool {
            state.pool.end(begun, mark, None);
        }
    }
}

impl Drop for Marks {
    fn drop(&mut self) {
        let Some(touched) = self.touched.take() else {
            return;
        };
        let mut state = self.cache.lock();
        state.marks += 1;
        let mark = state.marks;
        if state.dropped.len() >= MAX_DROPPED && !state.closed {
            tracing::warn!(
                "too many staged changes were dropped; topic rows are not held any more"
            );
            state.closed = true;
            state.pool.value = None;
        }
        if state.closed {
            // Its slots stay open, and nothing is held that could become wrong.
            return;
        }
        state.dropped.push(Dropped { mark, touched });
    }
}

#[cfg(test)]
#[path = "cache_tests.rs"]
mod tests;
