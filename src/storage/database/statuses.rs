// SPDX-License-Identifier: MIT OR Apache-2.0
//! Peer statuses in memory. They only report how sync attempts ended, so they are stored with
//! the next commit or after a short time, and a crash loses the newest of them at most.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};
use std::time::{Duration, Instant};

use commonstorage::{Database, Keyspace, Readable};

use crate::storage::database::store::{DatabaseStorage, TOPIC_EPOCH_PREFIX, decode_status};
use crate::storage::pressure::Transaction;
use crate::storage::{SyncPeerStatus, SyncStatusUpdate, apply_status_update, new_peer_status};
use crate::{PeerId, Result, TopicId};

/// How long a changed status may wait for a commit of something else, and how long it waits at
/// least, so that one that changes all the time is not written with every commit.
const MAX_WAIT: Duration = Duration::from_secs(1);
const MIN_WAIT: Duration = Duration::from_millis(200);
/// Changed statuses that are stored at once, whatever else is committed.
const MAX_UNSAVED: usize = 1024;
/// Statuses held at most once they are stored.
const MAX_HELD: usize = 4096;
/// Changed statuses another commit takes along, and one of their own commits.
const CARRIED: usize = 64;
const SAVED: usize = 256;

pub(in crate::storage) type StatusKey = (TopicId, PeerId);
/// The status of one peer of a topic, or all of the topic.
pub(in crate::storage) type Removed = (TopicId, Option<PeerId>);

pub(in crate::storage) fn status_key((topic_id, peer_id): &StatusKey) -> Vec<u8> {
    [b"ss".as_slice(), topic_id.as_ref(), peer_id.as_ref()].concat()
}

/// The statuses of one store, shared by every facade of it. The last one that drops stores them.
pub(in crate::storage) struct StatusBook {
    db: Database,
    records: Keyspace,
    state: Mutex<Book>,
}

#[derive(Default)]
struct Book {
    held: BTreeMap<StatusKey, Held>,
    /// Counts all changes, so that no two have the same number.
    changes: u64,
    /// Statuses that wait for a commit, by the change each waits since, so the oldest is first.
    unsaved: BTreeMap<u64, StatusKey>,
    /// Counts committed removals. A status read before one may be of a removed row.
    removals: u64,
    /// Statuses that a running commit removes: of one peer, or all of a topic.
    removing: BTreeMap<Removed, usize>,
}

struct Held {
    status: SyncPeerStatus,
    /// The last change.
    change: u64,
    /// The change it waits to be stored since, and the time of that.
    waits: Option<(u64, Instant)>,
}

/// Statuses that one commit takes along, each with the change it has. Unless the commit stores
/// them, they wait for the next one.
pub(in crate::storage) struct CarriedStatuses {
    book: Arc<StatusBook>,
    changes: Vec<(StatusKey, u64)>,
}

impl CarriedStatuses {
    /// The commit was applied.
    pub(in crate::storage) fn stored(mut self) {
        let mut book = self.book.lock();
        for (key, change) in std::mem::take(&mut self.changes) {
            if let Some(held) = book.held.get_mut(&key)
                && held.waits.is_some_and(|(waits, _)| waits <= change)
            {
                // A change that came meanwhile waits since then.
                held.waits = (held.change > change).then(|| (held.change, Instant::now()));
                if let Some((waits, _)) = held.waits {
                    book.unsaved.insert(waits, key);
                }
            }
        }
        if book.held.len() > MAX_HELD {
            book.held.retain(|_, held| held.waits.is_some());
        }
    }
}

impl Drop for CarriedStatuses {
    fn drop(&mut self) {
        if self.changes.is_empty() {
            return;
        }
        let mut book = self.book.lock();
        for (key, change) in &self.changes {
            let held = book.held.get(key).and_then(|held| held.waits);
            if let Some((waits, _)) = held.filter(|(waits, _)| waits <= change) {
                book.unsaved.insert(waits, *key);
            }
        }
    }
}

impl StatusBook {
    pub(in crate::storage) fn shared(db: &Database, records: &Keyspace) -> Arc<Self> {
        type Registry = Mutex<BTreeMap<(u64, String), Weak<StatusBook>>>;
        static REGISTRY: Registry = Mutex::new(BTreeMap::new());
        let mut registry = REGISTRY.lock().unwrap_or_else(PoisonError::into_inner);
        registry.retain(|_, book| book.strong_count() > 0);
        let key = (db.id(), records.name().to_owned());
        if let Some(book) = registry.get(&key).and_then(Weak::upgrade) {
            return book;
        }
        let book = Arc::new(Self {
            db: db.clone(),
            records: records.clone(),
            state: Mutex::default(),
        });
        registry.insert(key, Arc::downgrade(&book));
        book
    }

    /// Folds `update` into the held status of `key`, or `None` if none is held.
    fn apply(&self, key: &StatusKey, update: &SyncStatusUpdate) -> Option<SyncPeerStatus> {
        let mut book = self.lock();
        let held = book.held.get_mut(key)?;
        let changed = apply_status_update(&mut held.status, update);
        let status = held.status.clone();
        if changed {
            book.changed(key);
        }
        Some(status)
    }

    /// Holds `stored`, read after `removals` was asked, and folds `update` into it. `None` if
    /// statuses were removed since, so that it has to be read again.
    fn load(
        &self,
        key: &StatusKey,
        removals: u64,
        stored: Option<SyncPeerStatus>,
        update: &SyncStatusUpdate,
    ) -> Option<SyncPeerStatus> {
        let mut book = self.lock();
        if book.removals != removals {
            return None;
        }
        let known = stored.is_some() || book.held.contains_key(key);
        let mut status = match book.held.get(key) {
            Some(held) => held.status.clone(),
            None => stored.unwrap_or_else(|| new_peer_status(key.1, key.0)),
        };
        // A rejected update leaves no record behind for a peer that had none.
        let changed = apply_status_update(&mut status, update);
        if known || changed {
            book.hold(key, status.clone());
        }
        if changed {
            book.changed(key);
        }
        Some(status)
    }

    fn replace(&self, status: SyncPeerStatus) {
        let key = (status.topic_id, status.peer_id);
        let mut book = self.lock();
        book.hold(&key, status);
        book.changed(&key);
    }

    fn removals(&self) -> u64 {
        self.lock().removals
    }

    /// Whether changes have waited long enough, or are too many, to wait for another commit.
    pub(in crate::storage) fn is_due(&self, now: Instant) -> bool {
        let book = self.lock();
        let oldest = book.unsaved.first_key_value();
        let oldest = oldest.and_then(|(_, key)| book.held.get(key)?.waits);
        book.unsaved.len() > MAX_UNSAVED
            || oldest.is_some_and(|(_, since)| now.saturating_duration_since(since) >= MAX_WAIT)
    }

    /// Takes up to `limit` statuses that changed until `until` and that neither a running commit
    /// nor `removed`, those of this one, removes. No other commit gets them, since two that wrote
    /// one would conflict.
    fn take_unsaved(
        self: &Arc<Self>,
        limit: usize,
        until: Instant,
        removed: &[Removed],
    ) -> (CarriedStatuses, Vec<SyncPeerStatus>) {
        let mut book = self.lock();
        let Book {
            held,
            unsaved,
            removing,
            ..
        } = &mut *book;
        let waited = |key: &StatusKey| {
            let waits = held.get(key).and_then(|held| held.waits);
            waits.is_some_and(|(_, since)| since <= until)
        };
        let ready = unsaved.iter().take_while(|(_, key)| waited(key));
        let staying = ready.filter(|(_, (topic_id, peer_id))| {
            let ways = [(*topic_id, None), (*topic_id, Some(*peer_id))];
            !(ways.iter()).any(|way| removing.contains_key(way) || removed.contains(way))
        });
        let taken = staying.take(limit).map(|(waits, key)| (*waits, *key));
        let taken = taken.collect::<Vec<_>>();
        let mut statuses = Vec::with_capacity(taken.len());
        let mut changes = Vec::with_capacity(taken.len());
        for (waits, key) in taken {
            unsaved.remove(&waits);
            if let Some(held) = held.get(&key) {
                changes.push((key, held.change));
                statuses.push(held.status.clone());
            }
        }
        let carried = CarriedStatuses {
            book: Arc::clone(self),
            changes,
        };
        (carried, statuses)
    }

    /// Lets every changed status have waited for `time` longer.
    #[cfg(test)]
    fn age(&self, time: Duration) {
        for held in self.lock().held.values_mut() {
            held.waits = (held.waits).map(|(waits, since)| (waits, since - time));
        }
    }

    /// Changed statuses that no commit has taken.
    #[cfg(test)]
    pub(in crate::storage) fn waiting(&self) -> usize {
        self.lock().unsaved.len()
    }

    /// A commit is about to remove statuses, of one peer or all of a topic.
    pub(in crate::storage) fn begin_removal(&self, removed: &[Removed]) {
        let mut book = self.lock();
        for key in removed {
            *book.removing.entry(*key).or_default() += 1;
        }
    }

    /// That commit ended, and `applied` tells whether it happened.
    pub(in crate::storage) fn end_removal(&self, removed: &[Removed], applied: bool) {
        let mut book = self.lock();
        for key in removed {
            if let Some(count) = book.removing.get_mut(key) {
                *count -= 1;
                if *count == 0 {
                    book.removing.remove(key);
                }
            }
            if !applied {
                continue;
            }
            let gone = |held: &StatusKey| held.0 == key.0 && key.1.is_none_or(|id| id == held.1);
            book.held.retain(|key, _| !gone(key));
            book.unsaved.retain(|_, key| !gone(key));
        }
        if applied {
            book.removals += 1;
        }
    }

    fn lock(&self) -> MutexGuard<'_, Book> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl Book {
    fn hold(&mut self, key: &StatusKey, status: SyncPeerStatus) {
        let new = || Held {
            status: SyncPeerStatus::default(),
            change: 0,
            waits: None,
        };
        self.held.entry(*key).or_insert_with(new).status = status;
    }

    /// Notes that the held status of `key` differs from the stored one.
    fn changed(&mut self, key: &StatusKey) {
        if let Some(held) = self.held.get_mut(key) {
            self.changes += 1;
            held.change = self.changes;
            if held.waits.is_none() {
                held.waits = Some((self.changes, Instant::now()));
                self.unsaved.insert(self.changes, *key);
            }
        }
    }
}

impl Drop for StatusBook {
    fn drop(&mut self) {
        let book = self.state.get_mut().unwrap_or_else(PoisonError::into_inner);
        let unsaved = book.held.values().filter(|held| held.waits.is_some());
        let unsaved = unsaved.map(|held| &held.status).collect::<Vec<_>>();
        if unsaved.is_empty() || self.db.is_refused() {
            return;
        }
        let stored = (|| -> Result<()> {
            let mut batch = self.db.batch();
            for status in unsaved {
                let key = status_key(&(status.topic_id, status.peer_id));
                batch.insert(&self.records, key, postcard::to_allocvec(status)?);
            }
            Ok(batch.commit()?)
        })();
        if let Err(error) = stored {
            tracing::warn!(%error, "the newest peer statuses were not stored");
        }
    }
}

