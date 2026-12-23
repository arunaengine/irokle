//! Shared reservations before the database allocates transaction buffers or writes records.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock, Weak};

use commonstorage::{ByteView, Database, ErrorKind, Keyspace, Readable, Rows, WriteTransaction};

use crate::storage::database::cache::{Kept, Marks, TopicCache, TopicRows, Touched};
use crate::storage::database::statuses::{CarriedStatuses, Removed, StatusBook};
use crate::{ActorId, Error, PeerId, Result, TopicId};

type Probe = dyn Fn(&Path) -> std::io::Result<u64> + Send + Sync;
type Measure = dyn Fn() -> Result<u64> + Send + Sync;

/// The records a storage reservation covers. Recovery has a separate allowance.
#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub enum StorageDomain {
    Operations,
    Metadata,
    ClockNodes,
    Activation,
    Recovery,
    /// Rows that a caller writes in the same transaction.
    Caller,
}

/// Admission of transaction buffers and filesystem growth, shared by database facades.
#[derive(Clone)]
pub struct StoragePressure {
    pub minimum_free_bytes: u64,
    pub recovery_free_bytes: u64,
    pub buffer_bytes: u64,
    pub recovery_buffer_bytes: u64,
    probe: Arc<Probe>,
    upkeep: Option<Arc<Measure>>,
}

impl Default for StoragePressure {
    fn default() -> Self {
        Self {
            minimum_free_bytes: 64 * 1024 * 1024,
            recovery_free_bytes: 1024 * 1024,
            buffer_bytes: 512 * 1024 * 1024,
            recovery_buffer_bytes: 128 * 1024 * 1024,
            // A database in memory has no path and fills no filesystem.
            probe: Arc::new(|path| match path.as_os_str().is_empty() {
                true => Ok(u64::MAX),
                false => fs4::available_space(path),
            }),
            upkeep: None,
        }
    }
}

impl StoragePressure {
    /// The caller supplies current available space for its filesystem allocation. The path is
    /// the database folder, empty for a database in memory.
    pub fn with_probe(
        mut self,
        probe: impl Fn(&Path) -> std::io::Result<u64> + Send + Sync + 'static,
    ) -> Self {
        self.probe = Arc::new(probe);
        self
    }

    /// The caller supplies how much free space the upkeep of its database may need at once, which
    /// ordinary writes leave free. Otherwise that is the size of a database that only this store
    /// uses, or of the store's own rows in one that it shares.
    pub fn with_upkeep(mut self, upkeep: impl Fn() -> Result<u64> + Send + Sync + 'static) -> Self {
        self.upkeep = Some(Arc::new(upkeep));
        self
    }
}

/// Reservations are upper bounds, separate from backend disk and cache measurements.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct StorageUsage {
    pub reserved: BTreeMap<StorageDomain, u64>,
    pub peak_reserved: BTreeMap<StorageDomain, u64>,
    pub committed_bytes: BTreeMap<StorageDomain, u64>,
    pub filesystem_available: u64,
    pub database_bytes: u64,
    pub journal_bytes: u64,
    pub write_buffer_bytes: u64,
    pub clock_cache_bytes: u64,
    pub requires_reopen: bool,
}

struct State {
    policy: StoragePressure,
    usage: StorageUsage,
    buffers: [u64; 2],
    spent: u128,
}

pub(super) struct Pressure {
    path: PathBuf,
    state: Mutex<State>,
}

impl Pressure {
    pub(super) fn shared(database: &Database) -> Result<Arc<Self>> {
        type Registry = Mutex<BTreeMap<u64, Weak<Pressure>>>;
        static REGISTRY: OnceLock<Registry> = OnceLock::new();
        let path = match database.path() {
            Some(path) => path.canonicalize().map_err(Error::StorageProbe)?,
            None => PathBuf::new(),
        };
        let mut registry = REGISTRY
            .get_or_init(Mutex::default)
            .lock()
            .map_err(|_| Error::Storage("storage reservation registry poisoned".into()))?;
        registry.retain(|_, value| value.strong_count() > 0);
        if let Some(shared) = registry.get(&database.id()).and_then(Weak::upgrade) {
            return Ok(shared);
        }
        let shared = Arc::new(Self {
            path,
            state: Mutex::new(State {
                policy: StoragePressure::default(),
                usage: StorageUsage::default(),
                buffers: [0, 0],
                spent: 0,
            }),
        });
        registry.insert(database.id(), Arc::downgrade(&shared));
        Ok(shared)
    }

    pub(super) fn configure(&self, policy: StoragePressure) -> Result<()> {
        let mut state = self
            .state
            .lock()
            .map_err(|_| Error::Storage("storage reservations poisoned".into()))?;
        if state.buffers != [0, 0] {
            return Err(Error::StoragePressure(
                "storage writes are still reserved".into(),
            ));
        }
        state.policy = policy;
        Ok(())
    }

    pub(super) fn usage(&self) -> Result<StorageUsage> {
        Ok(self
            .state
            .lock()
            .map_err(|_| Error::Storage("storage reservations poisoned".into()))?
            .usage
            .clone())
    }

    pub(super) fn uncertain(&self) {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .usage
            .requires_reopen = true;
    }

    /// Names a failed commit or sync: an unknown outcome or a refusal needs a reopen, and the
    /// store takes no write until then.
    pub(super) fn failed_write(&self, error: commonstorage::Error) -> Error {
        if error.is_unapplied() && error.kind() != ErrorKind::Refused {
            return Error::Database(error);
        }
        self.uncertain();
        Error::ReopenRequired(error)
    }

    pub(super) fn begin(
        self: &Arc<Self>,
        recovery: bool,
        sample: impl FnOnce() -> Result<(u64, u64)>,
    ) -> Result<Reservation> {
        let (policy, stamp) = {
            let state = self
                .state
                .lock()
                .map_err(|_| Error::Storage("storage reservations poisoned".into()))?;
            if state.usage.requires_reopen {
                return Err(Error::ReopenRequired(commonstorage::Error::new(
                    ErrorKind::Refused,
                    "an earlier commit or sync failed",
                )));
            }
            (state.policy.clone(), state.spent)
        };
        let (disk, buffered) = sample()?;
        let disk = match &policy.upkeep {
            Some(upkeep) => upkeep()?,
            None => disk,
        };
        let available = (policy.probe)(&self.path).map_err(Error::StorageProbe)?;
        let margin = if recovery {
            policy.recovery_free_bytes
        } else {
            policy
                .minimum_free_bytes
                .saturating_add(disk)
                .saturating_add(buffered)
        };
        let limit = if recovery {
            policy.recovery_buffer_bytes
        } else {
            policy.buffer_bytes
        };
        let mut reservation = Reservation {
            owner: Arc::clone(self),
            allowance: available.saturating_sub(margin),
            stamp,
            limit,
            recovery,
            charges: BTreeMap::new(),
            bytes: 0,
            committed: false,
        };
        self.state
            .lock()
            .map_err(|_| Error::Storage("storage reservations poisoned".into()))?
            .usage
            .filesystem_available = available;
        reservation.grow(StorageDomain::Metadata, 32 * 1024)?;
        Ok(reservation)
    }
}

pub(super) struct Reservation {
    owner: Arc<Pressure>,
    allowance: u64,
    stamp: u128,
    limit: u64,
    recovery: bool,
    charges: BTreeMap<StorageDomain, u64>,
    bytes: u64,
    committed: bool,
}

impl Reservation {
    pub(super) fn grow(&mut self, domain: StorageDomain, encoded: u64) -> Result<()> {
        let domain = if self.recovery {
            StorageDomain::Recovery
        } else {
            domain
        };
        let bytes = encoded
            .checked_mul(2)
            .ok_or_else(|| Error::StoragePressure("storage reservation overflow".into()))?;
        let needed = self
            .bytes
            .checked_add(bytes)
            .ok_or_else(|| Error::StoragePressure("storage reservation overflow".into()))?;
        if needed > self.limit {
            return Err(Error::StorageBuffer {
                required: needed,
                limit: self.limit,
            });
        }
        let mut state = self
            .owner
            .state
            .lock()
            .map_err(|_| Error::Storage("storage reservations poisoned".into()))?;
        let lane = usize::from(self.recovery);
        let held = state.buffers[lane];
        if held.saturating_add(bytes) > self.limit {
            return Err(Error::StoragePressure(
                "storage transaction buffers are occupied".into(),
            ));
        }
        let reserved = state.buffers[0] as u128 + state.buffers[1] as u128;
        if reserved + bytes as u128 + state.spent.saturating_sub(self.stamp)
            > self.allowance as u128
        {
            return Err(Error::StoragePressure(
                "filesystem recovery headroom is reserved".into(),
            ));
        }
        state.buffers[lane] += bytes;
        let current = state.usage.reserved.entry(domain).or_default();
        *current += bytes;
        let now = *current;
        let peak = state.usage.peak_reserved.entry(domain).or_default();
        *peak = (*peak).max(now);
        *self.charges.entry(domain).or_default() += bytes;
        self.bytes = needed;
        Ok(())
    }

    pub(super) fn committed(&mut self) {
        self.committed = true;
    }
}

impl Drop for Reservation {
    fn drop(&mut self) {
        let mut state = self
            .owner
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.buffers[usize::from(self.recovery)] -= self.bytes;
        for (domain, bytes) in &self.charges {
            *state.usage.reserved.entry(*domain).or_default() -= bytes;
            if self.committed {
                *state.usage.committed_bytes.entry(*domain).or_default() += bytes / 2;
            }
        }
        if self.committed {
            state.spent += self.bytes as u128;
        }
    }
}

/// The database transaction behind a [`Transaction`]: its own, or one the caller commits.
enum Handle<'a> {
    Own(WriteTransaction),
    Lent(&'a mut WriteTransaction),
}

impl std::ops::Deref for Handle<'_> {
    type Target = WriteTransaction;

    fn deref(&self) -> &WriteTransaction {
        match self {
            Self::Own(inner) => inner,
            Self::Lent(inner) => inner,
        }
    }
}

impl std::ops::DerefMut for Handle<'_> {
    fn deref_mut(&mut self) -> &mut WriteTransaction {
        match self {
            Self::Own(inner) => inner,
            Self::Lent(inner) => inner,
        }
    }
}

pub(crate) struct Transaction<'a> {
    inner: Handle<'a>,
    reservation: Reservation,
    domain: Option<StorageDomain>,
    /// Holds rows of the main store that this transaction may change.
    cache: Option<Arc<TopicCache>>,
    /// Rows that were read through this very transaction, for one the caller commits.
    read: Option<Arc<TopicCache>>,
    touched: Touched,
    kept: Kept,
    statuses: Option<Arc<StatusBook>>,
    /// Peer statuses this transaction stores for the book, and those it removes.
    carried: Option<CarriedStatuses>,
    removed: Vec<Removed>,
    empty: bool,
}

impl<'a> Transaction<'a> {
    pub(super) fn new(
        inner: WriteTransaction,
        reservation: Reservation,
        cache: Option<Arc<TopicCache>>,
    ) -> Self {
        Self::with_handle(Handle::Own(inner), reservation, cache)
    }

    /// Writes into `inner`, which its owner commits. Rows it decides on come from `read`, which
    /// holds only what was read through `inner`.
    pub(super) fn lent(
        inner: &'a mut WriteTransaction,
        reservation: Reservation,
        cache: Option<Arc<TopicCache>>,
        read: Arc<TopicCache>,
    ) -> Self {
        let mut tx = Self::with_handle(Handle::Lent(inner), reservation, cache);
        tx.read = Some(read);
        tx
    }

    fn with_handle(
        inner: Handle<'a>,
        reservation: Reservation,
        cache: Option<Arc<TopicCache>>,
    ) -> Self {
        Self {
            inner,
            read: None,
            reservation,
            domain: None,
            cache,
            touched: Touched::default(),
            kept: Kept::default(),
            statuses: None,
            carried: None,
            removed: Vec::new(),
            empty: true,
        }
    }

    /// Lets this transaction store and remove the statuses of `book`.
    pub(super) fn with_statuses(mut self, book: Option<Arc<StatusBook>>) -> Self {
        self.statuses = book;
        self
    }

    /// Whether nothing was written so far.
    pub(super) fn is_empty(&self) -> bool {
        self.empty
    }

    pub(super) fn removed_statuses(&self) -> &[Removed] {
        &self.removed
    }

    pub(super) fn carries_statuses(&self) -> bool {
        self.carried.is_some()
    }

    pub(super) fn carry_statuses(&mut self, statuses: CarriedStatuses) {
        self.carried = Some(statuses);
    }

    /// The rows this transaction may decide on besides those it reads itself.
    pub(super) fn known_rows(&self) -> Option<&Arc<TopicCache>> {
        self.read.as_ref().or(self.cache.as_ref())
    }

    /// The cache, if `records` is the keyspace it holds rows of.
    fn cached(&self, records: &Keyspace) -> Option<&Arc<TopicCache>> {
        (self.cache.as_ref()).filter(|cache| cache.name() == records.name())
    }

    /// Notes a write of `key`, which voids what this transaction kept of the row before.
    fn note(&mut self, records: &Keyspace, key: &[u8]) {
        self.empty = false;
        if self.cached(records).is_none() {
            return;
        }
        // Only a reset writes the epoch of a topic, and it removes all of the topic's statuses.
        if key.len() == 2 + TopicId::LEN && key.starts_with(b"ep") {
            self.removed.extend(topic_at(key).map(|id| (id, None)));
        }
        let mut touched = Touched::default();
        touched.note(key);
        for (topic_id, heads) in touched.rows {
            self.kept.rows.remove(&topic_id);
            *self.touched.rows.entry(topic_id).or_default() |= heads;
        }
        self.touched.waits.extend(touched.waits);
        if touched.pool {
            self.touched.pool = true;
            self.kept.pool = None;
        }
    }

    /// Notes that the status under `key`, if it is one, is removed.
    fn note_status(&mut self, records: &Keyspace, key: &[u8]) {
        if self.cached(records).is_some()
            && key.len() == 2 + TopicId::LEN + PeerId::LEN
            && key.starts_with(b"ss")
            && let Some(topic_id) = topic_at(key)
            && let Some(peer_id) = key.last_chunk::<32>()
        {
            let peer_id = PeerId::from_bytes(*peer_id);
            self.removed.push((topic_id, Some(peer_id)));
        }
    }

    /// Notes that a buffered op of `topic_id` waits for other dependencies than before.
    pub(super) fn touch_waits(&mut self, records: &Keyspace, topic_id: &TopicId) {
        if self.cached(records).is_some() {
            self.touched.waits.insert(*topic_id);
        }
    }

    /// Rows of `topic_id` that this transaction wrote and kept, or `None` with whether it wrote
    /// any of them.
    pub(super) fn own_rows(&self, topic_id: &TopicId) -> (Option<Arc<TopicRows>>, bool) {
        let written = self.touched.rows.contains_key(topic_id);
        (self.kept.rows.get(topic_id).cloned(), written)
    }

    /// Notes the epoch, actor and sequence of an op this transaction appends to `topic_id`. Once
    /// the store holds that position, the outcome is known, also if nobody tells it.
    pub(super) fn note_append(&mut self, topic_id: TopicId, end: (u64, ActorId, u64)) {
        self.touched.ends.insert(topic_id, end);
    }

    /// Keeps `rows` as what this transaction leaves of `topic_id`, all of it written by now.
    pub(super) fn keep_rows(&mut self, topic_id: TopicId, rows: TopicRows) {
        if self.touched.rows.contains_key(&topic_id) {
            self.kept.rows.insert(topic_id, Arc::new(rows));
        }
    }

    /// Keeps the number of all buffered ops that this transaction has just written.
    pub(super) fn keep_pool(&mut self, records: &Keyspace, ops: u64) {
        if self.cached(records).is_some() {
            self.kept.pool = Some(ops);
        }
    }

    pub(super) fn activation(&mut self) {
        self.domain = Some(StorageDomain::Activation);
    }

    fn charge(&mut self, key: &[u8], bytes: usize) -> Result<()> {
        let domain = self
            .domain
            .unwrap_or_else(|| match (key.get(..1), key.get(..2), key.len()) {
                (_, Some(b"cn"), 66) => StorageDomain::ClockNodes,
                (Some(b"o"), _, 33) | (_, Some(b"po"), 34) => StorageDomain::Operations,
                _ => StorageDomain::Metadata,
            });
        self.reservation.grow(
            domain,
            (key.len() as u64)
                .saturating_add(bytes as u64)
                .saturating_add(96),
        )
    }

    pub(super) fn put<T: serde::Serialize>(
        &mut self,
        records: &Keyspace,
        key: impl AsRef<[u8]>,
        value: &T,
    ) -> Result<()> {
        let key = key.as_ref();
        let size = postcard::experimental::serialized_size(value)?;
        self.charge(key, size)?;
        self.note(records, key);
        self.inner
            .insert(records, key, postcard::to_allocvec(value)?);
        Ok(())
    }

    pub(super) fn insert(
        &mut self,
        records: &Keyspace,
        key: impl AsRef<[u8]>,
        value: impl AsRef<[u8]> + Into<ByteView>,
    ) -> Result<()> {
        self.charge(key.as_ref(), value.as_ref().len())?;
        self.note(records, key.as_ref());
        self.inner.insert(records, key.as_ref(), value.into());
        Ok(())
    }

    pub(super) fn remove(&mut self, records: &Keyspace, key: impl AsRef<[u8]>) -> Result<()> {
        self.charge(key.as_ref(), 0)?;
        self.note(records, key.as_ref());
        self.note_status(records, key.as_ref());
        self.inner.remove(records, key.as_ref());
        Ok(())
    }

    /// Ends the writing. From here on nobody takes older rows for current ones, until the
    /// commit's outcome is told to the returned rows.
    fn stage(self) -> (Handle<'a>, StagedRows) {
        let marks = self.cache.as_ref().map(|cache| cache.begin(self.touched));
        if let Some(book) = &self.statuses {
            book.begin_removal(&self.removed);
        }
        let rows = StagedRows {
            reservation: self.reservation,
            marks,
            kept: self.kept,
            statuses: self.statuses,
            carried: self.carried,
            removed: self.removed,
        };
        (self.inner, rows)
    }

    /// [`Self::stage`] of a transaction that its owner commits.
    pub(super) fn hand_back(self) -> StagedRows {
        self.stage().1
    }

    /// Makes the commit of a lent transaction fail if it holds only a part of the rows.
    pub(super) fn spoil(mut self, records: &Keyspace) {
        if !self.empty {
            self.inner.insert(records, b"".as_slice(), b"".as_slice());
        }
    }

    /// True once committed, false after a conflict.
    pub(super) fn commit(self) -> Result<bool> {
        let (Handle::Own(inner), rows) = self.stage() else {
            return Err(Error::Storage(
                "a lent transaction has its own owner".into(),
            ));
        };
        match inner.commit() {
            Ok(()) => {
                rows.publish();
                Ok(true)
            }
            Err(error) => {
                let owner = Arc::clone(&rows.reservation.owner);
                // After an unknown outcome the rows drop as they are, and nothing holds them.
                if error.is_unapplied() {
                    rows.refuse();
                }
                match error.is_conflict() {
                    true => Ok(false),
                    false => Err(owner.failed_write(error)),
                }
            }
        }
    }
}

/// What follows the commit of a transaction: rows for the caches and the end of its reservation.
/// Dropped without an outcome, the caches hold nothing of its rows until the database shows one.
pub(crate) struct StagedRows {
    reservation: Reservation,
    marks: Option<Marks>,
    kept: Kept,
    statuses: Option<Arc<StatusBook>>,
    carried: Option<CarriedStatuses>,
    removed: Vec<Removed>,
}

impl StagedRows {
    /// The transaction was committed.
    pub(crate) fn publish(mut self) {
        self.reservation.committed();
        if let Some(book) = self.statuses.take() {
            book.end_removal(&self.removed, true);
        }
        if let Some(carried) = self.carried.take() {
            carried.stored();
        }
        if let Some(marks) = self.marks.take() {
            marks.applied(std::mem::take(&mut self.kept));
        }
    }

    /// The transaction certainly changed nothing and is gone.
    pub(crate) fn refuse(mut self) {
        if let Some(book) = self.statuses.take() {
            book.end_removal(&self.removed, false);
        }
        if let Some(marks) = self.marks.take() {
            marks.refused();
        }
    }

    /// Charges `bytes` that the caller writes in the same transaction to the same budget.
    pub(crate) fn charge(&mut self, bytes: u64) -> Result<()> {
        self.reservation.grow(StorageDomain::Caller, bytes)
    }
}

impl Drop for StagedRows {
    fn drop(&mut self) {
        // Counts of removed statuses are gone if it was committed, and only counts if not.
        if let Some(book) = self.statuses.take() {
            book.end_removal(&self.removed, true);
        }
    }
}

/// The topic in a key of a two-letter prefix and a topic id.
fn topic_at(key: &[u8]) -> Option<TopicId> {
    let bytes = key.get(2..2 + TopicId::LEN)?;
    Some(TopicId::from_bytes(bytes.try_into().ok()?))
}

impl Readable for Transaction<'_> {
    fn get<K: AsRef<[u8]>>(
        &self,
        space: impl AsRef<Keyspace>,
        key: K,
    ) -> commonstorage::Result<Option<ByteView>> {
        self.inner.get(space, key)
    }
    fn get_many<K: AsRef<[u8]>>(
        &self,
        space: impl AsRef<Keyspace>,
        keys: &[K],
    ) -> commonstorage::Result<Vec<Option<ByteView>>> {
        self.inner.get_many(space, keys)
    }
    fn contains_key<K: AsRef<[u8]>>(
        &self,
        space: impl AsRef<Keyspace>,
        key: K,
    ) -> commonstorage::Result<bool> {
        self.inner.contains_key(space, key)
    }
    fn size_of<K: AsRef<[u8]>>(
        &self,
        space: impl AsRef<Keyspace>,
        key: K,
    ) -> commonstorage::Result<Option<u32>> {
        self.inner.size_of(space, key)
    }
    fn range<K: AsRef<[u8]>, R: std::ops::RangeBounds<K>>(
        &self,
        space: impl AsRef<Keyspace>,
        range: R,
    ) -> Rows {
        self.inner.range(space, range)
    }
}

#[cfg(test)]
#[path = "pressure_tests.rs"]
mod tests;
