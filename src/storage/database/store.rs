// SPDX-License-Identifier: MIT OR Apache-2.0

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use commonstorage::{
    ByteView, Compression, Database, DatabaseKind, Durability, ErrorKind, Keyspace,
    KeyspaceOptions, OpenOptions, Readable,
};
use serde::{Deserialize, Serialize};

use crate::{
    ActorClock, ActorId, Error, EvictionKey, Op, OpId, PeerId, Result, TopicEviction, TopicId,
    TopicInfo,
};

use crate::storage::MAX_PENDING_MISSING_DEPS as MAX_MISSING_DEPS;
use crate::storage::database::cache::TopicCache;
use crate::storage::database::group::CommitGroup;
use crate::storage::database::provisional::{ACTIVATING, ADMITTED_BYTES, Fence};
use crate::storage::database::staged::{Borrow, Reading};
use crate::storage::database::statuses::StatusBook;
use crate::storage::pressure::{Pressure, Reservation, Transaction};
use crate::storage::{
    AckCommit, AdmissionEffects, AdmittedBatch, CounterSnapshot, MAX_PENDING_EVICTIONS,
    ObligationTarget, OpHeader, OpMeta, OpPosition, PeerAck, ProvisionalTopic, SnapshotRead,
    StagingLimits, Storage, StorageCounters, SyncObligation, SyncPeerStatus, SyncStatusUpdate,
    TopicState, TopicView, ack_commit, ack_covers, ack_reached_op, branch_matches,
    ensure_deps_resolvable, journalled_eviction, merged_obligation, merged_peer_ack, peer_departed,
    pending_op_bytes, settled_obligation, stored_ack_dominates, topic_fingerprint_for,
    validate_batch, validate_heads,
};

#[derive(Clone)]
pub struct DatabaseStorage {
    pub(super) db: Database,
    /// What the names of this store's keyspaces begin with; empty in a database of its own.
    pub(super) prefix: std::sync::Arc<str>,
    pub(super) records: Keyspace,
    /// Keyspaces of the provisional namespaces that were opened so far.
    pub(super) slots: std::sync::Arc<std::sync::Mutex<BTreeMap<u32, Keyspace>>>,
    durability: Durability,
    pressure: std::sync::Arc<Pressure>,
    pub(super) counters: std::sync::Arc<StorageCounters>,
    pub(super) limits: StagingLimits,
    /// The registry record a provisional namespace view stages under; `None`
    /// for the main store.
    pub(super) namespace: Option<Fence>,
    /// Clock nodes loaded or stored recently, shared with every view.
    clocks: std::sync::Arc<crate::clock::store::ClockCache>,
    /// Rows of busy topics, shared with every facade of the store; `None` for a namespace view.
    pub(super) cache: Option<std::sync::Arc<TopicCache>>,
    /// Peer statuses that wait to be stored, shared like `cache`; `None` for a namespace view.
    pub(super) statuses: Option<std::sync::Arc<StatusBook>>,
    /// The transaction this store reads through, for a view that decides what is staged there.
    pub(super) within: Option<std::sync::Arc<Borrow>>,
    /// Admissions that wait for the disk at the same time, shared with every clone.
    group: std::sync::Arc<CommitGroup<Vec<AdmittedBatch>>>,
    /// Pauses, failures and commit races a test injects; empty outside tests.
    hooks: TestHooks,
}

/// Steps of namespace ownership where a test pauses or fails the operation.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(crate) enum Hook {
    /// An activation claim committed.
    Claimed,
    /// Before each bounded copy of an activation.
    CopyChunk,
    /// After taking the frozen namespace's copy snapshot.
    CopyRead,
    /// Before the transaction that publishes an activation.
    Publish,
    /// Before each bounded delete of a clearing slot.
    DeleteChunk,
    /// After taking a clearing slot's bounded scan snapshot.
    ClearingRead,
    /// Before a cleared slot is released.
    ReleaseSlot,
    /// Before a namespace view's write commits.
    NamespaceCommit,
    /// Before an admission commits, for its caller alone or for all that wait with it.
    AdmissionCommit,
    /// After that commit, before any caller learns of it.
    AdmissionCommitted,
}

#[cfg(test)]
type HookFn = std::sync::Arc<dyn Fn(Hook) -> Result<()> + Send + Sync>;

/// A test's pause or failure at the named steps, shared with every view, and
/// the key it rewrites before each single-attempt commit to force a conflict.
#[cfg(test)]
#[derive(Clone, Default)]
struct TestHooks {
    hook: std::sync::Arc<std::sync::Mutex<Option<HookFn>>>,
    conflict_key: std::sync::Arc<std::sync::Mutex<Option<Vec<u8>>>>,
}

#[cfg(test)]
impl TestHooks {
    fn fire(&self, point: Hook) -> Result<()> {
        let hook = self.hook.lock().unwrap().clone();
        hook.map_or(Ok(()), |hook| hook(point))
    }

    /// A namespace view shares the hook but races no commits.
    fn view(&self) -> Self {
        Self {
            hook: std::sync::Arc::clone(&self.hook),
            conflict_key: Default::default(),
        }
    }

    /// Rewrite the conflict key in its own commit, if a test set one.
    fn race(&self, db: &Database, records: &Keyspace) -> Result<()> {
        let Some(key) = self.conflict_key.lock().unwrap().clone() else {
            return Ok(());
        };
        let mut tx = db.transaction()?;
        if let Some(value) = Readable::get(&tx, records, key.as_slice())? {
            tx.insert(records, key, value);
        }
        tx.commit()?;
        Ok(())
    }
}

/// Outside tests nothing is injected, and every call does nothing.
#[cfg(not(test))]
#[derive(Clone, Default)]
struct TestHooks(());

#[cfg(not(test))]
impl TestHooks {
    #[inline(always)]
    fn fire(&self, _point: Hook) -> Result<()> {
        Ok(())
    }

    fn view(&self) -> Self {
        Self(())
    }

    #[inline(always)]
    fn race(&self, _db: &Database, _records: &Keyspace) -> Result<()> {
        Ok(())
    }
}

const SCHEMA_VERSION: u32 = 2;
/// Eviction journal records. No other keyspace begins with `e`, so this is the
/// whole prefix: unlike `ob`, it cannot be shadowed by a single-letter prefix.
const EVICTION_PREFIX: &[u8] = b"ev";
const SEALED_TOPIC_PREFIX: &[u8] = b"se";
const SCHEMA_VERSION_KEY: &[u8] = b"sv";
/// Where an unfinished schema 2 upgrade continues, see [`ClockMigration`].
const CLOCK_MIGRATION: &[u8] = b"sm";
/// Keys and values read as stored, for the schema 1 upgrade.
type RawRecords = Vec<(Vec<u8>, Vec<u8>)>;
/// The phase an unfinished schema 1 upgrade continues in, one `u8`.
const LEGACY_PHASE: &[u8] = b"sq";
/// Converted acks and obligations wait under `zm<key>` until every legacy record
/// is read, since schema 1 and 2 records share key prefixes.
const CONVERTED_PREFIX: &[u8] = b"zm";
/// Metadata records one step of the schema 2 upgrade rewrites at most.
const MIGRATION_RECORDS: usize = 1024;
/// Observed clock entries one step of the schema 2 upgrade reads at most,
/// beyond the first record.
const MIGRATION_ENTRIES: usize = 1 << 20;
/// Stored acknowledgements, keyed on `ak<topic><peer>` since schema 2. No
/// other key starts with `ak`, so this is the whole prefix.
const PEER_ACK_PREFIX: &[u8] = b"ak";
/// Sync obligations, keyed on `ob<topic><peer><kind>` since schema 2. An op
/// key `o<id>` with an id starting with `b` shares the prefix, so bare scans
/// check the key length.
const OBLIGATION_PREFIX: &[u8] = b"ob";
const OBLIGATION_KEY_LEN: usize = 2 + TopicId::LEN + PeerId::LEN + 1;
/// Pending payload records, keyed on `po<op id>`.
const PENDING_OP_PREFIX: &[u8] = b"po";
/// Destructive data epoch per topic, keyed on `ep<topic id>`. A reset keeps
/// and advances it.
pub(super) const TOPIC_EPOCH_PREFIX: &[u8] = b"ep";
/// The durable attempt epoch, one `u64` under exactly this key.
const ATTEMPT_EPOCH_KEY: &[u8] = b"ae";

/// Schema 1 layout of a stored acknowledgement, which did not name the branch
/// it certified. Kept only to read those records during the upgrade; postcard
/// is not self-describing, so the old bytes need the old field order.
#[derive(Deserialize)]
struct LegacyPeerAck {
    peer_id: PeerId,
    topic_id: TopicId,
    heads: BTreeSet<OpId>,
    clock: ActorClock,
}

/// Sync status layout before attempt identities. Postcard is not
/// self-describing, so such records decode only with this shape.
#[derive(Deserialize)]
struct LegacyPeerStatus {
    peer_id: PeerId,
    topic_id: TopicId,
    state: crate::storage::SyncPeerState,
    pending_obligations: usize,
    failed_attempts: u64,
    successful_attempts: u64,
    last_attempt_ms: Option<u64>,
    last_success_ms: Option<u64>,
    last_error: Option<String>,
}

/// Decode a status record in the current or the earlier layout.
pub(super) fn decode_status(bytes: &[u8]) -> Result<SyncPeerStatus> {
    if let Ok(status) = postcard::from_bytes(bytes) {
        return Ok(status);
    }
    let legacy: LegacyPeerStatus = postcard::from_bytes(bytes)?;
    Ok(SyncPeerStatus {
        peer_id: legacy.peer_id,
        topic_id: legacy.topic_id,
        state: legacy.state,
        pending_obligations: legacy.pending_obligations,
        failed_attempts: legacy.failed_attempts,
        successful_attempts: legacy.successful_attempts,
        last_attempt_ms: legacy.last_attempt_ms,
        last_success_ms: legacy.last_success_ms,
        last_error: legacy.last_error,
        latest_attempt: None,
        recent_attempts: Vec::new(),
    })
}

/// Schema 1 layout of a sync obligation, which kept resolved and
/// unresolved wants in one shape told apart only by empty fields.
#[derive(Deserialize)]
struct LegacyObligation {
    peer_id: PeerId,
    topic_id: TopicId,
    op_ids: BTreeSet<OpId>,
    target_clock: ActorClock,
}

/// Refuses an op that does not follow `tip`, the last op of its actor.
fn check_append(meta: &OpMeta, tip: Option<(u64, OpId)>) -> Result<()> {
    let expected = match tip {
        Some((seq, _)) => seq.checked_add(1).ok_or(Error::InvalidOpId)?,
        None => 1,
    };
    if meta.actor_seq != expected {
        return Err(Error::ActorSeqGap {
            expected,
            actual: meta.actor_seq,
        });
    }
    if meta.actor_prev != tip.map(|(_, id)| id) {
        return Err(Error::ActorPrevMismatch);
    }
    Ok(())
}

/// Options of a new op record keyspace: compressed on every level, since the uncompressed top
/// levels hold the newest ops. A stored keyspace keeps the options it was created with.
pub(super) fn records_options() -> KeyspaceOptions {
    KeyspaceOptions::default().compression(Compression::Always)
}

impl DatabaseStorage {
    /// Open the database the folder holds, or create one of the default kind.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        Self::open_durability(path, Durability::SyncAll)
    }

    /// Open storage with an explicit transaction durability: `SyncAll` syncs every transaction
    /// but those of peer acks, statuses and buffered ops, and `Buffer` skips that fsync for
    /// callers with their own durability boundary.
    pub fn open_durability(path: impl AsRef<Path>, durability: Durability) -> Result<Self> {
        Self::from_database_durability(open_folder(path.as_ref())?, durability)
    }

    pub fn from_database(db: Database) -> Result<Self> {
        Self::from_database_durability(db, Durability::SyncAll)
    }

    /// Build storage from an existing database with an explicit
    /// transaction durability.
    pub fn from_database_durability(db: Database, durability: Durability) -> Result<Self> {
        Self::from_database_policy(db, "", durability, None)
    }

    /// Install pressure admission before creating or migrating Irokle records.
    pub fn open_with_pressure(
        path: impl AsRef<Path>,
        pressure: crate::storage::StoragePressure,
    ) -> Result<Self> {
        let db = open_folder(path.as_ref())?;
        Self::from_database_policy(db, "", Durability::SyncAll, Some(pressure))
    }

    /// Use caller-managed database allocation with pressure admission during migration.
    pub fn from_database_pressure(
        db: Database,
        pressure: crate::storage::StoragePressure,
    ) -> Result<Self> {
        Self::from_database_policy(db, "", Durability::SyncAll, Some(pressure))
    }

    /// Opens the store in a database whose owner keeps other rows there too. The names of its
    /// keyspaces begin with `prefix`, and `durability` is what the owner asks of its commits;
    /// records that are learned again still wait for no sync. The database needs transactions.
    pub fn open_shared(
        db: Database,
        prefix: &str,
        durability: Durability,
        pressure: crate::storage::StoragePressure,
    ) -> Result<Self> {
        Self::from_database_policy(db, prefix, durability, Some(pressure))
    }

    fn from_database_policy(
        db: Database,
        prefix: &str,
        durability: Durability,
        policy: Option<crate::storage::StoragePressure>,
    ) -> Result<Self> {
        let records = db.keyspace(&format!("{prefix}records"), records_options())?;
        let pressure = Pressure::shared(&db)?;
        let cache = Some(TopicCache::shared(db.id(), records.name()));
        let statuses = Some(StatusBook::shared(&db, &records));
        if let Some(policy) = policy {
            pressure.configure(policy)?;
        }
        let storage = Self {
            prefix: prefix.into(),
            records,
            slots: Default::default(),
            pressure,
            db,
            durability,
            counters: Default::default(),
            limits: StagingLimits::DISK,
            namespace: None,
            clocks: Default::default(),
            cache,
            statuses,
            within: None,
            group: Default::default(),
            hooks: TestHooks::default(),
        };
        storage.ensure_schema_version()?;
        Ok(storage)
    }

    /// The same store applying `limits` to provisional bootstraps.
    pub fn with_staging_limits(mut self, limits: StagingLimits) -> Self {
        self.limits = limits;
        self
    }

    /// This store over the keyspace of a provisional namespace, fenced by `fence`.
    pub(super) fn namespace_view(&self, records: Keyspace, fence: Fence) -> Self {
        Self {
            db: self.db.clone(),
            prefix: self.prefix.clone(),
            records,
            slots: self.slots.clone(),
            durability: self.durability,
            pressure: std::sync::Arc::clone(&self.pressure),
            counters: std::sync::Arc::clone(&self.counters),
            limits: self.limits,
            namespace: Some(fence),
            clocks: std::sync::Arc::clone(&self.clocks),
            cache: None,
            statuses: None,
            within: None,
            group: Default::default(),
            hooks: self.hooks.view(),
        }
    }

    /// This store without anything held in memory, reading in `within` if that is given.
    pub(super) fn reading(&self, within: Option<std::sync::Arc<Borrow>>) -> Self {
        Self {
            cache: None,
            within,
            statuses: None,
            ..self.clone()
        }
    }

    /// Pause or fail the named steps of this store and its views.
    #[cfg(test)]
    pub(crate) fn set_hook(&self, hook: impl Fn(Hook) -> Result<()> + Send + Sync + 'static) {
        *self.hooks.hook.lock().unwrap() = Some(std::sync::Arc::new(hook));
    }

    pub(super) fn hook(&self, point: Hook) -> Result<()> {
        self.hooks.fire(point)
    }

    /// A read snapshot. A namespace view first checks in it that its session
    /// is still registered.
    pub(super) fn snapshot(&self) -> Result<Reading> {
        let snapshot = match &self.within {
            Some(tx) => Reading::Within(std::sync::Arc::clone(tx)),
            None => Reading::Latest(self.db.snapshot()),
        };
        if let Some(fence) = &self.namespace {
            Self::check_fence(&snapshot, fence)?;
        }
        Ok(snapshot)
    }

    /// Refuse a registry operation on a namespace view.
    pub(super) fn main_store(&self) -> Result<()> {
        match self.namespace {
            Some(_) => Err(Error::StaleIncarnation),
            None => Ok(()),
        }
    }

    /// Whether records of `topic_id` are visible. The main store shows a topic
    /// only once its state is installed, so copies of an unfinished activation
    /// stay hidden.
    fn shown(&self, (stamp, tx): (u64, &impl Readable), topic_id: &TopicId) -> Result<bool> {
        let stored = || {
            let key = Self::key_id(b"ts", topic_id);
            Ok(Readable::contains_key(tx, &self.records, key)?)
        };
        if let Some(lent) = &self.within {
            return lent.shows(topic_id, stored);
        }
        Ok(self.namespace.is_some() || self.rows_at((stamp, tx), topic_id)?.is_some() || stored()?)
    }

    /// The held position and observed clock of a current head.
    fn held_head(&self, id: &OpId) -> Option<(OpHeader, ActorClock)> {
        let cache = self.cache.as_ref()?;
        cache.head(id, cache.mark())
    }

    /// Work this store and its clones performed so far.
    pub fn counters(&self) -> CounterSnapshot {
        self.counters.snapshot()
    }

    /// Modeled allocation bytes retained by this facade's shared clock cache,
    /// including collection capacity and weak node names; shared nodes count once.
    pub fn clock_cache_bytes(&self) -> usize {
        self.clocks.bytes()
    }

    /// Modeled bytes of the topic rows held in memory for this store and its other facades.
    pub fn topic_cache_bytes(&self) -> usize {
        self.cache.as_ref().map_or(0, |cache| cache.bytes())
    }

    /// Flush buffered transactions with the requested durability.
    pub fn persist(&self, durability: Durability) -> Result<()> {
        (self.db.sync(durability)).map_err(|error| self.pressure.failed_write(error))
    }

    fn ensure_schema_version(&self) -> Result<()> {
        self.upgrade_schema(usize::MAX)
    }

    /// Upgrade to the current schema, stopping after `steps` steps of the
    /// metadata rewrite, as a crash between two of them would.
    fn upgrade_schema(&self, steps: usize) -> Result<()> {
        match self.get::<u32>(SCHEMA_VERSION_KEY)? {
            Some(SCHEMA_VERSION) => self.finish_clock_migration(steps),
            Some(1) => {
                let mut steps = steps;
                self.migrate_schema_two(&mut steps)?;
                if self.get::<u32>(SCHEMA_VERSION_KEY)? != Some(SCHEMA_VERSION) {
                    return Ok(());
                }
                self.finish_clock_migration(steps)
            }
            Some(version) => Err(Error::Storage(format!(
                "unsupported schema version {version}"
            ))),
            None => self.put(SCHEMA_VERSION_KEY, &SCHEMA_VERSION),
        }
    }

    /// Upgrade schema 1 in at most `steps` bounded transactions that each recheck
    /// version and phase, so a crash resumes where it stopped. Acks certify
    /// nothing until renewed; pending ops and obligations take their current shape.
    fn migrate_schema_two(&self, steps: &mut usize) -> Result<()> {
        let mut limit = MIGRATION_RECORDS;
        while *steps > 0 {
            match self.transaction(|tx| self.tx_legacy_step(tx, limit)) {
                Err(Error::StorageBuffer { .. }) if limit > 1 => limit = limit.div_ceil(2),
                result => {
                    *steps -= 1;
                    if !result? {
                        return Ok(());
                    }
                }
            }
        }
        Ok(())
    }

    /// One step of the schema 1 upgrade. False once the store is at schema 2.
    fn tx_legacy_step(&self, tx: &mut Transaction, limit: usize) -> Result<bool> {
        // A concurrent facade may have finished the upgrade already.
        if Self::tx_get::<u32>(tx, &self.records, SCHEMA_VERSION_KEY)? != Some(1) {
            return Ok(false);
        }
        // Finished phases continue in the same transaction, so a small store
        // upgrades at once, and a refused record there leaves it unchanged.
        let first = Self::tx_get::<u8>(tx, &self.records, LEGACY_PHASE)?.unwrap_or_default();
        for phase in first..=4 {
            let finished = match phase {
                0 => self.tx_legacy_acks(tx, limit)?,
                1 => self.tx_legacy_obligations(tx, limit)?,
                2 => self.tx_legacy_indexes(tx, limit)?,
                3 => self.tx_legacy_pending(tx, limit)?,
                4 => self.tx_place_converted(tx, limit)?,
                _ => {
                    return Err(Error::Storage(format!(
                        "unknown schema 1 upgrade phase {phase}"
                    )));
                }
            };
            if !finished {
                if phase != first {
                    Self::tx_put(tx, &self.records, LEGACY_PHASE, &phase)?;
                }
                return Ok(true);
            }
        }
        if first > 4 {
            return Err(Error::Storage(format!(
                "unknown schema 1 upgrade phase {first}"
            )));
        }
        tx.remove(&self.records, LEGACY_PHASE)?;
        Self::tx_put(
            tx,
            &self.records,
            CLOCK_MIGRATION,
            &ClockMigration::default(),
        )?;
        Self::tx_put(tx, &self.records, SCHEMA_VERSION_KEY, &SCHEMA_VERSION)?;
        Ok(false)
    }

    /// Up to `limit` records under `prefix` accepted by `keep`, and whether that was all.
    fn tx_legacy_items(
        tx: &Transaction,
        records: &Keyspace,
        prefix: &[u8],
        limit: usize,
        keep: impl Fn(&[u8]) -> bool,
    ) -> Result<(RawRecords, bool)> {
        let mut items = Vec::new();
        for item in Readable::prefix(tx, records, prefix) {
            let (key, value) = item.into_inner()?;
            if !keep(key.as_ref()) {
                continue;
            }
            if items.len() == limit {
                return Ok((items, false));
            }
            items.push((key.to_vec(), value.to_vec()));
        }
        Ok((items, true))
    }

    fn converted_key(key: &[u8]) -> Vec<u8> {
        [CONVERTED_PREFIX, key].concat()
    }

    fn tx_legacy_acks(&self, tx: &mut Transaction, limit: usize) -> Result<bool> {
        let (items, finished) =
            Self::tx_legacy_items(tx, &self.records, PEER_ACK_PREFIX, limit, |_| true)?;
        for (key, value) in items {
            let legacy: LegacyPeerAck = postcard::from_bytes(&value)?;
            tx.remove(&self.records, key)?;
            let ack = PeerAck {
                peer_id: legacy.peer_id,
                topic_id: legacy.topic_id,
                genesis: None,
                heads: legacy.heads,
                clock: legacy.clock,
            };
            let key = Self::converted_key(&Self::ack_key(&ack.topic_id, &ack.peer_id));
            Self::tx_put(tx, &self.records, key, &ack)?;
        }
        Ok(finished)
    }

    fn tx_legacy_obligations(&self, tx: &mut Transaction, limit: usize) -> Result<bool> {
        let (items, finished) =
            Self::tx_legacy_items(tx, &self.records, OBLIGATION_PREFIX, limit, |key| {
                !Self::is_op_key(key)
            })?;
        for (key, value) in items {
            tx.remove(&self.records, key)?;
            let legacy: LegacyObligation = postcard::from_bytes(&value)?;
            let obligation = if !legacy.target_clock.is_empty() {
                SyncObligation::clock(legacy.peer_id, legacy.topic_id, legacy.target_clock)
            } else if !legacy.op_ids.is_empty() {
                SyncObligation::repair(legacy.peer_id, legacy.topic_id, legacy.op_ids)
            } else {
                continue;
            };
            // Legacy wants are kept whole even past the repair limit.
            let key = Self::converted_key(&Self::obligation_key(&obligation));
            let stored = Self::tx_get::<SyncObligation>(tx, &self.records, key.as_slice())?;
            let merged = match (stored, &obligation.target) {
                (Some(mut stored), ObligationTarget::Repair(ids)) => {
                    if let ObligationTarget::Repair(stored_ids) = &mut stored.target {
                        stored_ids.extend(ids.iter().copied());
                    }
                    stored
                }
                (stored, _) => merged_obligation(stored, &obligation)?,
            };
            Self::tx_put(tx, &self.records, key, &merged)?;
        }
        Ok(finished)
    }

    /// Remove the schema 1 pending indexes before any pending op is imported,
    /// since their prefixes hold schema 2 records afterwards.
    fn tx_legacy_indexes(&self, tx: &mut Transaction, limit: usize) -> Result<bool> {
        let mut left = limit;
        for prefix in [b"pn".as_slice(), b"ps", b"pw", b"wn"] {
            let (items, finished) =
                Self::tx_legacy_items(tx, &self.records, prefix, left, |_| true)?;
            left -= items.len();
            for (key, _) in items {
                tx.remove(&self.records, key)?;
            }
            if !finished {
                return Ok(false);
            }
        }
        Ok(true)
    }

    fn tx_legacy_pending(&self, tx: &mut Transaction, limit: usize) -> Result<bool> {
        let (items, finished) =
            Self::tx_legacy_items(tx, &self.records, PENDING_OP_PREFIX, limit, |_| true)?;
        for (key, value) in items {
            tx.remove(&self.records, key.as_slice())?;
            if key.len() != PENDING_OP_PREFIX.len() + OpId::LEN {
                continue;
            }
            let (source_peer, op, meta) = postcard::from_bytes::<(PeerId, Op, OpMeta)>(&value)?;
            let mut missing = BTreeSet::new();
            for dep in meta.missing_deps {
                if !Readable::contains_key(tx, &self.records, Self::key_id(b"o", &dep))?
                    || !Readable::contains_key(tx, &self.records, Self::key_id(b"m", &dep))?
                {
                    missing.insert(dep);
                }
            }
            Self::tx_import_pending(tx, &self.records, source_peer, &op, missing)?;
        }
        Ok(finished)
    }

    /// Move converted acks and obligations to their schema 2 keys.
    fn tx_place_converted(&self, tx: &mut Transaction, limit: usize) -> Result<bool> {
        let (items, finished) =
            Self::tx_legacy_items(tx, &self.records, CONVERTED_PREFIX, limit, |_| true)?;
        for (key, value) in items {
            tx.remove(&self.records, key.as_slice())?;
            tx.insert(&self.records, &key[CONVERTED_PREFIX.len()..], value)?;
        }
        Ok(finished)
    }

    /// Run up to `steps` of the metadata rewrite steps a schema 2 upgrade has left.
    fn finish_clock_migration(&self, steps: usize) -> Result<()> {
        let mut limit = MIGRATION_RECORDS;
        for _ in 0..steps {
            let more = loop {
                match self.transaction(|tx| self.tx_migration_step(tx, limit)) {
                    Err(Error::StorageBuffer { .. }) if limit > 1 => {
                        limit = limit.div_ceil(2);
                    }
                    result => break result?,
                }
            };
            if !more {
                return Ok(());
            }
        }
        Ok(())
    }

    /// Rewrite the next bounded run of schema 1 metadata records, or remove the
    /// cursor once none is left. False when no cursor was found.
    fn tx_migration_step(&self, tx: &mut Transaction, limit: usize) -> Result<bool> {
        let Some(cursor) = Self::tx_get::<ClockMigration>(tx, &self.records, CLOCK_MIGRATION)?
        else {
            return Ok(false);
        };
        let start = cursor.after.clone().map_or(
            std::ops::Bound::Included(b"m".to_vec()),
            std::ops::Bound::Excluded,
        );
        let mut legacy = Vec::new();
        let mut entries = 0;
        let mut last = None;
        let mut ended = true;
        for item in Readable::range::<Vec<u8>, _>(
            tx,
            &self.records,
            (start, std::ops::Bound::Excluded(b"n".to_vec())),
        ) {
            if legacy.len() == limit || entries > MIGRATION_ENTRIES {
                ended = false;
                break;
            }
            let (key, value) = item.into_inner()?;
            last = Some(key.to_vec());
            // Other `m` keys, such as a topic's highest generation, are longer.
            if key.len() != 1 + OpId::LEN {
                continue;
            }
            let meta: OpMeta = postcard::from_bytes(value.as_ref())?;
            entries += meta.observed_clock.len();
            legacy.push(meta);
        }
        for meta in &legacy {
            self.tx_put_meta(tx, &self.records, meta)?;
        }
        if ended {
            tx.remove(&self.records, CLOCK_MIGRATION)?;
        } else {
            let next = ClockMigration {
                after: last.or(cursor.after),
            };
            Self::tx_put(tx, &self.records, CLOCK_MIGRATION, &next)?;
        }
        Ok(true)
    }

    /// Open a store, stopping its schema 2 upgrade after `steps` steps.
    #[cfg(all(test, feature = "fjall"))]
    pub(crate) fn open_interrupted(path: impl AsRef<Path>, steps: usize) -> Result<()> {
        let db = open_folder(path.as_ref())?;
        let records = db.keyspace("records", records_options())?;
        let pressure = Pressure::shared(&db)?;
        let cache = Some(TopicCache::shared(db.id(), records.name()));
        let statuses = Some(StatusBook::shared(&db, &records));
        let storage = Self {
            prefix: "".into(),
            records,
            slots: Default::default(),
            pressure,
            db,
            durability: Durability::SyncAll,
            counters: Default::default(),
            limits: StagingLimits::DISK,
            namespace: None,
            clocks: Default::default(),
            cache,
            statuses,
            within: None,
            group: Default::default(),
            hooks: TestHooks::default(),
        };
        storage.upgrade_schema(steps)
    }

    /// Whether a schema 2 upgrade still has steps left.
    #[cfg(all(test, feature = "fjall"))]
    pub(crate) fn migrating(&self) -> Result<bool> {
        Ok(self.get::<ClockMigration>(CLOCK_MIGRATION)?.is_some())
    }

    /// Set one shared policy for every facade of this database while writes are idle.
    pub fn with_storage_pressure(self, policy: crate::storage::StoragePressure) -> Result<Self> {
        self.pressure.configure(policy)?;
        Ok(self)
    }

    /// Reservations and backend measurements, including hidden copies and journal data.
    pub fn storage_usage(&self) -> Result<crate::storage::StorageUsage> {
        let mut usage = self.pressure.usage()?;
        usage.database_bytes = self.db.disk_bytes()?;
        usage.journal_bytes = self.db.journal_bytes()?;
        usage.write_buffer_bytes = self.db.buffer_bytes();
        usage.clock_cache_bytes = self.clock_cache_bytes() as u64;
        Ok(usage)
    }

    /// The database this store lives in, for transactions that rows of the caller join.
    pub fn database(&self) -> &Database {
        &self.db
    }

    /// Bytes on disk of this store's rows alone, as far as the database can tell them apart.
    fn own_bytes(&self) -> u64 {
        let slots = (self.slots.lock()).unwrap_or_else(std::sync::PoisonError::into_inner);
        let slots = slots.values().map(Keyspace::disk_bytes);
        slots.fold(self.records.disk_bytes(), u64::saturating_add)
    }

    /// How durable this store asks a commit with an admission to be.
    pub(crate) fn admission_durability(&self) -> Durability {
        self.durability
    }

    /// Reserves room for the buffers and the growth of one write transaction.
    pub(super) fn reserve(&self, recovery: bool) -> Result<Reservation> {
        self.pressure.begin(recovery, || {
            // Compaction may rewrite all rows of a keyspace. Rows changed in place only grow the
            // log. In a shared database the owner looks after the room for its other rows.
            let growth = match self.db.strengths().deletes_in_place {
                true => self.db.journal_bytes()?,
                false if self.prefix.is_empty() => self.db.disk_bytes()?,
                false => self.own_bytes(),
            };
            Ok((growth, self.db.buffer_bytes()))
        })
    }

    fn begin_write(&self, recovery: bool, durability: Durability) -> Result<Transaction<'static>> {
        if self.within.is_some() {
            return Err(Error::Storage("a view of a transaction only reads".into()));
        }
        let reservation = self.reserve(recovery)?;
        let inner = self
            .db
            .transaction()
            .map_err(|error| match error.kind() {
                ErrorKind::Refused => Error::ReopenRequired(error),
                _ => Error::Database(error),
            })?
            .durability(durability);
        let tx = Transaction::new(inner, reservation, self.cache.clone());
        Ok(tx.with_statuses(self.statuses.clone()))
    }

    pub(super) fn transaction<R>(&self, f: impl FnMut(&mut Transaction) -> Result<R>) -> Result<R> {
        self.transaction_kind(true, self.durability, f)
    }

    pub(super) fn transaction_bulk<R>(
        &self,
        f: impl FnMut(&mut Transaction) -> Result<R>,
    ) -> Result<R> {
        self.transaction_kind(false, self.durability, f)
    }

    /// Commits records that peers or later calls bring back: acks, statuses and buffered ops.
    /// They reach the disk with the next synced commit. A power loss before it may take the
    /// newest of them, but never an op, since commits survive in their order.
    pub(super) fn transaction_relearned<R>(
        &self,
        f: impl FnMut(&mut Transaction) -> Result<R>,
    ) -> Result<R> {
        self.transaction_kind(true, Durability::Buffer, f)
    }

    fn transaction_kind<R>(
        &self,
        recovery: bool,
        durability: Durability,
        mut f: impl FnMut(&mut Transaction) -> Result<R>,
    ) -> Result<R> {
        for _ in 0..64 {
            self.counters.count_attempt();
            let mut tx = self.begin_write(recovery, durability)?;
            let result = match &self.namespace {
                Some(fence) => {
                    Self::tx_fence_write(&tx, fence)?;
                    let result = f(&mut tx)?;
                    Self::tx_fence_commit(&mut tx, fence, &self.records)?;
                    self.hook(Hook::NamespaceCommit)?;
                    result
                }
                None => {
                    let result = f(&mut tx)?;
                    self.tx_add_statuses(&mut tx);
                    result
                }
            };
            match tx.commit()? {
                true => return Ok(result),
                false => continue,
            }
        }
        Err(Error::AdmissionConflict)
    }

    /// One attempt that reports a commit conflict as `AdmissionConflict`, for
    /// admission writes whose caller owns the whole retry budget.
    fn transaction_once<R>(&self, f: impl FnOnce(&mut Transaction) -> Result<R>) -> Result<R> {
        self.counters.count_attempt();
        let mut tx = self.begin_write(false, self.durability)?;
        let result = match &self.namespace {
            Some(fence) => {
                Self::tx_fence_write(&tx, fence)?;
                let result = f(&mut tx)?;
                Self::tx_fence_commit(&mut tx, fence, &self.records)?;
                self.hook(Hook::NamespaceCommit)?;
                result
            }
            None => {
                let result = f(&mut tx)?;
                self.tx_add_statuses(&mut tx);
                result
            }
        };
        self.hooks.race(&self.db, &self.records)?;
        match tx.commit()? {
            true => Ok(result),
            false => Err(Error::AdmissionConflict),
        }
    }

    /// Admissions that wait for another one's commit now.
    #[cfg(test)]
    pub(crate) fn waiting_admissions(&self) -> usize {
        self.group.waiting()
    }

    /// Make every later single-attempt transaction that reads `topic_id`'s
    /// heads lose its commit to a concurrent rewrite of them.
    #[cfg(test)]
    pub(crate) fn race_heads(&self, topic_id: &TopicId) {
        *self.hooks.conflict_key.lock().unwrap() = Some(Self::key_id(b"h", topic_id));
    }

    pub(super) fn key_id(prefix: &[u8], id: &impl AsRef<[u8]>) -> Vec<u8> {
        [prefix, id.as_ref()].concat()
    }

    // An op id beginning with `b` makes its `o<id>` key match the `ob` scan prefix.
    fn is_op_key(key: &[u8]) -> bool {
        key.len() == b"o".len() + OpId::LEN && key.starts_with(b"o")
    }

    fn put<T: Serialize>(&self, key: impl AsRef<[u8]>, value: &T) -> Result<()> {
        let key = key.as_ref().to_vec();
        self.transaction(|tx| tx.put(&self.records, &key, value))
    }

    pub(super) fn tx_put<T: Serialize>(
        tx: &mut Transaction,
        records: &Keyspace,
        key: impl AsRef<[u8]>,
        value: &T,
    ) -> Result<()> {
        tx.put(records, key, value)
    }

    pub(super) fn tx_get<T: for<'de> Deserialize<'de>>(
        tx: &impl Readable,
        records: &Keyspace,
        key: impl AsRef<[u8]>,
    ) -> Result<Option<T>> {
        Ok(Readable::get(tx, records, key.as_ref())?
            .map(|v| postcard::from_bytes(v.as_ref()))
            .transpose()?)
    }

    /// Outstanding journal records, counted no further than the cap the caller
    /// compares against.
    fn tx_eviction_count(tx: &Transaction, records: &Keyspace) -> usize {
        Readable::prefix(tx, records, EVICTION_PREFIX)
            .take(MAX_PENDING_EVICTIONS)
            .count()
    }

    pub(super) fn ack_key(topic_id: &TopicId, peer_id: &PeerId) -> Vec<u8> {
        [PEER_ACK_PREFIX, topic_id.as_ref(), peer_id.as_ref()].concat()
    }

    /// Obligations of one peer on one topic share this prefix.
    fn obligation_prefix(topic_id: &TopicId, peer_id: &PeerId) -> Vec<u8> {
        [OBLIGATION_PREFIX, topic_id.as_ref(), peer_id.as_ref()].concat()
    }

    /// One key per kind: an ordinary target coalesces into the clock record
    /// and explicit repair wants into the repair record.
    fn obligation_key(obligation: &SyncObligation) -> Vec<u8> {
        let [clock, repair] = Self::obligation_keys(&obligation.topic_id, &obligation.peer_id);
        match obligation.target {
            ObligationTarget::Clock(_) => clock,
            ObligationTarget::Repair(_) => repair,
        }
    }

    /// Every key an obligation of the peer can have, the clock record first. Reading both is
    /// cheaper than a scan, which passes all older versions of rows that change this often.
    fn obligation_keys(topic_id: &TopicId, peer_id: &PeerId) -> [Vec<u8>; 2] {
        let prefix = Self::obligation_prefix(topic_id, peer_id);
        [b"c", b"r"].map(|kind| [prefix.as_slice(), kind].concat())
    }

    /// Delete every key under `prefix` and report how many there were.
    pub(super) fn tx_remove_prefix(
        tx: &mut Transaction,
        records: &Keyspace,
        prefix: &[u8],
    ) -> Result<usize> {
        let mut keys = Vec::new();
        for item in Readable::prefix(tx, records, prefix) {
            keys.push(item.key()?.to_vec());
        }
        let removed = keys.len();
        for key in keys {
            tx.remove(records, key)?;
        }
        Ok(removed)
    }

    /// Removes up to `limit` keys under `prefix`.
    pub(super) fn tx_remove_some(
        tx: &mut Transaction,
        records: &Keyspace,
        prefix: &[u8],
        limit: usize,
    ) -> Result<usize> {
        let mut keys = Vec::new();
        for item in Readable::prefix(tx, records, prefix).take(limit) {
            keys.push(item.key()?.to_vec());
        }
        for key in &keys {
            tx.remove(records, key.clone())?;
        }
        Ok(keys.len())
    }

    pub(super) fn tx_put_obligation(
        tx: &mut Transaction,
        records: &Keyspace,
        obligation: &SyncObligation,
    ) -> Result<()> {
        if obligation.is_empty() {
            return Ok(());
        }
        let key = Self::obligation_key(obligation);
        let existing = Self::tx_get::<SyncObligation>(tx, records, key.as_slice())?;
        let merged = merged_obligation(existing.clone(), obligation)?;
        if existing.as_ref() == Some(&merged) {
            return Ok(());
        }
        Self::tx_put(tx, records, key, &merged)
    }

    // Every read goes through a snapshot: a plain keyspace read also sees the
    // items of a commit that is still being applied.
    pub(super) fn get<T: for<'de> Deserialize<'de>>(
        &self,
        key: impl AsRef<[u8]>,
    ) -> Result<Option<T>> {
        Ok(Readable::get(&self.snapshot()?, &self.records, key)?
            .map(|v| postcard::from_bytes(v.as_ref()))
            .transpose()?)
    }

    /// How `ack` may commit against the topic as this transaction sees it. The
    /// outer result is a backend failure; the inner one is the per-ack verdict,
    /// which a batch records without abandoning the other acks.
    fn tx_ack_commit(
        tx: &mut Transaction,
        records: &Keyspace,
        ack: &PeerAck,
    ) -> Result<Result<AckCommit>> {
        let state: Option<TopicState> =
            Self::tx_get(tx, records, Self::key_id(b"ts", &ack.topic_id))?;
        Ok(ack_commit(state.as_ref(), ack))
    }

    fn tx_apply_ack(
        tx: &mut Transaction,
        records: &Keyspace,
        ack: &PeerAck,
        commit: AckCommit,
    ) -> Result<usize> {
        let ack_key = Self::ack_key(&ack.topic_id, &ack.peer_id);
        let effective_ack = match Self::tx_get::<PeerAck>(tx, records, ack_key.as_slice())? {
            Some(existing) if stored_ack_dominates(&existing, ack) => existing,
            Some(existing) => {
                let merged = merged_peer_ack(&existing, ack);
                Self::tx_put(tx, records, ack_key, &merged)?;
                merged
            }
            None => {
                Self::tx_put(tx, records, ack_key, ack)?;
                ack.clone()
            }
        };
        if commit == AckCommit::Retain {
            return Ok(0);
        }
        clear_satisfied_tx(tx, records, &effective_ack)
    }

    fn id_from_key(key: &[u8], offset: usize) -> Result<OpId> {
        let bytes = key
            .get(offset..offset + OpId::LEN)
            .ok_or_else(|| Error::Storage("corrupt op id index key".into()))?;
        let mut out = [0_u8; OpId::LEN];
        out.copy_from_slice(bytes);
        Ok(OpId::from_bytes(out))
    }

    /// Admits the batches of one caller, all or none, in one commit with the callers that wait
    /// for the disk at the same time. Each caller returns only after that commit is on disk.
    fn admit_grouped(&self, batches: Vec<AdmittedBatch>) -> Result<()> {
        let mut bytes = 0;
        for (op, _) in batches.iter().flat_map(|batch| &batch.entries) {
            bytes += pending_op_bytes(op)? as u64;
        }
        self.group
            .run(batches, bytes, |members| self.answer_members(members))
    }

    /// Commits `members` together and answers each in order. A member that cannot join leaves
    /// the others their commit, and only an unknown outcome is an answer for all of them.
    fn answer_members(&self, members: &[Vec<AdmittedBatch>]) -> Vec<Result<()>> {
        let mut answers = BTreeMap::new();
        let mut alone = Vec::new();
        let mut conflicted = false;
        let mut joined = members.iter().enumerate().collect::<Vec<_>>();
        while joined.len() > 1 {
            match self.admit_members(&joined) {
                Ok(()) => answers.extend(joined.drain(..).map(|(index, _)| (index, Ok(())))),
                // The others may hold the reservation this one is missing.
                Err((Some(index), Error::StoragePressure(_) | Error::StorageBuffer { .. })) => {
                    alone.extend(joined.extract_if(.., |(member, _)| *member == index));
                }
                Err((Some(index), error)) => {
                    joined.retain(|(member, _)| *member != index);
                    answers.insert(index, Err(error));
                }
                Err((None, error @ Error::ReopenRequired(_))) => {
                    let shared = std::sync::Arc::new(error);
                    let answer = |(index, _)| (index, Err(Error::Shared(shared.clone())));
                    answers.extend(joined.drain(..).map(answer));
                }
                // On a new snapshot the member that lost its topic fails its own check.
                Err((None, Error::AdmissionConflict)) if !conflicted => conflicted = true,
                Err((None, _)) => alone.append(&mut joined),
            }
        }
        for (index, batches) in alone.into_iter().chain(joined) {
            let answer = self.admit_members(&[(index, batches)]);
            answers.insert(index, answer.map_err(|(_, error)| error));
        }
        answers.into_values().collect()
    }

    /// Admits `members` in one transaction or none of them. An error names the member it came
    /// from, or nobody if starting or committing the transaction failed.
    fn admit_members(
        &self,
        members: &[(usize, &Vec<AdmittedBatch>)],
    ) -> Result<(), (Option<usize>, Error)> {
        let mut failed = None;
        let admitted = self.transaction_once(|tx| {
            for (index, batches) in members {
                for batch in *batches {
                    self.tx_admit_batch(tx, batch)
                        .inspect_err(|_| failed = Some(*index))?;
                }
            }
            self.hook(Hook::AdmissionCommit)
        });
        admitted
            .and_then(|()| self.hook(Hook::AdmissionCommitted))
            .map_err(|error| (failed, error))
    }

    pub(crate) fn tx_admit_batch(&self, tx: &mut Transaction, batch: &AdmittedBatch) -> Result<()> {
        validate_batch(batch)?;
        let AdmittedBatch {
            topic_id,
            expected_heads,
            expected_topic_state,
            entries,
            heads,
            topic_state,
            effects,
        } = batch;
        let topic_id = *topic_id;
        {
            // In a transaction of the caller the held rows decide nothing. They only become what
            // memory holds after the commit, if they are of the state that was read.
            let held = self.tx_rows(tx, &topic_id)?;
            let (rows, base) = match tx.is_lent() {
                true => (None, held),
                false => (held, None),
            };
            let read_state = match &rows {
                Some(_) => None,
                None => {
                    let heads: BTreeSet<OpId> =
                        Self::tx_get(tx, &self.records, Self::key_id(b"h", &topic_id))?
                            .unwrap_or_default();
                    if heads != *expected_heads {
                        return Err(Error::AdmissionConflict);
                    }
                    Self::tx_get(tx, &self.records, Self::key_id(b"ts", &topic_id))?
                        .map(|state: TopicState| TopicState { heads, ..state })
                }
            };
            let current_state = rows
                .as_ref()
                .map(|rows| &rows.state)
                .or(read_state.as_ref());
            if current_state != expected_topic_state.as_ref()
                || current_state.is_some_and(|state| state.heads != *expected_heads)
            {
                return Err(Error::AdmissionConflict);
            }
            // A fresh topic whose activation began holds copies of that history.
            if expected_topic_state.is_none()
                && Readable::contains_key(tx, &self.records, Self::key_id(ACTIVATING, &topic_id))?
            {
                return Err(Error::AdmissionConflict);
            }

            let stored_tip = |tx: &Transaction, actor_id: &ActorId| match &rows {
                Some(rows) => Ok(rows.tips.get(actor_id).copied()),
                None => Self::tx_get::<(u64, OpId)>(
                    tx,
                    &self.records,
                    [b"at".as_slice(), topic_id.as_ref(), actor_id.as_ref()].concat(),
                ),
            };
            let pool_empty = self.tx_pool_empty(tx)?;
            let mut actor_tips = BTreeMap::new();
            let mut new_entries = Vec::new();
            let mut accounted_entries = BTreeSet::new();
            for (op, meta) in entries {
                if meta.topic_id != topic_id {
                    return Err(Error::TopicMismatch);
                }
                let tip = match actor_tips.get(&meta.actor_id) {
                    Some(tip) => Some(*tip),
                    None => stored_tip(tx, &meta.actor_id)?,
                };
                // Every admitted op is at or below the tip of its actor. In a topic without
                // state an unfinished activation may have left records above it.
                let above = tip.is_none_or(|(seq, _)| seq < meta.actor_seq);
                if expected_topic_state.is_some() && above {
                    check_append(meta, tip)?;
                    actor_tips.insert(meta.actor_id, (meta.actor_seq, op.id));
                    new_entries.push((op, meta));
                    continue;
                }
                let has_op =
                    match Self::tx_get::<Op>(tx, &self.records, Self::key_id(b"o", &op.id))? {
                        Some(existing) if existing != *op => {
                            return Err(Error::Storage("op id collision with different op".into()));
                        }
                        Some(_) => true,
                        None => false,
                    };
                let has_meta =
                    Readable::contains_key(tx, &self.records, Self::key_id(b"m", &op.id))?;
                if has_op && has_meta {
                    accounted_entries.insert(op.id);
                    continue;
                }
                let indexed = Self::tx_get::<OpId>(
                    tx,
                    &self.records,
                    [
                        b"as".as_slice(),
                        meta.topic_id.as_ref(),
                        meta.actor_id.as_ref(),
                        &meta.actor_seq.to_be_bytes(),
                    ]
                    .concat(),
                )?;
                if let Some(existing) = indexed
                    && existing != op.id
                {
                    return Err(Error::ActorFork);
                }
                let has_children = Readable::prefix(
                    tx,
                    &self.records,
                    [b"ch".as_slice(), op.id.as_ref()].concat(),
                )
                .has_row()?;
                // Refilling an id the chain already accounts for is not an
                // append: its actor position is already recorded, so the checks
                // below cannot apply.
                if has_op || has_meta || indexed == Some(op.id) || has_children {
                    accounted_entries.insert(op.id);
                    new_entries.push((op, meta));
                    continue;
                }
                check_append(meta, tip)?;
                actor_tips.insert(meta.actor_id, (meta.actor_seq, op.id));
                new_entries.push((op, meta));
            }

            validate_heads(batch, |meta| Ok(accounted_entries.contains(&meta.id)))?;
            let metas = new_entries.iter().map(|(_, meta)| *meta);
            ensure_deps_resolvable(metas, |dep| {
                let held = rows
                    .as_ref()
                    .is_some_and(|rows| rows.seen.contains_key(dep));
                Ok(held
                    || Readable::contains_key(tx, &self.records, Self::key_id(b"o", dep))?
                        && Readable::contains_key(tx, &self.records, Self::key_id(b"m", dep))?)
            })?;
            if let Some(fence) = &self.namespace {
                let mut charge = 0;
                for (op, _) in &new_entries {
                    if !Readable::contains_key(tx, &self.records, Self::key_id(b"o", &op.id))? {
                        charge += pending_op_bytes(op)? as u64;
                    }
                }
                let admitted: u64 =
                    Self::tx_get(tx, &self.records, ADMITTED_BYTES)?.unwrap_or_default();
                Self::tx_staging_quota(tx, fence, &self.limits)?.check(
                    admitted + Self::tx_pending_bytes(tx, &self.records)?,
                    charge,
                )?;
                Self::tx_put(tx, &self.records, ADMITTED_BYTES, &(admitted + charge))?;
            }

            let (mut clock, mut max_generation): (ActorClock, u64) = match &rows {
                Some(rows) => (rows.clock.clone(), rows.generation),
                None => (
                    Self::tx_get(tx, &self.records, Self::key_id(b"ac", &topic_id))?
                        .unwrap_or_default(),
                    Self::tx_get(tx, &self.records, Self::key_id(b"mg", &topic_id))?
                        .unwrap_or_default(),
                ),
            };
            let mut tips = BTreeMap::new();
            for (op, meta) in &new_entries {
                Self::tx_put(tx, &self.records, Self::key_id(b"o", &op.id), op)?;
                self.tx_put_meta(tx, &self.records, meta)?;
                Self::tx_put(
                    tx,
                    &self.records,
                    [b"to".as_slice(), meta.topic_id.as_ref(), op.id.as_ref()].concat(),
                    &(),
                )?;
                for dep in &meta.deps {
                    Self::tx_put(
                        tx,
                        &self.records,
                        [b"ch".as_slice(), dep.as_ref(), op.id.as_ref()].concat(),
                        &(),
                    )?;
                }
                Self::tx_put(
                    tx,
                    &self.records,
                    [
                        b"as".as_slice(),
                        meta.topic_id.as_ref(),
                        meta.actor_id.as_ref(),
                        &meta.actor_seq.to_be_bytes(),
                    ]
                    .concat(),
                    &op.id,
                )?;
                // A refilled op sits behind the tip, so the tip only advances.
                let tip = match tips.get(&meta.actor_id) {
                    Some(tip) => Some(*tip),
                    None => stored_tip(tx, &meta.actor_id)?,
                };
                if tip.is_none_or(|(seq, _)| seq < meta.actor_seq) {
                    tips.insert(meta.actor_id, (meta.actor_seq, op.id));
                }
                // Admission drops the buffered copy through the same funnel as
                // every other removal, so the pending counts and byte budgets
                // are released in exactly one place.
                if !pool_empty {
                    Self::tx_remove_pending(tx, &self.records, &op.id)?;
                    Self::tx_settle_waiters(tx, &self.records, &op.id)?;
                }
                clock.observe(meta.actor_id, meta.actor_seq);
                max_generation = max_generation.max(meta.generation);
            }
            for (actor_id, tip) in &tips {
                let tip_key = [b"at".as_slice(), topic_id.as_ref(), actor_id.as_ref()].concat();
                Self::tx_put(tx, &self.records, tip_key, tip)?;
            }
            let fingerprint = topic_fingerprint_for(heads, &clock)?;
            Self::tx_put(tx, &self.records, Self::key_id(b"ac", &topic_id), &clock)?;
            Self::tx_put(tx, &self.records, Self::key_id(b"h", &topic_id), heads)?;
            Self::tx_put(
                tx,
                &self.records,
                Self::key_id(b"fp", &topic_id),
                &fingerprint,
            )?;
            Self::tx_put(
                tx,
                &self.records,
                Self::key_id(b"mg", &topic_id),
                &max_generation,
            )?;
            if let Some(state) = topic_state {
                Self::tx_put(
                    tx,
                    &self.records,
                    Self::key_id(b"ts", &state.topic_id),
                    state,
                )?;
            }
            let genesis = topic_state
                .as_ref()
                .or(expected_topic_state.as_ref())
                .map(|state| state.genesis);
            for obligation in &effects.sync_obligations {
                if obligation.topic_id != topic_id {
                    return Err(Error::TopicMismatch);
                }
                let ack: Option<PeerAck> = Self::tx_get(
                    tx,
                    &self.records,
                    Self::ack_key(&topic_id, &obligation.peer_id),
                )?;
                if !ack_covers(ack.as_ref(), genesis, obligation) {
                    Self::tx_put_obligation(tx, &self.records, obligation)?;
                }
            }
            if let (Some(previous), Some(state)) = (expected_topic_state, topic_state) {
                for peer in previous.members.difference(&state.members) {
                    Self::tx_remove_prefix(
                        tx,
                        &self.records,
                        &Self::obligation_prefix(&topic_id, peer),
                    )?;
                    tx.remove(
                        &self.records,
                        [b"ss".as_slice(), topic_id.as_ref(), peer.as_ref()].concat(),
                    )?;
                    tx.remove(&self.records, Self::ack_key(&topic_id, peer))?;
                }
            }
            let base = base.filter(|base| Some(&base.state) == expected_topic_state.as_ref());
            if let Some(rows) = rows.or(base) {
                let mut rows = std::sync::Arc::unwrap_or_clone(rows);
                if let Some((actor_id, (seq, _))) = tips.first_key_value() {
                    tx.note_append(topic_id, (rows.epoch, *actor_id, *seq));
                }
                if let Some(state) = topic_state {
                    rows.state = state.clone();
                }
                rows.state.heads = heads.clone();
                (rows.clock, rows.generation) = (clock, max_generation);
                rows.fingerprint = fingerprint;
                rows.tips.extend(tips);
                for (op, meta) in entries {
                    let head = (OpHeader::from(meta), meta.observed_clock.clone());
                    rows.seen.insert(op.id, head);
                }
                rows.seen.retain(|id, _| heads.contains(id));
                tx.keep_rows(topic_id, rows);
            }
            Ok(())
        }
    }

    /// Replaces the topic's chain by `batch` and journals `eviction`, see
    /// [`Storage::reset_topic_and_admit`].
    pub(crate) fn tx_reset_admit(
        &self,
        tx: &mut Transaction,
        expected_state: &TopicState,
        batch: &AdmittedBatch,
        eviction: Option<&TopicEviction>,
    ) -> Result<usize> {
        let topic_id = &batch.topic_id;
        let sealed = Self::key_id(SEALED_TOPIC_PREFIX, topic_id);
        if Self::tx_get::<bool>(tx, &self.records, sealed)?.unwrap_or(false) {
            return Err(Error::TopicSealed);
        }
        let heads: BTreeSet<OpId> =
            Self::tx_get(tx, &self.records, Self::key_id(b"h", topic_id))?.unwrap_or_default();
        let state = Self::tx_get(tx, &self.records, Self::key_id(b"ts", topic_id))?
            .map(|state: TopicState| TopicState { heads, ..state });
        if state.as_ref() != Some(expected_state) {
            return Err(Error::AdmissionConflict);
        }
        let removed = self.tx_reset_topic(tx, topic_id)?;
        self.tx_admit_batch(tx, batch)?;
        // The journal entry commits with the reset that made it the only
        // copy, so no crash point can leave the payloads unrecorded.
        if let Some((key, eviction)) = journalled_eviction(eviction) {
            let key = Self::key_id(EVICTION_PREFIX, &key);
            if Self::tx_get::<TopicEviction>(tx, &self.records, key.as_slice())?.is_none()
                && Self::tx_eviction_count(tx, &self.records) >= MAX_PENDING_EVICTIONS
            {
                return Err(Error::EvictionJournalFull);
            }
            Self::tx_put(tx, &self.records, key, eviction)?;
        }
        Ok(removed)
    }

    /// Buffers `op`, see [`Storage::put_pending_bound`].
    pub(super) fn tx_put_bound(
        &self,
        tx: &mut Transaction,
        source_peer: PeerId,
        op: &Op,
        meta: &OpMeta,
        genesis: Option<OpId>,
    ) -> Result<()> {
        let charge = Self::pending_charge(op, meta)?;
        if let Some(genesis) = genesis {
            let state: Option<TopicState> =
                Self::tx_get(tx, &self.records, Self::key_id(b"ts", &meta.topic_id))?;
            branch_matches(state.as_ref(), Some(genesis))?;
        }
        if let Some(fence) = &self.namespace
            && Self::tx_pending_record(tx, &self.records, &op.id)?.is_none()
        {
            let admitted: u64 =
                Self::tx_get(tx, &self.records, ADMITTED_BYTES)?.unwrap_or_default();
            Self::tx_staging_quota(tx, fence, &self.limits)?.check(
                admitted + Self::tx_pending_bytes(tx, &self.records)?,
                charge,
            )?;
        }
        Self::tx_put_pending(
            tx,
            &self.records,
            source_peer,
            op,
            &meta.missing_deps,
            charge,
        )
    }

    /// Erase a stored op record, leaving its metadata and indexes behind. Tests
    /// use this to build a store that is already durably inconsistent.
    #[cfg(test)]
    pub(crate) fn drop_op_record(&self, id: &OpId) {
        self.transaction(|tx| {
            tx.remove(&self.records, Self::key_id(b"o", id))?;
            Ok(())
        })
        .expect("drop op record");
        self.forget_rows();
    }

    /// Erase a stored metadata record, leaving the op and indexes behind.
    #[cfg(test)]
    pub(crate) fn drop_meta_record(&self, id: &OpId) {
        self.transaction(|tx| {
            tx.remove(&self.records, Self::key_id(b"m", id))?;
            Ok(())
        })
        .expect("drop meta record");
        self.forget_rows();
    }

    /// Store both records and the topic/child indexes while leaving heads and
    /// topic state alone, so the op is admitted yet reachable from no head.
    #[cfg(test)]
    pub(crate) fn orphan_op(&self, op: &Op, meta: &OpMeta) {
        self.transaction(|tx| {
            Self::tx_put(tx, &self.records, Self::key_id(b"o", &op.id), op)?;
            self.tx_put_meta(tx, &self.records, meta)?;
            Self::tx_put(
                tx,
                &self.records,
                [b"to".as_slice(), meta.topic_id.as_ref(), op.id.as_ref()].concat(),
                &(),
            )?;
            for dep in &meta.deps {
                Self::tx_put(
                    tx,
                    &self.records,
                    [b"ch".as_slice(), dep.as_ref(), op.id.as_ref()].concat(),
                    &(),
                )?;
            }
            Self::tx_put(
                tx,
                &self.records,
                [
                    b"as".as_slice(),
                    meta.topic_id.as_ref(),
                    meta.actor_id.as_ref(),
                    &meta.actor_seq.to_be_bytes(),
                ]
                .concat(),
                &op.id,
            )?;
            Self::tx_put(
                tx,
                &self.records,
                [
                    b"at".as_slice(),
                    meta.topic_id.as_ref(),
                    meta.actor_id.as_ref(),
                ]
                .concat(),
                &(meta.actor_seq, op.id),
            )?;
            Ok(())
        })
        .expect("orphan op");
    }

    /// Whether `peer_id` holds an obligation for `topic_id`.
    pub(super) fn owes_work(
        tx: &impl Readable,
        records: &Keyspace,
        topic_id: &TopicId,
        peer_id: &PeerId,
    ) -> Result<bool> {
        for key in Self::obligation_keys(topic_id, peer_id) {
            if Readable::contains_key(tx, records, key)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn read_resolvable(
        tx: &impl Readable,
        records: &Keyspace,
        id: &OpId,
    ) -> Result<Option<TopicId>> {
        if !Readable::contains_key(tx, records, Self::key_id(b"o", id))? {
            return Ok(None);
        }
        Ok(
            Self::tx_get::<MetaPrefix>(tx, records, Self::key_id(b"m", id))?
                .map(|meta| meta.topic_id),
        )
    }

    fn read_topic_ids(
        tx: &impl Readable,
        records: &Keyspace,
        topic_id: &TopicId,
    ) -> Result<BTreeSet<OpId>> {
        let prefix = [b"to".as_slice(), topic_id.as_ref()].concat();
        let mut out = BTreeSet::new();
        for item in Readable::prefix(tx, records, prefix) {
            let (key, _) = item.into_inner()?;
            out.insert(Self::id_from_key(key.as_ref(), 2 + TopicId::LEN)?);
        }
        Ok(out)
    }

    /// Up to `limit` indexed positions of an actor after `after`, see [`Storage::actor_range`].
    fn read_actor_range(
        tx: &impl Readable,
        records: &Keyspace,
        (topic_id, actor_id): (&TopicId, &ActorId),
        after: u64,
        limit: usize,
    ) -> Result<Vec<(u64, OpId)>> {
        let Some(start) = after.checked_add(1) else {
            return Ok(Vec::new());
        };
        let prefix = [b"as".as_slice(), topic_id.as_ref(), actor_id.as_ref()].concat();
        let from = [prefix.as_slice(), &start.to_be_bytes()].concat();
        let to = [prefix.as_slice(), &u64::MAX.to_be_bytes()].concat();
        let mut out = Vec::new();
        for item in Readable::range(tx, records, from..=to).take(limit) {
            let (key, value) = item.into_inner()?;
            let seq = key
                .get(prefix.len()..)
                .and_then(|bytes| <[u8; 8]>::try_from(bytes).ok())
                .map(u64::from_be_bytes)
                .ok_or_else(|| Error::Storage("corrupt actor index key".into()))?;
            out.push((seq, postcard::from_bytes(value.as_ref())?));
        }
        Ok(out)
    }

    /// The position of a stored op and the genesis of the branch holding it.
    fn read_op_branch(
        tx: &impl Readable,
        records: &Keyspace,
        op_id: &OpId,
    ) -> Result<Option<(MetaPrefix, OpId)>> {
        let Some(meta) = Self::tx_get::<MetaPrefix>(tx, records, Self::key_id(b"m", op_id))? else {
            return Ok(None);
        };
        let state = Self::tx_get::<TopicState>(tx, records, Self::key_id(b"ts", &meta.topic_id))?;
        Ok(state.map(|state| (meta, state.genesis)))
    }

    /// Removes rows of `topic_id`'s ops, op by op, until about `limit` rows are gone: child
    /// edges, dependency edges, op, meta and index row. An op whose child edges do not all fit
    /// keeps the rest for the next call. Returns the ops and the rows removed.
    fn tx_remove_ops(
        &self,
        tx: &mut Transaction,
        topic_id: &TopicId,
        limit: usize,
    ) -> Result<(usize, usize)> {
        // Topic op ids come from the `to` index; op records, meta, and the
        // children edges are keyed by op id, not by topic.
        let to_prefix = [b"to".as_slice(), topic_id.as_ref()].concat();
        let mut op_ids = Vec::new();
        for item in Readable::prefix(tx, &self.records, to_prefix).take(limit) {
            let (key, _) = item.into_inner()?;
            op_ids.push(Self::id_from_key(key.as_ref(), 2 + TopicId::LEN)?);
        }
        let (mut ops, mut rows) = (0, 0);
        for op_id in &op_ids {
            let room = limit.saturating_sub(rows);
            let ch_prefix = [b"ch".as_slice(), op_id.as_ref()].concat();
            let children = Self::tx_remove_some(tx, &self.records, &ch_prefix, room)?;
            rows += children;
            if room == 0 || children == room {
                break;
            }
            // Edges pointing at this op go too, or a dependency the reset does
            // not reach keeps naming a child the topic no longer holds.
            // Removed edges are skipped, so an op with more edges than fit resumes next time.
            if let Some(meta) =
                Self::tx_get::<MetaPrefix>(tx, &self.records, Self::key_id(b"m", op_id))?
            {
                let mut full = false;
                for dep in &meta.deps {
                    let edge = [b"ch".as_slice(), dep.as_ref(), op_id.as_ref()].concat();
                    if Readable::get(tx, &self.records, &edge)?.is_none() {
                        continue;
                    }
                    if rows >= limit {
                        full = true;
                        break;
                    }
                    tx.remove(&self.records, edge)?;
                    rows += 1;
                }
                if full {
                    break;
                }
            }
            tx.remove(&self.records, Self::key_id(b"o", op_id))?;
            tx.remove(&self.records, Self::key_id(b"m", op_id))?;
            tx.remove(
                &self.records,
                [b"to".as_slice(), topic_id.as_ref(), op_id.as_ref()].concat(),
            )?;
            (ops, rows) = (ops + 1, rows + 3);
        }
        Ok((ops, rows))
    }

    /// Deletes `topic_id` like [`Storage::reset_topic`], in transactions of about `step` rows.
    /// Not atomic: no reader or writer may use the store until a purge, resumed after any
    /// failure, has returned. Returns the ops removed; a repeated purge continues.
    pub fn purge_topic(&self, topic_id: &TopicId, step: usize) -> Result<usize> {
        let step = step.max(1);
        let mut removed = 0;
        loop {
            let (ops, rows) = self.transaction(|tx| self.tx_remove_ops(tx, topic_id, step))?;
            removed += ops;
            if rows == 0 {
                break;
            }
        }
        // A buffered op removes up to its missing dependencies' waiters with it.
        let pending = (step / (MAX_MISSING_DEPS + 4)).max(1);
        while self.transaction(|tx| Self::tx_drop_pending(tx, &self.records, topic_id, pending))?
            > 0
        {}
        while self.transaction(|tx| Self::tx_drop_rejected(tx, &self.records, topic_id, step))?
            == step
        {}
        // Rows that grow with the ops, actors or peers go in steps too, so the reset stays small.
        for prefix in [
            b"as".as_slice(),
            b"at".as_slice(),
            b"ss".as_slice(),
            CLOCK_NODE,
            PEER_ACK_PREFIX,
            OBLIGATION_PREFIX,
        ] {
            let scan = [prefix, topic_id.as_ref()].concat();
            while self.transaction(|tx| Self::tx_remove_some(tx, &self.records, &scan, step))?
                == step
            {}
        }
        Ok(removed + self.reset_topic(topic_id)?)
    }

    fn tx_reset_topic(&self, tx: &mut Transaction, topic_id: &TopicId) -> Result<usize> {
        let epoch_key = Self::key_id(TOPIC_EPOCH_PREFIX, topic_id);
        let epoch: u64 = Self::tx_get(tx, &self.records, epoch_key.as_slice())?.unwrap_or_default();
        let next_epoch = epoch
            .checked_add(1)
            .ok_or_else(|| Error::Storage("topic data epoch overflow".into()))?;
        Self::tx_put(tx, &self.records, epoch_key, &next_epoch)?;
        let (removed, _) = self.tx_remove_ops(tx, topic_id, usize::MAX)?;
        for prefix in [
            b"h".as_slice(),
            b"ac".as_slice(),
            b"fp".as_slice(),
            b"mg".as_slice(),
            b"ts".as_slice(),
        ] {
            tx.remove(&self.records, Self::key_id(prefix, topic_id))?;
        }
        // Actor index/tip, sync status and clock nodes share a `<prefix><topic>` layout.
        for prefix in [
            b"as".as_slice(),
            b"at".as_slice(),
            b"ss".as_slice(),
            CLOCK_NODE,
        ] {
            let scan = [prefix, topic_id.as_ref()].concat();
            let mut keys = Vec::new();
            for item in Readable::prefix(tx, &self.records, scan) {
                let (key, _) = item.into_inner()?;
                keys.push(key.to_vec());
            }
            for key in keys {
                tx.remove(&self.records, key)?;
            }
        }
        // Acks and obligations key topic first, so both are prefix deletes.
        Self::tx_remove_prefix(
            tx,
            &self.records,
            &[PEER_ACK_PREFIX, topic_id.as_ref()].concat(),
        )?;
        Self::tx_remove_prefix(
            tx,
            &self.records,
            &[OBLIGATION_PREFIX, topic_id.as_ref()].concat(),
        )?;
        Self::tx_reset_pending(tx, &self.records, topic_id)?;
        Ok(removed)
    }
}

impl Storage for DatabaseStorage {
    fn read_snapshot<R>(&self, read: impl FnOnce(&dyn SnapshotRead) -> Result<R>) -> Result<R> {
        let (stamp, tx) = self.stamped()?;
        read(&DatabaseSnapshot {
            stamp,
            tx,
            store: self,
            shown: Default::default(),
            counted: Default::default(),
        })
    }
    fn put_admitted_batch(&self, batch: AdmittedBatch) -> Result<()> {
        if self.shares_syncs() {
            return self.admit_grouped(vec![batch]);
        }
        self.transaction_once(|tx| self.tx_admit_batch(tx, &batch))
    }
    fn put_admitted_batches(&self, batches: Vec<AdmittedBatch>) -> Result<()> {
        if batches.is_empty() {
            return Ok(());
        }
        if self.shares_syncs() {
            return self.admit_grouped(batches);
        }
        self.admit_members(&[(0, &batches)])
            .map_err(|(_, error)| error)
    }
    /// A namespace view commits alone, since its fence belongs to one session.
    fn shares_syncs(&self) -> bool {
        self.namespace.is_none()
            && self.durability != Durability::Buffer
            && !self.db.strengths().cheap_syncs
    }

    fn joins_topics(&self) -> bool {
        self.namespace.is_none()
    }

    fn reset_topic_and_admit(
        &self,
        topic_id: &TopicId,
        expected_topic_state: &TopicState,
        batch: AdmittedBatch,
        eviction: Option<&TopicEviction>,
    ) -> Result<usize> {
        if batch.topic_id != *topic_id {
            return Err(Error::TopicMismatch);
        }
        // A namespace holds one candidate branch; replacing it is the node's decision.
        if self.namespace.is_some() {
            return Err(Error::StaleIncarnation);
        }
        self.transaction_once(|tx| self.tx_reset_admit(tx, expected_topic_state, &batch, eviction))
    }

    fn seal_topic(&self, topic_id: &TopicId) -> Result<bool> {
        let key = Self::key_id(SEALED_TOPIC_PREFIX, topic_id);
        self.transaction(|tx| {
            if Self::tx_get::<bool>(tx, &self.records, key.as_slice())?.is_some() {
                return Ok(false);
            }
            Self::tx_put(tx, &self.records, key.clone(), &true)?;
            Ok(true)
        })
    }

    fn unseal_topic(&self, topic_id: &TopicId) -> Result<bool> {
        let key = Self::key_id(SEALED_TOPIC_PREFIX, topic_id);
        self.transaction(|tx| {
            if Self::tx_get::<bool>(tx, &self.records, key.as_slice())?.is_none() {
                return Ok(false);
            }
            tx.remove(&self.records, key.clone())?;
            Ok(true)
        })
    }

    fn pending_evictions(&self) -> Result<Vec<TopicEviction>> {
        let mut out = Vec::new();
        for item in Readable::prefix(&self.snapshot()?, &self.records, EVICTION_PREFIX) {
            let (_, value) = item.into_inner()?;
            out.push(postcard::from_bytes(value.as_ref())?);
        }
        Ok(out)
    }

    fn clear_eviction(&self, key: &EvictionKey) -> Result<()> {
        self.transaction(|tx| {
            tx.remove(&self.records, Self::key_id(EVICTION_PREFIX, key))?;
            Ok(())
        })
    }
    fn get_op(&self, id: &OpId) -> Result<Option<Op>> {
        self.counters.count_op();
        let (stamp, read_tx) = self.stamped()?;
        let op: Option<Op> = Self::tx_get(&read_tx, &self.records, Self::key_id(b"o", id))?;
        match op {
            Some(op) if self.shown((stamp, &read_tx), &op.signed.body.topic_id)? => Ok(Some(op)),
            _ => Ok(None),
        }
    }
    fn get_meta(&self, id: &OpId) -> Result<Option<OpMeta>> {
        self.counters.count_meta();
        let (stamp, read_tx) = self.stamped()?;
        let stored: Option<StoredMeta> =
            Self::tx_get(&read_tx, &self.records, Self::key_id(b"m", id))?;
        match stored {
            Some(stored) if self.shown((stamp, &read_tx), &stored.topic_id)? => {
                self.loaded_meta(&read_tx, &self.records, stored).map(Some)
            }
            _ => Ok(None),
        }
    }
    fn get_header(&self, id: &OpId) -> Result<Option<OpHeader>> {
        match self.held_head(id) {
            Some((header, _)) => Ok(Some(header)),
            None => self.read_snapshot(|read| read.get_header(id)),
        }
    }
    fn get_observation(&self, id: &OpId) -> Result<Option<(OpHeader, ActorClock)>> {
        match self.held_head(id) {
            Some(head) => Ok(Some(head)),
            None => self.read_snapshot(|read| read.get_observation(id)),
        }
    }
    fn get_position(&self, id: &OpId) -> Result<Option<OpPosition>> {
        self.counters.count_meta();
        let (stamp, read_tx) = self.stamped()?;
        let prefix: Option<MetaPrefix> =
            Self::tx_get(&read_tx, &self.records, Self::key_id(b"m", id))?;
        match prefix {
            Some(prefix) if self.shown((stamp, &read_tx), &prefix.topic_id)? => {
                Ok(Some(prefix.into()))
            }
            _ => Ok(None),
        }
    }
    fn dep_resolvable(&self, id: &OpId) -> Result<bool> {
        if self.held_head(id).is_some() {
            return Ok(true);
        }
        let (stamp, read_tx) = self.stamped()?;
        match Self::read_resolvable(&read_tx, &self.records, id)? {
            Some(topic_id) => self.shown((stamp, &read_tx), &topic_id),
            None => Ok(false),
        }
    }
    fn list_ops(&self, topic_id: &TopicId) -> Result<Vec<Op>> {
        let (stamp, read_tx) = self.stamped()?;
        if !self.shown((stamp, &read_tx), topic_id)? {
            return Ok(Vec::new());
        }
        let prefix = [b"to".as_slice(), topic_id.as_ref()].concat();
        let mut out = Vec::new();
        for item in Readable::prefix(&read_tx, &self.records, prefix) {
            let (key, _) = item.into_inner()?;
            let id = Self::id_from_key(key.as_ref(), 2 + TopicId::LEN)?;
            let value = Readable::get(&read_tx, &self.records, Self::key_id(b"o", &id))?
                .ok_or_else(|| Error::Storage(format!("missing op indexed for topic: {id}")))?;
            out.push(postcard::from_bytes(value.as_ref())?);
        }
        Ok(out)
    }
    fn list_op_ids(&self, topic_id: &TopicId) -> Result<BTreeSet<OpId>> {
        let (stamp, read_tx) = self.stamped()?;
        if !self.shown((stamp, &read_tx), topic_id)? {
            return Ok(BTreeSet::new());
        }
        Self::read_topic_ids(&read_tx, &self.records, topic_id)
    }
    fn heads(&self, topic_id: &TopicId) -> Result<BTreeSet<OpId>> {
        if let Some(rows) = self.current_rows(topic_id)? {
            return Ok(rows.state.heads.clone());
        }
        Ok(self.get(Self::key_id(b"h", topic_id))?.unwrap_or_default())
    }
    fn children(&self, op_id: &OpId) -> Result<BTreeSet<OpId>> {
        let (stamp, read_tx) = self.stamped()?;
        let prefix = [b"ch".as_slice(), op_id.as_ref()].concat();
        let mut out = BTreeSet::new();
        for item in Readable::prefix(&read_tx, &self.records, prefix) {
            let (key, _) = item.into_inner()?;
            out.insert(Self::id_from_key(key.as_ref(), 2 + OpId::LEN)?);
        }
        if self.namespace.is_some() || out.is_empty() {
            return Ok(out);
        }
        // An edge and both ends share one topic; either end's metadata names it,
        // and a damaged end may have lost its own.
        let topic_of = |id: &OpId| -> Result<Option<TopicId>> {
            Ok(
                Self::tx_get::<MetaPrefix>(&read_tx, &self.records, Self::key_id(b"m", id))?
                    .map(|meta| meta.topic_id),
            )
        };
        if let Some(topic_id) = topic_of(op_id)? {
            return Ok(if self.shown((stamp, &read_tx), &topic_id)? {
                out
            } else {
                BTreeSet::new()
            });
        }
        let mut shown = BTreeSet::new();
        for child in out {
            if let Some(topic_id) = topic_of(&child)?
                && self.shown((stamp, &read_tx), &topic_id)?
            {
                shown.insert(child);
            }
        }
        Ok(shown)
    }
    fn actor_tip(&self, topic_id: &TopicId, actor_id: &ActorId) -> Result<Option<(u64, OpId)>> {
        if let Some(rows) = self.current_rows(topic_id)? {
            return Ok(rows.tips.get(actor_id).copied());
        }
        let (stamp, read_tx) = self.stamped()?;
        if !self.shown((stamp, &read_tx), topic_id)? {
            return Ok(None);
        }
        let key = [b"at".as_slice(), topic_id.as_ref(), actor_id.as_ref()].concat();
        Self::tx_get(&read_tx, &self.records, key)
    }
    fn actor_index(
        &self,
        topic_id: &TopicId,
        actor_id: &ActorId,
        seq: u64,
    ) -> Result<Option<OpId>> {
        // No admitted op of an actor is above its tip.
        if let Some(rows) = self.current_rows(topic_id)? {
            match rows.tips.get(actor_id) {
                Some((tip, id)) if *tip == seq => return Ok(Some(*id)),
                Some((tip, _)) if *tip > seq => {}
                _ => return Ok(None),
            }
        }
        let (stamp, read_tx) = self.stamped()?;
        if !self.shown((stamp, &read_tx), topic_id)? {
            return Ok(None);
        }
        let key = [
            b"as".as_slice(),
            topic_id.as_ref(),
            actor_id.as_ref(),
            &seq.to_be_bytes(),
        ]
        .concat();
        Self::tx_get(&read_tx, &self.records, key)
    }
    fn actor_range(
        &self,
        topic_id: &TopicId,
        actor_id: &ActorId,
        after: u64,
        limit: usize,
    ) -> Result<Vec<(u64, OpId)>> {
        let (stamp, read_tx) = self.stamped()?;
        if !self.shown((stamp, &read_tx), topic_id)? {
            return Ok(Vec::new());
        }
        let out =
            Self::read_actor_range(&read_tx, &self.records, (topic_id, actor_id), after, limit)?;
        self.counters.count_index(out.len());
        Ok(out)
    }
    fn actor_clock(&self, topic_id: &TopicId) -> Result<ActorClock> {
        if let Some(rows) = self.current_rows(topic_id)? {
            return Ok(rows.clock.clone());
        }
        Ok(self.get(Self::key_id(b"ac", topic_id))?.unwrap_or_default())
    }
    fn topic_fingerprint(&self, topic_id: &TopicId) -> Result<[u8; 32]> {
        if let Some(rows) = self.current_rows(topic_id)? {
            return Ok(rows.fingerprint);
        }
        match self.get(Self::key_id(b"fp", topic_id))? {
            Some(fingerprint) => Ok(fingerprint),
            None => topic_fingerprint_for(&self.heads(topic_id)?, &self.actor_clock(topic_id)?),
        }
    }
    fn max_generation(&self, topic_id: &TopicId) -> Result<u64> {
        if let Some(rows) = self.current_rows(topic_id)? {
            return Ok(rows.generation);
        }
        Ok(self.get(Self::key_id(b"mg", topic_id))?.unwrap_or_default())
    }
    fn topic_state(&self, topic_id: &TopicId) -> Result<Option<TopicState>> {
        if let Some(rows) = self.current_rows(topic_id)? {
            return Ok(Some(rows.state.clone()));
        }
        let read_tx = self.snapshot()?;
        let Some(value) = Readable::get(&read_tx, &self.records, Self::key_id(b"ts", topic_id))?
        else {
            return Ok(None);
        };
        let mut state: TopicState = postcard::from_bytes(value.as_ref())?;
        state.heads = Readable::get(&read_tx, &self.records, Self::key_id(b"h", topic_id))?
            .map(|value| postcard::from_bytes(value.as_ref()))
            .transpose()?
            .unwrap_or_default();
        Ok(Some(state))
    }
    fn list_topics(&self) -> Result<Vec<TopicInfo>> {
        // v0 keeps this simple: scan durable topic records instead of maintaining a second index.
        let mut out = Vec::new();
        for item in Readable::prefix(&self.snapshot()?, &self.records, b"ts") {
            let value = item.value()?;
            let s: TopicState = postcard::from_bytes(value.as_ref())?;
            out.push(TopicInfo {
                topic_id: s.topic_id,
                event_type_id: s.event_type_id,
                genesis: s.genesis,
            });
        }
        Ok(out)
    }
    fn topic_view(
        &self,
        topic_id: &TopicId,
        peer_id: Option<&PeerId>,
    ) -> Result<Option<TopicView>> {
        if peer_id.is_none()
            && let Some(view) = self.held_view(topic_id)
        {
            return Ok(Some(view));
        }
        let (stamp, read_tx) = self.stamped()?;
        self.view_at((stamp, &read_tx), topic_id, peer_id)
    }
    fn peer_reached_op(&self, peer_id: &PeerId, op_id: &OpId) -> Result<bool> {
        let read_tx = self.snapshot()?;
        let Some((meta, genesis)) = Self::read_op_branch(&read_tx, &self.records, op_id)? else {
            return Ok(false);
        };
        let ack: Option<PeerAck> = Self::tx_get(
            &read_tx,
            &self.records,
            Self::ack_key(&meta.topic_id, peer_id),
        )?;
        Ok(ack.is_some_and(|ack| ack_reached_op(&ack, genesis, op_id, &meta.into())))
    }
    fn peers_reached_op(&self, op_id: &OpId) -> Result<Vec<PeerId>> {
        let read_tx = self.snapshot()?;
        let Some((meta, genesis)) = Self::read_op_branch(&read_tx, &self.records, op_id)? else {
            return Ok(Vec::new());
        };
        let mut peers = Vec::new();
        let prefix = [PEER_ACK_PREFIX, meta.topic_id.as_ref()].concat();
        let position = meta.into();
        for item in Readable::prefix(&read_tx, &self.records, prefix) {
            let value = item.value()?;
            let ack: PeerAck = postcard::from_bytes(value.as_ref())?;
            if ack_reached_op(&ack, genesis, op_id, &position) {
                peers.push(ack.peer_id);
            }
        }
        peers.sort();
        Ok(peers)
    }
    fn put_pending_op(&self, source_peer: PeerId, op: Op, meta: OpMeta) -> Result<()> {
        self.put_pending_bound(source_peer, op, meta, None)
    }
    fn put_pending_bound(
        &self,
        source_peer: PeerId,
        op: Op,
        meta: OpMeta,
        genesis: Option<OpId>,
    ) -> Result<()> {
        self.transaction_kind(false, Durability::Buffer, |tx| {
            self.tx_put_bound(tx, source_peer, &op, &meta, genesis)
        })
    }
    fn pending_waiters(&self, dep_id: &OpId) -> Result<Vec<(PeerId, Op)>> {
        self.read_pending_waiters(dep_id)
    }
    fn ready_pending_after(&self, after: Option<&OpId>, limit: usize) -> Result<Vec<(PeerId, Op)>> {
        self.read_ready_after(after, limit)
    }
    fn pending_missing_deps(&self, topic_id: &TopicId) -> Result<BTreeSet<OpId>> {
        let (stamp, read_tx) = self.stamped()?;
        self.waits_at((stamp, &read_tx), topic_id)
            .map(std::sync::Arc::unwrap_or_clone)
    }
    fn is_pending(&self, op_id: &OpId) -> Result<bool> {
        Ok(Self::tx_pending_record(&self.snapshot()?, &self.records, op_id)?.is_some())
    }
    fn remove_pending_op(&self, op_id: &OpId) -> Result<()> {
        self.transaction_relearned(|tx| Self::tx_remove_pending(tx, &self.records, op_id))
    }
    fn expire_pending(&self, now_ms: u64, max_idle_ms: u64) -> Result<usize> {
        self.expire_pending_ops(now_ms, max_idle_ms)
    }
    fn purge_pending_waiters(&self, dep_id: &OpId) -> Result<usize> {
        self.transaction(|tx| Self::tx_purge_waiters(tx, &self.records, dep_id))
    }
    fn reject_pending_subtree(&self, op_id: &OpId) -> Result<usize> {
        // The markers, the root and its closure share one transaction, so no
        // reader sees the root gone while its waiters still hold quota.
        self.transaction(|tx| Self::tx_reject_subtree(tx, &self.records, op_id))
    }
    fn peer_ack(&self, peer_id: &PeerId, topic_id: &TopicId) -> Result<Option<PeerAck>> {
        self.get(Self::ack_key(topic_id, peer_id))
    }
    fn peer_acks(&self, topic_id: &TopicId) -> Result<Vec<PeerAck>> {
        let mut out = Vec::new();
        let read_tx = self.snapshot()?;
        let prefix = [PEER_ACK_PREFIX, topic_id.as_ref()].concat();
        for item in Readable::prefix(&read_tx, &self.records, prefix) {
            out.push(postcard::from_bytes(item.value()?.as_ref())?);
        }
        Ok(out)
    }
    fn put_sync_obligation(
        &self,
        obligation: SyncObligation,
        expected_genesis: Option<OpId>,
    ) -> Result<()> {
        self.transaction(|tx| {
            let state: Option<TopicState> =
                Self::tx_get(tx, &self.records, Self::key_id(b"ts", &obligation.topic_id))?;
            branch_matches(state.as_ref(), expected_genesis)?;
            Self::tx_put_obligation(tx, &self.records, &obligation)
        })
    }

    fn all_sync_obligations(&self) -> Result<Vec<SyncObligation>> {
        let mut out = Vec::new();
        let read_tx = self.snapshot()?;
        for item in Readable::prefix(&read_tx, &self.records, OBLIGATION_PREFIX) {
            let (key, value) = item.into_inner()?;
            if key.len() != OBLIGATION_KEY_LEN {
                continue;
            }
            out.push(postcard::from_bytes(value.as_ref())?);
        }
        self.counters.count_obligations(out.len());
        Ok(out)
    }

    fn apply_peer_ack(&self, ack: PeerAck) -> Result<usize> {
        self.transaction_relearned(|tx| {
            let commit = Self::tx_ack_commit(tx, &self.records, &ack)??;
            Self::tx_apply_ack(tx, &self.records, &ack, commit)
        })
    }

    fn apply_peer_acks(&self, acks: Vec<PeerAck>) -> Result<Vec<Result<usize>>> {
        if acks.is_empty() {
            return Ok(Vec::new());
        }
        self.transaction_relearned(|tx| {
            let mut results = Vec::with_capacity(acks.len());
            for ack in &acks {
                match Self::tx_ack_commit(tx, &self.records, ack)? {
                    // A backend failure after this ack's writes were staged
                    // aborts the transaction, so none of the batch commits.
                    Ok(commit) => {
                        let cleared = Self::tx_apply_ack(tx, &self.records, ack, commit)?;
                        results.push(Ok(cleared));
                    }
                    Err(rejected) => results.push(Err(rejected)),
                }
            }
            Ok(results)
        })
    }

    fn sync_obligations(
        &self,
        peer_id: &PeerId,
        topic_id: &TopicId,
    ) -> Result<Vec<SyncObligation>> {
        let prefix = Self::obligation_prefix(topic_id, peer_id);
        let mut out = Vec::new();
        let read_tx = self.snapshot()?;
        for item in Readable::prefix(&read_tx, &self.records, prefix) {
            let value = item.value()?;
            out.push(postcard::from_bytes(value.as_ref())?);
        }
        self.counters.count_obligations(out.len());
        Ok(out)
    }

    fn sync_obligation_count(&self, peer_id: &PeerId, topic_id: &TopicId) -> Result<usize> {
        let read_tx = self.snapshot()?;
        let mut count = 0;
        for key in Self::obligation_keys(topic_id, peer_id) {
            count += usize::from(Readable::contains_key(&read_tx, &self.records, key)?);
        }
        Ok(count)
    }

    fn has_sync_obligations(&self, peer_id: &PeerId, topic_id: &TopicId) -> Result<bool> {
        Self::owes_work(&self.snapshot()?, &self.records, topic_id, peer_id)
    }

    fn next_attempt_epoch(&self) -> Result<u64> {
        self.transaction(|tx| {
            let epoch = Self::tx_get::<u64>(tx, &self.records, ATTEMPT_EPOCH_KEY)?
                .unwrap_or_default()
                .checked_add(1)
                .ok_or_else(|| Error::Storage("attempt epoch overflow".into()))?;
            Self::tx_put(tx, &self.records, ATTEMPT_EPOCH_KEY, &epoch)?;
            Ok(epoch)
        })
    }

    fn put_sync_status(&self, status: SyncPeerStatus) -> Result<()> {
        self.replace_status(status)
    }

    fn update_sync_status(
        &self,
        peer_id: &PeerId,
        topic_id: &TopicId,
        update: &SyncStatusUpdate,
    ) -> Result<SyncPeerStatus> {
        self.update_status((*topic_id, *peer_id), update)
    }

    fn save_statuses(&self) -> Result<()> {
        self.store_statuses()
    }

    fn forget_rows(&self) {
        if let Some(cache) = &self.cache {
            cache.clear();
        }
    }

    fn statuses_due(&self) -> bool {
        let now = std::time::Instant::now();
        self.statuses.as_ref().is_some_and(|book| book.is_due(now))
    }

    fn topic_obligation_counts(&self, topic_id: &TopicId) -> Result<BTreeMap<PeerId, usize>> {
        let mut counts = BTreeMap::new();
        let read_tx = self.snapshot()?;
        let prefix = [OBLIGATION_PREFIX, topic_id.as_ref()].concat();
        for item in Readable::prefix(&read_tx, &self.records, prefix) {
            let key = item.key()?;
            let peer = key
                .get(2 + TopicId::LEN..2 + TopicId::LEN + PeerId::LEN)
                .and_then(|bytes| <[u8; 32]>::try_from(bytes).ok())
                .ok_or_else(|| Error::Storage("corrupt obligation key".into()))?;
            *counts.entry(PeerId::from_bytes(peer)).or_default() += 1;
        }
        Ok(counts)
    }

    fn clear_peer_sync_state(
        &self,
        peer_id: &PeerId,
        topic_id: &TopicId,
        expected_genesis: Option<OpId>,
    ) -> Result<usize> {
        self.transaction(|tx| {
            let state: Option<TopicState> =
                Self::tx_get(tx, &self.records, Self::key_id(b"ts", topic_id))?;
            if !peer_departed(state.as_ref(), peer_id, expected_genesis) {
                return Ok(0);
            }
            let cleared = Self::tx_remove_prefix(
                tx,
                &self.records,
                &Self::obligation_prefix(topic_id, peer_id),
            )?;
            tx.remove(
                &self.records,
                [b"ss".as_slice(), topic_id.as_ref(), peer_id.as_ref()].concat(),
            )?;
            tx.remove(&self.records, Self::ack_key(topic_id, peer_id))?;
            Ok(cleared)
        })
    }

    fn sync_statuses(&self, topic_id: &TopicId) -> Result<Vec<SyncPeerStatus>> {
        self.read_statuses(topic_id)
    }

    fn reset_topic(&self, topic_id: &TopicId) -> Result<usize> {
        self.transaction(|tx| self.tx_reset_topic(tx, topic_id))
    }

    fn staging_limits(&self) -> StagingLimits {
        self.limits
    }

    fn provisional_topics(&self) -> Result<Vec<ProvisionalTopic>> {
        self.read_provisional_topics()
    }

    fn open_provisional(
        &self,
        source: PeerId,
        topic_id: TopicId,
        genesis: OpId,
        now_ms: u64,
    ) -> Result<ProvisionalTopic> {
        self.open_namespace(source, topic_id, genesis, now_ms)
    }

    fn provisional_store(&self, provisional: &ProvisionalTopic) -> Result<Option<Self>> {
        self.namespace_store(provisional)
    }

    fn stored_bytes(&self) -> Result<u64> {
        let read_tx = self.snapshot()?;
        let admitted: u64 =
            Self::tx_get(&read_tx, &self.records, ADMITTED_BYTES)?.unwrap_or_default();
        Ok(admitted + Self::tx_pending_bytes(&read_tx, &self.records)?)
    }

    fn touch_provisional(&self, provisional: &ProvisionalTopic, now_ms: u64) -> Result<()> {
        self.touch_namespace(provisional, now_ms)
    }

    fn activate_provisional(
        &self,
        provisional: &ProvisionalTopic,
        expected: &TopicState,
        effects: AdmissionEffects,
    ) -> Result<()> {
        self.activate_namespace(provisional, expected, &effects)
    }

    fn discard_provisional(&self, provisional: &ProvisionalTopic) -> Result<bool> {
        self.discard_namespace(provisional)
    }
}

/// A stored [`OpMeta`]: a small observed clock held inline, a larger one
/// named by the hash of its root node, whose nodes the op's topic keeps under
/// [`CLOCK_NODE`].
#[derive(Serialize, Deserialize)]
struct StoredMeta {
    id: OpId,
    topic_id: TopicId,
    author: PeerId,
    actor_id: ActorId,
    actor_seq: u64,
    actor_prev: Option<OpId>,
    deps: BTreeSet<OpId>,
    generation: u64,
    observed_clock: StoredClock,
    ready: bool,
    missing_deps: BTreeSet<OpId>,
}

#[derive(Serialize)]
struct MetaWrite<'a> {
    id: OpId,
    topic_id: TopicId,
    author: PeerId,
    actor_id: ActorId,
    actor_seq: u64,
    actor_prev: Option<OpId>,
    deps: &'a BTreeSet<OpId>,
    generation: u64,
    observed_clock: StoredClock,
    ready: bool,
    missing_deps: &'a BTreeSet<OpId>,
}

#[derive(Serialize, Deserialize)]
enum StoredClock {
    Inline(ActorClock),
    Nodes([u8; 32]),
}

/// Entries a stored clock holds inline at most. Each op's record stays within
/// a fixed size, and a small clock costs no node records to write, read or copy.
const INLINE_CLOCK_ENTRIES: usize = 32;

/// The next metadata records the schema 2 upgrade rewrites: those after `after`.
#[derive(Default, Serialize, Deserialize)]
struct ClockMigration {
    after: Option<Vec<u8>>,
}

/// Clock nodes, by topic and node hash. Nodes are immutable and shared by
/// every clock of the topic that holds them; a topic reset removes them.
pub(super) const CLOCK_NODE: &[u8] = b"cn";

fn clock_node_key(topic_id: &TopicId, hash: &[u8; 32]) -> Vec<u8> {
    [CLOCK_NODE, topic_id.as_ref(), hash].concat()
}

impl DatabaseStorage {
    /// Store `meta` in `records`, a large observed clock with the nodes
    /// `records` does not hold yet, in the same transaction.
    pub(super) fn tx_put_meta(
        &self,
        tx: &mut Transaction,
        records: &Keyspace,
        meta: &OpMeta,
    ) -> Result<()> {
        let observed_clock = match meta.observed_clock.root_hash() {
            Some(root) if meta.observed_clock.len() > INLINE_CLOCK_ENTRIES => {
                meta.observed_clock.visit_nodes(|record| {
                    let key = clock_node_key(&meta.topic_id, &record.hash);
                    if Readable::contains_key(tx, records, &key)? {
                        return Ok(true);
                    }
                    Self::tx_put(tx, records, key, &record)?;
                    Ok(false)
                })?;
                self.clocks.keep(&meta.observed_clock);
                StoredClock::Nodes(root)
            }
            _ => StoredClock::Inline(meta.observed_clock.clone()),
        };
        let stored = MetaWrite {
            id: meta.id,
            topic_id: meta.topic_id,
            author: meta.author,
            actor_id: meta.actor_id,
            actor_seq: meta.actor_seq,
            actor_prev: meta.actor_prev,
            deps: &meta.deps,
            generation: meta.generation,
            observed_clock,
            ready: meta.ready,
            missing_deps: &meta.missing_deps,
        };
        Self::tx_put(tx, records, Self::key_id(b"m", &meta.id), &stored)?;
        Ok(())
    }

    /// Validate a copied clock against this activation's persisted node view.
    pub(super) fn validate_meta(
        tx: &impl Readable,
        records: &Keyspace,
        topic: &TopicId,
        bytes: &[u8],
        cache: &mut crate::clock::scan::ClockScan,
    ) -> Result<()> {
        let (header, tail) = header_tail(bytes)?;
        if header.topic_id != *topic {
            return Err(Error::TopicMismatch);
        }
        if let Some(root) = validation_root(tail)? {
            cache.validate(root, |hash| {
                Ok(Readable::get(tx, records, clock_node_key(topic, hash))?
                    .map(|bytes| bytes.to_vec()))
            })?;
        }
        Ok(())
    }

    fn loaded_clock(
        &self,
        tx: &impl Readable,
        records: &Keyspace,
        topic: &TopicId,
        stored: StoredClock,
    ) -> Result<ActorClock> {
        let clock = match stored {
            StoredClock::Nodes(root) => {
                let clock = ActorClock::load(&root, &self.clocks, |hash| {
                    Ok(Readable::get(tx, records, clock_node_key(topic, hash))?
                        .map(|bytes| bytes.to_vec()))
                })?;
                self.clocks.keep(&clock);
                clock
            }
            StoredClock::Inline(clock) => clock,
        };
        Ok(clock)
    }

    /// `stored` with its observed clock loaded from the nodes `records` holds.
    fn loaded_meta(
        &self,
        tx: &impl Readable,
        records: &Keyspace,
        stored: StoredMeta,
    ) -> Result<OpMeta> {
        let observed_clock =
            self.loaded_clock(tx, records, &stored.topic_id, stored.observed_clock)?;
        Ok(OpMeta {
            id: stored.id,
            topic_id: stored.topic_id,
            author: stored.author,
            actor_id: stored.actor_id,
            actor_seq: stored.actor_seq,
            actor_prev: stored.actor_prev,
            deps: stored.deps,
            generation: stored.generation,
            observed_clock,
            ready: stored.ready,
            missing_deps: stored.missing_deps,
        })
    }
}

/// Rewrite every metadata record of `records` in the schema 1 layout,
/// which held every clock entry, and drop the clock nodes, as an old store has.
#[cfg(test)]
pub(crate) fn write_legacy_metas(
    tx: &mut commonstorage::WriteTransaction,
    records: &Keyspace,
) -> Result<()> {
    let cache = crate::clock::store::ClockCache::default();
    let mut legacy = Vec::new();
    for item in Readable::prefix(tx, records, b"m") {
        let (key, value) = item.into_inner()?;
        if key.len() != 1 + OpId::LEN {
            continue;
        }
        let stored: StoredMeta = postcard::from_bytes(value.as_ref())?;
        let observed_clock = match stored.observed_clock {
            StoredClock::Inline(clock) => clock,
            StoredClock::Nodes(root) => ActorClock::load(&root, &cache, |hash| {
                Ok(
                    Readable::get(tx, records, clock_node_key(&stored.topic_id, hash))?
                        .map(|bytes| bytes.to_vec()),
                )
            })?,
        };
        let meta = OpMeta {
            id: stored.id,
            topic_id: stored.topic_id,
            author: stored.author,
            actor_id: stored.actor_id,
            actor_seq: stored.actor_seq,
            actor_prev: stored.actor_prev,
            deps: stored.deps,
            generation: stored.generation,
            observed_clock,
            ready: stored.ready,
            missing_deps: stored.missing_deps,
        };
        legacy.push((key.to_vec(), postcard::to_allocvec(&meta)?));
    }
    let nodes = Readable::prefix(tx, records, CLOCK_NODE)
        .map(|item| Ok(item.key()?.to_vec()))
        .collect::<Result<Vec<_>>>()?;
    for key in nodes {
        tx.remove(records, key);
    }
    for (key, value) in legacy {
        tx.insert(records, key, value);
    }
    Ok(())
}

/// The leading fields of a [`StoredMeta`], in its field order. Postcard
/// decodes them and leaves the observed clock after them unread.
#[derive(Deserialize)]
struct MetaPrefix {
    _id: OpId,
    topic_id: TopicId,
    _author: PeerId,
    actor_id: ActorId,
    actor_seq: u64,
    actor_prev: Option<OpId>,
    deps: BTreeSet<OpId>,
    generation: u64,
}

#[derive(Deserialize)]
struct HeaderPrefix {
    _id: OpId,
    topic_id: TopicId,
    _author: PeerId,
    actor_id: ActorId,
    actor_seq: u64,
    actor_prev: Option<OpId>,
}

fn decode_header(bytes: &[u8]) -> Result<OpHeader> {
    Ok(header_tail(bytes)?.0)
}

fn header_tail(bytes: &[u8]) -> Result<(OpHeader, &[u8])> {
    let (prefix, rest): (HeaderPrefix, _) = postcard::take_from_bytes(bytes)?;
    let rest = skip_ids(rest)?;
    let (generation, rest): (u64, _) = postcard::take_from_bytes(rest)?;
    Ok((
        OpHeader {
            topic_id: prefix.topic_id,
            actor_id: prefix.actor_id,
            actor_seq: prefix.actor_seq,
            actor_prev: prefix.actor_prev,
            generation,
        },
        rest,
    ))
}

fn skip_ids(bytes: &[u8]) -> Result<&[u8]> {
    let (count, rest): (usize, _) = postcard::take_from_bytes(bytes)?;
    // Dependency IDs are fixed-width arrays in the existing metadata encoding.
    let offset = count
        .checked_mul(OpId::LEN)
        .ok_or_else(|| Error::Decode("dependency length overflow".into()))?;
    rest.get(offset..)
        .ok_or_else(|| Error::Decode("truncated dependency IDs".into()))
}

fn dependency_slice(
    bytes: &[u8],
    cursor: crate::storage::DependencyCursor,
    limit: usize,
) -> Result<Vec<OpId>> {
    let (_, rest): (HeaderPrefix, _) = postcard::take_from_bytes(bytes)?;
    let (count, rest): (usize, _) = postcard::take_from_bytes(rest)?;
    let length = count
        .checked_mul(OpId::LEN)
        .ok_or_else(|| Error::Decode("dependency length overflow".into()))?;
    let ids = rest
        .get(..length)
        .ok_or_else(|| Error::Decode("truncated dependency IDs".into()))?;
    let decode = |index: usize| -> OpId {
        let mut id = [0; OpId::LEN];
        id.copy_from_slice(&ids[index * OpId::LEN..(index + 1) * OpId::LEN]);
        OpId::from_bytes(id)
    };
    if cursor.offset > count
        || (cursor.offset == 0) != cursor.after.is_none()
        || cursor.offset > 0 && cursor.after != Some(decode(cursor.offset - 1))
    {
        return Err(Error::Decode(
            "dependency cursor does not match metadata".into(),
        ));
    }
    let count = limit.min(count - cursor.offset);
    let mut found = Vec::with_capacity(count);
    let mut previous = cursor.after;
    for index in cursor.offset..cursor.offset + count {
        let id = decode(index);
        if previous.is_some_and(|previous| previous >= id) {
            return Err(Error::Decode(
                "stored dependency IDs are not strictly ordered".into(),
            ));
        }
        found.push(id);
        previous = Some(id);
    }
    Ok(found)
}

fn clock_tail(bytes: &[u8]) -> Result<StoredClock> {
    let (clock, rest): (StoredClock, _) = postcard::take_from_bytes(bytes)?;
    let (_, rest): (bool, _) = postcard::take_from_bytes(rest)?;
    skip_ids(rest)?;
    Ok(clock)
}

fn validation_root(bytes: &[u8]) -> Result<Option<&[u8; 32]>> {
    let invalid = || Error::Storage("invalid stored clock encoding".into());
    let (kind, mut rest): (u32, _) = postcard::take_from_bytes(bytes)?;
    let root = match kind {
        0 => {
            let (count, tail): (usize, _) = postcard::take_from_bytes(rest)?;
            rest = tail;
            if count > rest.len() / 33 {
                return Err(invalid());
            }
            for _ in 0..count {
                rest = rest.get(32..).ok_or_else(invalid)?;
                let (_, tail): (u64, _) = postcard::take_from_bytes(rest)?;
                rest = tail;
            }
            None
        }
        1 => {
            let (root, tail) = rest.split_first_chunk::<32>().ok_or_else(invalid)?;
            rest = tail;
            Some(root)
        }
        _ => return Err(invalid()),
    };
    let (_, rest): (bool, _) = postcard::take_from_bytes(rest)?;
    skip_ids(rest)?;
    Ok(root)
}

impl From<MetaPrefix> for OpPosition {
    fn from(prefix: MetaPrefix) -> Self {
        Self {
            topic_id: prefix.topic_id,
            actor_id: prefix.actor_id,
            actor_seq: prefix.actor_seq,
            actor_prev: prefix.actor_prev,
            deps: prefix.deps,
            generation: prefix.generation,
        }
    }
}

/// One read transaction seen through [`SnapshotRead`].
struct DatabaseSnapshot<'a> {
    /// The cache mark taken before `tx` was opened.
    stamp: u64,
    tx: Reading,
    store: &'a DatabaseStorage,
    /// The last topic whose visibility this snapshot read.
    shown: std::cell::Cell<Option<(TopicId, bool)>>,
    counted: std::cell::Cell<Option<(TopicId, usize)>>,
}

impl DatabaseSnapshot<'_> {
    fn sync_record(
        &self,
        prefix: &[u8],
        topic: &TopicId,
        limit: usize,
        reserve: &mut dyn FnMut(crate::storage::SnapshotCharge) -> Result<()>,
    ) -> Result<Option<ByteView>> {
        // The database may allocate an oversized raw value inside get; this envelope
        // bounds admitted records and decoding, not that backend allocation.
        reserve(crate::storage::SnapshotCharge::Read { bytes: limit })?;
        self.store.counters.count_meta();
        let value = Readable::get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(prefix, topic),
        )?;
        if value.as_ref().is_some_and(|value| value.len() > limit) {
            return Err(Error::SyncCapacity(format!(
                "stored sync record exceeds the supported {limit}-byte raw read envelope"
            )));
        }
        Ok(value)
    }

    /// The held position and observed clock of a head this snapshot shows.
    fn held_head(&self, id: &OpId) -> Option<(OpHeader, ActorClock)> {
        self.store.cache.as_ref()?.head(id, self.stamp)
    }

    fn shown(&self, topic_id: &TopicId) -> Result<bool> {
        if let Some((known, shown)) = self.shown.get()
            && known == *topic_id
        {
            return Ok(shown);
        }
        let shown = self.store.shown((self.stamp, &self.tx), topic_id)?;
        self.shown.set(Some((*topic_id, shown)));
        Ok(shown)
    }
}

impl SnapshotRead for DatabaseSnapshot<'_> {
    fn sync_identity(
        &self,
        topic: &TopicId,
        peer: &PeerId,
        reserve: &mut dyn FnMut(crate::storage::SnapshotCharge) -> Result<()>,
    ) -> Result<Option<crate::storage::RequestView>> {
        let limit = (crate::sync::MAX_PAGE_BYTES - 1024) / 2;
        let Some(bytes) = self.sync_record(b"ts", topic, limit, reserve)? else {
            return Ok(None);
        };
        reserve(crate::storage::SnapshotCharge::State {
            entries: bytes.len() / PeerId::LEN + 1,
            workspace: bytes
                .len()
                .saturating_mul(16)
                .saturating_add(size_of::<TopicState>()),
        })?;
        let state: TopicState = postcard::from_bytes(&bytes)?;
        if state.topic_id != *topic {
            return Err(Error::TopicMismatch);
        }
        let member = state.members.contains(peer);
        let epoch = self
            .sync_record(TOPIC_EPOCH_PREFIX, topic, 10, reserve)?
            .map(|bytes| postcard::from_bytes(&bytes))
            .transpose()?
            .unwrap_or_default();
        Ok(Some(crate::storage::RequestView {
            genesis: state.genesis,
            epoch,
            member,
            clock: ActorClock::new(),
        }))
    }

    fn sync_clock(
        &self,
        topic: &TopicId,
        actors: Option<&BTreeSet<ActorId>>,
        reserve: &mut dyn FnMut(crate::storage::SnapshotCharge) -> Result<()>,
    ) -> Result<ActorClock> {
        let limit = (crate::sync::MAX_PAGE_BYTES - 1024) / 2;
        let Some(bytes) = self.sync_record(b"ac", topic, limit, reserve)? else {
            return Ok(ActorClock::new());
        };
        let (entries, rest): (usize, _) = postcard::take_from_bytes(&bytes)?;
        if entries > rest.len() / (ActorId::LEN + 1) {
            return Err(Error::Decode("truncated actor clock".into()));
        }
        let kept = actors.map_or(entries, |actors| actors.len().min(entries));
        let workspace = ActorClock::allocation_bound(kept).saturating_add(
            kept.saturating_mul(4 * size_of::<(ActorId, u64)>() + 128)
                .saturating_add(256),
        );
        reserve(crate::storage::SnapshotCharge::Clock { entries, workspace })?;
        match actors {
            Some(actors) => ActorClock::decode_counted(&bytes, actors).map(|(clock, _)| clock),
            None => postcard::from_bytes(&bytes).map_err(Error::from),
        }
    }

    fn actor_count(&self, topic_id: &TopicId) -> Result<usize> {
        if !self.shown(topic_id)? {
            return Ok(0);
        }
        if let Some((topic, count)) = self.counted.get()
            && topic == *topic_id
        {
            return Ok(count);
        }
        let count = Readable::get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(b"ac", topic_id),
        )?
        .map(|bytes| ActorClock::decode_counted(&bytes, &BTreeSet::new()).map(|(_, count)| count))
        .transpose()?
        .unwrap_or(0);
        self.counted.set(Some((*topic_id, count)));
        Ok(count)
    }
    fn get_reserved_op(
        &self,
        id: &OpId,
        reserve: &mut dyn FnMut(usize) -> Result<()>,
    ) -> Result<Option<Op>> {
        self.store.counters.count_op();
        let Some(bytes) = Readable::get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(b"o", id),
        )?
        else {
            return Ok(None);
        };
        reserve(bytes.len())?;
        let op: Op = postcard::from_bytes(&bytes)?;
        Ok(self.shown(&op.signed.body.topic_id)?.then_some(op))
    }
    fn get_observation(&self, id: &OpId) -> Result<Option<(OpHeader, ActorClock)>> {
        self.store.counters.count_meta();
        if let Some(head) = self.held_head(id) {
            return Ok(Some(head));
        }
        let Some(bytes) = Readable::get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(b"m", id),
        )?
        else {
            return Ok(None);
        };
        let (header, tail) = header_tail(&bytes)?;
        if !self.shown(&header.topic_id)? {
            return Ok(None);
        }
        let clock = clock_tail(tail)?;
        let clock =
            self.store
                .loaded_clock(&self.tx, &self.store.records, &header.topic_id, clock)?;
        Ok(Some((header, clock)))
    }

    fn get_header(&self, id: &OpId) -> Result<Option<OpHeader>> {
        self.store.counters.count_meta();
        if let Some((header, _)) = self.held_head(id) {
            return Ok(Some(header));
        }
        let header = Readable::get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(b"m", id),
        )?
        .map(|bytes| decode_header(&bytes))
        .transpose()?;
        match header {
            Some(header) if self.shown(&header.topic_id)? => Ok(Some(header)),
            _ => Ok(None),
        }
    }

    fn dependency_ids(
        &self,
        id: &OpId,
        cursor: crate::storage::DependencyCursor,
        limit: usize,
    ) -> Result<Option<Vec<OpId>>> {
        if limit == 0 {
            return Err(Error::SyncCapacity(
                "dependency read limit must be positive".into(),
            ));
        }
        self.store.counters.count_meta();
        let Some(bytes) = Readable::get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(b"m", id),
        )?
        else {
            return Ok(None);
        };
        let (header, _) = header_tail(&bytes)?;
        if !self.shown(&header.topic_id)? {
            return Ok(None);
        }
        dependency_slice(&bytes, cursor, limit).map(Some)
    }

    fn request_view(
        &self,
        topic_id: &TopicId,
        peer_id: &PeerId,
        actors: &BTreeSet<ActorId>,
    ) -> Result<Option<crate::storage::RequestView>> {
        let state: Option<TopicState> = DatabaseStorage::tx_get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(b"ts", topic_id),
        )?;
        let Some(state) = state else {
            return Ok(None);
        };
        let epoch = DatabaseStorage::tx_get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(TOPIC_EPOCH_PREFIX, topic_id),
        )?
        .unwrap_or_default();
        let (clock, count) = Readable::get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(b"ac", topic_id),
        )?
        .map(|bytes| ActorClock::decode_counted(&bytes, actors))
        .transpose()?
        .unwrap_or_default();
        self.counted.set(Some((*topic_id, count)));
        Ok(Some(crate::storage::RequestView {
            genesis: state.genesis,
            epoch,
            member: state.members.contains(peer_id),
            clock,
        }))
    }

    fn topic_view(
        &self,
        topic_id: &TopicId,
        peer_id: Option<&PeerId>,
    ) -> Result<Option<TopicView>> {
        self.store
            .view_at((self.stamp, &self.tx), topic_id, peer_id)
    }
    fn get_op(&self, id: &OpId) -> Result<Option<Op>> {
        self.store.counters.count_op();
        let op: Option<Op> = DatabaseStorage::tx_get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(b"o", id),
        )?;
        match op {
            Some(op) if self.shown(&op.signed.body.topic_id)? => Ok(Some(op)),
            _ => Ok(None),
        }
    }
    fn get_meta(&self, id: &OpId) -> Result<Option<OpMeta>> {
        self.store.counters.count_meta();
        let stored: Option<StoredMeta> = DatabaseStorage::tx_get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(b"m", id),
        )?;
        match stored {
            Some(stored) if self.shown(&stored.topic_id)? => self
                .store
                .loaded_meta(&self.tx, &self.store.records, stored)
                .map(Some),
            _ => Ok(None),
        }
    }
    fn get_position(&self, id: &OpId) -> Result<Option<OpPosition>> {
        self.store.counters.count_meta();
        let prefix: Option<MetaPrefix> = DatabaseStorage::tx_get(
            &self.tx,
            &self.store.records,
            DatabaseStorage::key_id(b"m", id),
        )?;
        match prefix {
            Some(prefix) if self.shown(&prefix.topic_id)? => Ok(Some(prefix.into())),
            _ => Ok(None),
        }
    }
    fn dep_resolvable(&self, id: &OpId) -> Result<bool> {
        if self.held_head(id).is_some() {
            return Ok(true);
        }
        match DatabaseStorage::read_resolvable(&self.tx, &self.store.records, id)? {
            Some(topic_id) => self.shown(&topic_id),
            None => Ok(false),
        }
    }
    fn actor_range(
        &self,
        topic_id: &TopicId,
        actor_id: &ActorId,
        after: u64,
        limit: usize,
    ) -> Result<Vec<(u64, OpId)>> {
        if !self.shown(topic_id)? {
            return Ok(Vec::new());
        }
        let out = DatabaseStorage::read_actor_range(
            &self.tx,
            &self.store.records,
            (topic_id, actor_id),
            after,
            limit,
        )?;
        self.store.counters.count_index(out.len());
        Ok(out)
    }
    fn list_op_ids(&self, topic_id: &TopicId) -> Result<BTreeSet<OpId>> {
        if !self.shown(topic_id)? {
            return Ok(BTreeSet::new());
        }
        DatabaseStorage::read_topic_ids(&self.tx, &self.store.records, topic_id)
    }
    fn topic_ids_after(
        &self,
        topic_id: &TopicId,
        after: Option<&OpId>,
        limit: usize,
    ) -> Result<Vec<OpId>> {
        use std::ops::Bound::{Excluded, Included};
        if !self.shown(topic_id)? {
            return Ok(Vec::new());
        }
        let prefix = [b"to".as_slice(), topic_id.as_ref()].concat();
        let start = match after {
            Some(after) => Excluded([prefix.as_slice(), after.as_ref()].concat()),
            None => Included(prefix.clone()),
        };
        let end = Included([prefix.as_slice(), &[u8::MAX; OpId::LEN]].concat());
        let mut ids = Vec::new();
        for item in Readable::range(&self.tx, &self.store.records, (start, end)).take(limit) {
            let (key, _) = item.into_inner()?;
            ids.push(DatabaseStorage::id_from_key(key.as_ref(), prefix.len())?);
        }
        Ok(ids)
    }
}

/// The database `folder` holds, or a new one of the default kind.
fn open_folder(folder: &Path) -> Result<Database> {
    let kind = DatabaseKind::detect(folder)?.unwrap_or_default();
    Ok(Database::open(kind, folder, OpenOptions::new())?)
}

fn clear_satisfied_tx(tx: &mut Transaction, records: &Keyspace, ack: &PeerAck) -> Result<usize> {
    let mut cleared = 0;
    for key in DatabaseStorage::obligation_keys(&ack.topic_id, &ack.peer_id) {
        let Some(obligation) = DatabaseStorage::tx_get::<SyncObligation>(tx, records, &key)? else {
            continue;
        };
        let rest = settled_obligation(&obligation, ack, |id| {
            Ok(DatabaseStorage::tx_get::<MetaPrefix>(
                tx,
                records,
                DatabaseStorage::key_id(b"m", id),
            )?
            .map(OpPosition::from))
        })?;
        match rest {
            Some(rest) if rest == obligation => {}
            Some(rest) => DatabaseStorage::tx_put(tx, records, key, &rest)?,
            None => {
                tx.remove(records, key)?;
                cleared += 1;
            }
        }
    }
    Ok(cleared)
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "fjall")]
    fn replace_state(
        storage: &crate::storage::database::store::DatabaseStorage,
        topic: &crate::TopicId,
        bytes: &[u8],
    ) {
        let mut tx = storage.db.transaction().unwrap();
        tx.insert(
            &storage.records,
            crate::storage::database::store::DatabaseStorage::key_id(b"ts", topic),
            bytes,
        );
        tx.commit().unwrap();
    }

    #[cfg(feature = "fjall")]
    #[test]
    fn malformed_identity_rejected() {
        use crate::Signer;
        use crate::oplog::Oplog;
        use crate::sync::{ActorRangeHint, PageBudget, SyncCredit, SyncEngine, SyncRequest};
        use crate::tests::support::chain_source;

        let directory = tempfile::tempdir().unwrap();
        let storage = DatabaseStorage::open(directory.path()).unwrap();
        let peer = crate::Ed25519Signer::from_bytes(&[197; 32]).peer_id();
        let (source, topic, ops) = chain_source(196, peer);
        let log = Oplog::with_storage(storage.clone());
        log.receive_ops(ops.clone()).unwrap();
        let engine = SyncEngine::new(log, source.peer_id());
        let summary = SyncEngine::new(Oplog::new(), peer).summary(topic).unwrap();
        let credit = SyncCredit::default();
        let budget = PageBudget::from_credit(credit);
        let request = SyncRequest {
            topic_id: topic,
            genesis: Some(ops[0].id),
            known: BTreeSet::new(),
            wants: [ops[1].id].into(),
            actor_range_hints: vec![ActorRangeHint {
                actor_id: ops[0].signed.body.actor_id,
                from_exclusive: 1,
                to_inclusive: 3,
            }],
            credit,
            window: Default::default(),
        };
        let bytes = postcard::to_allocvec(&storage.topic_state(&topic).unwrap().unwrap()).unwrap();
        assert_eq!(bytes.last(), Some(&0));
        let mut invalid_tag = bytes.clone();
        *invalid_tag.last_mut().unwrap() = 2;
        let mut trailing = bytes.clone();
        trailing.push(99);
        assert!(postcard::from_bytes::<TopicState>(&trailing).is_ok());
        for damaged in [&bytes[..bytes.len() - 1], invalid_tag.as_slice()] {
            replace_state(&storage, &topic, damaged);
            for informed in [false, true] {
                let result = if informed {
                    engine.response_with(peer, &request, budget, &summary)
                } else {
                    engine.response_page(peer, &request, budget)
                };
                assert!(
                    matches!(result, Err(Error::Encode(_) | Error::Decode(_))),
                    "{result:?}"
                );
            }
        }
        for compatible in [&bytes, &trailing] {
            replace_state(&storage, &topic, compatible);
            assert!(
                !engine
                    .response_page(peer, &request, budget)
                    .unwrap()
                    .ops
                    .is_empty()
            );
            assert!(
                !engine
                    .response_with(peer, &request, budget, &summary)
                    .unwrap()
                    .ops
                    .is_empty()
            );
        }
    }

    #[cfg(feature = "fjall")]
    #[test]
    fn large_identity_admitted() {
        use crate::oplog::Oplog;
        use crate::sync::{PageBudget, SyncCredit, SyncEngine, SyncRequest};
        use crate::tests::support::Note;
        use crate::{Event, Signer};

        let directory = tempfile::tempdir().unwrap();
        let storage = DatabaseStorage::open(directory.path()).unwrap();
        let signer = crate::Ed25519Signer::from_bytes(&[198; 32]);
        let peer = crate::Ed25519Signer::from_bytes(&[199; 32]).peer_id();
        let topic = TopicId::hash(b"large bounded identity");
        let members = (0_u32..4096)
            .map(|index| PeerId::hash(index.to_le_bytes()))
            .chain([signer.peer_id(), peer]);
        let log = Oplog::with_storage(storage.clone());
        let genesis = log
            .create_topic_genesis(
                topic,
                crate::actor_id_for(topic, signer.peer_id()),
                crate::TopicGenesis::new(Note::TYPE_ID, members),
                &signer,
            )
            .unwrap();
        let engine = SyncEngine::new(log, signer.peer_id());
        let credit = SyncCredit::default();
        let request = SyncRequest {
            topic_id: topic,
            genesis: Some(genesis.id),
            credit,
            wants: [genesis.id].into(),
            known: BTreeSet::new(),
            actor_range_hints: Vec::new(),
            window: Default::default(),
        };
        for informed in [false, true] {
            let before = engine.page_work();
            let budget = PageBudget::from_credit(credit);
            let page = if informed {
                let summary = SyncEngine::new(Oplog::new(), peer).summary(topic).unwrap();
                engine.response_with(peer, &request, budget, &summary)
            } else {
                engine.response_page(peer, &request, budget)
            }
            .unwrap();
            assert_eq!(page.ops, vec![genesis.clone()]);
            assert!(!page.more);
            let after = engine.page_work();
            assert!(after.preparation > before.preparation);
            assert!(after.captured - before.captured <= crate::sync::MAX_PAGE_BYTES as u64);
        }
    }

    #[test]
    fn dependency_corruption_refused() {
        use crate::storage::DependencyCursor;
        use crate::storage::database::store::*;
        let meta = StoredMeta {
            id: OpId::hash(b"dependency slicing"),
            topic_id: TopicId::hash(b"topic"),
            author: PeerId::hash(b"author"),
            actor_id: ActorId::hash(b"actor"),
            actor_seq: 1,
            actor_prev: None,
            deps: [1, 2, 3].map(|byte| OpId::from_bytes([byte; 32])).into(),
            generation: 4,
            observed_clock: StoredClock::Inline(ActorClock::new()),
            ready: true,
            missing_deps: BTreeSet::new(),
        };
        let bytes = postcard::to_allocvec(&meta).unwrap();
        let (_, rest): (HeaderPrefix, _) = postcard::take_from_bytes(&bytes).unwrap();
        let count_start = bytes.len() - rest.len();
        let (_, ids): (usize, _) = postcard::take_from_bytes(rest).unwrap();
        let ids_start = bytes.len() - ids.len();
        let start = DependencyCursor::default();
        assert_eq!(
            dependency_slice(&bytes, start, 1).unwrap(),
            vec![OpId::from_bytes([1; 32])]
        );
        assert!(dependency_slice(&bytes[..ids_start + 95], start, 1).is_err());
        let count = postcard::to_allocvec(&usize::MAX).unwrap();
        let overflow = [&bytes[..count_start], &count, &bytes[ids_start..]].concat();
        assert!(dependency_slice(&overflow, start, 1).is_err());
        for corrupted in [[1, 3, 2], [1, 2, 2]] {
            let mut damaged = bytes.clone();
            for (index, byte) in corrupted.into_iter().enumerate() {
                damaged[ids_start + index * 32..ids_start + (index + 1) * 32].fill(byte);
            }
            let mut cursor = start;
            for _ in 0..2 {
                let page = dependency_slice(&damaged, cursor, 1).unwrap();
                cursor.offset += page.len();
                cursor.after = page.last().copied();
            }
            assert!(dependency_slice(&damaged, cursor, 1).is_err());
        }
        let invalid = DependencyCursor {
            offset: 1,
            after: Some(OpId::from_bytes([9; 32])),
        };
        assert!(dependency_slice(&bytes, invalid, 1).is_err());
        let invalid = DependencyCursor {
            offset: usize::MAX,
            after: Some(OpId::from_bytes([3; 32])),
        };
        assert!(dependency_slice(&bytes, invalid, 1).is_err());
    }

    #[test]
    fn root_matches_clock() {
        use crate::storage::database::store::*;
        for count in [0_u32, 1, 31, 32, 33, 257] {
            let mut clock = ActorClock::new();
            for index in 0..count {
                clock.observe(ActorId::hash(index.to_le_bytes()), u64::from(index));
            }
            for stored in [StoredClock::Inline(clock), StoredClock::Nodes([9; 32])] {
                for ready in [false, true] {
                    let missing = [OpId::hash(b"missing")]
                        .into_iter()
                        .collect::<BTreeSet<_>>();
                    let bytes = postcard::to_allocvec(&(&stored, ready, &missing)).unwrap();
                    let expected = match &stored {
                        StoredClock::Inline(_) => None,
                        StoredClock::Nodes(root) => Some(root),
                    };
                    assert_eq!(validation_root(&bytes).unwrap(), expected);
                    assert!(clock_tail(&bytes).is_ok());
                    for end in 0..bytes.len() {
                        assert!(validation_root(&bytes[..end]).is_err());
                    }
                    let mut invalid = bytes.clone();
                    invalid[postcard::experimental::serialized_size(&stored).unwrap()] = 2;
                    assert!(validation_root(&invalid).is_err());
                    assert!(clock_tail(&invalid).is_err());
                }
            }
        }
        assert!(validation_root(&[2, 0, 0]).is_err());
    }

    #[test]
    fn header_matches_fields() {
        use crate::storage::database::store::*;
        for count in [0, 1, 127, 128, 255, 256, 257, 65_537] {
            let meta = StoredMeta {
                id: OpId::hash(b"header"),
                topic_id: TopicId::hash(b"topic"),
                author: PeerId::hash(b"author"),
                actor_id: ActorId::hash(b"actor"),
                actor_seq: 777,
                actor_prev: Some(OpId::hash(b"previous")),
                deps: (0..count)
                    .map(|n: u64| OpId::hash(n.to_le_bytes()))
                    .collect(),
                generation: 987_654,
                observed_clock: StoredClock::Inline(ActorClock::new()),
                ready: true,
                missing_deps: BTreeSet::new(),
            };
            let bytes = postcard::to_allocvec(&meta).unwrap();
            let borrowed = MetaWrite {
                id: meta.id,
                topic_id: meta.topic_id,
                author: meta.author,
                actor_id: meta.actor_id,
                actor_seq: meta.actor_seq,
                actor_prev: meta.actor_prev,
                deps: &meta.deps,
                generation: meta.generation,
                observed_clock: StoredClock::Inline(ActorClock::new()),
                ready: meta.ready,
                missing_deps: &meta.missing_deps,
            };
            assert_eq!(postcard::to_allocvec(&borrowed).unwrap(), bytes);
            let (_, tail) = header_tail(&bytes).unwrap();
            assert!(clock_tail(tail).is_ok());
            assert!(clock_tail(&tail[..tail.len() - 1]).is_err());
            assert_eq!(
                decode_header(&bytes).unwrap(),
                OpHeader {
                    topic_id: meta.topic_id,
                    actor_id: meta.actor_id,
                    actor_seq: meta.actor_seq,
                    actor_prev: meta.actor_prev,
                    generation: meta.generation,
                }
            );
            let (_, rest): (HeaderPrefix, _) = postcard::take_from_bytes(&bytes).unwrap();
            let (_, ids): (usize, _) = postcard::take_from_bytes(rest).unwrap();
            let before_generation = bytes.len() - ids.len() + count as usize * OpId::LEN;
            assert!(decode_header(&bytes[..before_generation]).is_err());
        }
    }

    use crate::storage::database::store::*;

    #[cfg(feature = "fjall")]
    #[test]
    fn scan_skips_collision() {
        let dir = tempfile::tempdir().unwrap();
        let storage = DatabaseStorage::open(dir.path()).unwrap();
        let mut op_id = [0_u8; OpId::LEN];
        op_id[0] = b'b';
        storage
            .put(DatabaseStorage::key_id(b"o", &OpId::from_bytes(op_id)), &())
            .unwrap();

        let obligation = SyncObligation::repair(
            PeerId::hash(b"collision-peer"),
            TopicId::hash(b"collision-topic"),
            [OpId::hash(b"collision-op")].into(),
        );
        storage
            .put_sync_obligation(obligation.clone(), None)
            .unwrap();

        assert_eq!(
            storage.all_sync_obligations().unwrap(),
            vec![obligation.clone()]
        );
        assert_eq!(storage.reset_topic(&obligation.topic_id).unwrap(), 0);
        assert!(storage.all_sync_obligations().unwrap().is_empty());
    }

    #[test]
    fn failed_read_reported() {
        let mut storage = DatabaseStorage::from_database(Database::memory()).unwrap();
        // A keyspace of another database fails every read, as a damaged file does.
        let foreign = Database::memory().keyspace("records", records_options());
        storage.records = foreign.unwrap();
        let (peer, topic) = (PeerId::hash(b"peer"), TopicId::hash(b"topic"));
        let owed = storage.has_sync_obligations(&peer, &topic);
        assert!(matches!(owed, Err(Error::Database(_))), "{owed:?}");
    }

    #[test]
    fn unapplied_write_continues() {
        let db = Database::memory();
        let storage = DatabaseStorage::from_database(db.clone()).unwrap();
        let busy = commonstorage::Error::new(ErrorKind::Locked, "held by a backup");
        db.fail_next(commonstorage::Failure::BeforeChange, busy);
        let failed = storage.next_attempt_epoch();
        assert!(matches!(failed, Err(Error::Database(_))), "{failed:?}");
        assert!(!storage.storage_usage().unwrap().requires_reopen);
        storage.next_attempt_epoch().unwrap();
    }
}
