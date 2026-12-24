// SPDX-License-Identifier: MIT OR Apache-2.0

use crate::storage::{MemoryStorage, Storage};
use crate::{Ed25519Signer, PeerId, Result};

use crate::node::{Irokle, IrokleBuilder, NodeConfig, WriteConcern};

impl Irokle<MemoryStorage> {
    pub fn builder() -> IrokleBuilder<MemoryStorage> {
        IrokleBuilder {
            storage: MemoryStorage::new(),
            config: NodeConfig::default(),
            signer_explicit: false,
            write_concern_explicit: false,
            #[cfg(feature = "iroh")]
            iroh: Default::default(),
        }
    }

    pub fn new(config: NodeConfig) -> Result<Self> {
        Self::with_storage(MemoryStorage::new(), config)
    }

    pub fn in_memory() -> Result<Self> {
        Self::new(NodeConfig::default())
    }
}

impl<S: Storage> IrokleBuilder<S> {
    pub fn with_storage<T: Storage>(self, storage: T) -> IrokleBuilder<T> {
        IrokleBuilder {
            storage,
            config: self.config,
            signer_explicit: self.signer_explicit,
            write_concern_explicit: self.write_concern_explicit,
            #[cfg(feature = "iroh")]
            iroh: self.iroh,
        }
    }

    pub fn with_config(mut self, config: NodeConfig) -> Self {
        self.config = config;
        self.signer_explicit = true;
        self.write_concern_explicit = true;
        self
    }

    pub fn with_signer(mut self, signer: Ed25519Signer) -> Self {
        self.config.signer = signer;
        self.signer_explicit = true;
        self
    }

    pub fn with_write_concern(mut self, write_concern: WriteConcern) -> Self {
        self.config.default_write_concern = write_concern;
        self.write_concern_explicit = true;
        self
    }

    pub fn with_peer_whitelist<I>(mut self, peer_ids: I) -> Self
    where
        I: IntoIterator<Item = PeerId>,
    {
        self.config.peer_whitelist = Some(peer_ids.into_iter().collect());
        self
    }

    pub fn without_peer_whitelist(mut self) -> Self {
        self.config.peer_whitelist = None;
        self
    }

    /// Numbers the ops of this node in a series of their own. A node restored from a backup needs
    /// a new random one, since its peers may hold later ops than the backup; 0 is the first.
    pub fn with_author_series(mut self, series: u32) -> Self {
        self.config.author_series = series;
        self
    }

    #[cfg(feature = "database")]
    /// Open or create the database of `kind` in the folder `path`, with every commit synced.
    pub fn with_database_path(
        self,
        kind: commonstorage::DatabaseKind,
        path: impl AsRef<std::path::Path>,
    ) -> Result<IrokleBuilder<crate::DatabaseStorage>> {
        let options = commonstorage::OpenOptions::new();
        self.with_database(commonstorage::Database::open(kind, path, options)?)
    }

    #[cfg(feature = "database")]
    pub fn with_database(
        self,
        db: commonstorage::Database,
    ) -> Result<IrokleBuilder<crate::DatabaseStorage>> {
        self.with_database_durability(db, commonstorage::Durability::SyncAll)
    }

    #[cfg(feature = "database")]
    /// Use an existing database with an explicit transaction durability.
    ///
    /// `with_database` uses `SyncAll`; `Buffer` lets the caller set the durability boundary.
    pub fn with_database_durability(
        self,
        db: commonstorage::Database,
        durability: commonstorage::Durability,
    ) -> Result<IrokleBuilder<crate::DatabaseStorage>> {
        let storage = crate::DatabaseStorage::from_database_durability(db, durability)?;
        Ok(self.with_storage(storage))
    }

    pub fn build(self) -> Result<Irokle<S>> {
        #[cfg(feature = "iroh")]
        if self.iroh.endpoint.is_some() {
            return self.build_attached();
        }
        Irokle::with_storage(self.storage, self.config)
    }
}
