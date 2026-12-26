// SPDX-License-Identifier: MIT OR Apache-2.0
//! Signing, verification, and canonical serialization helpers for signed ops.

use crate::{
    error::{Error, Result},
    ids::PeerId,
};
use ed25519_dalek::{Signature, Signer as DalekSigner, SigningKey, VerifyingKey};
use serde::Serialize;

/// Signatures this process made and checked, for measurements.
#[cfg(test)]
pub(crate) static WORK: [std::sync::atomic::AtomicU64; 2] =
    [const { std::sync::atomic::AtomicU64::new(0) }; 2];

pub trait Signer: Send + Sync {
    fn peer_id(&self) -> PeerId;
    fn sign(&self, message: &[u8]) -> Result<Signature>;
    /// Whether every signature is valid for [`Self::peer_id`] by construction. The ops of any
    /// other signer are checked before they are stored.
    fn always_valid(&self) -> bool {
        false
    }
}

#[derive(Clone)]
pub struct Ed25519Signer {
    key: SigningKey,
}

impl Ed25519Signer {
    pub fn from_signing_key(key: SigningKey) -> Self {
        Self { key }
    }

    pub fn generate() -> Self {
        let mut bytes = [0; 32];
        getrandom::fill(&mut bytes).expect("operating system random number generator failed");

        Self {
            key: SigningKey::from_bytes(&bytes),
        }
    }

    pub fn from_bytes(bytes: &[u8; 32]) -> Self {
        Self {
            key: SigningKey::from_bytes(bytes),
        }
    }

    pub fn verifying_key(&self) -> VerifyingKey {
        self.key.verifying_key()
    }

    #[cfg(feature = "iroh")]
    pub fn from_iroh_secret_key(secret_key: &iroh::SecretKey) -> Self {
        Self::from_bytes(&secret_key.to_bytes())
    }
}

#[cfg(feature = "iroh")]
impl From<&iroh::SecretKey> for Ed25519Signer {
    fn from(secret_key: &iroh::SecretKey) -> Self {
        Self::from_iroh_secret_key(secret_key)
    }
}

impl Signer for Ed25519Signer {
    fn peer_id(&self) -> PeerId {
        PeerId::from(self.verifying_key().to_bytes())
    }

    fn sign(&self, message: &[u8]) -> Result<Signature> {
        #[cfg(test)]
        WORK[0].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(self.key.sign(message))
    }

    fn always_valid(&self) -> bool {
        true
    }
}

pub fn verify(peer: PeerId, message: &[u8], signature: &Signature) -> Result<()> {
    #[cfg(test)]
    WORK[1].fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let key = VerifyingKey::from_bytes(peer.as_bytes()).map_err(|_| Error::InvalidPublicKey)?;
    if key.is_weak() {
        return Err(Error::InvalidPublicKey);
    }
    key.verify_strict(message, signature)
        .map_err(|_| Error::InvalidSignature)
}

pub fn canonical_bytes<T: Serialize>(value: &T) -> Result<Vec<u8>> {
    postcard::to_allocvec(value).map_err(Into::into)
}
