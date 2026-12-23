// SPDX-License-Identifier: MIT OR Apache-2.0
//! Typed event encoding plus envelopes stored inside signed operations.

use bytes::Bytes;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::{Error, Result};

/// Payload bytes one event may hold. With them its op fits a sync frame of 16 MiB also in a topic
/// with [`crate::sync::SUMMARY_ACTORS`] heads and the longest type id.
pub const MAX_EVENT_BYTES: usize = 12 * 1024 * 1024;

pub trait Event: Serialize + DeserializeOwned + Sized + Send + Sync + 'static {
    const TYPE_ID: &'static str;

    fn encode(&self) -> Result<Bytes> {
        Ok(Bytes::from(postcard::to_allocvec(self)?))
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        postcard::from_bytes(bytes).map_err(Into::into)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct EventEnvelope {
    pub type_id: String,
    pub payload: Bytes,
}

impl EventEnvelope {
    pub fn new<E: Event>(payload: Bytes) -> Self {
        Self {
            type_id: E::TYPE_ID.to_owned(),
            payload,
        }
    }

    pub fn encode_event<E: Event>(event: &E) -> Result<Self> {
        Ok(Self::new::<E>(event.encode()?))
    }

    pub fn decode_event<E: Event>(&self) -> Result<E> {
        if self.type_id != E::TYPE_ID {
            return Err(crate::Error::EventTypeMismatch {
                expected: E::TYPE_ID.to_owned(),
                actual: self.type_id.clone(),
            });
        }
        E::decode(&self.payload)
    }
}

/// Payloads that one signed event carries, as a part of its own type. The signature covers them
/// all in their order, so the op id and the position of a payload name it for good, and each can
/// be applied, retried or refused on its own.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PayloadBatch {
    payloads: Vec<Bytes>,
}

impl PayloadBatch {
    /// Fills batches of at most `limit` encoded bytes with `payloads` in their order. A payload
    /// that is too large for a batch of its own fails with [`Error::OpTooLarge`]. Leave room
    /// below [`MAX_EVENT_BYTES`] for the rest of the event.
    pub fn pack(payloads: impl IntoIterator<Item = Bytes>, limit: usize) -> Result<Vec<Self>> {
        let mut batches = Vec::<Self>::new();
        let mut bytes = 0;
        for payload in payloads {
            let size = postcard::experimental::serialized_size(&payload)?;
            let joined = batches.last_mut().filter(|batch| {
                let count = count_bytes(batch.payloads.len() + 1);
                count + bytes + size <= limit
            });
            match joined {
                Some(batch) => batch.payloads.push(payload),
                None if count_bytes(1) + size <= limit => {
                    bytes = 0;
                    batches.push(Self {
                        payloads: vec![payload],
                    });
                }
                None => return Err(Error::OpTooLarge),
            }
            bytes += size;
        }
        Ok(batches)
    }

    /// The payloads, each at its position from zero.
    pub fn payloads(&self) -> &[Bytes] {
        &self.payloads
    }

    /// Bytes of the encoded batch.
    pub fn encoded_len(&self) -> Result<usize> {
        Ok(postcard::experimental::serialized_size(self)?)
    }
}

/// Bytes that the count of `payloads` takes before them.
fn count_bytes(payloads: usize) -> usize {
    let bits = usize::BITS - payloads.leading_zeros();
    bits.div_ceil(7).max(1) as usize
}

#[cfg(test)]
mod tests {
    use bytes::Bytes;

    use crate::event::{MAX_EVENT_BYTES, PayloadBatch};
    use crate::{
        ActorId, Ed25519Signer, Error, EventEnvelope, Op, OpBody, OpId, Signer, TopicId,
        TopicPayload,
    };

    /// The largest event in the widest topic still fits a frame, so its history syncs.
    #[test]
    fn largest_event_fits() {
        let signer = Ed25519Signer::from_bytes(&[7; 32]);
        let heads = 0..crate::sync::SUMMARY_ACTORS as u64;
        let body = OpBody {
            topic_id: TopicId::hash(b"widest"),
            author: signer.peer_id(),
            actor_id: ActorId::hash(b"actor"),
            actor_seq: u64::MAX,
            actor_prev: Some(OpId::hash(b"previous")),
            deps: heads.map(|head| OpId::hash(head.to_le_bytes())).collect(),
            generation: u64::MAX,
            payload: TopicPayload::Event(EventEnvelope {
                type_id: "x".repeat(crate::sync::MAX_TYPE_BYTES),
                payload: vec![0; MAX_EVENT_BYTES].into(),
            }),
        };
        Op::sign(body, &signer).unwrap().validate_frame().unwrap();
    }

    /// Batches keep every payload in order and never grow past their limit, also where the
    /// count of the payloads takes another byte.
    #[test]
    fn packing_keeps_order() {
        for (count, size, limit) in [
            (500, 2048, 1 << 20),
            (300, 1, 256),
            (300, 1, 257),
            (3, 9, 11),
        ] {
            let payload = |index: usize| Bytes::from(vec![index as u8; size]);
            let payloads = (0..count).map(payload).collect::<Vec<_>>();
            let batches = PayloadBatch::pack(payloads.clone(), limit).unwrap();
            let lens = batches.iter().map(|batch| batch.encoded_len().unwrap());
            assert!(
                lens.clone().all(|len| len <= limit),
                "{:?}",
                lens.collect::<Vec<_>>()
            );
            for pair in batches.windows(2) {
                let mut joined = pair[0].clone();
                joined.payloads.push(pair[1].payloads[0].clone());
                assert!(joined.encoded_len().unwrap() > limit, "a batch left room");
            }
            let packed = batches.iter().flat_map(|batch| batch.payloads());
            assert!(packed.eq(&payloads));
        }
        assert!(PayloadBatch::pack([], 0).unwrap().is_empty());
        let large = PayloadBatch::pack([Bytes::from(vec![0; 10])], 11);
        assert!(matches!(large, Err(Error::OpTooLarge)));
    }
}
