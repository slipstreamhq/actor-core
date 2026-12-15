//! Sequenced Reliable Point-to-Point Delivery (`#![no_std]`).
//!
//! Delegates the runtime-agnostic sequenced producer/consumer state machines and
//! `DeliveryAck` wire codec to [`reliable_delivery`] specialized over
//! `actor-core`'s [`PersistenceId`].

use alloc::{string::String, vec::Vec};

pub use reliable_delivery::{
    DEFAULT_MAX_TRACKED_PRODUCERS, ProducerEvent, ReliableDeliveryError, ReliableProducerConfig,
};

use crate::persistence::{Codec, CodecError, PersistenceId};

/// Sequenced payload envelope sent from a reliable producer to a reliable consumer.
pub type DeliveryEnvelope<M> = reliable_delivery::DeliveryEnvelope<PersistenceId, M>;

/// Cumulative delivery acknowledgment returned by a consumer to `producer_id`.
pub type DeliveryAck = reliable_delivery::DeliveryAck<PersistenceId>;

/// Event-sourced state machine tracking unconfirmed reliable deliveries for one producer.
pub type ReliableProducerState<M> = reliable_delivery::ReliableProducerState<PersistenceId, M>;

/// Event-sourced confirmation record persisted by a reliable consumer alongside its
/// domain event to guarantee exactly-once side effects across crashes and redeliveries.
pub type ConsumerConfirmEvent = reliable_delivery::ConsumerConfirmEvent<PersistenceId>;

/// Decision returned by [`ReliableConsumerState::evaluate`] for an incoming [`DeliveryEnvelope`].
pub type ConsumerDecision = reliable_delivery::ConsumerDecision<PersistenceId>;

/// Compact zero-dependency [`Codec`] for [`DeliveryAck`] (`[id_len: u16][id_utf8][seq_nr: u64]`).
#[derive(Clone, Copy, Debug, Default)]
pub struct DeliveryAckCodec;

impl Codec<DeliveryAck> for DeliveryAckCodec {
    fn encode(&self, value: &DeliveryAck, out: &mut Vec<u8>) -> Result<(), CodecError> {
        reliable_delivery::encode_delivery_ack_str(
            value.producer_id.as_str(),
            value.confirmed_seq_nr,
            out,
        )
        .map_err(|e| CodecError::new(alloc::format!("{e}")))
    }

    fn decode(&self, bytes: &[u8]) -> Result<DeliveryAck, CodecError> {
        let (id_str, confirmed_seq_nr) = reliable_delivery::decode_delivery_ack_str(bytes)
            .map_err(|e| CodecError::new(alloc::format!("{e}")))?;
        let producer_id = PersistenceId::try_new(id_str)
            .map_err(|e| CodecError::new(alloc::format!("{e}")))?;
        Ok(DeliveryAck {
            producer_id,
            confirmed_seq_nr,
        })
    }
}

/// Idempotent consumer-side deduplication state tracking the highest contiguously
/// confirmed sequence number per `producer_id`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ReliableConsumerState {
    inner: reliable_delivery::ReliableConsumerState<PersistenceId>,
}

impl ReliableConsumerState {
    /// Creates an empty consumer deduplication table with [`DEFAULT_MAX_TRACKED_PRODUCERS`].
    pub fn new() -> Self {
        Self::with_max_producers(DEFAULT_MAX_TRACKED_PRODUCERS)
    }

    /// Creates an empty consumer deduplication table capped at `max_producers` entries.
    pub fn with_max_producers(max_producers: usize) -> Self {
        Self {
            inner: reliable_delivery::ReliableConsumerState::with_max_producers(max_producers),
        }
    }

    /// Returns the highest contiguously confirmed sequence number for `producer_id` (`0` if none).
    #[inline]
    pub fn last_confirmed_for(&self, producer_id: &PersistenceId) -> u64 {
        self.inner.last_confirmed_for(producer_id)
    }

    /// Returns the number of distinct producers currently tracked.
    #[inline]
    pub fn tracked_producers(&self) -> usize {
        self.inner.tracked_producers()
    }

    /// Evaluates `envelope` against the consumer's durable deduplication state without mutating it.
    #[inline]
    pub fn evaluate<M>(&self, envelope: &DeliveryEnvelope<M>) -> ConsumerDecision {
        self.inner.evaluate(envelope)
    }

    /// Deterministically folds a committed [`ConsumerConfirmEvent`] into deduplication state.
    #[inline]
    pub fn apply_confirm(&mut self, event: &ConsumerConfirmEvent) {
        self.inner.apply_confirm(event);
    }

    /// Exports all `(producer_id, confirmed_seq_nr)` pairs for compact snapshot serialization.
    pub fn snapshot_entries(&self) -> Vec<(String, u64)> {
        self.inner
            .snapshot_entries()
            .into_iter()
            .map(|(k, v)| (String::from(k.as_str()), v))
            .collect()
    }

    /// Restores deduplication state from snapshot `(producer_id, confirmed_seq_nr)` pairs.
    pub fn restore_entries(&mut self, entries: &[(String, u64)]) {
        let parsed: Vec<(PersistenceId, u64)> = entries
            .iter()
            .filter_map(|(id_str, seq_nr)| {
                PersistenceId::try_new(id_str.as_str())
                    .ok()
                    .map(|pid| (pid, *seq_nr))
            })
            .collect();
        self.inner.restore_entries(&parsed);
    }
}
