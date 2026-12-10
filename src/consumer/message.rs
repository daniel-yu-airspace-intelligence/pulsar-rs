use std::marker::PhantomData;

use crate::{
    consumer::data::MessageData,
    message::proto::{MessageIdData, MessageMetadata},
    DeserializeMessage, Payload,
};

/// a message received by a consumer
///
/// it is generic over the type it can be deserialized to
#[derive(Debug)]
pub struct Message<T> {
    /// origin topic of the message
    pub topic: String,
    /// contains the message's data and other metadata
    pub payload: Payload,
    /// contains the message's id and batch size data
    pub message_id: MessageData,
    pub(super) _phantom: PhantomData<T>,
}

impl<T> Message<T> {
    pub fn new(topic: &str, message_id: MessageData, payload: Payload) -> Self {
        Message {
            topic: topic.to_string(),
            message_id,
            payload,
            _phantom: PhantomData,
        }
    }

    /// Pulsar metadata for the message
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn metadata(&self) -> &MessageMetadata {
        &self.payload.metadata
    }

    /// Get Pulsar message id for the message
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn message_id(&self) -> &MessageIdData {
        &self.message_id.id
    }

    /// Per-topic index the broker assigned to the message, when the broker runs
    /// `AppendIndexMetadataInterceptor` and exposes broker entry metadata to clients.
    ///
    /// The broker indexes an entry by its last message, so a batched message's
    /// index is offset by its position in the batch.
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn index(&self) -> Option<u64> {
        let index = self.payload.broker_entry_metadata.as_ref()?.index?;
        match (self.message_id.batch_size, self.message_id.id.batch_index) {
            (Some(size), Some(position)) if size > 0 && position >= 0 => {
                (index + position as u64 + 1).checked_sub(size as u64)
            }
            _ => Some(index),
        }
    }

    /// Get message key (partition key)
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn key(&self) -> Option<String> {
        self.payload.metadata.partition_key.clone()
    }
}

impl<T: DeserializeMessage> Message<T> {
    /// directly deserialize a message
    #[cfg_attr(feature = "telemetry", tracing::instrument(skip_all))]
    pub fn deserialize(&self) -> T::Output {
        T::deserialize_message(&self.payload)
    }
}
