//! Optional `#![no_std]` `postcard` and `serde_json` [`Codec`] adapters behind the
//! opt-in `postcard` and `serde-json` feature flags.
//!
//! Combine [`PostcardCodec`] or [`JsonCodec`] with [`crate::PlainRemoteCodec`],
//! [`crate::AskRemoteCodec`], or [`crate::EnvelopeRemoteCodec`] to get zero-boilerplate
//! persistence and distributed cluster messaging for any `#[derive(Serialize, Deserialize)]`
//! type while keeping default `actor-core` dependency-free.

use alloc::{format, vec::Vec};

use serde::{Serialize, de::DeserializeOwned};

use crate::{
    persistence::{Codec, CodecError},
    remote::{
        codec::{RemoteDecodeContext, RemoteEncodeContext, decode_reply, encode_reply},
        topology::CorrelationId,
    },
    reply::ReplyTo,
};

/// Default maximum encoded or decoded byte payload accepted by [`PostcardCodec`] and
/// [`JsonCodec`] (`16 MiB`).
pub const DEFAULT_MAX_CODEC_BYTES: usize = 16 * 1024 * 1024;

/// Compact, `#![no_std]`-compatible binary [`Codec`] backed by `postcard`.
///
/// Enforces a configurable byte ceiling (`max_bytes`, default [`DEFAULT_MAX_CODEC_BYTES`]),
/// rolls back `out` atomically on encode failures, and rejects trailing garbage bytes on
/// decode.
#[cfg(feature = "postcard")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PostcardCodec {
    max_bytes: usize,
}

#[cfg(feature = "postcard")]
impl Default for PostcardCodec {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "postcard")]
impl PostcardCodec {
    /// Creates a [`PostcardCodec`] with the default [`DEFAULT_MAX_CODEC_BYTES`] limit.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_bytes: DEFAULT_MAX_CODEC_BYTES,
        }
    }

    /// Creates a [`PostcardCodec`] capping encoded and decoded payloads at `max_bytes`.
    #[must_use]
    pub const fn with_max_bytes(max_bytes: usize) -> Self {
        Self { max_bytes }
    }

    /// Returns the configured maximum byte payload limit.
    #[must_use]
    pub const fn max_bytes(&self) -> usize {
        self.max_bytes
    }
}

#[cfg(feature = "postcard")]
impl<T> Codec<T> for PostcardCodec
where
    T: Serialize + DeserializeOwned,
{
    fn encode(&self, value: &T, out: &mut Vec<u8>) -> Result<(), CodecError> {
        let encoded = postcard::to_allocvec(value)
            .map_err(|err| CodecError::new(format!("postcard encode failed: {err}")))?;
        if encoded.len() > self.max_bytes {
            return Err(CodecError::new(format!(
                "postcard payload length {} exceeds max_bytes ({})",
                encoded.len(),
                self.max_bytes
            )));
        }
        out.extend_from_slice(&encoded);
        Ok(())
    }

    fn decode(&self, bytes: &[u8]) -> Result<T, CodecError> {
        if bytes.len() > self.max_bytes {
            return Err(CodecError::new(format!(
                "postcard payload length {} exceeds max_bytes ({})",
                bytes.len(),
                self.max_bytes
            )));
        }
        let (value, trailing) = postcard::take_from_bytes::<T>(bytes)
            .map_err(|err| CodecError::new(format!("postcard decode failed: {err}")))?;
        if !trailing.is_empty() {
            return Err(CodecError::new(format!(
                "postcard payload contained {} trailing byte(s)",
                trailing.len()
            )));
        }
        Ok(value)
    }
}

/// Convenience helper registering a remote [`ReplyTo<R>`] encoded with [`PostcardCodec`].
#[cfg(feature = "postcard")]
pub fn encode_reply_postcard<R>(
    ctx: &mut dyn RemoteEncodeContext,
    reply: ReplyTo<R>,
) -> Result<CorrelationId, CodecError>
where
    R: Serialize + DeserializeOwned + Send + 'static,
{
    encode_reply(ctx, reply, PostcardCodec::new())
}

/// Convenience helper reconstructing a remote [`ReplyTo<R>`] encoded with [`PostcardCodec`].
#[cfg(feature = "postcard")]
pub fn decode_reply_postcard<R>(ctx: &dyn RemoteDecodeContext, corr_id: CorrelationId) -> ReplyTo<R>
where
    R: Serialize + DeserializeOwned + Send + 'static,
{
    decode_reply(ctx, corr_id, PostcardCodec::new())
}

/// Human-readable JSON [`Codec`] backed by `serde_json` (`std` + `serde-json` feature).
///
/// Enforces a configurable byte ceiling (`max_bytes`, default [`DEFAULT_MAX_CODEC_BYTES`])
/// and rolls back `out` atomically if serialization fails.
#[cfg(feature = "serde-json")]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct JsonCodec {
    max_bytes: usize,
}

#[cfg(feature = "serde-json")]
impl Default for JsonCodec {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "serde-json")]
impl JsonCodec {
    /// Creates a [`JsonCodec`] with the default [`DEFAULT_MAX_CODEC_BYTES`] limit.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            max_bytes: DEFAULT_MAX_CODEC_BYTES,
        }
    }

    /// Creates a [`JsonCodec`] capping encoded and decoded payloads at `max_bytes`.
    #[must_use]
    pub const fn with_max_bytes(max_bytes: usize) -> Self {
        Self { max_bytes }
    }

    /// Returns the configured maximum byte payload limit.
    #[must_use]
    pub const fn max_bytes(&self) -> usize {
        self.max_bytes
    }
}

#[cfg(feature = "serde-json")]
impl<T> Codec<T> for JsonCodec
where
    T: Serialize + DeserializeOwned,
{
    fn encode(&self, value: &T, out: &mut Vec<u8>) -> Result<(), CodecError> {
        let start_len = out.len();
        if let Err(err) = serde_json::to_writer(&mut *out, value) {
            out.truncate(start_len);
            return Err(CodecError::new(format!("json encode failed: {err}")));
        }
        let written = out.len() - start_len;
        if written > self.max_bytes {
            out.truncate(start_len);
            return Err(CodecError::new(format!(
                "json payload length {written} exceeds max_bytes ({})",
                self.max_bytes
            )));
        }
        Ok(())
    }

    fn decode(&self, bytes: &[u8]) -> Result<T, CodecError> {
        if bytes.len() > self.max_bytes {
            return Err(CodecError::new(format!(
                "json payload length {} exceeds max_bytes ({})",
                bytes.len(),
                self.max_bytes
            )));
        }
        serde_json::from_slice::<T>(bytes)
            .map_err(|err| CodecError::new(format!("json decode failed: {err}")))
    }
}

/// Convenience helper registering a remote [`ReplyTo<R>`] encoded with [`JsonCodec`].
#[cfg(feature = "serde-json")]
pub fn encode_reply_json<R>(
    ctx: &mut dyn RemoteEncodeContext,
    reply: ReplyTo<R>,
) -> Result<CorrelationId, CodecError>
where
    R: Serialize + DeserializeOwned + Send + 'static,
{
    encode_reply(ctx, reply, JsonCodec::new())
}

/// Convenience helper reconstructing a remote [`ReplyTo<R>`] encoded with [`JsonCodec`].
#[cfg(feature = "serde-json")]
pub fn decode_reply_json<R>(ctx: &dyn RemoteDecodeContext, corr_id: CorrelationId) -> ReplyTo<R>
where
    R: Serialize + DeserializeOwned + Send + 'static,
{
    decode_reply(ctx, corr_id, JsonCodec::new())
}
