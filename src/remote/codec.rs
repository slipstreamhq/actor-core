//! Zero-dependency remote message codecs and transparent [`ReplyTo`] wire bridging.
//!
//! [`RemoteCodec<M>`] extends [`Codec<T>`] with a [`RemoteEncodeContext`] and
//! [`RemoteDecodeContext`] so actor messages containing [`ReplyTo<R>`] channels
//! cross cluster node boundaries transparently without modifying actor handlers.

use alloc::{boxed::Box, collections::BTreeMap, format, string::String, sync::Arc, vec::Vec};
use core::fmt;

use crate::{
    error::AskError,
    persistence::{Codec, CodecError},
    remote::topology::CorrelationId,
    reply::{ReplySink, ReplyTo},
};

/// Object-safe pending reply callback stored in a sender's [`ReplyCorrelationTable`].
pub trait PendingReply: Send {
    /// Completes the awaiting local caller with raw reply bytes or an [`AskError`].
    fn complete(self: Box<Self>, result: Result<Vec<u8>, AskError>);

    /// Returns `true` if the local caller has already dropped its reply future.
    fn is_closed(&self) -> bool;
}

/// Transport-provided sink used on a receiving node to transmit serialized
/// replies back to the originating caller node over the control lane.
pub trait RawReplySender: Send + Sync {
    /// Queues a successful serialized reply for `corr_id`.
    fn send_ok(&self, corr_id: CorrelationId, payload: Vec<u8>) -> Result<(), Vec<u8>>;

    /// Notifies the originating node that the remote actor dropped [`ReplyTo`] without replying.
    fn send_closed(&self, corr_id: CorrelationId);

    /// Returns `true` if the remote caller cancelled or the connection has closed.
    fn is_closed(&self, corr_id: CorrelationId) -> bool;
}

/// Context passed to [`RemoteCodec::encode`] for registering embedded [`ReplyTo`] tokens.
pub trait RemoteEncodeContext {
    /// Registers a pending reply handler and returns its wire [`CorrelationId`].
    fn register_reply(&mut self, pending: Box<dyn PendingReply>) -> Result<CorrelationId, CodecError>;
}

/// Context passed to [`RemoteCodec::decode`] for reconstructing remote [`ReplyTo`] tokens.
pub trait RemoteDecodeContext {
    /// Returns the transport-backed [`RawReplySender`] targeting the originating node.
    fn reply_sender(&self) -> Arc<dyn RawReplySender>;
}

/// Serialization boundary for actor message protocols that cross cluster nodes.
///
/// Unlike [`Codec<T>`], [`RemoteCodec<M>`] takes `M` by value on encode so
/// move-only reply handles (`ReplyTo<R>`) embedded inside message enums can be
/// captured in the sender's correlation table and reconstructed on the receiver.
pub trait RemoteCodec<M>: Send + Sync + 'static {
    /// Encodes `msg` into `out`, registering any embedded reply handles with `ctx`.
    fn encode(
        &self,
        msg: M,
        ctx: &mut dyn RemoteEncodeContext,
        out: &mut Vec<u8>,
    ) -> Result<(), CodecError>;

    /// Decodes a message from `bytes`, reconstructing any embedded reply handles via `ctx`.
    fn decode(&self, bytes: &[u8], ctx: &dyn RemoteDecodeContext) -> Result<M, CodecError>;
}

struct TypedPendingReply<R, C> {
    reply: ReplyTo<R>,
    codec: C,
}

impl<R, C> PendingReply for TypedPendingReply<R, C>
where
    R: Send + 'static,
    C: Codec<R> + Send + 'static,
{
    fn complete(self: Box<Self>, result: Result<Vec<u8>, AskError>) {
        let Self { reply, codec } = *self;
        if let Ok(bytes) = result
            && let Ok(value) = codec.decode(&bytes)
        {
            let _ = reply.send(value);
        }
    }

    fn is_closed(&self) -> bool {
        self.reply.is_closed()
    }
}

struct RemoteReplySink<R, C> {
    corr_id: CorrelationId,
    sender: Arc<dyn RawReplySender>,
    codec: C,
    _marker: core::marker::PhantomData<fn(R)>,
}

impl<R, C> ReplySink<R> for RemoteReplySink<R, C>
where
    R: Send + 'static,
    C: Codec<R> + Send + 'static,
{
    fn send(self: Box<Self>, value: R) -> Result<(), R> {
        let Self {
            corr_id,
            sender,
            codec,
            ..
        } = *self;
        if corr_id.is_none() || sender.is_closed(corr_id) {
            return Err(value);
        }
        let mut buf = Vec::new();
        if codec.encode(&value, &mut buf).is_err() {
            sender.send_closed(corr_id);
            return Err(value);
        }
        match sender.send_ok(corr_id, buf) {
            Ok(()) => Ok(()),
            Err(_) => Err(value),
        }
    }

    fn is_closed(&self) -> bool {
        self.corr_id.is_none() || self.sender.is_closed(self.corr_id)
    }

    fn close(self: Box<Self>) {
        if !self.corr_id.is_none() {
            self.sender.send_closed(self.corr_id);
        }
    }
}

/// Registers `reply` in `ctx` using `codec` and returns the wire [`CorrelationId`].
pub fn encode_reply<R, C>(
    ctx: &mut dyn RemoteEncodeContext,
    reply: ReplyTo<R>,
    codec: C,
) -> Result<CorrelationId, CodecError>
where
    R: Send + 'static,
    C: Codec<R> + Send + 'static,
{
    ctx.register_reply(Box::new(TypedPendingReply { reply, codec }))
}

/// Reconstructs a remote-backed [`ReplyTo<R>`] on the receiving node for `corr_id`.
pub fn decode_reply<R, C>(
    ctx: &dyn RemoteDecodeContext,
    corr_id: CorrelationId,
    codec: C,
) -> ReplyTo<R>
where
    R: Send + 'static,
    C: Codec<R> + Send + 'static,
{
    ReplyTo::from_sink(Box::new(RemoteReplySink {
        corr_id,
        sender: ctx.reply_sender(),
        codec,
        _marker: core::marker::PhantomData,
    }))
}

/// Adapter turning any plain [`Codec<M>`] (for one-way messages without embedded
/// [`ReplyTo`] handles) into a [`RemoteCodec<M>`].
#[derive(Clone, Copy, Debug, Default)]
pub struct PlainRemoteCodec<C>(pub C);

impl<M, C> RemoteCodec<M> for PlainRemoteCodec<C>
where
    C: Codec<M> + Send + Sync + 'static,
{
    fn encode(
        &self,
        msg: M,
        _ctx: &mut dyn RemoteEncodeContext,
        out: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        self.0.encode(&msg, out)
    }

    fn decode(&self, bytes: &[u8], _ctx: &dyn RemoteDecodeContext) -> Result<M, CodecError> {
        self.0.decode(bytes)
    }
}

/// Zero-boilerplate request/reply message wrapper pairing any serializable `Req` with a
/// transparent [`ReplyTo<Resp>`] channel.
///
/// Pair with [`AskRemoteCodec`] (for example `AskRemoteCodec::new(PostcardCodec::new())`) to
/// run typed remote `ask` protocols across cluster nodes without writing a manual
/// [`RemoteCodec`].
pub struct RemoteAsk<Req, Resp> {
    /// Request payload sent to the target actor.
    pub request: Req,
    /// Transparent local or cross-node reply channel.
    pub reply: ReplyTo<Resp>,
}

impl<Req: fmt::Debug, Resp> fmt::Debug for RemoteAsk<Req, Resp> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteAsk")
            .field("request", &self.request)
            .finish()
    }
}

impl<Req, Resp> RemoteAsk<Req, Resp> {
    /// Constructs a [`RemoteAsk`] pairing `request` and `reply`.
    #[must_use]
    pub const fn new(request: Req, reply: ReplyTo<Resp>) -> Self {
        Self { request, reply }
    }
}

/// [`RemoteCodec`] for [`RemoteAsk<Req, Resp>`] built on any cloneable [`Codec`] (such as
/// `PostcardCodec` or `JsonCodec`).
///
/// Wire layout: 8-byte big-endian [`CorrelationId`] followed by encoded `Req`. Rolls back
/// `out` atomically and never leaks a pending correlation entry if encoding `Req` fails.
#[derive(Clone, Copy, Debug, Default)]
pub struct AskRemoteCodec<C>(pub C);

impl<C> AskRemoteCodec<C> {
    /// Wraps `codec` to encode/decode [`RemoteAsk`] messages.
    #[must_use]
    pub const fn new(codec: C) -> Self {
        Self(codec)
    }
}

impl<Req, Resp, C> RemoteCodec<RemoteAsk<Req, Resp>> for AskRemoteCodec<C>
where
    Req: Send + 'static,
    Resp: Send + 'static,
    C: Codec<Req> + Codec<Resp> + Clone + Send + Sync + 'static,
{
    fn encode(
        &self,
        msg: RemoteAsk<Req, Resp>,
        ctx: &mut dyn RemoteEncodeContext,
        out: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        let start_len = out.len();
        out.extend_from_slice(&[0u8; 8]);
        if let Err(err) = self.0.encode(&msg.request, out) {
            out.truncate(start_len);
            return Err(err);
        }
        let corr_id = match encode_reply(ctx, msg.reply, self.0.clone()) {
            Ok(id) => id,
            Err(err) => {
                out.truncate(start_len);
                return Err(err);
            }
        };
        out[start_len..start_len + 8].copy_from_slice(&corr_id.0.to_be_bytes());
        Ok(())
    }

    fn decode(
        &self,
        bytes: &[u8],
        ctx: &dyn RemoteDecodeContext,
    ) -> Result<RemoteAsk<Req, Resp>, CodecError> {
        if bytes.len() < 8 {
            return Err(CodecError::new(
                "truncated RemoteAsk payload: missing 8-byte correlation id",
            ));
        }
        let raw_id = u64::from_be_bytes([
            bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
        ]);
        let request = self.0.decode(&bytes[8..])?;
        let reply = decode_reply(ctx, CorrelationId(raw_id), self.0.clone());
        Ok(RemoteAsk { request, reply })
    }
}

/// Unified one-way (`Tell`) + request/reply (`Ask`) remote actor protocol envelope.
///
/// Pair with [`EnvelopeRemoteCodec`] (for example `EnvelopeRemoteCodec::new(PostcardCodec::new())`)
/// so actors mixing fire-and-forget commands (`Tell`) with request/reply RPCs (`Ask`) cross
/// cluster boundaries with zero hand-written [`RemoteCodec`] boilerplate.
pub enum RemoteMessage<Tell, Req, Resp> {
    /// Fire-and-forget notification or command without a reply channel.
    Tell(Tell),
    /// Request/reply RPC carrying a transparent [`ReplyTo<Resp>`] channel.
    Ask {
        /// Request payload.
        request: Req,
        /// Transparent local or cross-node reply channel.
        reply: ReplyTo<Resp>,
    },
}

impl<Tell: fmt::Debug, Req: fmt::Debug, Resp> fmt::Debug for RemoteMessage<Tell, Req, Resp> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Tell(msg) => f.debug_tuple("RemoteMessage::Tell").field(msg).finish(),
            Self::Ask { request, .. } => f
                .debug_struct("RemoteMessage::Ask")
                .field("request", request)
                .finish(),
        }
    }
}

impl<Tell, Req, Resp> RemoteMessage<Tell, Req, Resp> {
    /// Constructs a [`RemoteMessage::Ask`] variant.
    #[must_use]
    pub const fn ask(request: Req, reply: ReplyTo<Resp>) -> Self {
        Self::Ask { request, reply }
    }
}

const ENVELOPE_TAG_TELL: u8 = 0x00;
const ENVELOPE_TAG_ASK: u8 = 0x01;

/// [`RemoteCodec`] for [`RemoteMessage<Tell, Req, Resp>`] built on any cloneable [`Codec`].
///
/// Wire layout:
/// - `0x00` + encoded `Tell`
/// - `0x01` + 8-byte big-endian [`CorrelationId`] + encoded `Req`
#[derive(Clone, Copy, Debug, Default)]
pub struct EnvelopeRemoteCodec<C>(pub C);

impl<C> EnvelopeRemoteCodec<C> {
    /// Wraps `codec` to encode/decode [`RemoteMessage`] envelopes.
    #[must_use]
    pub const fn new(codec: C) -> Self {
        Self(codec)
    }
}

impl<Tell, Req, Resp, C> RemoteCodec<RemoteMessage<Tell, Req, Resp>> for EnvelopeRemoteCodec<C>
where
    Tell: Send + 'static,
    Req: Send + 'static,
    Resp: Send + 'static,
    C: Codec<Tell> + Codec<Req> + Codec<Resp> + Clone + Send + Sync + 'static,
{
    fn encode(
        &self,
        msg: RemoteMessage<Tell, Req, Resp>,
        ctx: &mut dyn RemoteEncodeContext,
        out: &mut Vec<u8>,
    ) -> Result<(), CodecError> {
        let start_len = out.len();
        match msg {
            RemoteMessage::Tell(tell) => {
                out.push(ENVELOPE_TAG_TELL);
                if let Err(err) = self.0.encode(&tell, out) {
                    out.truncate(start_len);
                    return Err(err);
                }
                Ok(())
            }
            RemoteMessage::Ask { request, reply } => {
                out.push(ENVELOPE_TAG_ASK);
                let corr_pos = out.len();
                out.extend_from_slice(&[0u8; 8]);
                if let Err(err) = self.0.encode(&request, out) {
                    out.truncate(start_len);
                    return Err(err);
                }
                let corr_id = match encode_reply(ctx, reply, self.0.clone()) {
                    Ok(id) => id,
                    Err(err) => {
                        out.truncate(start_len);
                        return Err(err);
                    }
                };
                out[corr_pos..corr_pos + 8].copy_from_slice(&corr_id.0.to_be_bytes());
                Ok(())
            }
        }
    }

    fn decode(
        &self,
        bytes: &[u8],
        ctx: &dyn RemoteDecodeContext,
    ) -> Result<RemoteMessage<Tell, Req, Resp>, CodecError> {
        let Some((&tag, rest)) = bytes.split_first() else {
            return Err(CodecError::new("empty RemoteMessage payload"));
        };
        match tag {
            ENVELOPE_TAG_TELL => Ok(RemoteMessage::Tell(self.0.decode(rest)?)),
            ENVELOPE_TAG_ASK => {
                if rest.len() < 8 {
                    return Err(CodecError::new(
                        "truncated RemoteMessage::Ask payload: missing 8-byte correlation id",
                    ));
                }
                let raw_id = u64::from_be_bytes([
                    rest[0], rest[1], rest[2], rest[3], rest[4], rest[5], rest[6], rest[7],
                ]);
                let request = self.0.decode(&rest[8..])?;
                let reply = decode_reply(ctx, CorrelationId(raw_id), self.0.clone());
                Ok(RemoteMessage::Ask { request, reply })
            }
            other => Err(CodecError::new(format!(
                "unknown RemoteMessage tag byte 0x{other:02x}"
            ))),
        }
    }
}

/// Bounded sender-side correlation table mapping [`CorrelationId`] to awaiting
/// [`PendingReply`] entries.
///
/// Sweeps cancelled entries (`is_closed() == true`) automatically under pressure
/// or via [`Self::sweep_closed`] so dropped `ask_timeout` futures never leak
/// memory, and exposes [`Self::drain_all`] to fail every awaiting caller
/// immediately on connection loss.
pub struct ReplyCorrelationTable {
    next_id: u64,
    max_pending: usize,
    entries: BTreeMap<CorrelationId, Box<dyn PendingReply>>,
}

impl fmt::Debug for ReplyCorrelationTable {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReplyCorrelationTable")
            .field("pending", &self.entries.len())
            .field("max_pending", &self.max_pending)
            .finish()
    }
}

impl ReplyCorrelationTable {
    /// Creates a correlation table capped at `max_pending` concurrent in-flight asks.
    pub fn new(max_pending: usize) -> Self {
        Self {
            next_id: 1,
            max_pending: max_pending.max(1),
            entries: BTreeMap::new(),
        }
    }

    /// Returns the number of currently tracked pending replies.
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if no replies are currently pending.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Allocates a monotonic non-zero [`CorrelationId`] and inserts `pending`.
    ///
    /// If at capacity, first sweeps already-closed entries (returning their IDs
    /// in `cancelled_out` so callers can emit `CancelReply` frames). Returns an
    /// error if the table remains full of live waiters.
    pub fn insert(
        &mut self,
        pending: Box<dyn PendingReply>,
        cancelled_out: &mut Vec<CorrelationId>,
    ) -> Result<CorrelationId, CodecError> {
        let mut dropped = Vec::new();
        self.insert_defer_drop(pending, cancelled_out, &mut dropped)
            .map_err(|(_pending, err)| err)
    }

    /// Lock-safe variant of [`Self::insert`] that returns any swept or rejected
    /// [`PendingReply`] values in `dropped_out` / `Err((pending, err))` so callers
    /// holding a mutex can drop them strictly *after* releasing the lock.
    pub fn insert_defer_drop(
        &mut self,
        pending: Box<dyn PendingReply>,
        cancelled_out: &mut Vec<CorrelationId>,
        dropped_out: &mut Vec<Box<dyn PendingReply>>,
    ) -> Result<CorrelationId, (Box<dyn PendingReply>, CodecError)> {
        if self.entries.len() >= self.max_pending {
            self.sweep_closed_defer_drop(cancelled_out, dropped_out);
        }
        if self.entries.len() >= self.max_pending {
            return Err((
                pending,
                CodecError::new(format!(
                    "remote reply correlation table full (max {})",
                    self.max_pending
                )),
            ));
        }
        let id = self.alloc_id();
        self.entries.insert(id, pending);
        Ok(id)
    }

    /// Returns `true` if `corr_id` is absent or its local caller already dropped its future.
    #[inline]
    pub fn is_closed(&self, corr_id: CorrelationId) -> bool {
        self.entries
            .get(&corr_id)
            .is_none_or(|entry| entry.is_closed())
    }

    /// Removes and returns the [`PendingReply`] registered under `corr_id`, if present.
    pub fn take(&mut self, corr_id: CorrelationId) -> Option<Box<dyn PendingReply>> {
        self.entries.remove(&corr_id)
    }

    /// Removes all entries whose local caller dropped its future (`is_closed() == true`)
    /// and returns their IDs (so the transport can send `CancelReply` advisories).
    pub fn sweep_closed(&mut self) -> Vec<CorrelationId> {
        let mut cancelled = Vec::new();
        self.sweep_closed_into(&mut cancelled);
        cancelled
    }

    /// Removes closed entries into `out` and drops them cleanly.
    pub fn sweep_closed_into(&mut self, out: &mut Vec<CorrelationId>) {
        let mut dropped = Vec::new();
        self.sweep_closed_defer_drop(out, &mut dropped);
        drop(dropped);
    }

    /// Removes closed entries, pushing their IDs into `out_ids` and moving their
    /// [`PendingReply`] handles into `dropped_out` so callers holding a lock can
    /// drop them after releasing the lock.
    pub fn sweep_closed_defer_drop(
        &mut self,
        out_ids: &mut Vec<CorrelationId>,
        dropped_out: &mut Vec<Box<dyn PendingReply>>,
    ) {
        let closed_ids: Vec<CorrelationId> = self
            .entries
            .iter()
            .filter_map(|(&id, entry)| if entry.is_closed() { Some(id) } else { None })
            .collect();
        for id in closed_ids {
            if let Some(entry) = self.entries.remove(&id) {
                dropped_out.push(entry);
                out_ids.push(id);
            }
        }
    }

    /// Drains and returns all pending entries (for completion outside any lock
    /// when a transport session resets or closes).
    pub fn drain_all(&mut self) -> Vec<Box<dyn PendingReply>> {
        let drained = core::mem::take(&mut self.entries);
        drained.into_values().collect()
    }

    fn alloc_id(&mut self) -> CorrelationId {
        loop {
            let raw = self.next_id;
            self.next_id = self.next_id.wrapping_add(1).max(1);
            let id = CorrelationId(raw);
            if !self.entries.contains_key(&id) {
                return id;
            }
        }
    }
}

/// Built-in zero-dependency [`Codec`] for `()` (0 bytes).
#[derive(Clone, Copy, Debug, Default)]
pub struct UnitCodec;

impl Codec<()> for UnitCodec {
    fn encode(&self, _value: &(), _out: &mut Vec<u8>) -> Result<(), CodecError> {
        Ok(())
    }

    fn decode(&self, bytes: &[u8]) -> Result<(), CodecError> {
        if bytes.is_empty() {
            Ok(())
        } else {
            Err(CodecError::new("expected 0 bytes for ()"))
        }
    }
}

/// Built-in zero-dependency little-endian [`Codec`] for `u32`.
#[derive(Clone, Copy, Debug, Default)]
pub struct U32Codec;

impl Codec<u32> for U32Codec {
    fn encode(&self, value: &u32, out: &mut Vec<u8>) -> Result<(), CodecError> {
        out.extend_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn decode(&self, bytes: &[u8]) -> Result<u32, CodecError> {
        let arr: [u8; 4] = bytes
            .try_into()
            .map_err(|_| CodecError::new("expected 4 bytes for u32"))?;
        Ok(u32::from_le_bytes(arr))
    }
}

/// Built-in zero-dependency little-endian [`Codec`] for `u64`.
#[derive(Clone, Copy, Debug, Default)]
pub struct U64Codec;

impl Codec<u64> for U64Codec {
    fn encode(&self, value: &u64, out: &mut Vec<u8>) -> Result<(), CodecError> {
        out.extend_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn decode(&self, bytes: &[u8]) -> Result<u64, CodecError> {
        let arr: [u8; 8] = bytes
            .try_into()
            .map_err(|_| CodecError::new("expected 8 bytes for u64"))?;
        Ok(u64::from_le_bytes(arr))
    }
}

/// Built-in zero-dependency little-endian [`Codec`] for `i64`.
#[derive(Clone, Copy, Debug, Default)]
pub struct I64Codec;

impl Codec<i64> for I64Codec {
    fn encode(&self, value: &i64, out: &mut Vec<u8>) -> Result<(), CodecError> {
        out.extend_from_slice(&value.to_le_bytes());
        Ok(())
    }

    fn decode(&self, bytes: &[u8]) -> Result<i64, CodecError> {
        let arr: [u8; 8] = bytes
            .try_into()
            .map_err(|_| CodecError::new("expected 8 bytes for i64"))?;
        Ok(i64::from_le_bytes(arr))
    }
}

/// Built-in zero-dependency UTF-8 [`Codec`] for `String`.
#[derive(Clone, Copy, Debug, Default)]
pub struct StringCodec;

impl Codec<String> for StringCodec {
    fn encode(&self, value: &String, out: &mut Vec<u8>) -> Result<(), CodecError> {
        out.extend_from_slice(value.as_bytes());
        Ok(())
    }

    fn decode(&self, bytes: &[u8]) -> Result<String, CodecError> {
        let text =
            core::str::from_utf8(bytes).map_err(|_| CodecError::new("invalid UTF-8 string"))?;
        Ok(String::from(text))
    }
}
