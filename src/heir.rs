//! Shard-local read-mostly snapshots ([`LocalPersistentTerm`]) and panic-safe
//! supervision state handover ([`HeirSlot`] / [`HeirGuard`]).
//!
//! Inspired by Erlang's `persistent_term` and ETS `{heir, Pid, Data}` ownership
//! transfer:
//!
//! - [`LocalPersistentTerm<T>`] publishes immutable `Rc<T>` snapshots on a single
//!   shard with zero atomics and zero locks on the read path, allowing readers
//!   holding older snapshots to finish unaffected while writers publish newer
//!   generations.
//! - [`HeirSlot<T>`] lets a supervisor or actor system hold ownership of expensive
//!   in-memory state (caches, session tables, `!Send` buffers) across actor failures,
//!   panics, and restarts. An actor checks out exclusive mutable access via a
//!   panic-safe RAII [`HeirGuard<T>`]; if the actor returns an error or unwinds
//!   under `PanicPolicy::Isolate`, [`HeirGuard::drop`] automatically returns the
//!   intact state to the [`HeirSlot<T>`] before the restarted incarnation starts.

use alloc::rc::Rc;
use core::{
    cell::RefCell,
    fmt,
    ops::{Deref, DerefMut},
};

struct LocalTermState<T> {
    current: Rc<T>,
    generation: u64,
}

/// Zero-atomic shard-local read-mostly snapshot cell (single-shard analogue of
/// Erlang's `persistent_term`).
///
/// Cloning [`LocalPersistentTerm`] shares the same underlying cell on the shard
/// via `Rc` with zero atomic instructions.
pub struct LocalPersistentTerm<T> {
    inner: Rc<RefCell<LocalTermState<T>>>,
}

impl<T> Clone for LocalPersistentTerm<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
        }
    }
}

impl<T: fmt::Debug> fmt::Debug for LocalPersistentTerm<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.inner.borrow();
        f.debug_struct("LocalPersistentTerm")
            .field("generation", &state.generation)
            .field("current", &*state.current)
            .finish()
    }
}

impl<T> LocalPersistentTerm<T> {
    /// Creates a new shard-local persistent term initialized with `initial` at generation `1`.
    pub fn new(initial: T) -> Self {
        Self::from_rc(Rc::new(initial))
    }

    /// Creates a new shard-local persistent term from an existing `Rc<T>` at generation `1`.
    pub fn from_rc(initial: Rc<T>) -> Self {
        Self {
            inner: Rc::new(RefCell::new(LocalTermState {
                current: initial,
                generation: 1,
            })),
        }
    }

    /// Returns a cloned `Rc<T>` handle to the current immutable snapshot (zero atomics).
    ///
    /// Callers may hold the returned `Rc<T>` across `.await` points while concurrent
    /// writers publish newer generations.
    #[inline]
    pub fn get(&self) -> Rc<T> {
        Rc::clone(&self.inner.borrow().current)
    }

    /// Executes `f` against a reference to the current snapshot.
    ///
    /// Releases the internal `RefCell` borrow before invoking `f`, so calling [`Self::put`]
    /// or [`Self::get`] re-entrantly from inside `f` never panics.
    #[inline]
    pub fn with<R>(&self, f: impl FnOnce(&T) -> R) -> R {
        let snap = self.get();
        f(&snap)
    }

    /// Atomically swaps in `value` as the new snapshot and returns the new generation.
    pub fn put(&self, value: T) -> u64 {
        self.put_rc(Rc::new(value))
    }

    /// Atomically swaps in `value` as the new snapshot and returns the new generation.
    pub fn put_rc(&self, value: Rc<T>) -> u64 {
        let mut state = self.inner.borrow_mut();
        state.current = value;
        state.generation = state.generation.saturating_add(1);
        state.generation
    }

    /// Returns the monotonic snapshot generation (starts at `1`).
    #[inline]
    pub fn generation(&self) -> u64 {
        self.inner.borrow().generation
    }
}

/// Error returned by [`HeirSlot`] operations when state is already exclusively checked out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum HeirError {
    /// Another live [`HeirGuard`] currently holds exclusive ownership of this slot's state.
    AlreadyClaimed,
}

impl fmt::Display for HeirError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::AlreadyClaimed => f.write_str("heir slot state is already exclusively claimed"),
        }
    }
}

impl core::error::Error for HeirError {}

struct HeirState<T> {
    value: Option<T>,
    checked_out: bool,
    handovers: u64,
}

struct InitReservation<'a, T> {
    slot: &'a RefCell<HeirState<T>>,
    armed: bool,
}

impl<'a, T> InitReservation<'a, T> {
    fn disarm(mut self) {
        self.armed = false;
    }
}

impl<T> Drop for InitReservation<'_, T> {
    fn drop(&mut self) {
        if self.armed {
            self.slot.borrow_mut().checked_out = false;
        }
    }
}

/// Shard-local supervision heir slot (Erlang ETS `{heir, Pid, Data}` analogue).
///
/// Allows a supervisor or factory closure to retain hot in-memory `!Send` state
/// across actor restarts and panics. Cloning [`HeirSlot`] produces another handle
/// to the same underlying slot without requiring `T: Clone`.
pub struct HeirSlot<T> {
    inner: Rc<RefCell<HeirState<T>>>,
}

impl<T> Clone for HeirSlot<T> {
    #[inline]
    fn clone(&self) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
        }
    }
}

impl<T> Default for HeirSlot<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T> fmt::Debug for HeirSlot<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.inner.borrow();
        f.debug_struct("HeirSlot")
            .field("has_value", &state.value.is_some())
            .field("checked_out", &state.checked_out)
            .field("handovers", &state.handovers)
            .finish()
    }
}

impl<T> HeirSlot<T> {
    /// Creates an empty [`HeirSlot`].
    pub fn new() -> Self {
        Self {
            inner: Rc::new(RefCell::new(HeirState {
                value: None,
                checked_out: false,
                handovers: 0,
            })),
        }
    }

    /// Creates an [`HeirSlot`] pre-seeded with `value`.
    pub fn with_value(value: T) -> Self {
        Self {
            inner: Rc::new(RefCell::new(HeirState {
                value: Some(value),
                checked_out: false,
                handovers: 0,
            })),
        }
    }

    /// Attempts to claim exclusive ownership of the stored state if present.
    ///
    /// Returns `Ok(None)` if the slot is currently empty, or `Err(HeirError::AlreadyClaimed)`
    /// if another [`HeirGuard`] currently holds the state.
    pub fn try_claim(&self) -> Result<Option<HeirGuard<T>>, HeirError> {
        let mut state = self.inner.borrow_mut();
        if state.checked_out {
            return Err(HeirError::AlreadyClaimed);
        }
        let Some(value) = state.value.take() else {
            return Ok(None);
        };
        state.checked_out = true;
        Ok(Some(HeirGuard {
            slot: Rc::clone(&self.inner),
            value: Some(value),
        }))
    }

    /// Claims the inherited state if present, or initializes a fresh value with `init`
    /// (outside internal borrows so re-entrant inspection or panics inside `init` remain safe).
    ///
    /// Returns `Err(HeirError::AlreadyClaimed)` if another [`HeirGuard`] currently holds the state.
    pub fn try_claim_or_init(&self, init: impl FnOnce() -> T) -> Result<HeirGuard<T>, HeirError> {
        {
            let mut state = self.inner.borrow_mut();
            if state.checked_out {
                return Err(HeirError::AlreadyClaimed);
            }
            if let Some(existing) = state.value.take() {
                state.checked_out = true;
                return Ok(HeirGuard {
                    slot: Rc::clone(&self.inner),
                    value: Some(existing),
                });
            }
            state.checked_out = true;
        }

        let reservation = InitReservation {
            slot: &self.inner,
            armed: true,
        };
        let value = init();
        reservation.disarm();

        Ok(HeirGuard {
            slot: Rc::clone(&self.inner),
            value: Some(value),
        })
    }

    /// Claims the inherited state if present, or initializes `T::default()`.
    pub fn try_claim_or_default(&self) -> Result<HeirGuard<T>, HeirError>
    where
        T: Default,
    {
        self.try_claim_or_init(T::default)
    }

    /// Replaces the stored value when not currently checked out, returning the previous value.
    pub fn put(&self, value: T) -> Result<Option<T>, HeirError> {
        let mut state = self.inner.borrow_mut();
        if state.checked_out {
            return Err(HeirError::AlreadyClaimed);
        }
        Ok(state.value.replace(value))
    }

    /// Extracts and removes the stored value when not currently checked out.
    pub fn take(&self) -> Result<Option<T>, HeirError> {
        let mut state = self.inner.borrow_mut();
        if state.checked_out {
            return Err(HeirError::AlreadyClaimed);
        }
        Ok(state.value.take())
    }

    /// Returns `true` if a live [`HeirGuard`] currently holds exclusive ownership.
    #[inline]
    pub fn is_claimed(&self) -> bool {
        self.inner.borrow().checked_out
    }

    /// Returns `true` if the slot currently holds an unclaimed value ready for handover.
    #[inline]
    pub fn has_value(&self) -> bool {
        self.inner.borrow().value.is_some()
    }

    /// Returns the total number of times a dropped [`HeirGuard`] handed state back to this slot.
    #[inline]
    pub fn handovers(&self) -> u64 {
        self.inner.borrow().handovers
    }
}

/// Panic-safe RAII guard granting an actor exclusive mutable access to state owned by an [`HeirSlot`].
///
/// Dropping [`HeirGuard`] — whether on normal actor stop, error exit, or unwinding panic
/// under `PanicPolicy::Isolate` — automatically returns the intact `T` back to the [`HeirSlot`]
/// so the next supervised incarnation inherits it immediately with zero disk I/O.
pub struct HeirGuard<T> {
    slot: Rc<RefCell<HeirState<T>>>,
    value: Option<T>,
}

impl<T: fmt::Debug> fmt::Debug for HeirGuard<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HeirGuard")
            .field("value", &self.value)
            .finish()
    }
}

impl<T> HeirGuard<T> {
    /// Detaches and returns the owned value permanently without handing it back to the [`HeirSlot`].
    pub fn into_inner(mut self) -> T {
        let value = self.value.take().expect("HeirGuard always holds value");
        self.slot.borrow_mut().checked_out = false;
        value
    }
}

impl<T> Deref for HeirGuard<T> {
    type Target = T;

    #[inline]
    fn deref(&self) -> &Self::Target {
        self.value.as_ref().expect("HeirGuard always holds value")
    }
}

impl<T> DerefMut for HeirGuard<T> {
    #[inline]
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.value.as_mut().expect("HeirGuard always holds value")
    }
}

impl<T> Drop for HeirGuard<T> {
    fn drop(&mut self) {
        if let Some(val) = self.value.take() {
            let mut state = self.slot.borrow_mut();
            state.value = Some(val);
            state.checked_out = false;
            state.handovers = state.handovers.saturating_add(1);
        }
    }
}

#[cfg(feature = "std")]
mod shared {
    use core::{
        fmt,
        ops::{Deref, DerefMut},
    };

    use crate::{
        heir::HeirError,
        sync_loom::{Arc, Mutex},
    };

    struct SharedHeirState<T> {
        value: Option<T>,
        checked_out: bool,
        handovers: u64,
    }

    struct SharedInitReservation<'a, T> {
        slot: &'a Mutex<SharedHeirState<T>>,
        armed: bool,
    }

    impl<T> SharedInitReservation<'_, T> {
        fn disarm(mut self) {
            self.armed = false;
        }
    }

    impl<T> Drop for SharedInitReservation<'_, T> {
        fn drop(&mut self) {
            if self.armed {
                self.slot
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .checked_out = false;
            }
        }
    }

    /// Cross-shard `Send + Sync` supervision heir slot preserving warm in-memory state across
    /// supervised actor failures, panics, and restarts.
    ///
    /// Cloning [`SharedHeirSlot`] shares the same underlying slot without requiring `T: Clone`.
    pub struct SharedHeirSlot<T> {
        inner: Arc<Mutex<SharedHeirState<T>>>,
    }

    impl<T> Clone for SharedHeirSlot<T> {
        #[inline]
        fn clone(&self) -> Self {
            Self {
                inner: Arc::clone(&self.inner),
            }
        }
    }

    impl<T> Default for SharedHeirSlot<T> {
        fn default() -> Self {
            Self::new()
        }
    }

    impl<T> fmt::Debug for SharedHeirSlot<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            let state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            f.debug_struct("SharedHeirSlot")
                .field("has_value", &state.value.is_some())
                .field("checked_out", &state.checked_out)
                .field("handovers", &state.handovers)
                .finish()
        }
    }

    impl<T> SharedHeirSlot<T> {
        /// Creates an empty [`SharedHeirSlot`].
        pub fn new() -> Self {
            Self {
                inner: Arc::new(Mutex::new(SharedHeirState {
                    value: None,
                    checked_out: false,
                    handovers: 0,
                })),
            }
        }

        /// Creates a [`SharedHeirSlot`] pre-seeded with `value`.
        pub fn with_value(value: T) -> Self {
            Self {
                inner: Arc::new(Mutex::new(SharedHeirState {
                    value: Some(value),
                    checked_out: false,
                    handovers: 0,
                })),
            }
        }

        /// Attempts to claim exclusive ownership of the stored state if present.
        pub fn try_claim(&self) -> Result<Option<SharedHeirGuard<T>>, HeirError> {
            let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if state.checked_out {
                return Err(HeirError::AlreadyClaimed);
            }
            let Some(value) = state.value.take() else {
                return Ok(None);
            };
            state.checked_out = true;
            Ok(Some(SharedHeirGuard {
                slot: Arc::clone(&self.inner),
                value: Some(value),
            }))
        }

        /// Claims the inherited state if present, or initializes a fresh value via `init`
        /// (invoked outside the internal mutex so re-entry and unwinds remain safe).
        pub fn try_claim_or_init(
            &self,
            init: impl FnOnce() -> T,
        ) -> Result<SharedHeirGuard<T>, HeirError> {
            {
                let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if state.checked_out {
                    return Err(HeirError::AlreadyClaimed);
                }
                if let Some(existing) = state.value.take() {
                    state.checked_out = true;
                    return Ok(SharedHeirGuard {
                        slot: Arc::clone(&self.inner),
                        value: Some(existing),
                    });
                }
                state.checked_out = true;
            }

            let reservation = SharedInitReservation {
                slot: &self.inner,
                armed: true,
            };
            let value = init();
            reservation.disarm();

            Ok(SharedHeirGuard {
                slot: Arc::clone(&self.inner),
                value: Some(value),
            })
        }

        /// Claims the inherited state if present, or initializes `T::default()`.
        pub fn try_claim_or_default(&self) -> Result<SharedHeirGuard<T>, HeirError>
        where
            T: Default,
        {
            self.try_claim_or_init(T::default)
        }

        /// Replaces the stored value when not currently checked out, returning the previous value.
        pub fn put(&self, value: T) -> Result<Option<T>, HeirError> {
            let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if state.checked_out {
                return Err(HeirError::AlreadyClaimed);
            }
            Ok(state.value.replace(value))
        }

        /// Extracts and removes the stored value when not currently checked out.
        pub fn take(&self) -> Result<Option<T>, HeirError> {
            let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            if state.checked_out {
                return Err(HeirError::AlreadyClaimed);
            }
            Ok(state.value.take())
        }

        /// Returns `true` if a live [`SharedHeirGuard`] currently holds exclusive ownership.
        #[inline]
        pub fn is_claimed(&self) -> bool {
            self.inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .checked_out
        }

        /// Returns `true` if the slot currently holds an unclaimed value ready for handover.
        #[inline]
        pub fn has_value(&self) -> bool {
            self.inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .value
                .is_some()
        }

        /// Returns the total number of times a dropped [`SharedHeirGuard`] returned state to this slot.
        #[inline]
        pub fn handovers(&self) -> u64 {
            self.inner
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .handovers
        }
    }

    /// Panic-safe RAII guard granting exclusive mutable access to state retained in a
    /// [`SharedHeirSlot<T>`].
    ///
    /// Dropping [`SharedHeirGuard`] (including during an isolated panic unwind under
    /// [`crate::PanicPolicy::Isolate`]) automatically hands `T` back to the
    /// [`SharedHeirSlot<T>`] before the restarted actor incarnation starts.
    pub struct SharedHeirGuard<T> {
        slot: Arc<Mutex<SharedHeirState<T>>>,
        value: Option<T>,
    }

    impl<T: fmt::Debug> fmt::Debug for SharedHeirGuard<T> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("SharedHeirGuard")
                .field("value", &self.value)
                .finish()
        }
    }

    impl<T> SharedHeirGuard<T> {
        /// Detaches and returns the owned value permanently without returning it to the slot.
        pub fn into_inner(mut self) -> T {
            let value = self.value.take().expect("SharedHeirGuard always holds value");
            self.slot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .checked_out = false;
            value
        }
    }

    impl<T> Deref for SharedHeirGuard<T> {
        type Target = T;

        #[inline]
        fn deref(&self) -> &Self::Target {
            self.value
                .as_ref()
                .expect("SharedHeirGuard always holds value")
        }
    }

    impl<T> DerefMut for SharedHeirGuard<T> {
        #[inline]
        fn deref_mut(&mut self) -> &mut Self::Target {
            self.value
                .as_mut()
                .expect("SharedHeirGuard always holds value")
        }
    }

    impl<T> Drop for SharedHeirGuard<T> {
        fn drop(&mut self) {
            if let Some(val) = self.value.take() {
                let mut state = self.slot.lock().unwrap_or_else(|e| e.into_inner());
                state.value = Some(val);
                state.checked_out = false;
                state.handovers = state.handovers.saturating_add(1);
            }
        }
    }
}

#[cfg(feature = "std")]
pub use shared::{SharedHeirGuard, SharedHeirSlot};
