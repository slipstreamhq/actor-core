//! Internal synchronization shim switching between `loom::sync` (under `#[cfg(loom)]`),
//! `std::sync` (under `feature = "std"`), and `spin::Mutex` + `alloc::sync::Arc` +
//! `core::sync::atomic` (under `#![no_std]`) so cross-core primitives work identically on
//! bare metal and remain Loom-verified with zero model-to-code drift.

#[cfg(feature = "std")]
use spin as _;

#[cfg(not(feature = "std"))]
pub(crate) use alloc::sync::Arc;
#[cfg(not(feature = "std"))]
pub(crate) use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
#[cfg(all(feature = "std", loom))]
pub(crate) use loom::sync::{
    Arc, MutexGuard,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};
#[cfg(not(feature = "std"))]
pub(crate) use spin::MutexGuard;
#[cfg(all(feature = "std", not(loom)))]
pub(crate) use std::sync::{
    Arc, MutexGuard,
    atomic::{AtomicBool, AtomicUsize, Ordering},
};

#[cfg(all(feature = "std", loom))]
type InnerMutex<T> = loom::sync::Mutex<T>;
#[cfg(all(feature = "std", not(loom)))]
type InnerMutex<T> = std::sync::Mutex<T>;
#[cfg(not(feature = "std"))]
type InnerMutex<T> = spin::Mutex<T>;

/// Zero-cost poisoning-transparent mutex unifying `loom::sync::Mutex`, `std::sync::Mutex`,
/// and `#![no_std]` `spin::Mutex`.
#[repr(transparent)]
pub(crate) struct Mutex<T>(InnerMutex<T>);

impl<T> Mutex<T> {
    #[inline]
    pub(crate) fn new(value: T) -> Self {
        Self(InnerMutex::new(value))
    }

    #[inline]
    pub(crate) fn lock(&self) -> MutexGuard<'_, T> {
        #[cfg(feature = "std")]
        {
            self.0.lock().unwrap_or_else(|e| e.into_inner())
        }
        #[cfg(not(feature = "std"))]
        {
            self.0.lock()
        }
    }

    #[cfg(not(loom))]
    #[inline]
    pub(crate) fn try_lock(&self) -> Option<MutexGuard<'_, T>> {
        #[cfg(feature = "std")]
        {
            match self.0.try_lock() {
                Ok(guard) => Some(guard),
                Err(std::sync::TryLockError::Poisoned(e)) => Some(e.into_inner()),
                Err(std::sync::TryLockError::WouldBlock) => None,
            }
        }
        #[cfg(not(feature = "std"))]
        {
            self.0.try_lock()
        }
    }

    #[cfg(not(loom))]
    #[inline]
    pub(crate) fn get_mut(&mut self) -> &mut T {
        #[cfg(feature = "std")]
        {
            self.0.get_mut().unwrap_or_else(|e| e.into_inner())
        }
        #[cfg(not(feature = "std"))]
        {
            self.0.get_mut()
        }
    }
}
