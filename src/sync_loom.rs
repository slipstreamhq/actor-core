//! Internal synchronization shim switching between `loom::sync` (under `#[cfg(loom)]`),
//! `std::sync` (under `feature = "std"`), and `spin::{Mutex, RwLock}` plus `alloc::sync::{Arc, Weak}`
//! plus `core::sync::atomic` (under `#![no_std]`) so cross-core primitives work identically on
//! bare metal and remain Loom-verified with zero model-to-code drift.

#[cfg(feature = "std")]
use spin as _;

#[cfg(not(feature = "std"))]
pub(crate) use alloc::sync::{Arc, Weak};
#[cfg(not(feature = "std"))]
pub(crate) use core::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
#[cfg(all(feature = "std", loom))]
pub(crate) use loom::sync::{
    Arc, MutexGuard, RwLockReadGuard, RwLockWriteGuard, Weak,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};
#[cfg(not(feature = "std"))]
pub(crate) use spin::{MutexGuard, RwLockReadGuard, RwLockWriteGuard};
#[cfg(all(feature = "std", not(loom)))]
pub(crate) use std::sync::{
    Arc, MutexGuard, RwLockReadGuard, RwLockWriteGuard, Weak,
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
};

#[cfg(all(feature = "std", loom))]
type InnerMutex<T> = loom::sync::Mutex<T>;
#[cfg(all(feature = "std", not(loom)))]
type InnerMutex<T> = std::sync::Mutex<T>;
#[cfg(not(feature = "std"))]
type InnerMutex<T> = spin::Mutex<T>;

#[cfg(all(feature = "std", loom))]
type InnerRwLock<T> = loom::sync::RwLock<T>;
#[cfg(all(feature = "std", not(loom)))]
type InnerRwLock<T> = std::sync::RwLock<T>;
#[cfg(not(feature = "std"))]
type InnerRwLock<T> = spin::RwLock<T>;

/// Zero-cost poisoning-transparent mutex unifying `loom::sync::Mutex`, `std::sync::Mutex`,
/// and `#![no_std]` `spin::Mutex`.
#[repr(transparent)]
pub(crate) struct Mutex<T>(InnerMutex<T>);

impl<T: Default> Default for Mutex<T> {
    #[inline]
    fn default() -> Self {
        Self::new(T::default())
    }
}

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

/// Zero-cost poisoning-transparent read-write lock unifying `loom::sync::RwLock`,
/// `std::sync::RwLock`, and `#![no_std]` `spin::RwLock`.
#[repr(transparent)]
pub(crate) struct RwLock<T>(InnerRwLock<T>);

impl<T> RwLock<T> {
    #[inline]
    pub(crate) fn new(value: T) -> Self {
        Self(InnerRwLock::new(value))
    }

    #[inline]
    pub(crate) fn read(&self) -> RwLockReadGuard<'_, T> {
        #[cfg(feature = "std")]
        {
            self.0.read().unwrap_or_else(|e| e.into_inner())
        }
        #[cfg(not(feature = "std"))]
        {
            self.0.read()
        }
    }

    #[inline]
    pub(crate) fn write(&self) -> RwLockWriteGuard<'_, T> {
        #[cfg(feature = "std")]
        {
            self.0.write().unwrap_or_else(|e| e.into_inner())
        }
        #[cfg(not(feature = "std"))]
        {
            self.0.write()
        }
    }
}
