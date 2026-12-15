//! Standalone formal verification, model-checking, concurrency-checking, and chaos DST
//! suite for `glommio-actors`.
//!
//! Kept outside the root workspace so production crates (`actor-core` and
//! `glommio-actors`) retain zero verification dependencies or compile overhead.
//!
//! - `tests/stateright_models.rs`: Exhaustive BFS/DFS state-machine models (`H2-1`, `H2-2`,
//!   `H2-4`, `SH-1..SH-5`, `SUP-1..SUP-5`, and reliable delivery) driving real `#![no_std]`
//!   core state machines.
//! - `tests/loom_concurrency.rs`: Exhaustive DPOR cross-core interleaving proofs (`MB-1`,
//!   `MB-5`, `MB-6`, `REG-2`, `H2-3`).
//! - `tests/chaos_dst.rs`: Seed-driven randomized Chaos DST on `SimRuntime` with
//!   linearizability and safety oracles.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

/// Deterministic xorshift64* PRNG shared across chaos DST scenarios.
#[derive(Clone, Copy, Debug)]
pub struct DeterministicRng {
    state: u64,
}

impl DeterministicRng {
    /// Creates a new deterministic PRNG from `seed` (mapping `0` to a non-zero constant).
    #[inline]
    pub const fn new(seed: u64) -> Self {
        let s = if seed == 0 {
            0x9e37_79b9_7f4a_7c15
        } else {
            seed
        };
        Self { state: s }
    }

    /// Returns the next pseudorandom `u64`.
    #[inline]
    pub fn next_u64(&mut self) -> u64 {
        let mut x = self.state;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.state = x;
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    }

    /// Returns a uniform-ish integer in `0..upper` (returns `0` when `upper == 0`).
    #[inline]
    pub fn gen_range(&mut self, upper: usize) -> usize {
        if upper == 0 {
            0
        } else {
            (self.next_u64() as usize) % upper
        }
    }

    /// Returns `true` with probability `num / den`.
    #[inline]
    pub fn chance(&mut self, num: u64, den: u64) -> bool {
        debug_assert!(den > 0);
        (self.next_u64() % den) < num
    }
}
