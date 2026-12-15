//! Credit-based end-to-end network backpressure state machines (`#![no_std]`).
//!
//! Delegates directly to [`credit_flow`] to enforce invariant `H2-3`
//! (`CreditBasedNetworkBackpressure`):
//! - Outbound data-lane frames consume credits from [`CreditWindow`] and park
//!   waiting senders cleanly when exhausted, while control-lane frames bypass
//!   credits completely (preventing bidirectional request/reply transport deadlocks).
//! - Dropping an already-woken credit waiter before re-polling hands off the
//!   wakeup to the next waiting sender (preventing lost wakeups).
//! - Receivers track in-flight deliveries with [`InboundCreditTracker`], reject
//!   peers that violate their credit budget, and coalesce [`crate::remote::WireFrame::CreditGrant`]
//!   frames while guaranteeing zero starvation when a sender's window runs low.

pub use credit_flow::{
    CreditError, CreditProtocolViolation, CreditWindow, InboundCreditTracker,
};
