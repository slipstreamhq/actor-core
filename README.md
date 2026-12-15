# actor-core

Pure-Rust, runtime-agnostic `#![no_std]` + `alloc`, `#![forbid(unsafe_code)]` typed actor engine designed for thread-per-core and single-threaded async runtimes.

`actor-core` powers [glommio-actors](https://github.com/glommio/glommio-actors) and [actors-tokio](https://github.com/slipstreamhq/actors-tokio) and is decoupled from any specific async runtime through the minimal `ActorRuntime` trait (plus a built-in virtual-clock `SimRuntime` for deterministic simulation testing).

## What It Includes

- **Typed actors and dual-lane lazy mailboxes:** `Actor`, `ActorContext`, `ShardServices`, `LocalMailbox` (zero atomics, priority user lanes, `SystemSignal` preemption, `StashBuffer`, dead-letter hooks, out-of-band `sys:get_status`), and cross-core `SharedMailbox` behind `feature = "std"`.
- **OTP supervision and `gen_statem` FSMs:** `SupervisorBuilder`, `SupervisorActor`, `SupervisorHandle` (`OneForOne`, `OneForAll`, `RestForOne`, dynamic children, mailbox-preserving restarts, links, watches), `StateMachineActor` / `FsmAdapter`, `HeirSlot` / `SharedHeirSlot`, and `StdPanicBoundary` (`feature = "std"`).
- **Per-entity sharding and discovery:** `LocalShardRegion` with race-free passivation and bounded LRU eviction, `HashPartitioner`, `LocalReceptionist`, `LocalGroupRouter`, `ConsistentHashRing`, and `LocalEventBus`.
- **Persistence, projections, reminders, and external state stores:** `PersistentActor`, `PersistentActorAdapter`, `ProjectionRunner`, `ReminderScheduler`, `DurableStateActor`, `StateStore`, and closure actors (`FnActor`, `AsyncFnActor`).
- **Pull-backpressured streaming (`stream` feature):** `ProducerActor`, `ProcessorActor`, `MapAsyncActor`, `BatchSinkActor`, fused `StreamSource` / `FlowBuilder` DSL, `Balance`/`Broadcast`/`Partition`/`Merge`/`Zip`/`Concat`/`Conflate`/`Extrapolate`, event-time `Tumbling`/`Sliding`/`Session` windows with watermarks, `LocalSourceQueue`/`SharedSourceQueue`, and `LocalKillSwitch`/`SharedKillSwitch`.
- **Distributed protocol primitives (`remote` module):** 40-variant bounded binary `WireFrame` codec, `RemoteCodec` / `AskRemoteCodec` / `EnvelopeRemoteCodec`, optional `PostcardCodec` (`postcard`) and `JsonCodec` (`serde-json`), and typed wrappers over `raft-fsm`, `swim-gossip`, `tablet-topology`, `crdt-core`, `credit-flow`, `reliable-delivery`, and `journal-core`.
- **Deterministic simulation, TestKit, and observability:** `SimRuntime` (`sim` feature), `LocalTestProbe`, W3C Trace Context (`TraceContext`), and `:observer` snapshots.

## Features

- Default: pure `#![no_std]` + `alloc`.
- `std`: enables `SharedMailbox`, `SharedHeirSlot`, `StdPanicBoundary`, cross-thread `ReplyTo::channel()`, `std::error::Error` impls, thread-local `TraceContext` scoping, and (with `stream`) `SharedSourceQueue` / `SharedKillSwitch`.
- `sim`: enables `SimRuntime` virtual-clock deterministic executor.
- `stream`: enables pull-backpressured streaming stages, fused DSL, and event-time windowing.
- `macros`: enables `#[actor_protocol]` (via `actor-core-macros`) to generate typed message enums, `Actor` dispatch, client/region extension traits (`ActorTarget`/`RegionTarget`), and optional `RemoteCodec` implementations.
- `postcard`: enables `#![no_std]` `PostcardCodec`.
- `serde-json`: enables `JsonCodec` (implies `std`).
- `tracing`: enables structured `tracing` diagnostics for dead letters and lifecycle events.

## Verification

```bash
# Pure no_std check
cargo check --no-default-features

# Core deterministic simulation tests (71 tests)
cargo test --all-features

# Zero-drift Loom DPOR proofs on ReplyTo, SharedMailbox, SharedHeirSlot, SharedSourceQueue, SharedKillSwitch
RUSTFLAGS="--cfg loom" cargo test --all-features --test loom_production --release

# Stateright BFS models (21), standalone Loom (4), Chaos DST (13), and Parser Fuzz (6)
cargo test --manifest-path verification/Cargo.toml --release

# Kani bounded SMT proofs (16 harnesses)
cargo kani --all-features --output-format=terse
```

## License

Dual-licensed under [Apache-2.0](LICENSE-APACHE) or [MIT](LICENSE-MIT).
