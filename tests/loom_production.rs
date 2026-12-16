//! Zero-drift exhaustive Loom DPOR verification directly on production concurrency
//! primitives in `actor-core`.
//!
//! Run with:
//! ```bash
//! RUSTFLAGS="--cfg loom" cargo test --all-features --test loom_production --release
//! ```

#![cfg(loom)]
#![forbid(unsafe_code)]

use std::sync::Arc;

use actor_core::{
    ActorId, AskError, DeadLetterReason, ExitReason, HeirError, Incarnation, LocalId,
    MailboxConfig, MailboxItem, MailboxReceiver, MailboxRecvItem, MessagePriority, NodeId,
    OverflowPolicy, ReplyTo, SendError, ShardId, SharedHeirSlot, SystemSignal, shared_mailbox,
    shared_mailbox_with_dead_letters, shared_priority_mailbox,
};
use loom::sync::atomic::{AtomicUsize, Ordering};

#[cfg(feature = "stream")]
use actor_core::{
    ProduceOutput, QueueOverflowPolicy, SharedKillSwitch, StageProducer, StreamEnvelope,
    shared_source_queue,
};

fn actor_id(local: u64) -> ActorId {
    ActorId::new(NodeId::LOCAL, ShardId::LOCAL, LocalId(local))
}

#[test]
fn loom_prod_reply_to_send_close_and_future_drop_race() {
    loom::model(|| {
        let (tx, rx) = ReplyTo::<u64>::channel();
        let t1 = loom::thread::spawn(move || tx.send(42));
        let got = loom::future::block_on(rx);
        let send_res = t1.join().unwrap();
        assert_eq!(send_res, Ok(()));
        assert_eq!(got, Ok(42));
    });

    loom::model(|| {
        let (tx, rx) = ReplyTo::<u64>::channel();
        let t1 = loom::thread::spawn(move || tx.send(7));
        drop(rx);
        let send_res = t1.join().unwrap();
        assert!(matches!(send_res, Ok(()) | Err(7)));
    });

    loom::model(|| {
        let (tx, rx) = ReplyTo::<u64>::channel();
        let t1 = loom::thread::spawn(move || drop(tx));
        let got = loom::future::block_on(rx);
        t1.join().unwrap();
        assert_eq!(got, Err(AskError::Closed));
    });
}

#[test]
fn loom_prod_shared_mailbox_bounded_backpressure_and_close() {
    loom::model(|| {
        let (tx, rx) = shared_mailbox::<u32>(actor_id(1), MailboxConfig::bounded(1));
        let t_send = loom::thread::spawn(move || {
            loom::future::block_on(async move {
                tx.send(10).await.unwrap();
                tx.send(20).await.unwrap();
            });
        });

        let got = loom::future::block_on(async move {
            let a = rx.recv().await;
            let b = rx.recv().await;
            (a, b)
        });
        t_send.join().unwrap();

        assert!(matches!(got.0, Some(MailboxItem::User(10))));
        assert!(matches!(got.1, Some(MailboxItem::User(20))));
    });

    loom::model(|| {
        let (tx, rx) = shared_mailbox::<u32>(actor_id(2), MailboxConfig::bounded(1));
        tx.try_send(1).unwrap();

        let tx_blocked = tx.clone();
        let t_send = loom::thread::spawn(move || loom::future::block_on(tx_blocked.send(2)));
        let t_close = loom::thread::spawn(move || {
            rx.close(Incarnation(0), ExitReason::Normal);
        });

        let res = t_send.join().unwrap();
        t_close.join().unwrap();
        assert_eq!(res, Err(SendError::Closed(2)));
    });
}

#[test]
fn loom_prod_shared_mailbox_priority_drop_oldest_and_system_preemption() {
    loom::model(|| {
        let cfg = MailboxConfig::bounded(2).with_overflow(OverflowPolicy::DropOldest);
        let (tx, rx) = shared_priority_mailbox::<u32>(actor_id(3), cfg, None, |&v| {
            if v >= 100 {
                MessagePriority::High
            } else {
                MessagePriority::Low
            }
        });

        let tx1 = tx.clone();
        let t1 = loom::thread::spawn(move || {
            let _ = tx1.try_send(1);
            let _ = tx1.try_send(100);
        });
        let tx2 = tx.clone();
        let t2 = loom::thread::spawn(move || {
            let _ = tx2.send_system(SystemSignal::Stop);
        });

        t1.join().unwrap();
        t2.join().unwrap();

        let first = rx.try_recv();
        assert!(
            matches!(first, Some(MailboxItem::System(SystemSignal::Stop))),
            "system signal must strictly preempt queued priority user messages, got {first:?}"
        );
        let second = rx.try_recv();
        assert!(
            matches!(second, Some(MailboxItem::User(100))),
            "high-priority message must strictly preempt low-priority message, got {second:?}"
        );
    });
}

#[test]
fn loom_prod_shared_mailbox_kill_and_watch_concurrent_close() {
    loom::model(|| {
        let (tx, rx) = shared_mailbox::<u32>(actor_id(4), MailboxConfig::bounded(2));
        let fired = Arc::new(AtomicUsize::new(0));

        let fired_cb = Arc::clone(&fired);
        let wid = tx.watch(Box::new(move |_| {
            fired_cb.fetch_add(1, Ordering::SeqCst);
        }));

        let tx_unwatch = tx.clone();
        let t_unwatch = loom::thread::spawn(move || tx_unwatch.unwatch(wid));

        let tx_kill = tx.clone();
        let t_kill = loom::thread::spawn(move || {
            let _ = tx_kill.send_system(SystemSignal::Kill);
        });

        let t_close = loom::thread::spawn(move || {
            rx.close(Incarnation(0), ExitReason::Killed);
        });

        let _ = t_unwatch.join().unwrap();
        t_kill.join().unwrap();
        t_close.join().unwrap();

        assert!(
            fired.load(Ordering::SeqCst) <= 1,
            "death-watch callback must fire at most once"
        );
    });
}

#[test]
fn loom_prod_shared_heir_slot_exclusive_claim_and_handover() {
    loom::model(|| {
        let slot = SharedHeirSlot::<u64>::new();
        let active_guards = Arc::new(AtomicUsize::new(0));

        let s1 = slot.clone();
        let a1 = Arc::clone(&active_guards);
        let t1 = loom::thread::spawn(move || {
            if let Ok(mut g) = s1.try_claim_or_init(|| 10) {
                let prev = a1.fetch_add(1, Ordering::SeqCst);
                assert_eq!(prev, 0, "SharedHeirSlot must enforce exclusive ownership");
                *g += 1;
                a1.fetch_sub(1, Ordering::SeqCst);
                true
            } else {
                false
            }
        });

        let s2 = slot.clone();
        let a2 = Arc::clone(&active_guards);
        let t2 = loom::thread::spawn(move || match s2.try_claim_or_init(|| 10) {
            Ok(mut g) => {
                let prev = a2.fetch_add(1, Ordering::SeqCst);
                assert_eq!(prev, 0, "SharedHeirSlot must enforce exclusive ownership");
                *g += 5;
                a2.fetch_sub(1, Ordering::SeqCst);
                true
            }
            Err(HeirError::AlreadyClaimed) => false,
        });

        let ok1 = t1.join().unwrap();
        let ok2 = t2.join().unwrap();
        assert!(ok1 || ok2);
        assert_eq!(active_guards.load(Ordering::SeqCst), 0);

        let final_guard = slot.try_claim().unwrap().expect("value handed back on drop");
        let expected = 10 + if ok1 { 1 } else { 0 } + if ok2 { 5 } else { 0 };
        assert_eq!(*final_guard, expected);
    });
}

#[cfg(feature = "stream")]
#[test]
fn loom_prod_shared_source_queue_and_kill_switch() {
    loom::model(|| {
        let (queue, mut producer) =
            shared_source_queue::<u64, ()>(1, QueueOverflowPolicy::Backpressure);

        let q_prod = queue.clone();
        let t_offer = loom::thread::spawn(move || {
            loom::future::block_on(async move {
                q_prod.offer(StreamEnvelope::new(1)).await.unwrap();
                q_prod.offer(StreamEnvelope::new(2)).await.unwrap();
                q_prod.complete();
            });
        });

        let collected = loom::future::block_on(async move {
            let mut out = Vec::new();
            loop {
                match producer.produce(2).await.unwrap() {
                    ProduceOutput::Items(items) => {
                        for env in items {
                            out.push(env.payload);
                        }
                    }
                    ProduceOutput::Complete => break,
                    ProduceOutput::Pending => loom::thread::yield_now(),
                    ProduceOutput::ItemsWithWatermark { items, .. } => {
                        for env in items {
                            out.push(env.payload);
                        }
                    }
                    ProduceOutput::Watermark(_) => {}
                }
            }
            out
        });

        t_offer.join().unwrap();
        assert_eq!(collected, vec![1, 2]);
    });

    loom::model(|| {
        let ks = SharedKillSwitch::new();
        let fires = Arc::new(AtomicUsize::new(0));

        let ks1 = ks.clone();
        let f1 = Arc::clone(&fires);
        let t_attach = loom::thread::spawn(move || {
            ks1.attach_fn(move || {
                f1.fetch_add(1, Ordering::SeqCst);
            });
        });

        let ks2 = ks.clone();
        let t_shut = loom::thread::spawn(move || {
            ks2.shutdown();
        });

        t_attach.join().unwrap();
        t_shut.join().unwrap();

        assert_eq!(
            fires.load(Ordering::SeqCst),
            1,
            "SharedKillSwitch callback must fire exactly once under every attach/shutdown race"
        );
    });
}

#[test]
fn loom_prod_shared_mailbox_batched_dekker_backpressure_no_lost_wakeup() {
    loom::model(|| {
        // Capacity 4 activates consumer batching (`batch_cap == 2`).
        let (tx, rx) = shared_mailbox::<u32>(actor_id(5), MailboxConfig::bounded(4));
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        tx.try_send(3).unwrap();
        tx.try_send(4).unwrap();

        // First pop steals [2, 3] into `rx.local` (`local_remaining == 2`) while [4] stays shared.
        assert!(matches!(rx.try_recv(), Some(MailboxItem::User(1))));
        // Refill shared queue to capacity (`user_queue = [4, 5]`, `local_remaining = 2` -> full).
        tx.try_send(5).unwrap();
        assert_eq!(tx.metrics().user_len, 4);

        // Concurrent producer hits full and races `has_send_waiters` against consumer's SINGLE local pop.
        let tx_blocked = tx.clone();
        let t_send = loom::thread::spawn(move || loom::future::block_on(tx_blocked.send(6)));

        // Pop ONLY item `2` from `rx.local` (never draining `state.user_queue`), then join `t_send`
        // BEFORE popping anything else so no later state-lock pop can mask a lost Dekker wakeup!
        assert!(matches!(rx.try_recv(), Some(MailboxItem::User(2))));
        assert_eq!(t_send.join().unwrap(), Ok(()));

        // Now drain remaining items and verify strict FIFO ordering.
        let mut rest = Vec::with_capacity(4);
        for _ in 0..4 {
            match rx.try_recv() {
                Some(MailboxItem::User(v)) => rest.push(v),
                other => panic!("unexpected mailbox item: {other:?}"),
            }
        }
        assert_eq!(rest, vec![3, 4, 5, 6]);
        assert_eq!(rx.user_len(), 0);
    });
}

#[test]
fn loom_prod_shared_mailbox_batched_system_preemption_and_close_unread() {
    // Sub-model 1: SystemSignal strictly preempts items cached in `rx.local`.
    loom::model(|| {
        let (tx, rx) = shared_mailbox::<u32>(actor_id(6), MailboxConfig::bounded(4));
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        tx.try_send(3).unwrap();

        // Pop 1 -> steals [2, 3] into `rx.local`.
        assert!(matches!(rx.try_recv(), Some(MailboxItem::User(1))));

        let tx_sys = tx.clone();
        let t_sys = loom::thread::spawn(move || {
            let _ = tx_sys.send_system(SystemSignal::Stop);
        });
        t_sys.join().unwrap();

        // Once send_system happens-before try_recv, Stop must strictly preempt cached [2, 3].
        assert!(matches!(
            rx.try_recv(),
            Some(MailboxItem::System(SystemSignal::Stop))
        ));
        assert!(matches!(rx.try_recv(), Some(MailboxItem::User(2))));
        assert!(matches!(rx.try_recv(), Some(MailboxItem::User(3))));
    });

    // Sub-model 2: Concurrent send + close while items sit in `rx.local` reports exact UnreadOnClose.
    loom::model(|| {
        let unread_reported = Arc::new(AtomicUsize::new(0));
        let unread_cb = Arc::clone(&unread_reported);
        let (tx, rx) = shared_mailbox_with_dead_letters::<u32>(
            actor_id(7),
            MailboxConfig::bounded(4),
            Some(std::sync::Arc::new(move |ev| {
                if let DeadLetterReason::UnreadOnClose(n) = ev.reason {
                    unread_cb.fetch_add(n, Ordering::SeqCst);
                }
            })),
        );
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        tx.try_send(3).unwrap();
        // Pop 1 -> steals [2, 3] into `rx.local`.
        assert!(matches!(rx.try_recv(), Some(MailboxItem::User(1))));

        let tx_send = tx.clone();
        let t_send = loom::thread::spawn(move || tx_send.try_send(4));
        let t_close = loom::thread::spawn(move || {
            rx.close(Incarnation(0), ExitReason::Normal);
        });

        let send_ok = t_send.join().unwrap().is_ok();
        t_close.join().unwrap();

        let expected_unread = if send_ok { 3 } else { 2 };
        assert_eq!(
            unread_reported.load(Ordering::SeqCst),
            expected_unread,
            "UnreadOnClose must include both local-cached and shared unread items"
        );
    });
}

#[test]
fn loom_prod_shared_mailbox_mut_recv_packed_local_state_no_lost_wakeup() {
    // Sub-model 1: `&mut rx` fast path (`try_recv_into_mut`) packed `local_state`
    // (`fetch_sub` vs `fetch_or(SEND_WAITERS_BIT)`) never loses a blocked sender wakeup.
    loom::model(|| {
        let (tx, mut rx) = shared_mailbox::<u32>(actor_id(8), MailboxConfig::bounded(4));
        tx.try_send(1).unwrap();
        tx.try_send(2).unwrap();
        tx.try_send(3).unwrap();
        tx.try_send(4).unwrap();

        let mut trace = None;
        // First `&mut` pop steals [2, 3] into `rx.local` in a single lock while [4] stays shared.
        assert_eq!(rx.try_recv_into_mut(&mut trace).unwrap(), Some(1));
        tx.try_send(5).unwrap();
        assert_eq!(tx.metrics().user_len, 4);

        let tx_blocked = tx.clone();
        let t_send = loom::thread::spawn(move || loom::future::block_on(tx_blocked.send(6)));

        // Single `&mut` fast pop from `rx.local` must wake `t_send` before any later state pop.
        assert_eq!(rx.try_recv_into_mut(&mut trace).unwrap(), Some(2));
        assert_eq!(t_send.join().unwrap(), Ok(()));

        let mut rest = Vec::with_capacity(4);
        for _ in 0..4 {
            match rx.try_recv_into_mut(&mut trace) {
                Ok(Some(v)) => rest.push(v),
                other => panic!("unexpected mailbox item: {other:?}"),
            }
        }
        assert_eq!(rest, vec![3, 4, 5, 6]);
        assert_eq!(rx.user_len(), 0);
    });

    // Sub-model 2: `recv_traced_mut` + `was_empty_after_recv` + concurrent send never misses items.
    loom::model(|| {
        let (tx, mut rx) = shared_mailbox::<u32>(actor_id(9), MailboxConfig::bounded(4));
        tx.try_send(10).unwrap();

        let tx2 = tx.clone();
        let t_send = loom::thread::spawn(move || {
            tx2.try_send(20).unwrap();
        });

        let (a, b) = loom::future::block_on(async move {
            let first = rx.recv_traced_mut().await;
            let second = if rx.was_empty_after_recv() {
                // Skip `try_recv_into_mut` just like `drive_actor_loop` does!
                rx.recv_traced_mut().await
            } else {
                let mut tr = None;
                match rx.try_recv_into_mut(&mut tr) {
                    Ok(Some(v)) => Some((MailboxItem::User(v), tr)),
                    Ok(None) => rx.recv_traced_mut().await,
                    Err(sig) => Some((MailboxItem::System(*sig), None)),
                }
            };
            (first, second)
        });
        t_send.join().unwrap();

        assert!(matches!(a, Some((MailboxItem::User(10), None))));
        assert!(matches!(b, Some((MailboxItem::User(20), None))));
    });
}

#[test]
fn loom_prod_shared_mailbox_deferred_batch_credit_and_refill_with_waiters() {
    // Sub-model 1: Capacity 16 activates `batch_cap == 8` and `flush_stride == 2`.
    // Refill under active `send_waiters` + deferred `unflushed_pops` + `flush_local_credit`
    // + multi-producer wake must never lose a wakeup and must preserve strict FIFO order.
    loom::model(|| {
        let (tx, mut rx) = shared_mailbox::<u32>(actor_id(10), MailboxConfig::bounded(16));
        for i in 1..=16 {
            tx.try_send(i).unwrap();
        }
        assert_eq!(tx.metrics().user_len, 16);

        // Two producers park on a full mailbox before the consumer refills its local batch.
        let tx_p1 = tx.clone();
        let t_p1 = loom::thread::spawn(move || loom::future::block_on(tx_p1.send(17)));
        let tx_p2 = tx.clone();
        let t_p2 = loom::thread::spawn(move || loom::future::block_on(tx_p2.send(18)));

        // Pop 1 via slow batch path -> steals [2..=9] into `rx.local` even while producers are parked,
        // freeing 1 slot and waking one producer.
        assert!(matches!(rx.try_recv_batch_item(), Some(MailboxRecvItem::User(1))));
        // Pop 2 via fast local batch path (`unflushed_pops = 1 < flush_stride = 2`), then flush
        // explicitly just like `drive_actor_loop` does before suspending/yielding.
        assert!(matches!(rx.try_recv_batch_item(), Some(MailboxRecvItem::User(2))));
        rx.flush_local_credit();

        // Both producers MUST complete now (2 slots freed!) without any further consumer pops.
        assert_eq!(t_p1.join().unwrap(), Ok(()));
        assert_eq!(t_p2.join().unwrap(), Ok(()));

        // Drain the remaining 16 items and verify every item arrived once (17 & 18 in some order).
        let mut rest = Vec::with_capacity(16);
        for _ in 0..16 {
            match rx.try_recv_batch_item() {
                Some(MailboxRecvItem::User(v)) => rest.push(v),
                other => panic!("unexpected mailbox item: {other:?}"),
            }
        }
        rx.flush_local_credit();
        assert_eq!(&rest[..14], &[3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16]);
        let mut tail = rest[14..].to_vec();
        tail.sort_unstable();
        assert_eq!(tail, vec![17, 18]);
        assert_eq!(rx.user_len(), 0);
    });

    // Sub-model 2: System signal preemption while `unflushed_pops > 0` flushes deferred credit
    // and wakes blocked producers immediately, AND `recv_into_mut` + `was_empty_after_recv`
    // never misses a concurrent send.
    loom::model(|| {
        let (tx, mut rx) = shared_mailbox::<u32>(actor_id(11), MailboxConfig::bounded(16));
        for i in 1..=16 {
            tx.try_send(i).unwrap();
        }
        // First pop steals [2..=9] into `local`; refill 16th slot.
        assert!(matches!(rx.try_recv_batch_item(), Some(MailboxRecvItem::User(1))));
        tx.try_send(17).unwrap();

        // Pop 2 (`unflushed_pops == 1`, NOT yet flushed!).
        assert!(matches!(rx.try_recv_batch_item(), Some(MailboxRecvItem::User(2))));

        // Producer blocks on full while a system signal arrives concurrently.
        let tx_blocked = tx.clone();
        let t_send = loom::thread::spawn(move || loom::future::block_on(tx_blocked.send(18)));
        let tx_sys = tx.clone();
        let t_sys = loom::thread::spawn(move || {
            let _ = tx_sys.send_system(SystemSignal::Inspect);
        });

        t_sys.join().unwrap();
        // Next batch pop sees `has_system == true`, enters slow path, flushes `unflushed_pops == 1`,
        // wakes `t_send`, and returns `Inspect` ahead of cached item `3`.
        assert!(matches!(
            rx.try_recv_batch_item(),
            Some(MailboxRecvItem::System(sig)) if *sig == SystemSignal::Inspect
        ));
        assert_eq!(t_send.join().unwrap(), Ok(()));
        assert!(matches!(rx.try_recv_batch_item(), Some(MailboxRecvItem::User(3))));
        rx.flush_local_credit();
    });

    // Sub-model 3: `recv_into_mut` + `was_empty_after_recv` + concurrent send never misses items.
    loom::model(|| {
        let (tx, mut rx) = shared_mailbox::<u32>(actor_id(12), MailboxConfig::bounded(4));
        tx.try_send(10).unwrap();

        let tx2 = tx.clone();
        let t_send = loom::thread::spawn(move || {
            tx2.try_send(20).unwrap();
        });

        let (a, b) = loom::future::block_on(async move {
            let first = rx.recv_into_mut().await;
            let second = if rx.was_empty_after_recv() {
                rx.recv_into_mut().await
            } else {
                match rx.try_recv_batch_item() {
                    Some(item) => item,
                    None => rx.recv_into_mut().await,
                }
            };
            rx.flush_local_credit();
            (first, second)
        });
        t_send.join().unwrap();

        assert!(matches!(a, MailboxRecvItem::User(10)));
        assert!(matches!(b, MailboxRecvItem::User(20)));
    });
}
