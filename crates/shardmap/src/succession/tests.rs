use super::*;
use std::sync::Barrier;
use std::thread;

fn options(capacity: u32) -> Options {
    protect_current_process().expect("protect test process");
    Options {
        capacity,
        max_key_bytes: 32,
        max_value_bytes: 128,
        default_ttl_ms: None,
    }
}
fn prepare(cache: Cache) -> Prepared {
    cache
        .prepare(
            Operation([3; 16]),
            Peer {
                pid: std::process::id() + 1,
                uid: Peer::current().uid,
            },
            Duration::from_secs(1),
        )
        .expect("prepare")
}
// Unit-only recipient simulation reuses this process's mapping. Independent
// mmap/exec custody, collisions and old process exit are proved by the A/B runner.
fn candidate(p: &Prepared) -> Readiness {
    let mut receipt = p.receipt;
    receipt.recipient = Peer::current();
    let hash = authorization(&p.credential, &Offer::new(receipt, p.lru_limits)).expect("digest");
    for (word, bytes) in p
        .mapping
        .header()
        .authorization
        .iter()
        .zip(hash.as_chunks::<8>().0)
    {
        word.store(u64::from_le_bytes(*bytes), Ordering::Relaxed);
    }
    receipt
}
fn staged(p: &Prepared) -> Staged {
    let receipt = candidate(p);
    Staged::validate(
        p.mapping.clone(),
        Offer::new(receipt, p.lru_limits),
        &p.credential,
    )
    .expect("stage exact engine")
}

#[test]
fn retains_table_slots_payload_and_latest_writes_across_successions() {
    let a = Cache::create(options(8)).expect("create");
    a.insert(b"key", b"old", None).expect("write");
    let identity = a.identity().expect("identity");
    let base = a.mapping_address();
    let value = a.get(b"key").expect("get").expect("value");
    let offsets = a.value_offsets(&value).expect("offset diagnostics");
    let pointer = value.as_ptr() as usize;
    drop(value);
    let p = prepare(a);
    let b = staged(&p).activate(p.receipt.operation).expect("activate");
    assert!(matches!(p.abort(), Err(Error::Inactive)));
    let value = b.get(b"key").expect("get").expect("retained");
    assert_eq!(&*value, b"old");
    assert_eq!(
        b.value_offsets(&value).expect("offset diagnostics"),
        offsets
    );
    assert_eq!(value.as_ptr() as usize, pointer);
    assert_eq!(b.mapping_address(), base);
    drop(value);
    b.insert(b"key", b"latest", None).expect("update");
    let p = prepare(b);
    let c = staged(&p)
        .activate(p.receipt.operation)
        .expect("second handoff");
    drop(p);
    assert_eq!(&*c.get(b"key").expect("get").expect("value"), b"latest");
    assert_eq!(c.identity().expect("identity"), identity);
}

#[test]
fn offset_diagnostics_are_explicit_and_refuse_another_cache() {
    let a = Cache::create(options(2)).expect("create");
    let other = Cache::create(options(2)).expect("create another");
    a.insert(b"key", b"value", None).expect("write");
    let value = a.get(b"key").expect("get").expect("value");
    let (slot, payload) = a.value_offsets(&value).expect("diagnostic");
    assert_eq!(
        value.as_ptr() as usize,
        a.mapping_address() + payload as usize
    );
    assert!(slot < payload);
    assert!(matches!(other.value_offsets(&value), Err(Error::Profile)));
}

/// Conditional writes retain one winner across activation and can replace an expired row.
#[test]
fn conditional_insert_retains_the_competing_winner() {
    let cache = Cache::create(options(2)).expect("create");
    let start = Barrier::new(2);
    let attempt = |value: &[u8]| {
        start.wait();
        cache
            .insert_if_absent(b"winner", value, None)
            .expect("conditional insert")
    };
    let [first, second] = thread::scope(|scope| {
        let first = scope.spawn(|| attempt(b"first"));
        let second = scope.spawn(|| attempt(b"second"));
        [
            first.join().expect("first writer"),
            second.join().expect("second writer"),
        ]
    });
    assert_ne!(first, second);
    let expected: &[u8] = if first { b"first" } else { b"second" };
    let winner = cache.get(b"winner").expect("lookup").expect("winner");
    assert_eq!(&*winner, expected);
    let offsets = cache.value_offsets(&winner).expect("winner offsets");
    drop(winner);
    cache
        .insert(b"expired", b"old", Some(Duration::ZERO))
        .expect("write immediately expired row");

    let prepared = prepare(cache);
    let resumed = staged(&prepared)
        .activate(prepared.receipt.operation)
        .expect("activate committed cache");
    drop(prepared);
    assert!(
        !resumed
            .insert_if_absent(b"winner", b"overwrite", Some(Duration::ZERO))
            .expect("live row refuses replacement")
    );
    let winner = resumed.get(b"winner").expect("lookup").expect("winner");
    assert_eq!(&*winner, expected);
    assert_eq!(
        resumed.value_offsets(&winner).expect("winner offsets"),
        offsets
    );
    drop(winner);
    assert!(
        resumed
            .insert_if_absent(b"expired", b"new", None)
            .expect("replace expired row in the full shard")
    );
    assert_eq!(
        &*resumed.get(b"expired").expect("lookup").expect("live row"),
        b"new"
    );
}

/// Namespace scans borrow only live matching records after cache activation.
#[test]
fn prefix_visit_selects_live_rows_after_activation() {
    let cache = Cache::create(options(4)).expect("create");
    for (key, val, ttl) in [
        (&b"org/a/first"[..], &b"one"[..], None),
        (b"org/a/second", b"two", Some(Duration::from_secs(60))),
        (b"org/a/expired", b"expired", Some(Duration::ZERO)),
        (b"org/b/first", b"other", None),
    ] {
        cache.insert(key, val, ttl).expect("populate namespace");
    }
    let prepared = prepare(cache);
    let cache = staged(&prepared)
        .activate(prepared.receipt.operation)
        .expect("activate committed cache");
    drop(prepared);

    let mut keys = Vec::new();
    cache.visit_prefix(b"org/a/", |key, value, deadline| {
        if key == b"org/a/first" {
            assert_eq!(value, b"one");
            assert!(deadline.is_none());
        } else {
            assert_eq!(key, b"org/a/second");
            assert_eq!(value, b"two");
            assert!(deadline.is_some());
        }
        keys.push(key.to_vec());
        true
    });
    keys.sort();
    assert_eq!(keys, [b"org/a/first".to_vec(), b"org/a/second".to_vec()]);

    let mut visited = 0;
    cache.visit_prefix(b"org/a/", |_, _, _| {
        visited += 1;
        false
    });
    assert_eq!(visited, 1);
    for key in keys {
        assert!(cache.remove(&key).expect("invalidate matching key"));
    }
    assert_eq!(
        &*cache
            .get(b"org/b/first")
            .expect("lookup")
            .expect("other namespace"),
        b"other"
    );
}

/// A donor's recent writes determine the successor's first eviction.
#[test]
fn lru_retains_shared_budget_order_and_live_payload_identity() {
    let profile = LruOptions {
        slots: options(8),
        memory_limit_bytes: 72,
        payload_capacity_bytes: 512,
    };
    let cache = Cache::create_lru(profile).expect("create");
    cache
        .insert(b"org/a/1", &[1; 24], None)
        .expect("first namespace");
    cache
        .insert(b"org/b/1", &[2; 24], None)
        .expect("second namespace");
    cache
        .insert(b"org/a/1", &[3; 24], None)
        .expect("touch first");
    cache
        .insert(b"x", b"x", Some(Duration::ZERO))
        .expect("expired");
    let saved = cache.get(b"org/a/1").expect("lookup").expect("live");
    let ptr = saved.as_ptr() as usize;
    let offsets = cache.value_offsets(&saved).expect("mapped offsets");
    drop(saved);
    let identity = cache.identity().expect("mapping identity");
    let prepared = prepare(cache);
    assert_eq!(prepared.lru_options(), Some(profile));
    let recipient = staged(&prepared);
    assert_eq!(recipient.lru_options(), Some(profile));
    let resumed = recipient
        .activate(prepared.receipt.operation)
        .expect("activate");
    drop(prepared);

    resumed
        .insert(b"org/a/2", &[4; 24], None)
        .expect("shared pressure");
    assert!(resumed.get(b"org/b/1").expect("lookup").is_none());
    assert!(resumed.get(b"x").expect("lookup").is_none());
    let saved = resumed.get(b"org/a/1").expect("lookup").expect("live");
    assert_eq!(&*saved, &[3; 24]);
    assert_eq!(saved.as_ptr() as usize, ptr);
    assert_eq!(
        resumed.value_offsets(&saved).expect("mapped offsets"),
        offsets
    );
    assert_eq!(resumed.identity().expect("mapping identity"), identity);
}

/// Physical refusal preserves existing data before applying logical eviction.
#[test]
fn lru_refused_growth_preserves_the_original_value_and_can_retry() {
    let mut slots = options(4);
    slots.max_key_bytes = 4;
    slots.max_value_bytes = 60;
    let cache = Cache::create_lru(LruOptions {
        slots,
        memory_limit_bytes: 64,
        payload_capacity_bytes: 64,
    })
    .expect("create");
    cache.insert(b"a", &[1; 8], None).expect("first allocation");
    cache
        .insert(b"b", &[2; 15], None)
        .expect("second allocation");
    assert!(matches!(
        cache.insert(b"a", &[3; 47], None),
        Err(Error::Capacity)
    ));
    {
        let first = cache.get(b"a").expect("lookup").expect("unchanged");
        assert_eq!(&*first, &[1; 8]);
    }
    assert!(cache.remove(b"b").expect("release second extent"));
    cache
        .insert(b"a", &[3; 47], None)
        .expect("retry after coalescence");
    assert_eq!(
        &*cache.get(b"a").expect("lookup").expect("updated"),
        &[3; 47]
    );
}

/// A live value larger than the hysteresis target survives its own insertion.
#[test]
fn lru_conditional_insert_has_one_winner_under_byte_pressure() {
    let mut slots = options(4);
    slots.max_value_bytes = 4_000;
    let cache = Cache::create_lru(LruOptions {
        slots,
        memory_limit_bytes: 4_097,
        payload_capacity_bytes: 8_192,
    })
    .expect("create");
    cache.insert(b"a", &[0; 299], None).expect("warm row");

    let start = Barrier::new(2);
    let attempt = |value: u8| {
        start.wait();
        cache
            .insert_if_absent(b"b", &[value; 3_999], None)
            .expect("conditional insert")
    };
    let [first, second] = thread::scope(|scope| {
        let first = scope.spawn(|| attempt(1));
        let second = scope.spawn(|| attempt(2));
        [
            first.join().expect("first writer"),
            second.join().expect("second writer"),
        ]
    });
    assert_ne!(first, second);
    assert!(cache.get(b"a").expect("look up older row").is_none());
    let winner = cache.get(b"b").expect("look up winner").expect("live");
    assert_eq!(&*winner, &[if first { 1 } else { 2 }; 3_999]);
}

/// A payload miss reclaims expired rows even before the slot quota is full.
#[test]
fn lru_reclaims_expired_payloads_on_allocation_miss() {
    let mut slots = options(4);
    slots.max_key_bytes = 1;
    slots.max_value_bytes = 63;
    let cache = Cache::create_lru(LruOptions {
        slots,
        memory_limit_bytes: 64,
        payload_capacity_bytes: 64,
    })
    .expect("create");

    cache
        .insert(b"a", &[0; 63], Some(Duration::ZERO))
        .expect("fill arena with an expired row");
    cache.insert(b"b", b"x", None).expect("reclaim expired row");
    assert!(cache.get(b"a").expect("look up expired row").is_none());
    assert!(cache.remove(b"b").expect("release live row"));

    cache
        .insert(b"a", &[0; 47], Some(Duration::ZERO))
        .expect("seed an expired row that must grow");
    assert!(
        cache
            .insert_if_absent(b"a", &[1; 63], None)
            .expect("retry growth after reaping the old row")
    );
    let value = cache.get(b"a").expect("look up replacement").expect("live");
    assert_eq!(&*value, &[1; 63]);
}

/// Empty slices can share a payload address or begin at the map's end.
#[test]
fn lru_empty_values_report_their_exact_backing_offsets() {
    let mut slots = options(3);
    slots.max_key_bytes = 16;
    slots.max_value_bytes = 16;
    let cache = Cache::create_lru(LruOptions {
        slots,
        memory_limit_bytes: 32,
        payload_capacity_bytes: 32,
    })
    .expect("create");
    let offsets_of = |key: &[u8]| {
        let value = cache.get(key).expect("look up row").expect("live");
        assert!(value.is_empty());
        cache.value_offsets(&value).expect("backing offsets")
    };

    cache.insert(b"12345678", b"", None).expect("first extent");
    cache.insert(b"", b"", None).expect("adjacent extent");
    cache
        .insert(b"123456789abcdefg", b"", None)
        .expect("last extent");

    let (first_slot, first_payload) = offsets_of(b"12345678");
    let (second_slot, second_payload) = offsets_of(b"");
    assert_eq!(first_payload, second_payload);
    assert_eq!(
        second_slot,
        first_slot + cache.identity().expect("identity").slot_stride
    );
    let (_, last_payload) = offsets_of(b"123456789abcdefg");
    assert_eq!(last_payload, cache.identity().expect("identity").bytes);
}

/// The v4 wire and authenticated v5 profile remain distinct and exact.
#[test]
fn lru_offer_binds_its_byte_profile_without_changing_fixed_readiness() {
    let fixed = prepare(Cache::create(options(4)).expect("fixed cache"));
    assert_eq!(
        serde_json::to_vec(&Offer::from(fixed.receipt)).expect("fixed offer"),
        serde_json::to_vec(&fixed.receipt).expect("original v4 receipt")
    );
    let cache = Cache::create_lru(LruOptions {
        slots: options(4),
        memory_limit_bytes: 192,
        payload_capacity_bytes: 256,
    })
    .expect("LRU cache");
    let prepared = prepare(cache);
    let receipt = candidate(&prepared);
    let mut limits = prepared.lru_limits.expect("profile");
    let bytes = serde_json::to_vec(&Offer::new(receipt, Some(limits))).expect("LRU offer");
    assert!(serde_json::from_slice::<Readiness>(&bytes).is_err());
    let decoded = serde_json::from_slice::<Offer>(&bytes).expect("decode LRU offer");
    assert_eq!(decoded.parts().expect("profile"), (receipt, Some(limits)));
    limits.memory_limit_bytes -= 1;
    assert!(matches!(
        Staged::validate(
            prepared.mapping.clone(),
            Offer::new(receipt, Some(limits)),
            &prepared.credential
        ),
        Err(Error::Profile)
    ));
}

#[test]
fn abort_restores_original_handle_and_refuses_stale_activation() {
    let a = Cache::create(options(8)).expect("create");
    a.insert(b"key", b"committed", None).expect("write");
    let pointer = a.get(b"key").expect("get").expect("value").as_ptr() as usize;
    let p = prepare(a);
    let b = staged(&p);
    let a = p.abort().expect("other participant failed before commit");
    assert!(matches!(
        b.activate(Operation([3; 16])),
        Err(Error::Inactive)
    ));
    let value = a.get(b"key").expect("get").expect("value");
    assert_eq!(&*value, b"committed");
    assert_eq!(value.as_ptr() as usize, pointer);
    drop(value);
    a.insert(b"key", b"after-abort", None)
        .expect("resumed write");
    let p = prepare(a);
    let b = staged(&p);
    drop(p); // Uncertain outcome must not implicitly abort.
    let b = b
        .activate(Operation([3; 16]))
        .expect("recorded global commit");
    assert_eq!(
        &*b.get(b"key").expect("get").expect("value"),
        b"after-abort"
    );
}

#[test]
fn live_worker_borrow_refuses_prepare_and_timeout_returns_active_cache() {
    let a = Cache::create(options(8)).expect("create");
    a.insert(b"key", b"value", None).expect("write");
    let worker = a.clone();
    let value = worker.get(b"key").expect("get").expect("value");
    let failed = a
        .prepare(
            Operation([4; 16]),
            Peer {
                pid: std::process::id() + 1,
                uid: Peer::current().uid,
            },
            Duration::from_millis(5),
        )
        .expect_err("live worker must drain");
    assert!(matches!(failed.error, Error::DrainTimeout));
    assert_eq!(&*value, b"value");
    drop(value);
    drop(worker);
    let a = failed.cache;
    a.insert(b"key", b"after-timeout", None)
        .expect("still active");
    let p = prepare(a);
    let a = p.abort().expect("abort");
    assert_eq!(
        &*a.get(b"key").expect("get").expect("value"),
        b"after-timeout"
    );
}

#[test]
fn preparation_waits_for_last_acknowledged_worker_write() {
    let a = Cache::create(options(8)).expect("create");
    let worker = a.clone();
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (stop_tx, stop_rx) = std::sync::mpsc::channel();
    let writer = thread::spawn(move || {
        worker
            .insert(b"sequence", &1u64.to_le_bytes(), None)
            .expect("write");
        ready_tx.send(()).expect("ready");
        stop_rx.recv().expect("close application admission");
        worker
            .insert(b"sequence", &2u64.to_le_bytes(), None)
            .expect("last admitted write");
    });
    ready_rx.recv().expect("ready");
    let waiter = thread::spawn(move || prepare(a));
    stop_tx.send(()).expect("stop");
    writer.join().expect("writer");
    let p = waiter.join().expect("drained");
    let b = staged(&p).activate(p.receipt.operation).expect("activate");
    assert_eq!(
        &*b.get(b"sequence").expect("get").expect("value"),
        &2u64.to_le_bytes()
    );
}

#[test]
fn capacity_ttl_defaults_limits_and_expired_slot_reuse_survive_attach() {
    let a = Cache::create(options(2)).expect("create");
    a.insert(b"live", b"one", None).expect("write");
    a.insert(b"expires", b"two", Some(Duration::from_millis(15)))
        .expect("write");
    assert!(matches!(
        a.insert(b"full", b"three", None),
        Err(Error::Capacity)
    ));
    let p = prepare(a);
    let b = staged(&p).activate(p.receipt.operation).expect("activate");
    thread::sleep(Duration::from_millis(25));
    assert!(b.get(b"expires").expect("get").is_none());
    b.insert(b"new", b"three", None).expect("reclaim expired");
    assert_eq!(&*b.get(b"live").expect("get").expect("value"), b"one");
    assert!(matches!(b.insert(&[0; 33], b"v", None), Err(Error::Limit)));
    assert!(matches!(b.insert(b"v", &[0; 129], None), Err(Error::Limit)));
    assert!(matches!(b.get(&[0; 33]), Err(Error::Limit)));
    assert!(b.remove(b"live").expect("remove"));
    assert!(!b.remove(b"live").expect("remove"));
    b.insert(b"", b"", None).expect("empty key/value");
    assert!(b.get(b"").expect("get").is_some());
    let a = Cache::create(Options {
        default_ttl_ms: Some(0),
        ..options(2)
    })
    .expect("default ttl");
    a.insert(b"key", b"value", None).expect("write");
    assert!(a.get(b"key").expect("get").is_none());
    assert!(!a.remove(b"key").expect("remove expired"));
}

#[test]
fn fixed_shard_quota_refuses_skew_without_spilling_or_evicting() {
    let a = Cache::create(options(256)).expect("create");
    assert_eq!(a.shard_count(), 64);
    assert_eq!(a.shard_capacity(0), Some(4));
    assert_eq!(a.shard_capacity(64), None);
    let keys: Vec<_> = (0..10000u64)
        .map(u64::to_le_bytes)
        .filter(|key| {
            crate::storage::stripe_index(
                crate::storage::hash_key(key),
                crate::storage::shift_for(64),
            ) == 0
        })
        .take(5)
        .collect();
    assert_eq!(keys.len(), 5);
    for key in &keys[..4] {
        a.insert(key, b"value", None).expect("within quota");
    }
    assert!(matches!(
        a.insert(&keys[4], b"value", None),
        Err(Error::Capacity)
    ));
    assert!(a.remove(&keys[0]).expect("remove"));
    a.insert(&keys[4], b"replacement", None)
        .expect("reuse same shard");
    for key in &keys[1..4] {
        assert_eq!(&*a.get(key).expect("get").expect("value"), b"value");
    }
}

#[test]
fn deletion_churn_never_requires_another_table_allocation() {
    let a = Cache::create(options(32)).expect("create");
    for i in 0..32u64 {
        a.insert(&i.to_le_bytes(), b"value", None).expect("fill");
    }
    for i in 32..20000u64 {
        assert!(a.remove(&(i - 32).to_le_bytes()).expect("remove"));
        a.insert(&i.to_le_bytes(), b"new", None)
            .expect("no allocation growth");
    }
    let p = prepare(a);
    let b = staged(&p)
        .activate(p.receipt.operation)
        .expect("attach after churn");
    for i in 19968..20000u64 {
        assert_eq!(
            &*b.get(&i.to_le_bytes()).expect("get").expect("value"),
            b"new"
        );
    }
}

#[test]
fn credentials_recipient_operation_engine_profile_and_replay_are_checked() {
    let a = Cache::create(options(4)).expect("create");
    let p = prepare(a);
    let receipt = candidate(&p);
    assert!(matches!(
        Staged::validate(p.mapping.clone(), receipt, &[0; 32]),
        Err(Error::Unauthorized)
    ));
    let fd = || p.mapping.file.try_clone().expect("fd").into();
    let engine = EngineBuildDigest::current();
    let mut wrong = receipt;
    wrong.recipient.pid += 1;
    assert!(matches!(
        Staged::attach(fd(), wrong, &p.credential, engine),
        Err(Error::Unauthorized)
    ));
    let mut wrong = receipt;
    wrong.engine_abi[0] ^= 1;
    assert!(matches!(
        Staged::attach(fd(), wrong, &p.credential, engine),
        Err(Error::Profile)
    ));
    assert!(matches!(
        Staged::validate(p.mapping.clone(), wrong, &p.credential),
        Err(Error::Profile)
    ));
    let mut wrong = receipt;
    wrong.options.capacity += 1;
    assert!(matches!(
        Staged::validate(p.mapping.clone(), wrong, &p.credential),
        Err(Error::Profile)
    ));
    let mut wrong = receipt;
    wrong.memory_policy = MemoryPolicy::Locked;
    assert!(matches!(
        Staged::validate(p.mapping.clone(), wrong, &p.credential),
        Err(Error::Profile)
    ));
    let mut wrong = receipt;
    wrong.operation = Operation([8; 16]);
    assert!(matches!(
        Staged::validate(p.mapping.clone(), wrong, &p.credential),
        Err(Error::Unauthorized)
    ));
    assert!(matches!(
        staged(&p).activate(Operation([9; 16])),
        Err(Error::Unauthorized)
    ));
    let stale = staged(&p);
    let b = staged(&p).activate(p.receipt.operation).expect("activate");
    assert!(matches!(
        stale.activate(p.receipt.operation),
        Err(Error::Inactive)
    ));
    assert!(matches!(
        Staged::validate(p.mapping.clone(), receipt, &p.credential),
        Err(Error::Inactive)
    ));
    drop(b);
}

#[test]
fn qualified_receive_checks_distinct_builds_and_local_target_before_transfer() {
    let current = EngineBuildDigest::current();
    let mut other = current;
    other.0[0] ^= 1;
    assert!(matches!(
        QualifiedBuildPair::new(current, current),
        Err(Error::Profile)
    ));
    let pair = QualifiedBuildPair::new(current, other).expect("distinct pair");
    let (mut stream, companion) = UnixStream::pair().expect("socket pair");
    drop(companion);
    // SAFETY: this deliberately unqualified target receives no backing. The
    // closed socket would report an I/O error if receive attempted to read it.
    assert!(matches!(
        unsafe { Staged::receive_qualified(&mut stream, Peer::current(), pair) },
        Err(Error::Profile)
    ));
}

#[test]
fn occupied_virtual_range_is_refused_without_overwriting_it() {
    let a = Cache::create(options(4)).expect("create");
    a.insert(b"key", b"value", None).expect("write");
    let p = prepare(a);
    let receipt = candidate(&p);
    let fd = p.mapping.file.try_clone().expect("fd").into();
    let result = Staged::attach(fd, receipt, &p.credential, EngineBuildDigest::current());
    assert!(matches!(result, Err(Error::Io(error)) if error.raw_os_error() == Some(libc::EEXIST)));
    let a = p.abort().expect("original mapping unchanged");
    assert_eq!(&*a.get(b"key").expect("get").expect("value"), b"value");
}

#[test]
fn format_and_descriptor_policy_refuse_import() {
    let a = Cache::create(options(4)).expect("create");
    let p = prepare(a);
    let receipt = candidate(&p);
    // SAFETY: parked cache, prefix only, no outstanding reference during write.
    unsafe {
        std::ptr::addr_of_mut!((*p.mapping.ptr.as_ptr().cast::<Header>()).layout).write(3);
    }
    assert!(matches!(
        Staged::validate(p.mapping.clone(), receipt, &p.credential),
        Err(Error::Profile)
    ));
    use std::os::unix::fs::PermissionsExt;
    let file = tempfile::tempfile().expect("file");
    file.set_permissions(std::fs::Permissions::from_mode(0o644))
        .expect("mode");
    let result = Staged::attach(
        file.into(),
        receipt,
        &p.credential,
        EngineBuildDigest::current(),
    );
    assert!(matches!(result, Err(Error::Profile)));
}

#[test]
fn peer_rejection_precedes_preparation_and_pageable_is_default() {
    let a = Cache::create(options(4)).expect("create");
    assert_eq!(a.memory_policy(), MemoryPolicy::Pageable);
    let (stream, _other) = UnixStream::pair().expect("pair");
    let mut wrong = Peer::current();
    wrong.pid += 1;
    assert!(matches!(
        authenticate_peer(&stream, wrong),
        Err(Error::Unauthorized)
    ));
    authenticate_peer(&stream, Peer::current()).expect("matching kernel credentials");
    a.insert(b"key", b"still active", None).expect("not paused");
    assert_eq!(
        &*a.get(b"key").expect("get").expect("value"),
        b"still active"
    );
}

#[test]
fn ttl_presence_updates_and_overflow_preserve_values() {
    let a = Cache::create(options(2)).expect("create");
    a.insert(b"key", b"never", None).expect("no ttl");
    a.insert(b"key", b"expired", Some(Duration::ZERO))
        .expect("zero ttl");
    assert!(a.get(b"key").expect("get").is_none());
    a.insert(b"key", b"again", None).expect("clear ttl");
    a.insert(b"key", b"live", Some(Duration::from_secs(3600)))
        .expect("set ttl");
    assert!(matches!(
        a.insert(b"key", b"bad", Some(Duration::MAX)),
        Err(Error::Limit)
    ));
    assert!(matches!(
        a.insert(b"key", b"bad", Some(Duration::from_millis(u64::MAX))),
        Err(Error::Limit)
    ));
    assert_eq!(&*a.get(b"key").expect("get").expect("retained"), b"live");
    a.insert(b"key", b"never again", None)
        .expect("clear ttl again");
    assert!(a.remove(b"key").expect("live remove"));
    a.insert(b"key", b"zero", Some(Duration::ZERO))
        .expect("expired slot");
    assert!(!a.remove(b"key").expect("expired remove"));
    let a = Cache::create(Options {
        default_ttl_ms: Some(u64::MAX),
        ..options(2)
    })
    .expect("profile");
    assert!(matches!(a.insert(b"key", b"bad", None), Err(Error::Limit)));
}

#[test]
fn abort_racing_activation_never_exposes_two_active_caches() {
    for _ in 0..8 {
        let a = Cache::create(options(4)).expect("create");
        a.insert(b"key", b"value", None).expect("write");
        let p = prepare(a);
        let b = staged(&p);
        let ready = Arc::new(std::sync::Barrier::new(2));
        let other = ready.clone();
        let worker = thread::spawn(move || {
            other.wait();
            p.abort()
        });
        ready.wait();
        let successor = b.activate(Operation([3; 16]));
        let old = worker.join().expect("race");
        assert_ne!(old.is_ok(), successor.is_ok());
        let active = old.or(successor).expect("one owner");
        assert_eq!(&*active.get(b"key").expect("get").expect("value"), b"value");
    }
}

#[test]
fn malformed_control_frames_close_every_received_descriptor() {
    use std::io::Write;
    use std::net::Shutdown;
    use std::os::unix::fs::MetadataExt;
    protect_current_process().expect("protect");
    let file = tempfile::tempfile().expect("file");
    let identity = file.metadata().expect("metadata");
    let references = || {
        std::fs::read_dir("/proc/self/fd")
            .expect("fds")
            .filter_map(|p| {
                let metadata = std::fs::metadata(p.ok()?.path()).ok()?;
                Some(usize::from(
                    metadata.dev() == identity.dev() && metadata.ino() == identity.ino(),
                ))
            })
            .sum::<usize>()
    };
    let before = references();
    let a = Cache::create(options(2)).expect("create");
    let prepared = prepare(a);
    let bytes = serde_json::to_vec(&prepared.receipt).expect("receipt");
    let mut short = (bytes.len() as u32).to_le_bytes().to_vec();
    short.extend(bytes);
    short.extend([0; 7]);
    let mut invalid = 3u32.to_le_bytes().to_vec();
    invalid.extend(b"{!}");
    for (count, payload) in [
        (0, vec![]),
        (16, vec![]),
        (1, 2050u32.to_le_bytes().to_vec()),
        (1, invalid),
        (1, short),
    ] {
        let (mut left, mut right) = UnixStream::pair().expect("pair");
        let mut tag = [1u8];
        let mut iov = libc::iovec {
            iov_base: tag.as_mut_ptr().cast(),
            iov_len: 1,
        };
        let mut control = [0u64; 16];
        // SAFETY: initialized with live aligned buffers; test deliberately sends
        // bounded invalid payloads/descriptor counts, not forged kernel cmsgs.
        let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
        msg.msg_iov = &mut iov;
        msg.msg_iovlen = 1;
        if count != 0 {
            msg.msg_control = control.as_mut_ptr().cast();
            // SAFETY: at most 16 valid descriptors fit this aligned buffer.
            unsafe {
                msg.msg_controllen = libc::CMSG_SPACE(count * 4) as usize;
                let c = libc::CMSG_FIRSTHDR(&msg);
                (*c).cmsg_level = libc::SOL_SOCKET;
                (*c).cmsg_type = libc::SCM_RIGHTS;
                (*c).cmsg_len = libc::CMSG_LEN(count * 4) as usize;
                for i in 0..count as usize {
                    libc::CMSG_DATA(c)
                        .cast::<i32>()
                        .add(i)
                        .write(file.as_raw_fd());
                }
            }
        }
        // SAFETY: synchronous call; borrowed test buffers and descriptor are live.
        assert_eq!(
            unsafe { libc::sendmsg(right.as_raw_fd(), &msg, libc::MSG_NOSIGNAL) },
            1
        );
        right.write_all(&payload).expect("payload");
        right.shutdown(Shutdown::Write).expect("eof");
        assert!(transport::receive(&mut left).is_err());
        assert_eq!(
            references(),
            before,
            "received descriptor leaked on rejected frame"
        );
    }
}
