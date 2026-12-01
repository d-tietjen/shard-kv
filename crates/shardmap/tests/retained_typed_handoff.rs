//! Cooperative transfer of a retained typed cache between independently executed processes.
//!
//! Set `SHARDMAP_RETAINED_FIXTURE_SUCCESSOR` to a separately built test executable
//! for the recipient role. The supervisor reads both exact engine identities
//! from the selected artifacts before admitting an explicit build pair.
#![cfg(all(target_os = "linux", target_pointer_width = "64"))]

use bytes::Bytes;
use serde::{Deserialize, Serialize};
use shardmap::RetainedCodecShardMap;
use shardmap::succession::{
    Cache, EngineBuildDigest, Identity, LruOptions, Operation, Options, Peer, QualifiedBuildPair,
    Staged, authenticate_peer, protect_current_process,
};
use std::fs;
use std::io::ErrorKind;
use std::os::unix::net::{UnixListener, UnixStream};
use std::path::Path;
use std::process::{Child, Command};
use std::thread;
use std::time::{Duration, Instant};

const ROLE: &str = "SHARDMAP_RETAINED_FIXTURE_ROLE";
const SOURCE_PID: &str = "SHARDMAP_RETAINED_FIXTURE_SOURCE_PID";
const SUCCESSOR_BINARY: &str = "SHARDMAP_RETAINED_FIXTURE_SUCCESSOR";
const OPERATION: Operation = Operation([27; 16]);
const TIMEOUT: Duration = Duration::from_secs(10);
const SOCKET: &str = "cache.sock";
const KEY: &str = "cached";
const LEFT: &str = "left-final";
const RIGHT: &str = "peer-first";

type TypedCache = RetainedCodecShardMap<String, String>;

/// Physical identity of warm records observed through the typed namespaces.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct WarmBacking {
    identity: Identity,
    base: usize,
    left: WarmLocation,
    right: WarmLocation,
}

/// Original slot, payload offset, and payload pointer of one live value.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct WarmLocation {
    slot: u64,
    payload: u64,
    pointer: usize,
}

/// Both facades consume or clone handles to one active engine.
fn namespaces(cache: Cache) -> (TypedCache, TypedCache) {
    let left = TypedCache::from_retained_engine(Bytes::from_static(b"left"), cache.clone())
        .expect("left typed namespace");
    let right = TypedCache::from_retained_engine(Bytes::from_static(b"peer"), cache)
        .expect("right typed namespace");
    (left, right)
}

/// Record the typed pointer and find its existing encoded key for raw slot diagnostics.
fn warm_location(view: &TypedCache, expected: &str) -> WarmLocation {
    let value = view
        .get_ref(KEY)
        .expect("typed mapping")
        .expect("warm value");
    assert_eq!(value.value().expect("decode warm value"), expected);
    let pointer = value.raw().as_ptr();
    drop(value);

    let cache = view.retained_engine();
    let mut encoded_key = None;
    cache.visit_prefix(b"", |key, bytes, _| {
        if bytes.as_ptr() == pointer {
            encoded_key = Some(key.to_vec());
            false
        } else {
            true
        }
    });
    let encoded_key = encoded_key.expect("mapped record for typed pointer");
    let value = cache
        .get(&encoded_key)
        .expect("raw lookup")
        .expect("warm record");
    let (slot, payload) = cache
        .value_offsets(&value)
        .expect("retained slot and payload");
    assert_eq!(value.as_ptr(), pointer);
    assert_eq!(cache.mapping_address() + payload as usize, pointer as usize);
    WarmLocation {
        slot,
        payload,
        pointer: pointer as usize,
    }
}

/// Observe both typed namespaces on the same mapped object.
fn warm_backing(left: &TypedCache, right: &TypedCache) -> WarmBacking {
    let cache = left.retained_engine();
    let identity = cache.identity().expect("retained identity");
    assert_eq!(
        right.retained_engine().identity().expect("same backing"),
        identity
    );
    WarmBacking {
        identity,
        base: cache.mapping_address(),
        left: warm_location(left, LEFT),
        right: warm_location(right, RIGHT),
    }
}

/// Run the same typed read workload and sample only this participant's memory.
fn measure_reads(role: &str, left: &TypedCache, right: &TypedCache) {
    const PAIRS: usize = 2_048;
    let start = Instant::now();
    for _ in 0..PAIRS {
        assert_eq!(
            left.get(KEY).expect("left workload read").as_deref(),
            Some(LEFT)
        );
        assert_eq!(
            right.get(KEY).expect("right workload read").as_deref(),
            Some(RIGHT)
        );
    }
    let elapsed_ns = start.elapsed().as_nanos();
    let memory =
        fs::read_to_string("/proc/self/smaps_rollup").expect("sample owned process memory");
    let kib = |name: &str| -> u64 {
        memory
            .lines()
            .find_map(|line| line.strip_prefix(name))
            .and_then(|amount| amount.split_ascii_whitespace().next())
            .expect("memory counter")
            .parse()
            .expect("memory KiB")
    };
    println!(
        "retained_typed_measurement {}",
        serde_json::json!({
            "role": role,
            "engine": EngineBuildDigest::current(),
            "reads": PAIRS * 2,
            "elapsed_ns": elapsed_ns,
            "shared_kib": kib("Shared_Clean:") + kib("Shared_Dirty:"),
            "private_kib": kib("Private_Clean:") + kib("Private_Dirty:"),
        })
    );
}

/// Publish a fixture record atomically so readers never see partial data.
fn publish(dir: &Path, name: &str, bytes: impl AsRef<[u8]>) {
    let temporary = dir.join(format!("{name}.tmp"));
    fs::write(&temporary, bytes).expect("write fixture record");
    fs::rename(temporary, dir.join(name)).expect("publish fixture record");
}

/// Read a record once it is published in the private case directory.
fn record(dir: &Path, name: &str) -> Option<Vec<u8>> {
    match fs::read(dir.join(name)) {
        Ok(bytes) => Some(bytes),
        Err(error) if error.kind() == ErrorKind::NotFound => None,
        Err(error) => panic!("read fixture record {name}: {error}"),
    }
}

/// Bound every wait for an owned participant or fixture marker.
fn wait_for<T>(event: &str, mut check: impl FnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + TIMEOUT;
    loop {
        if let Some(result) = check() {
            return result;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {event}");
        thread::sleep(Duration::from_millis(10));
    }
}

/// Bind the test to the exact UID and child PID chosen by its supervisor.
fn fixture_peer(pid: u32) -> Peer {
    Peer {
        pid,
        uid: Peer::current().uid,
    }
}

/// Prevent a stalled descriptor transfer from holding either process open.
fn bound_stream(stream: &UnixStream) {
    stream
        .set_read_timeout(Some(TIMEOUT))
        .expect("set read timeout");
    stream
        .set_write_timeout(Some(TIMEOUT))
        .expect("set write timeout");
}

/// Warm two namespaces, park their last handle, and export the live backing.
fn source() {
    let dir = Path::new(".");
    let cache = Cache::create_lru(LruOptions {
        slots: Options {
            capacity: 8,
            max_key_bytes: 32,
            max_value_bytes: 64,
            default_ttl_ms: None,
        },
        memory_limit_bytes: 70,
        payload_capacity_bytes: 256,
    })
    .expect("retained LRU cache");
    assert_eq!(cache.shard_count(), 1, "fixture keys share the same stripe");
    let (left, right) = namespaces(cache);
    left.insert_ref(KEY, "left-first").expect("warm left");
    right.insert_ref(KEY, RIGHT).expect("warm right");
    right
        .insert_ref_with_ttl("gone", "expired", Some(0))
        .expect("absolute expiry");
    left.insert_ref(KEY, LEFT)
        .expect("move left to the newest position");
    let warm = warm_backing(&left, &right);
    measure_reads("source", &left, &right);

    let listener = UnixListener::bind(SOCKET).expect("bind cooperative cache socket");
    listener.set_nonblocking(true).expect("bound accept wait");
    publish(
        dir,
        "source-ready",
        serde_json::to_vec(&warm).expect("encode backing"),
    );
    let recipient = wait_for("successor PID", || record(dir, "successor-pid"));
    let recipient = fixture_peer(
        str::from_utf8(&recipient)
            .expect("PID text")
            .parse()
            .expect("PID"),
    );
    let mut stream = wait_for("successor connection", || match listener.accept() {
        Ok((stream, _)) => Some(stream),
        Err(error) if error.kind() == ErrorKind::WouldBlock => None,
        Err(error) => panic!("accept successor: {error}"),
    });
    bound_stream(&stream);
    authenticate_peer(&stream, recipient).expect("authenticated child recipient");
    drop(right);
    let mut prepared = left
        .into_retained_engine()
        .prepare(OPERATION, recipient, TIMEOUT)
        .expect("park the last active handle");
    assert_eq!(prepared.readiness().backing, warm.identity);
    prepared.send(&mut stream).expect("send mapped backing");

    match wait_for("supervisor decision", || record(dir, "decision")).as_slice() {
        b"commit" => {
            wait_for("source retirement", || record(dir, "retire-source"));
            drop(prepared);
        }
        b"abort" => {
            let (left, right) = namespaces(prepared.abort().expect("restore source ownership"));
            assert_eq!(warm_backing(&left, &right), warm);
            assert_eq!(right.get("gone").expect("source expiry"), None);
            assert!(
                left.try_insert_ref("after-abort", "restored")
                    .expect("source can write")
            );
            assert_eq!(
                left.get("after-abort").expect("source read").as_deref(),
                Some("restored")
            );
        }
        decision => panic!("unrecognized supervisor decision: {decision:?}"),
    }
}

/// Stage the exact backing and exercise typed reads and eviction after source exit.
fn successor() {
    let dir = Path::new(".");
    let source_pid = std::env::var(SOURCE_PID)
        .expect("supervised source PID")
        .parse()
        .expect("source PID");
    let mut stream = UnixStream::connect(SOCKET).expect("connect to source");
    bound_stream(&stream);
    let [source, target]: [EngineBuildDigest; 2] =
        serde_json::from_slice(&record(dir, "build-pair").expect("supervisor build pins"))
            .expect("decode build pins");
    assert_eq!(EngineBuildDigest::current(), target);
    let peer = fixture_peer(source_pid);
    // SAFETY: this fixture launches the two locally compiled artifacts using
    // one cache profile and native layout. The source consumes its last active
    // handle before transfer, and only the supervisor decision enables I/O.
    let staged = unsafe {
        if source == target {
            Staged::receive(&mut stream, peer)
        } else {
            let pair = QualifiedBuildPair::new(source, target).expect("distinct build pins");
            Staged::receive_qualified(&mut stream, peer, pair)
        }
    }
    .expect("stage original cache");
    let warm: WarmBacking =
        serde_json::from_slice(&record(dir, "source-ready").expect("original backing evidence"))
            .expect("decode backing");
    assert_eq!(staged.readiness().operation, OPERATION);
    assert_eq!(staged.readiness().backing, warm.identity);
    assert_eq!(staged.mapping_address(), warm.base);
    assert_eq!(
        staged
            .lru_options()
            .expect("retained LRU profile")
            .memory_limit_bytes,
        70
    );
    publish(dir, "staged", b"ready");

    match wait_for("supervisor decision", || record(dir, "decision")).as_slice() {
        b"abort" => drop(staged),
        b"commit" => {
            let cache = staged
                .activate(OPERATION)
                .expect("activate committed cache");
            publish(dir, "activated", b"ready");
            wait_for("supervised source exit", || record(dir, "source-exited"));

            let (left, right) = namespaces(cache);
            assert_eq!(warm_backing(&left, &right), warm);
            measure_reads("successor", &left, &right);
            assert_eq!(right.get("gone").expect("successor expiry"), None);
            left.insert_ref("pressure", "abcdefghijklmnopqrstuvwx")
                .expect("add byte pressure");
            assert_eq!(
                right.get(KEY).expect("oldest namespace value evicted"),
                None
            );
            assert_eq!(
                left.get(KEY).expect("recent value stays").as_deref(),
                Some(LEFT)
            );
            assert_eq!(warm_location(&left, LEFT), warm.left);
            assert_eq!(
                left.get("pressure")
                    .expect("successor write survives")
                    .as_deref(),
                Some("abcdefghijklmnopqrstuvwx"),
            );
            assert!(left.delete(KEY).expect("clear warmed row"));
            assert!(left.delete("pressure").expect("clear pressure row"));
            left.insert_ref("revoke/item", "left")
                .expect("revocable row");
            right.insert_ref("revoke/item", "peer").expect("peer row");
            left.insert_ref("keep", "live").expect("unrelated row");
            for key in left.keys().expect("typed snapshot") {
                if key.starts_with("revoke/") {
                    assert!(left.delete(&key).expect("invalidate matching prefix"));
                }
            }
            assert_eq!(left.keys().expect("remaining namespace"), ["keep"]);
            assert_eq!(
                right.get("revoke/item").expect("peer lookup").as_deref(),
                Some("peer")
            );
        }
        decision => panic!("unrecognized supervisor decision: {decision:?}"),
    }
}

/// A child created by this test. Reap it on assertion failure or timeout.
struct Participant(Child);

impl Participant {
    /// Execute only the subprocess role in the fixture's private directory.
    fn spawn(executable: &Path, dir: &Path, role: &str, source_pid: Option<u32>) -> Self {
        let mut command = Command::new(executable);
        command
            .current_dir(dir)
            .args(["--ignored", "--exact", "participant", "--nocapture"])
            .env(ROLE, role);
        if let Some(pid) = source_pid {
            command.env(SOURCE_PID, pid.to_string());
        }
        Self(command.spawn().expect("start cache participant"))
    }

    /// Observe a participant's progress without waiting for a failed child.
    fn wait_marker(&mut self, dir: &Path, name: &str) {
        wait_for(name, || {
            let marker = record(dir, name);
            assert!(
                marker.is_some() || self.0.try_wait().expect("poll child").is_none(),
                "child exited before {name}",
            );
            marker
        });
    }

    /// Reap a successful child by the fixture deadline.
    fn wait_success(&mut self) {
        let status = wait_for("successful child exit", || {
            self.0.try_wait().expect("poll child")
        });
        assert!(status.success(), "cache participant failed: {status}");
    }
}

impl Drop for Participant {
    fn drop(&mut self) {
        if !matches!(self.0.try_wait(), Ok(Some(_))) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
}

/// Route the child executable to the coordinator-owned source or successor role.
#[test]
#[ignore = "executed by the retained cache fixture"]
fn participant() {
    let Ok(role) = std::env::var(ROLE) else {
        return;
    };
    protect_current_process().expect("enable retained cache process protection");
    match role.as_str() {
        "source" => source(),
        "successor" => successor(),
        "engine-identity" => publish(
            Path::new("."),
            "successor-engine",
            serde_json::to_vec(&EngineBuildDigest::current()).expect("encode candidate identity"),
        ),
        _ => panic!("unrecognized cache participant role: {role}"),
    }
}

/// Coordinate a single committed or aborted transfer between the two owned children.
fn exercise(decision: &str) {
    let temporary = tempfile::tempdir().expect("private cache fixture directory");
    let dir = temporary.path();
    let source_binary = std::env::current_exe().expect("source test executable");
    let successor_binary = std::env::var_os(SUCCESSOR_BINARY)
        .map(|path| fs::canonicalize(path).expect("successor test executable"));
    let source_engine = EngineBuildDigest::current();
    let target_engine = if let Some(path) = &successor_binary {
        let mut identity = Participant::spawn(path, dir, "engine-identity", None);
        identity.wait_success();
        serde_json::from_slice(&record(dir, "successor-engine").expect("candidate identity"))
            .expect("decode candidate identity")
    } else {
        source_engine
    };
    publish(
        dir,
        "build-pair",
        serde_json::to_vec(&[source_engine, target_engine]).expect("encode exact build pair"),
    );
    println!("engine pair: {source_engine:?} -> {target_engine:?}");
    let mut source = Participant::spawn(&source_binary, dir, "source", None);
    source.wait_marker(dir, "source-ready");
    let mut successor = Participant::spawn(
        successor_binary.as_deref().unwrap_or(&source_binary),
        dir,
        "successor",
        Some(source.0.id()),
    );
    publish(dir, "successor-pid", successor.0.id().to_string());
    successor.wait_marker(dir, "staged");
    publish(dir, "decision", decision);
    if decision == "commit" {
        successor.wait_marker(dir, "activated");
        publish(dir, "retire-source", b"retire");
        source.wait_success();
        publish(dir, "source-exited", b"exited");
    } else {
        source.wait_success();
    }
    successor.wait_success();
}

/// The successor retains the typed backing and eviction order after the source exits.
#[test]
fn commit_keeps_typed_cache_and_lru_after_source_exit() {
    exercise("commit");
}

/// The source can read and write the original typed cache after abort.
#[test]
fn abort_preserves_the_original_typed_cache() {
    exercise("abort");
}
