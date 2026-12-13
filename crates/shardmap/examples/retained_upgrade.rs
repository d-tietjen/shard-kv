//! Run an upgrade, a cancelled upgrade and a refused cache profile in separate processes.
//! The parent supervises the source child and becomes the successor. Its decision is
//! volatile. A real supervisor must persist one decision for all participants.

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
fn main() -> Result<(), Box<dyn std::error::Error>> {
    linux::run()
}

#[cfg(not(all(target_os = "linux", target_pointer_width = "64")))]
fn main() {
    eprintln!("retained_upgrade requires 64-bit Linux");
    std::process::exit(1);
}

#[cfg(all(target_os = "linux", target_pointer_width = "64"))]
mod linux {
    use shardmap::RetainedCodecShardMap;
    use shardmap::succession::{
        Cache, LruOptions, Operation, Options, Peer, Staged, authenticate_peer,
        protect_current_process,
    };
    use std::io::{ErrorKind, Read, Write};
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::net::{UnixListener, UnixStream};
    use std::process::{Child, Command};
    use std::time::{Duration, Instant};

    type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
    type View = RetainedCodecShardMap<String, String>;
    const TIMEOUT: Duration = Duration::from_secs(10);
    const PROFILE: LruOptions = LruOptions {
        slots: Options {
            capacity: 8,
            max_key_bytes: 64,
            max_value_bytes: 128,
            default_ttl_ms: None,
        },
        memory_limit_bytes: 1024,
        payload_capacity_bytes: 2048,
    };

    /// Rebuild the process-local namespace and codecs over the active mapping.
    fn view(cache: Cache) -> Result<View> {
        Ok(View::from_retained_engine("catalog", cache)?)
    }

    /// This fixture has just one live entry. Inspect its actual absolute expiry
    /// without rewriting the value or starting a new relative timer.
    fn deadline(items: &View) -> Result<u64> {
        let mut expiry = None;
        items.retained_engine().visit_prefix(b"", |_, _, expires| {
            expiry = expires;
            false
        });
        expiry.ok_or_else(|| "missing or non-expiring entry".into())
    }

    /// Run after the previous owner exits, or on the recovered source after abort.
    fn serve(items: View, original: u64) -> Result<()> {
        assert_eq!(items.get("sku")?.as_deref(), Some("warm"));
        assert_eq!(deadline(&items)?, original);
        assert!(items.try_insert_ref("next", "written")?);
        assert_eq!(items.get("next")?.as_deref(), Some("written"));
        Ok(())
    }

    fn connect(stream: &UnixStream, pid: u32) -> Result<Peer> {
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.set_write_timeout(Some(TIMEOUT))?;
        let peer = Peer {
            pid,
            uid: Peer::current().uid,
        };
        authenticate_peer(stream, peer)?;
        Ok(peer)
    }

    /// The source has only one handle and no worker or request left to drain.
    fn source(supervisor: u32) -> Result<()> {
        let items = view(Cache::create_lru(PROFILE)?)?;
        items.insert_ref_with_ttl("sku", "warm", Some(60_000))?;
        let original = deadline(&items)?;
        let mut stream = UnixStream::connect("upgrade.sock")?;
        let successor = connect(&stream, supervisor)?;
        stream.write_all(&original.to_be_bytes())?;
        let mut operation = Operation([0; 16]);
        stream.read_exact(&mut operation.0)?;
        let mut prepared = items
            .into_retained_engine()
            .prepare(operation, successor, TIMEOUT)?;
        prepared.send(&mut stream)?;

        // Never infer abort from a disconnect or a lost response.
        let mut decision = [0];
        stream.read_exact(&mut decision)?;
        match decision[0] {
            b'C' => Ok(()),
            b'A' => serve(view(prepared.abort()?)?, original),
            _ => Err("unknown decision".into()),
        }
    }

    /// Bound child lifetime on errors as well as successful exits.
    struct Source(Child);

    impl Drop for Source {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    impl Source {
        fn accept(&mut self, listener: &UnixListener) -> Result<UnixStream> {
            listener.set_nonblocking(true)?;
            let end = Instant::now() + TIMEOUT;
            while Instant::now() < end && self.0.try_wait()?.is_none() {
                match listener.accept() {
                    Ok((stream, _)) => return Ok(stream),
                    Err(e) if e.kind() == ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(e) => return Err(e.into()),
                }
            }
            Err("source did not connect".into())
        }

        fn wait(&mut self) -> Result<()> {
            let end = Instant::now() + TIMEOUT;
            while Instant::now() < end {
                if let Some(status) = self.0.try_wait()? {
                    return if status.success() {
                        Ok(())
                    } else {
                        Err("source failed".into())
                    };
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Err("source did not exit".into())
        }
    }

    #[derive(Debug, PartialEq, Eq)]
    enum Outcome {
        Committed,
        Aborted,
        Refused,
    }

    fn transfer(expected: LruOptions, cancel: bool) -> Result<Outcome> {
        let dir = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()?;
        let listener = UnixListener::bind(dir.path().join("upgrade.sock"))?;
        let mut child = Source(
            Command::new("/proc/self/exe")
                .arg(std::process::id().to_string())
                .current_dir(dir.path())
                .spawn()?,
        );
        let mut stream = child.accept(&listener)?;
        let peer = connect(&stream, child.0.id())?;
        let mut expiry = [0; 8];
        stream.read_exact(&mut expiry)?;
        let mut operation = Operation([0; 16]);
        std::fs::File::open("/dev/urandom")?.read_exact(&mut operation.0)?;
        stream.write_all(&operation.0)?;

        // SAFETY: the supervisor launched this exact executable on a private
        // channel and authenticated that child. The source consumed its only
        // handle. No raw alias or background writer can touch the cache.
        let staged = unsafe { Staged::receive(&mut stream, peer)? };
        let compatible =
            staged.readiness().operation == operation && staged.lru_options() == Some(expected);
        if !compatible || cancel {
            drop(staged);
            stream.write_all(b"A")?;
            child.wait()?;
            println!(
                "{}: source kept value, expiry and writes",
                if compatible {
                    "abort"
                } else {
                    "profile refused"
                }
            );
            return Ok(if compatible {
                Outcome::Aborted
            } else {
                Outcome::Refused
            });
        }

        // Only commit after every participant is ready. Keep admission closed
        // until activation succeeds and the source has exited.
        stream.write_all(b"C")?;
        let active = staged.activate(operation)?;
        child.wait()?;
        serve(view(active)?, u64::from_be_bytes(expiry))?;
        println!("commit: successor kept value, expiry and writes after source exit");
        Ok(Outcome::Committed)
    }

    pub(super) fn run() -> Result<()> {
        protect_current_process()?;
        if let Some(pid) = std::env::args().nth(1) {
            return source(pid.parse()?);
        }
        assert_eq!(transfer(PROFILE, false)?, Outcome::Committed);
        assert_eq!(transfer(PROFILE, true)?, Outcome::Aborted);
        let incompatible = LruOptions {
            memory_limit_bytes: 512,
            ..PROFILE
        };
        assert_eq!(transfer(incompatible, false)?, Outcome::Refused);
        Ok(())
    }
}
