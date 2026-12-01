//! Opt-in metadata-only native/SQLite bridge observation, under outbound denial.
use runspindle_host::{
    lifecycle::*,
    native::{NativeIds, NativeNotice, StdioSession, WireError},
    native_bridge::{LocalPin, NativeBridge, NativeIo},
    storage::Sqlite,
};
use rusqlite::Connection;
use std::{
    fs::{self, OpenOptions},
    io::Write,
    path::{Path, PathBuf},
    process::Command,
};
fn binding() -> Binding {
    Binding {
        task_id: "probe-task".into(),
        revision: 1,
        operation_id: "probe-operation".into(),
        policy_revision: "probe-policy".into(),
        host_id: "probe-host".into(),
        workspace_id: "probe-private-workspace".into(),
        lease_epoch: 1,
    }
}
struct Grant;
impl Verifier for Grant {
    fn verify(&self, b: &Binding, _: Action) -> bool {
        b == &binding()
    }
}
struct Cleanup(PathBuf);
impl Drop for Cleanup {
    fn drop(&mut self) {
        for suffix in ["", "-wal", "-shm"] {
            let _ = std::fs::remove_file(format!("{}{suffix}", self.0.display()));
        }
    }
}
fn inspect(path: &str, lost_reply: bool) {
    let db = Connection::open(path).expect("independent SQLite reader");
    let native: Vec<u8> = db
        .query_row(
            "SELECT state FROM host_native_state WHERE operation='probe-operation'",
            [],
            |r| r.get(0),
        )
        .expect("native journal");
    let host: Vec<u8> = db
        .query_row("SELECT state FROM host_state WHERE id=1", [], |r| r.get(0))
        .expect("host journal");
    let native: serde_json::Value = serde_json::from_slice(&native).unwrap();
    let host: serde_json::Value = serde_json::from_slice(&host).unwrap();
    let snapshot = &host["entries"]["probe-operation"];
    assert_eq!(native["binding"], serde_json::to_value(binding()).unwrap());
    assert_eq!(snapshot["binding"], native["binding"]);
    assert_eq!(snapshot["native_session_id"], native["thread"]);
    if lost_reply {
        assert!(native["thread"].is_null());
        assert_eq!(snapshot["execution"], "Unknown");
        let owner: (u64, u64) = db
            .query_row(
                "SELECT generation, launch_reserved FROM host_native_owner WHERE operation='probe-operation'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("retained launch reservation");
        assert_eq!(owner, (2, 1), "reopened owner must retain the reservation");
    } else {
        assert!(native["thread"].as_str().is_some_and(|s| !s.is_empty()));
        assert_eq!(snapshot["execution"], "Acknowledged");
    }
    assert_eq!(native["terminal"], serde_json::Value::Null);
    println!("{{\"independent_process_sqlite_binding\":true,\"task_execution\":false}}");
}
fn presence() -> Presence {
    Presence {
        host_id: "probe-host".into(),
        workspace_id: "probe-private-workspace".into(),
        reachability: Reachability::Online,
        observed_at_ms: 100,
        valid_until_ms: 200,
    }
}
fn request() -> Request {
    Request {
        version: VERSION.into(),
        binding: binding(),
    }
}

struct StartObserver {
    io: StdioSession,
    calls: PathBuf,
    drop_start_reply: bool,
}
impl StartObserver {
    fn record(&self, action: &str) -> Result<(), WireError> {
        let mut calls = OpenOptions::new()
            .append(true)
            .open(&self.calls)
            .map_err(|_| WireError::Io)?;
        writeln!(calls, "{action}").map_err(|_| WireError::Io)?;
        calls.sync_all().map_err(|_| WireError::Io)
    }
}
impl NativeIo for StartObserver {
    fn start_empty_thread(&mut self) -> Result<String, WireError> {
        self.record("start")?;
        let thread = self.io.start_empty_thread()?;
        if !self.drop_start_reply {
            return Ok(thread);
        }
        let confirmed = self.io.read_thread(&thread)?;
        if confirmed.thread_id != thread {
            return Err(WireError::Unexpected);
        }
        self.record("peer-confirmed-before-reply-drop")?;
        Err(WireError::Timeout)
    }
    fn read_thread(&mut self, thread: &str) -> Result<NativeIds, WireError> {
        self.record("recovery-read")?;
        self.io.read_thread(thread)
    }
    fn next_notice(&mut self, thread: &str) -> Option<Result<NativeNotice, WireError>> {
        self.io.next_notice(thread)
    }
}

fn observe_lost_reply(binary: &str, scratch: &Path, first: bool) {
    let journal = scratch.with_extension("sqlite");
    let calls = scratch.with_extension("calls");
    let directory = scratch.with_extension(if first { "initial" } else { "reopened" });
    let mut bridge = NativeBridge::open(
        &journal,
        LocalPin::new("probe-host", "probe-private-workspace").unwrap(),
        binding(),
        &Grant,
        || {
            let mut io = StdioSession::spawn(Path::new(binary), &directory)?;
            io.initialize()?;
            Ok(StartObserver {
                io,
                calls,
                drop_start_reply: first,
            })
        },
        || 100,
    )
    .expect("pinned native bridge");
    let mut adapter =
        Adapter::with_storage(Grant, Sqlite::open(&journal).unwrap(), 8, 32, 100).unwrap();
    if !first {
        assert!(matches!(
            adapter.reconcile(&binding(), 100, &mut bridge),
            Err(Error::Unknown)
        ));
    }
    let result = adapter
        .submit(request(), &presence(), 100, &mut bridge)
        .expect("same operation request");
    assert_eq!(result.execution, Execution::Unknown);
    assert!(result.native_session_id.is_none());
    drop(bridge);
    assert!(!directory.exists());
}

fn check_lost_reply(binary: &str, scratch: &str) {
    let scratch = Path::new(scratch);
    let journal = scratch.with_extension("sqlite");
    assert!(!journal.exists(), "fresh private journal required");
    let cleanup = Cleanup(journal.clone());
    let calls = scratch.with_extension("calls");
    OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&calls)
        .expect("fresh peer-call record");
    let proof = Cleanup(calls.clone());
    observe_lost_reply(binary, scratch, true);
    let current = std::env::current_exe().unwrap();
    for args in [
        ["--reopen-lost", binary, scratch.to_str().unwrap()].as_slice(),
        ["--inspect-lost", journal.to_str().unwrap()].as_slice(),
    ] {
        let observed = Command::new(&current)
            .args(args)
            .env_clear()
            .output()
            .unwrap();
        assert!(
            observed.status.success(),
            "fresh process observation failed"
        );
    }
    assert_eq!(
        fs::read_to_string(&calls).unwrap(),
        "start\npeer-confirmed-before-reply-drop\n"
    );
    drop(proof);
    drop(cleanup);
    assert!(!journal.exists() && !calls.exists());
    println!("{{\"peer_confirmed_before_lost_reply\":true,\"fresh_process_outcome\":\"Unknown\",\"start_calls\":1,\"recovery_native_calls\":0,\"journal_and_peer_cleanup\":true}}");
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if let [_, mode, binary, scratch] = args.as_slice() {
        if mode == "--lost-start" {
            check_lost_reply(binary, scratch);
            return;
        }
        if mode == "--reopen-lost" {
            observe_lost_reply(binary, Path::new(scratch), false);
            return;
        }
    }
    assert_eq!(
        args.len(),
        3,
        "expected pinned binary and fresh private directory"
    );
    if matches!(args[1].as_str(), "--inspect" | "--inspect-lost") {
        inspect(&args[2], args[1] == "--inspect-lost");
        return;
    }
    let directory = Path::new(&args[2]);
    let journal = directory.with_extension("sqlite");
    assert!(!journal.exists(), "fresh private journal required");
    let cleanup = Cleanup(journal.clone());
    let mut bridge = NativeBridge::open(
        &journal,
        LocalPin::new("probe-host", "probe-private-workspace").unwrap(),
        binding(),
        &Grant,
        || {
            let mut io = StdioSession::spawn(Path::new(&args[1]), directory)?;
            io.initialize()?;
            Ok(io)
        },
        || 100,
    )
    .expect("pinned native bridge");
    let mut adapter =
        Adapter::with_storage(Grant, Sqlite::open(&journal).unwrap(), 8, 32, 100).unwrap();
    let prepared = adapter
        .submit(request(), &presence(), 100, &mut bridge)
        .expect("session preparation");
    assert_eq!(prepared.execution, Execution::Acknowledged);
    let thread = bridge.identities().unwrap().unwrap().thread_id;
    assert_eq!(prepared.native_session_id.as_deref(), Some(thread.as_str()));
    let readback = adapter
        .reconcile(&binding(), 100, &mut bridge)
        .expect("actual same-session readback");
    assert_eq!(readback.native_session_id.as_deref(), Some(thread.as_str()));
    let independent = Command::new(std::env::current_exe().unwrap())
        .arg("--inspect")
        .arg(&journal)
        .env_clear()
        .output()
        .expect("fresh journal reader process");
    assert!(
        independent.status.success(),
        "independent store readback failed"
    );
    println!("{{\"handshake\":true,\"thread_created\":true,\"thread_id_bytes\":{},\"same_session_readback\":true,\"independent_process_sqlite_binding\":true,\"turn_submission\":false,\"task_execution\":false}}",thread.len());
    drop(adapter);
    drop(bridge);
    drop(cleanup);
    assert!(!directory.exists());
    assert!(!journal.exists());
}
