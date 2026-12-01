use super::*;
use crate::{
    lifecycle::{Action, Binding, Error, LaunchReply, Peer, Verifier},
    native_bridge::{LocalPin, NativeBridge},
    native_turn::{
        self, CancelOutcome, CancelRequest, InputRef, InputResolver, Outcome, Profile, Request,
    },
};
use rusqlite::{Connection, OpenFlags};
use std::io::Cursor;

const INPUT: &[u8] = b"synthetic lifecycle input";
const THREAD: &str = "fake-session-17";
const TURN: &str = "fake-turn-81";
const WORKER: &str = "native::adapter_test::synthetic_lifecycle_worker";

struct Exact(CancelRequest);

impl Verifier for Exact {
    fn verify(&self, binding: &Binding, action: Action) -> bool {
        binding == &self.0.task.binding && action == Action::TakeOwnership
    }
}

impl native_turn::Verifier for Exact {
    fn verify_turn(&self, request: &Request) -> bool {
        request == &self.0.task
    }
}

impl native_turn::CancelVerifier for Exact {
    fn verify_cancel(&self, request: &CancelRequest) -> bool {
        request == &self.0
    }
}

struct Input(bool);

impl InputResolver for Input {
    fn open(&self, _: &InputRef) -> std::io::Result<Box<dyn Read>> {
        assert!(self.0, "restart must not reopen input");
        Ok(Box::new(Cursor::new(INPUT)))
    }
}

#[test]
#[ignore = "started only by the synthetic lifecycle scorer"]
fn synthetic_lifecycle_worker() {
    let root = PathBuf::from(std::env::var_os("HOST_SYNTHETIC_ROOT").unwrap());
    let phase = std::env::var("HOST_SYNTHETIC_PHASE").unwrap();
    let first = phase == "initial";
    let directory = root.join(format!("transport-{phase}"));
    fs::create_dir(&directory).unwrap();
    let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("fixtures/fake-app-server.py");
    let child = Command::new("python3")
        .args(["-I", "-B", "-u"])
        .arg(fixture)
        .arg(&root)
        .arg(&phase)
        .env_clear()
        .env("PATH", "/usr/bin:/bin")
        .current_dir(&directory)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();

    let mut peer = StdioSession::from_child(child, directory).unwrap();
    peer.initialize().unwrap();
    let grant = Exact(CancelRequest {
        version: native_turn::CANCEL_VERSION.into(),
        task: Request {
            version: native_turn::VERSION.into(),
            binding: Binding {
                task_id: "fake-task".into(),
                revision: 1,
                operation_id: "fake-operation".into(),
                policy_revision: "fake-policy".into(),
                host_id: "fake-host".into(),
                workspace_id: "fake-workspace".into(),
                lease_epoch: 1,
            },
            thread_id: THREAD.into(),
            input: InputRef {
                sha256: format!("{:x}", Sha256::digest(INPUT)),
                byte_length: INPUT.len() as u64,
            },
            profile: Profile {
                kind: "read_only_text_v1".into(),
                model: "fake-model".into(),
            },
        },
        turn_id: TURN.into(),
    });
    let task = &grant.0.task;
    let mut bridge = NativeBridge::open(
        root.join("host.sqlite"),
        LocalPin::new("fake-host", "fake-workspace").unwrap(),
        task.binding.clone(),
        &grant,
        || Ok(peer),
        || 120,
    )
    .unwrap();
    let launch = bridge.launch(&task.binding);
    if first {
        assert!(matches!(launch, LaunchReply::Accepted(_)));
    } else {
        assert!(matches!(launch, LaunchReply::LostReply));
    }
    assert_eq!(
        bridge.submit_turn(task, &grant, &Input(first)),
        Ok(Outcome::Acknowledged {
            turn_id: TURN.into()
        }),
    );
    assert_eq!(
        bridge.cancel_turn(&grant.0, &grant),
        Ok(CancelOutcome::Acknowledged),
    );
    if first {
        assert_eq!(bridge.poll(), Err(Error::Conflict), "stale turn completion");
    }
    assert_eq!(bridge.turn_outcome(), Ok(None));
    // The fixture exits autonomously only after Host has consumed the stale notice.
    fs::write(root.join(format!("{phase}.release")), b"").unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while !root.join(format!("{phase}.exit")).exists() {
        assert!(Instant::now() < deadline, "fake app-server did not exit");
        std::thread::sleep(Duration::from_millis(10));
    }
    drop(bridge);
}

struct Scratch(PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[test]
fn synthetic_lifecycle_scored_outside_host() {
    let root = Scratch(
        std::env::temp_dir().join(format!("runspindle-adapter-test-{}", std::process::id())),
    );
    fs::create_dir(&root.0).unwrap();
    for (phase, owner) in [("initial", 1), ("restart", 2)] {
        let mut worker = Command::new(std::env::current_exe().unwrap())
            .args(["--ignored", "--exact", WORKER, "--nocapture"])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOST_SYNTHETIC_ROOT", &root.0)
            .env("HOST_SYNTHETIC_PHASE", phase)
            .spawn()
            .unwrap();
        let deadline = Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(status) = worker.try_wait().unwrap() {
                assert!(status.success(), "Host worker {phase} exited {status}");
                break;
            }
            if Instant::now() >= deadline {
                let _ = worker.kill();
                worker.wait().unwrap();
                panic!("Host worker {phase} timed out");
            }
            std::thread::sleep(Duration::from_millis(10));
        }

        // Read the fake process wait status and wire transcript independently
        // from any Host return value, then score the SQLite journal read-only.
        assert_eq!(
            fs::read_to_string(root.0.join(format!("{phase}.exit"))).unwrap(),
            "0"
        );
        let wire = fs::read_to_string(root.0.join(format!("{phase}.requests"))).unwrap();
        let requests: Vec<Value> = wire
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert_eq!(
            requests[0]["params"]["capabilities"],
            json!({
                "experimentalApi": false,
                "optOutNotificationMethods": [
                    "account/rateLimits/updated",
                    "item/agentMessage/delta",
                    "remoteControl/status/changed",
                    "thread/status/changed",
                    "thread/tokenUsage/updated",
                    "warning"
                ]
            }),
        );
        let methods: Vec<&str> = requests
            .iter()
            .map(|r| r["method"].as_str().unwrap())
            .collect();
        if phase == "initial" {
            assert_eq!(
                methods,
                [
                    "initialize",
                    "initialized",
                    "thread/start",
                    "turn/start",
                    "turn/interrupt"
                ]
            );
            assert_eq!(requests[3]["params"]["threadId"], THREAD);
            assert_eq!(
                requests[4]["params"],
                json!({"threadId":THREAD, "turnId":TURN})
            );
        } else {
            assert_eq!(methods, ["initialize", "initialized"]);
        }
        let db = Connection::open_with_flags(
            root.0.join("host.sqlite"),
            OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let (generation, stored): (u64, Vec<u8>) = db.query_row(
            "SELECT o.generation, s.state FROM host_native_owner o JOIN host_native_state s USING(operation)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        ).unwrap();
        assert_eq!(generation, owner);
        assert!(!stored.windows(INPUT.len()).any(|bytes| bytes == INPUT));
        let state: Value = serde_json::from_slice(&stored).unwrap();
        assert_eq!(state["thread"], THREAD);
        assert_eq!(state["turn"], TURN);
        assert_eq!(state["task_turn"]["turn_id"], TURN);
        assert_eq!(state["task_turn"]["cancellation"]["acknowledged"], true);
        assert_eq!(state["terminal"], Value::Null);
        assert_eq!(state["receiving"], false);
        assert_eq!(state["items"], json!({}));
    }
}
