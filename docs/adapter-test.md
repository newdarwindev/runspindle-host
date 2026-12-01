# Host scaffold and synthetic lifecycle qualification

`host-ci` checks the repository scaffold. `adapter-test` exercises Host's
stdio session and durable native bridge with a deterministic fake app-server.
Both require an isolated Strix guest with an exact run and attempt label.
The separate mandatory `validation` workflow retains its existing inventory.

The synthetic scorer starts two fresh Host processes against one scratch
SQLite journal. It checks the fake peer's request transcript, the exit status
collected by the peer's OS parent, and the SQLite state read directly after
each Host process exits. The first process binds the exact session and turn,
dispatches one cancellation, and rejects a completion for a stale turn.
The peer then exits naturally with status 0. The second process reopens
the same journal and replays the retained turn and cancel acknowledgements
without a second launch, turn submission, input read, or interrupt.
Cancellation acknowledgement and process exit leave terminal state unset.

Reproduce with a provisioned Rust toolchain and the locked offline Cargo
dependencies:

```sh
python3 tools/check_scaffold.py
cargo test --locked --offline --lib \
  native::adapter_test::synthetic_lifecycle_scored_outside_host -- --exact --nocapture
```

The synthetic case supplements [Host #2](https://github.com/newdarwindev/runspindle-host/issues/2).
Actual pinned native transport [#8](https://github.com/newdarwindev/runspindle-host/issues/8),
macOS/Linux capability evidence [#9](https://github.com/newdarwindev/runspindle-host/issues/9),
and authenticated API-key lifecycle [#4](https://github.com/newdarwindev/runspindle-host/issues/4)
remain pending. The fixture uses invented identities, a cleared child
environment, no provider calls, and no installed Codex binary or user session.
