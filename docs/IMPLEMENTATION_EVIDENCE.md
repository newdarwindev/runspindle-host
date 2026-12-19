# Lifecycle evidence

This original Rust adapter executes process-local lifecycle coordination against a
scripted peer; it is component evidence, not native compatibility, durable recovery,
isolated integration or live acceptance. The old Python fixture checks remain
synthetic format evidence. No external/native service or paid provider was used.

Run `python3 tools/check_lifecycle.py`. Rust/Cargo 1.94.1 and Python 3.9.6 were
used. The suite runs offline with a repository-local Cargo home. Mutation checks
compile disposable copies and assert three selected tests fail for semantic
changes; temporary source/build directories are deleted on success and failure.
All tests create no background processes or services. No CI workflow was changed;
remote execution remains unverified.

The exact hashes, source base, contract pin and results are recorded in
[local-lifecycle-tests.json](local-lifecycle-tests.json). The final reviewed source
commit and merge are recorded by the composition ledger/PR.

Covered invariants include offline/unknown/stale pins, forbidden failover, duplicate
launch prevention, accepted launch/lost reply, absent/ambiguous discovery, exact
session/binding preservation, stale/reordered/unsupported/oversized observations,
independent cancellation stages/completion races, denied authority, queue/storage
bounds, explicit rejection, effectful peer panics, shutdown and fail-closed native
activation. Peer call count/order and independent accepted-effect counts are
asserted; three mutations break blind-retry, native-session and cancellation
terminal invariants and are detected.

Remaining #1/#2 criteria: actual public app-server transport/version pin and native
protocol conformance; session/turn/item/tool message negotiation; real macOS/Linux
capability qualification; durable storage and fresh-process cancellation/recovery;
complete wire sanitization and raw input parser; capture/text transfer/submission
selection. Shared native semantic mappings are agreed but JSON wire conformance
is unclaimed. These gaps keep the full issues and operational acceptance blocked.

The new native metadata transport candidate is specified in
[the stdio mapping](../specs/native-stdio.md), with evidence in
[native-transport-tests.json](native-transport-tests.json). Empty native thread
creation/readback is separate from task execution and durable continuity.

The native session preparation transport is now connected to the existing durable
lifecycle by [NativeBridge](../specs/native-bridge.md). Actual native metadata
evidence includes a real returned thread ID persisted under exact Binding in
SQLite and read by a separate process. Scripted turn/item/restart behavior remains
separate; task execution, task terminal propagation and bridge interrupts remain
unsupported.


The owner-fencing candidate for #9 extends the existing NativeBridge rather than
adding an alternate adapter. See [durable native transport ownership](../specs/native-bridge.md#durable-native-transport-ownership).
At implementation time the scaffold and all 65 Python tests passed in the cloud
workspace. Rust formatting, Rust tests/clippy and behavioral mutation execution
are not yet run on this revision because this workspace has no Rust toolchain.
No dependency, lockfile, binary pin or operational activation has changed. The
existing actual-native evidence is historical and does not qualify this change.


The subsequent wire-validation candidate tightens the existing StdioSession
reply/notification boundary, described in [the wire mapping](../specs/native-stdio.md#reply-and-notification-validation).
Cloud scaffold and all 65 Python checks passed during implementation. The new
Rust subprocess tests and mutations require exact-source pinned-lane verification;
no Rust or native-peer result is claimed by this source-only note.


A further PR #15-dependent setup-cleanup candidate establishes owned-child cleanup
before fallible I/O worker setup. See [the setup mapping](../specs/observed-child-shutdown.md#fallible-worker-setup-candidate).
The authored synthetic subprocess tests and mutation require new exact-source Rust
verification; earlier wire/ownership results do not qualify this revision.

## Pinned release metadata recheck

The existing `native_probe` passed twice on macOS 27.2 arm64 with Rust
1.94.1 and Host commit `07e8d2506555fd2760754949cd464e27dd36ba13`.
The probe was built with `cargo build --locked --offline --example native_probe`.
The two runs used separate scratch directories, an empty environment,
and a macOS sandbox that blocked networking and access to the user's home.
A control connected to a disposable loopback listener outside the sandbox
and received an OS permission error when it tried the same connection inside.

The [official Codex 0.169.0 release](https://github.com/openai/codex/releases/tag/rust-v0.169.0)
published `codex-aarch64-apple-darwin.zst` with SHA-256
`0fcd047383b9be970883153020d7ad3fe2a4c07e65f88f8d7185e0d2b126c604`.
The decompressed executable matched the existing Host pin
`739cda86e15d30a6e2b40cf8dcbbfb988aaf48b305b27065573bb8e9fd41d002`.
The annotated release tag resolves to the protocol's source pin
`d32063f96c2dff1dc96af839b3952abb6acfeda4`. Reproducible correspondence
between the source and the executable remains unverified.

Each run negotiated the pinned protocol, created one empty thread with a
36-byte ID, and read back that exact ID. A separate process verified the
same ID and full binding in both SQLite journals. The probe removed each
session directory and its journal, and the launcher removed the empty
scratch directory. [Host #8](https://github.com/newdarwindev/runspindle-host/issues/8)
still requires actual pinned-turn and item conformance, lost-reply recovery,
and observed cancellation.

### Lost start reply and process restart

The probe's `--lost-start` mode uses the same pinned release and sandbox. It
withholds the start reply at the adapter boundary after the actual peer has
created an empty thread and returned the same identity on readback. The
first process and server exit, then a new process opens the same journals
and initializes a new pinned server. Reconciliation and repeat submission
retain `Unknown`. The peer-call record contains one start and no recovery
RPCs. A separate SQLite reader verifies the exact binding, the missing
native ID, and the retained launch reservation under the new owner. The
run removes its session directories, journals and peer-call record.

This exercises the no-relaunch behavior after losing the only known native
identity. Operation-scoped discovery of that lost thread remains unqualified.

### Native turn completion and interruption

The pinned executable also ran two authorized text turns through Host with
a scripted local Responses endpoint. The macOS sandbox permitted only the
fixture port and denied a connection to a second reachable listener. Each
run used an empty home and sent one request without credentials. The
fixture emitted a complete response in one case and observed the peer
disconnect before it sent a completion in the other.

On the previous Host transport both probes retained a receive fence, zero
items and no native terminal. A separate wire observation identified
`remoteControl/status/changed` as the first unsupported notice. At
`b8fadb001f8292c4957e773aead3a17e95523e89`, negotiated notification
delivery left the normal receive checks in place. An independent SQLite
reader found two completed items and the native terminal `Completed`
in the first run. In the second run it found an interrupt acknowledgement
before terminal observation, then one completed item and `Cancelled`.
Both journals remained bound to the original native thread. Task execution
stayed `Acknowledged` in all four runs and every probe directory was removed.

The sealed local receipt for all four runs has SHA-256
`2e65978bdc44ce8b382ef0ff331bc6c81f4f0c4f45642da14e64e67ec5359022`.
Removing one negotiated method made the independent request transcript
test fail. The receive regression also verifies that a peer which sends
an omitted or unknown notification still closes the transport.

## Host mutation Cargo storage

The host-side helper requires the approved mounted build volume and rejects
targets outside it. Ordinary Actions jobs use a disposable guest disk instead
of the host mount. The guest path requires the existing image/instance and
source/run checks, ignores the host target override, and uses a private
temporary target under the verified runner workspace on the checkout filesystem. A failed guest binding does not fall back to host storage.

Focused synthetic tests cover both routes, misbinding, missing run identity,
and containment. They do not establish live Strix acceptance; the existing
packed mutation partitions and exact aggregate still need to pass on the
candidate commit with independently verified teardown.
