# Host #8: lost native start reply

Status: **Unknown; positive native rediscovery blocked** at Host main
`dc27f7330f44bee9ceb5f6231d27f0d133d08678` and the pinned Codex
app-server 0.169.0 source `d32063f96c2dff1dc96af839b3952abb6acfeda4`.
This is a protocol capability assessment, not native recovery acceptance.

## Exact boundary

`StdioSession::start_empty_thread` sends `thread/start` with
`ephemeral: true`, `approvalPolicy: never`, and `sandbox: read-only`.
The pinned [ThreadStartParams schema](https://github.com/openai/codex/blob/d32063f96c2dff1dc96af839b3952abb6acfeda4/codex-rs/app-server-protocol/schema/json/v2/ThreadStartParams.json)
(SHA-256 `e9c6d3cc18d049bfbc0249add3808fb8e5a27e1a0b5a423767aafbc3859a9428`)
has no caller-supplied thread ID, idempotency key, operation ID, or other
dedicated persisted correlation field. `serviceName` and `threadSource` are
classification fields, not a documented unique operation key. The
[ThreadStartResponse schema](https://github.com/openai/codex/blob/d32063f96c2dff1dc96af839b3952abb6acfeda4/codex-rs/app-server-protocol/schema/json/v2/ThreadStartResponse.json)
returns the server-generated `thread.id`. If the reply is lost before that ID
is committed, the host journal has an exact operation binding and launch
reservation but no native ID to pass to `thread/read`.

The pinned [ThreadListParams](https://github.com/openai/codex/blob/d32063f96c2dff1dc96af839b3952abb6acfeda4/codex-rs/app-server-protocol/schema/json/v2/ThreadListParams.json)
and [ThreadListResponse](https://github.com/openai/codex/blob/d32063f96c2dff1dc96af839b3952abb6acfeda4/codex-rs/app-server-protocol/schema/json/v2/ThreadListResponse.json)
provide metadata filters and paginated thread records, but neither an exact
operation-key lookup nor a response field proving this operation created a
particular thread. `cwd`, timestamps, source classification, or list cardinality
cannot prove that binding. The pinned `Thread` schema defines `ephemeral` as a
thread that is not materialized on disk. Host also removes its disposable
`CODEX_HOME` when the owned app-server exits. A new worker therefore cannot
rely on local thread history to find this accepted ephemeral thread.

`thread/started` can carry the native ID before the reply and Host checks its
agreement with a received reply. It is an unsolicited notice on the original
connection, not a durable operation-key lookup on a later connection. A lost
reply or process death before the host commits the ID can also lose that notice.

The missing capability is an **atomic, persistent native association** between
the caller's operation key and the accepted thread, exposed through an exact
read or idempotent start across app-server restarts. An alternative would be a
caller-chosen native ID with documented uniqueness and durable readback. Neither
is present in the selected protocol methods and pinned schemas. Changing Host
to non-ephemeral sessions, using a private path as a marker, or scanning
`thread/list` would require a separately proved unique binding and persistence
contract before it could satisfy #8.

## Independent observations and result

The [2026-12-02 pinned-peer issue observation](https://github.com/newdarwindev/runspindle-host/issues/8#issuecomment-7349824143)
ran the existing metadata-only `native_probe` in an outbound-denied macOS
sandbox. The peer accepted one `thread/start`; the probe confirmed that ID by
`thread/read` before withholding the start reply from NativeBridge. A fresh
process reopened the same SQLite operation and reported `Unknown`. An
independent call ledger recorded **one start and zero recovery RPCs**, and a
separate process read the retained operation binding and launch reservation.
No provider turn was submitted. This proves duplicate prevention in that
scenario, not recovery of the accepted thread.

| Criterion | Result |
| --- | --- |
| Supported version and selected start/read schemas | Pinned; hashes in `native-protocol-pin.json` |
| Accepted start with lost reply and one native effect | Passed in the recorded outbound-denied probe |
| Fresh-process retained operation and no relaunch | Passed in the recorded probe |
| Fresh worker recovers the same native session without its ID | **Blocked** by missing persistent operation-to-thread lookup |
| Cancellation acknowledgement distinct from terminal state | Preserved by existing contracts; not qualified by this probe |

Host must retain `Unknown` and must not issue another `thread/start` or infer
success from a list match. Reassess only against an exact pinned protocol and
an independently observed fresh-worker, one-start test after the native
capability exists.
