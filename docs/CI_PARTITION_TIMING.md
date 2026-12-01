# Reading CI partition timing

Existing jobs that pass `--output` to `tools/partition_validation.py` emit one
`partition_timing` JSON line on stderr after writing the normal gate receipt.
The required checks, aggregate input, receiver binding, and receipt format
are unchanged. No raw check output or diagnostics are included.

- `binding_ms`: time inside the CLI from argument parsing to the start of
  the partition body, including manifest, instance/image and source checks.
- `body_ms`: wall time inside the existing partition receipt body, including
  its preflight, input fingerprinting and checks.
- `configured_checks[].elapsed_ms`: wall time already measured by the
  check runner. An unavailable measurement is `null`, not a zero-duration hit.
  The timing excludes receipt encoding/output and the CI job's checkout,
  queue, runner setup and post-job teardown.

Use exact head, workflow/event, runner architecture/image and matching
partition when comparing existing runs. Read job timestamps separately and
keep summed job time distinct from end-to-end elapsed time. These values
do not prove a cache hit, an eligible candidate, or any speedup.

[Main validation sample](https://github.com/newdarwindev/runspindle-host/actions/runs/46171571850):
6m23s summed job wall time, 1h43m48s from run creation through last job
completion, and 46s for the entire Rust partition step. The Rust step is
not a defensible proxy for dependency compilation time. Do not add a writable
Cargo target or treat check outcomes as reusable. Use the split from the next
ordinary run to test whether any individual check merits further profiling.
