#!/usr/bin/env python3
"""Dependency-free structural checks. Passing is not product acceptance."""

import hashlib
import json
import pathlib
import re

root = pathlib.Path(__file__).resolve().parents[1]
required = [
    "README.md",
    "AGENTS.md",
    "component.json",
    "specs/README.md",
    "provenance.json",
    "STATUS.json",
]
for name in required:
    assert (root / name).is_file(), f"Missing {name}"
c = json.loads((root / "component.json").read_text())
s = json.loads((root / "STATUS.json").read_text())
assert c["stage"] == s["stage"] == "lifecycle_candidate"
assert s["implementation"] == "partial_durable_lifecycle_adapter"
assert s["native_protocol_qualification"] == "blocked"
assert s["durable_lifecycle_state"] == "locally_tested_bounded_sqlite"
assert s["isolated_integration"] == "not_run"
for name in [
    "src/lifecycle.rs",
    "tests/lifecycle.rs",
    "specs/lifecycle.md",
    "docs/local-lifecycle-tests.json",
]:
    assert (root / name).is_file(), f"Missing {name}"
assert s["live_acceptance"] == "not_run"
p = json.loads((root / "provenance.json").read_text())
for item in p["sources"]:
    assert re.fullmatch(r"SRC-[0-9]{3}", item["source_id"])
    assert item["status"] in ["adapted_spec", "pending_review", "reference_only"]
for path in (root / ".github/workflows").glob("*.yml"):
    text = path.read_text()
    lanes = re.findall(r"^\s*runs-on:\s*(.+)$", text, re.MULTILINE)
    allowed_lanes = {
        "[self-hosted, linux, x64, runspindle-isolated, strix]",
        "[self-hosted, linux, ARM64, runspindle-isolated, macbook]",
        "[self-hosted, macOS, ARM64, runspindle-isolated, macbook]",
    }
    direct_host = (
        path.name == "validation.yml"
        and hashlib.sha256(path.read_bytes()).hexdigest()
        == "57742f77f158a17a8b4960b6cdd3be6002c370be5d344ea7c7eb574c20443bf7"
    )
    focused = {
        "host-ci.yml": "scaffold-structure",
        "adapter-test.yml": "synthetic-lifecycle",
    }.get(path.name)
    if focused is not None:
        label = (
            "${{ format('runspindle-strix-direct-{0}-{1}-"
            + focused
            + "', github.run_id, github.run_attempt) }}"
        )
        assert lanes == [f'["{label}"]'], path
    else:
        assert lanes and (
            direct_host or all(lane in allowed_lanes for lane in lanes)
        ), path
    assert "pull_request_target:" not in text and "pull_request:" not in text, path
    assert "persist-credentials: false" in text, path
    assert "contents: read" in text, path
    for action in re.findall(r"uses:\s*([^\s]+)", text):
        assert re.fullmatch(r"[A-Za-z0-9_./-]+@[0-9a-f]{40}", action), (path, action)
    assert (
        "ubuntu-latest" not in text
        and "macos-latest" not in text
        and "windows-latest" not in text
    ), path
print(
    json.dumps(
        {
            "status": "passed",
            "evidence_class": "scaffold_structure",
            "repository": c["repository"],
            "product_acceptance": "not_run",
        },
        sort_keys=True,
    )
)
