"""Keep host Cargo outputs on the approved volume and CI outputs guest-local."""

from __future__ import annotations

import hashlib
import os
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BUILD_MOUNT = Path("/srv/builds")
GUEST_RUNNER_TEMP = Path("/home/runner/runner/_work/_temp")
EXPECTED_BUILD_UUID = "9ed2ab68-7a7c-4cf4-8c28-594742bcae0d"
_guest_target: tempfile.TemporaryDirectory[str] | None = None


def guest_cargo_target_root() -> Path:
    """An ordinary QEMU job owns a disposable disk, not the host build mount."""
    from tools.partition_validation import guest_identity, manifests, source_sha

    global _guest_target
    manifest, _, _, _ = manifests()
    guest_identity(manifest["image"])
    run = os.environ.get("GITHUB_RUN_ID", "")
    if not run.isdecimal() or os.environ.get("GITHUB_SHA") != source_sha():
        raise RuntimeError("Cargo requires the bound CI guest run and source")
    runner_temp = Path(os.environ.get("RUNNER_TEMP", ""))
    if (
        runner_temp != GUEST_RUNNER_TEMP
        or runner_temp.resolve(strict=True) != GUEST_RUNNER_TEMP
        or not runner_temp.is_dir()
        or runner_temp.parent not in ROOT.parents
        or runner_temp.stat().st_dev != ROOT.stat().st_dev
    ):
        raise RuntimeError("Cargo requires the verified guest workspace filesystem")
    if _guest_target is None:
        _guest_target = tempfile.TemporaryDirectory(
            prefix="runspindle-host-cargo-", dir=runner_temp
        )
    target = Path(_guest_target.name)
    if target.parent != runner_temp or target.resolve(strict=True) != target:
        raise RuntimeError("Cargo target escaped the verified guest temp directory")
    return target



def cargo_target_root() -> Path:
    if os.environ.get("GITHUB_ACTIONS") == "true":
        # The environment flag selects a route, but cannot authorize it.
        # A failed binding never falls back to either storage path.
        return guest_cargo_target_root()
    mounted = subprocess.run(
        ["findmnt", "-rn", "-M", str(BUILD_MOUNT), "-o", "UUID"],
        capture_output=True,
        text=True,
        check=False,
    )
    if mounted.returncode or mounted.stdout.strip() != EXPECTED_BUILD_UUID:
        raise RuntimeError(
            "Cargo requires the approved build filesystem at /srv/builds"
        )

    configured = os.environ.get("CARGO_TARGET_DIR")
    if configured:
        target = Path(configured)
    else:
        key = hashlib.sha256(os.fsencode(str(ROOT.resolve()))).hexdigest()[:16]
        target = BUILD_MOUNT / "cargo" / f"{ROOT.name}-{key}"
    target = target.resolve()
    if target == BUILD_MOUNT or BUILD_MOUNT not in target.parents:
        raise RuntimeError("CARGO_TARGET_DIR must resolve inside /srv/builds")

    parent = next(path for path in (target, *target.parents) if path.exists())
    if parent.stat().st_dev != BUILD_MOUNT.stat().st_dev:
        raise RuntimeError("CARGO_TARGET_DIR is not on the /srv/builds filesystem")
    target.mkdir(parents=True, exist_ok=True)
    return target


def cargo_target_path(name: str) -> Path:
    relative = Path(name)
    if relative.is_absolute() or ".." in relative.parts or not relative.parts:
        raise ValueError("Cargo target name must remain below CARGO_TARGET_DIR")
    root = cargo_target_root()
    target = (root / relative).resolve()
    if root not in target.parents:
        raise RuntimeError("Cargo mutation target escaped its verified build root")
    return target
