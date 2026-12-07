"""Cargo build paths on the required UUID-mounted data volume."""

from __future__ import annotations

import hashlib
import os
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BUILD_MOUNT = Path("/srv/builds")
EXPECTED_BUILD_UUID = "9ed2ab68-7a7c-4cf4-8c28-594742bcae0d"


def cargo_target_root() -> Path:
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
    target = (cargo_target_root() / relative).resolve()
    if BUILD_MOUNT not in target.parents:
        raise RuntimeError("Cargo mutation target escaped /srv/builds")
    return target
