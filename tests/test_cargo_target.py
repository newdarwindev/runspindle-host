"""Both storage routes fail closed before allocating a Cargo target."""

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from tools import cargo_target


class CargoTargetTests(unittest.TestCase):
    def test_host_route_does_not_fall_back_if_volume_is_wrong(self) -> None:
        with (
            patch.dict(os.environ, {}, clear=True),
            patch.object(cargo_target.subprocess, "run") as findmnt,
            patch.object(cargo_target, "guest_cargo_target_root") as guest,
        ):
            findmnt.return_value.returncode = 0
            findmnt.return_value.stdout = "wrong-uuid"
            with self.assertRaisesRegex(RuntimeError, "approved build filesystem"):
                cargo_target.cargo_target_root()
            guest.assert_not_called()

    def test_host_target_stays_on_the_verified_volume(self) -> None:
        with tempfile.TemporaryDirectory() as workspace:
            mount = Path(workspace).resolve() / "mount"
            mount.mkdir()
            target = mount / "cargo" / "host"
            with (
                patch.dict(os.environ, {"CARGO_TARGET_DIR": str(target)}, clear=True),
                patch.object(cargo_target, "BUILD_MOUNT", mount),
                patch.object(cargo_target.subprocess, "run") as findmnt,
            ):
                findmnt.return_value.returncode = 0
                findmnt.return_value.stdout = cargo_target.EXPECTED_BUILD_UUID + "\n"
                self.assertEqual(cargo_target.cargo_target_root(), target)
                self.assertTrue(target.is_dir())
                with patch.dict(os.environ, {"CARGO_TARGET_DIR": workspace}):
                    with self.assertRaisesRegex(RuntimeError, "inside /srv/builds"):
                        cargo_target.cargo_target_root()

    def test_github_action_flag_is_not_authority_without_guest_binding(self) -> None:
        with (
            patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}, clear=True),
            patch(
                "tools.partition_validation.manifests",
                return_value=({"image": {}}, {}, "", ""),
            ),
            patch("tools.partition_validation.guest_identity", side_effect=ValueError),
            patch.object(cargo_target.tempfile, "TemporaryDirectory") as allocate,
            patch.object(cargo_target.subprocess, "run") as findmnt,
            self.assertRaises(ValueError),
        ):
            cargo_target.cargo_target_root()
        allocate.assert_not_called()
        findmnt.assert_not_called()

    def test_missing_run_identity_does_not_create_guest_target(self) -> None:
        with (
            patch.dict(os.environ, {"GITHUB_ACTIONS": "true"}, clear=True),
            patch(
                "tools.partition_validation.manifests",
                return_value=({"image": {}}, {}, "", ""),
            ),
            patch("tools.partition_validation.guest_identity"),
            patch.object(cargo_target.tempfile, "TemporaryDirectory") as allocate,
            self.assertRaisesRegex(RuntimeError, "bound CI guest run and source"),
        ):
            cargo_target.cargo_target_root()
        allocate.assert_not_called()

    def test_guest_path_is_disposable_and_does_not_use_host_override(self) -> None:
        head = "a" * 40
        with tempfile.TemporaryDirectory() as workspace:
            work = Path(workspace).resolve()
            runner_temp = work / "_temp"
            runner_temp.mkdir()
            checkout = work / "repository" / "repository"
            checkout.mkdir(parents=True)
            with (
                patch.dict(
                    os.environ,
                    {
                        "GITHUB_ACTIONS": "true",
                        "GITHUB_SHA": head,
                        "GITHUB_RUN_ID": "42",
                        "RUNNER_TEMP": str(runner_temp),
                        "CARGO_TARGET_DIR": "/srv/builds/other",
                    },
                    clear=True,
                ),
                patch(
                    "tools.partition_validation.manifests",
                    return_value=({"image": {"some": "closed"}}, {}, "", ""),
                ),
                patch("tools.partition_validation.guest_identity") as identity,
                patch("tools.partition_validation.source_sha", return_value=head),
                patch.object(cargo_target, "GUEST_RUNNER_TEMP", runner_temp),
                patch.object(cargo_target, "ROOT", checkout),
                patch.object(cargo_target, "_guest_target", None),
                patch.object(cargo_target.subprocess, "run") as findmnt,
            ):
                root = cargo_target.cargo_target_root()
                try:
                    self.assertEqual(root.parent, runner_temp)
                    self.assertEqual(root.stat().st_mode & 0o777, 0o700)
                    self.assertEqual(root.stat().st_dev, checkout.stat().st_dev)
                    self.assertEqual(
                        cargo_target.cargo_target_path("native"), root / "native"
                    )
                    identity.assert_called_with({"some": "closed"})
                    findmnt.assert_not_called()
                    with patch.dict(os.environ, {"RUNNER_TEMP": "/tmp"}):
                        with self.assertRaisesRegex(RuntimeError, "guest workspace"):
                            cargo_target.cargo_target_root()
                finally:
                    if cargo_target._guest_target is not None:
                        cargo_target._guest_target.cleanup()
                self.assertFalse(root.exists())
                runner_temp.rmdir()
                runner_temp.symlink_to(checkout, target_is_directory=True)
                with self.assertRaisesRegex(RuntimeError, "guest workspace"):
                    cargo_target.cargo_target_root()

    def test_existing_symlink_cannot_escape_target_root(self) -> None:
        with (
            tempfile.TemporaryDirectory() as root,
            tempfile.TemporaryDirectory() as other,
            patch.object(
                cargo_target, "cargo_target_root", return_value=Path(root).resolve()
            ),
        ):
            (Path(root) / "escape").symlink_to(other, target_is_directory=True)
            with self.assertRaisesRegex(RuntimeError, "escaped"):
                cargo_target.cargo_target_path("escape/native")
