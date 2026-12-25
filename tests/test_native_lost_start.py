"""Offline lost-start schema comparisons with original synthetic v2 shapes."""

from __future__ import annotations

import hashlib
import io
import json
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path
from typing import Any
from unittest.mock import patch

from tools import check_native_lost_start as check


def schema(*required: str, **props: object) -> dict[str, Any]:
    return {"type": "object", "properties": props, "required": list(required)}


STRING = {"type": "string"}


class LostStartSchemas(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root / "v2").mkdir()
        self.start = schema(ephemeral={"type": "boolean"}, serviceName=STRING)
        self.read = schema("threadId", threadId=STRING)
        self.thread = schema("id", id=STRING)
        self.response = schema("thread", thread={"$ref": "#/definitions/Thread"})
        self.response["definitions"] = {"Thread": self.thread}
        self.files = {
            "v2/ThreadStartParams.json": self.start,
            "v2/ThreadReadParams.json": self.read,
            "v2/ThreadStartResponse.json": schema("thread", thread=self.thread),
            "v2/ThreadReadResponse.json": self.response,
        }
        self.pin = self.root / "synthetic-pin.json"
        self.write_bundle()
        self.pin.write_text(json.dumps({"schemas": self.hashes()}))

    def write_bundle(self) -> None:
        for name, value in self.files.items():
            (self.root / name).write_text(json.dumps(value))

    def hashes(self) -> dict[str, str]:
        return {
            name: hashlib.sha256((self.root / name).read_bytes()).hexdigest()
            for name in self.files
        }

    def run_check(self, code: int) -> dict[str, Any]:
        output = io.StringIO()
        with (
            patch.object(check, "PIN", self.pin),
            patch("sys.argv", ["check", str(self.root)]),
            redirect_stdout(output),
        ):
            self.assertEqual(check.main(), code)
        report: dict[str, Any] = json.loads(output.getvalue())
        self.assertEqual(report["native_recovery"], "blocked")
        self.assertNotIn("CANARY", output.getvalue())
        self.assertNotIn(str(self.root), output.getvalue())
        return report

    def test_exact_negative_baseline_and_byte_drift(self) -> None:
        report = self.run_check(0)
        self.assertEqual(report["changed_from_pin"], [])
        self.assertEqual(report["start_keys"], [])
        self.assertEqual(report["read_keys"], ["threadId"])
        self.assertEqual(report["candidate_keys_for_review"], [])
        for name in self.files:
            with self.subTest(name=name):
                self.write_bundle()
                with (self.root / name).open("ab") as stream:
                    stream.write(b"\n")
                self.assertEqual(self.run_check(1)["changed_from_pin"], [name])

    def test_real_pin_compared_without_accepting_synthetic_schemas(self) -> None:
        report = check.compare(self.root)
        self.assertCountEqual(report["changed_from_pin"], self.files)
        self.assertEqual(report["native_recovery"], "blocked")

    def test_metadata_or_nested_mentions_are_not_keys(self) -> None:
        for params in (self.start, self.read):
            params["description"] = "CANARY operationId idempotencyKey threadId"
            params["properties"].update(
                serviceName=STRING,
                threadSource=STRING,
                cwd=STRING,
                config=schema(operationId=STRING),
            )
        self.read["required"] = []
        self.write_bundle()
        self.assertEqual(self.run_check(1)["candidate_keys_for_review"], [])

    def test_operation_key_cannot_supply_a_required_server_id(self) -> None:
        self.start["properties"]["operationId"] = STRING
        self.read["properties"]["operationId"] = STRING
        self.write_bundle()
        report = self.run_check(1)
        self.assertEqual(report["start_keys"], ["operationId"])
        self.assertEqual(report["read_keys"], ["threadId"])
        self.assertEqual(report["candidate_keys_for_review"], [])

    def test_distinct_keys_are_never_treated_as_aliases(self) -> None:
        self.start["properties"]["operationId"] = STRING
        self.read.update(schema(idempotencyKey=STRING))
        self.write_bundle()
        report = self.run_check(1)
        self.assertEqual(report["start_keys"], ["operationId"])
        self.assertEqual(report["read_keys"], ["idempotencyKey"])
        self.assertEqual(report["candidate_keys_for_review"], [])

    def test_shared_key_or_caller_chosen_id_only_triggers_review(self) -> None:
        for key in ("operationId", "idempotencyKey", "threadId"):
            with self.subTest(key=key):
                self.start["properties"] = {key: {"type": ["string", "null"]}}
                self.read.update(schema(key, **{key: STRING}))
                self.write_bundle()
                self.assertEqual(self.run_check(1)["candidate_keys_for_review"], [key])
                # Even a matching digest cannot qualify a new association.
                self.pin.write_text(json.dumps({"schemas": self.hashes()}))
                self.assertEqual(self.run_check(1)["changed_from_pin"], [])

    def test_unusable_start_key_is_not_a_candidate(self) -> None:
        for field in (
            {"type": "integer"},
            {"type": "string", "readOnly": True},
            {"type": "string", "not": STRING},
        ):
            self.start["properties"]["threadId"] = field
            self.write_bundle()
            self.assertEqual(self.run_check(1)["candidate_keys_for_review"], [])

    def test_incomplete_response_is_not_a_candidate(self) -> None:
        self.start["properties"]["threadId"] = STRING
        start_response = self.files["v2/ThreadStartResponse.json"]
        for obj in (self.thread, self.response, start_response):
            with self.subTest(obj=obj):
                original = obj.pop("required")
                self.write_bundle()
                self.assertEqual(self.run_check(1)["candidate_keys_for_review"], [])
                obj["required"] = original

    def test_external_and_dangling_references_are_rejected(self) -> None:
        for ref in ("https://example.invalid/CANARY", "#/$defs/Thread"):
            self.response["properties"]["thread"]["$ref"] = ref
            self.write_bundle()
            self.run_check(2)

    def test_incomplete_or_invalid_pin_blocks_comparison(self) -> None:
        hashes = self.hashes()
        name = "v2/ThreadStartParams.json"
        hashes[name] = "0" * 63
        self.pin.write_text(json.dumps({"schemas": hashes}))
        self.run_check(2)
        del hashes[name]
        self.pin.write_text(json.dumps({"schemas": hashes}))
        self.run_check(2)

    def test_invalid_inputs_do_not_produce_a_partial_comparison(self) -> None:
        path = self.root / "v2/ThreadReadResponse.json"
        for raw in (
            b'{"CANARY":',
            b'{"type":"object","properties":{},"CANARY":NaN}',
            b'{"type":"object","properties":{"id":{},"id":{}}}',
            b'{"type":"object","properties":{},"required":"CANARY"}',
            b" " * (check.LIMIT + 1),
            b"\xff",
        ):
            path.write_bytes(raw)
            self.assertNotIn("candidate_keys_for_review", self.run_check(2))
        path.unlink()
        self.run_check(2)
        path.symlink_to(self.root / "v2/ThreadStartResponse.json")
        self.run_check(2)
