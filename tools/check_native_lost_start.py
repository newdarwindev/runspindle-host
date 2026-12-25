#!/usr/bin/env python3
"""Compare local v2 start/read schemas with Host's blocked lost-reply baseline."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
from pathlib import Path
from typing import Any, NoReturn

PIN = Path(__file__).resolve().parents[1] / "docs/native-protocol-pin.json"
KEYS = ("operationId", "idempotencyKey", "threadId")
COMPOSITE = {"$ref", "allOf", "anyOf", "oneOf", "if", "not"}
STRING_TYPES = ("string", ["string", "null"], ["null", "string"])
LIMIT = 2 * 1024 * 1024


def unique(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result = dict(pairs)
    if len(result) != len(pairs):
        raise ValueError("duplicate member")
    return result


def invalid_constant(_: str) -> NoReturn:
    raise ValueError("invalid JSON constant")


def load(path: Path) -> tuple[dict[str, Any], str]:
    if path.is_symlink() or not path.is_file():
        raise ValueError("expected regular file")
    with path.open("rb") as stream:
        raw = stream.read(LIMIT + 1)
    if len(raw) > LIMIT:
        raise ValueError("oversized input")
    value = json.loads(
        raw.decode("utf-8"), object_pairs_hook=unique, parse_constant=invalid_constant
    )
    if not isinstance(value, dict):
        raise ValueError("expected object")
    return value, hashlib.sha256(raw).hexdigest()


def fields(schema: dict[str, Any]) -> tuple[dict[str, Any], set[str]]:
    props = schema.get("properties")
    required = schema.get("required", [])
    if (
        schema.get("type") != "object"
        or not isinstance(props, dict)
        or not all(isinstance(prop, dict) for prop in props.values())
        or not isinstance(required, list)
        or not all(isinstance(key, str) and key in props for key in required)
        or len(set(required)) != len(required)
        or schema.keys() & COMPOSITE
    ):
        raise ValueError("unsupported object schema")
    return props, set(required)


def input_keys(schema: dict[str, Any], supplied: set[str]) -> list[str]:
    props, required = fields(schema)
    # The worker has only the selected key and the existing request settings.
    keys = []
    for key in KEYS:
        prop = props.get(key, {})
        if (
            required <= supplied | {key}
            and prop.get("type") in STRING_TYPES
            and not prop.get("readOnly")
            and not prop.keys() & COMPOSITE
        ):
            keys.append(key)
    return keys


def returns_identity(schema: dict[str, Any]) -> bool:
    props, required = fields(schema)
    if "thread" not in required or props["thread"].get("writeOnly"):
        return False
    thread = props["thread"]
    if "$ref" in thread:
        # Never dereference a URI or consult another file.
        ref = thread["$ref"]
        if ref not in ("#/definitions/Thread", "#/$defs/Thread"):
            raise ValueError("unsupported thread reference")
        if thread.keys() - {"$ref", "description", "title"}:
            raise ValueError("unsupported thread reference siblings")
        thread = schema[ref.split("/")[1]]["Thread"]
    if not isinstance(thread, dict):
        raise ValueError("invalid thread schema")
    props, required = fields(thread)
    identity = props.get("id", {})
    return (
        "id" in required
        and identity.get("type") == "string"
        and not identity.get("writeOnly")
        and not identity.keys() & COMPOSITE
    )


def compare(root: Path) -> dict[str, Any]:
    pin, _ = load(PIN)
    if root.is_symlink() or (root / "v2").is_symlink():
        raise ValueError("expected local schema directory")
    changed: list[str] = []

    def selected(name: str) -> dict[str, Any]:
        expected = pin["schemas"][name]
        if not re.fullmatch("[0-9a-f]{64}", expected):
            raise ValueError("invalid schema pin")
        schema, digest = load(root / name)
        if digest != expected:
            changed.append(name)
        return schema

    start_keys = input_keys(
        selected("v2/ThreadStartParams.json"),
        {"ephemeral", "approvalPolicy", "sandbox"},
    )
    read_keys = input_keys(selected("v2/ThreadReadParams.json"), {"includeTurns"})
    start_id = returns_identity(selected("v2/ThreadStartResponse.json"))
    read_id = returns_identity(selected("v2/ThreadReadResponse.json"))
    candidates = [k for k in start_keys if k in read_keys and start_id and read_id]
    return {
        "evidence_class": "offline_schema_comparison",
        "changed_from_pin": changed,
        "start_keys": start_keys,
        "read_keys": read_keys,
        "start_returns_thread_id": start_id,
        "read_returns_thread_id": read_id,
        "candidate_keys_for_review": candidates,
        "native_recovery": "blocked",
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="local schema directory containing v2/")
    args = parser.parse_args()
    try:
        report = compare(args.root)
    except (KeyError, OSError, RecursionError, TypeError, ValueError):
        error = {"error": "invalid_or_unsupported_input", "native_recovery": "blocked"}
        print(json.dumps(error))
        return 2
    print(json.dumps(report, sort_keys=True))
    # A clean comparison only reproduces the reviewed negative baseline.
    return int(bool(report["changed_from_pin"] or report["candidate_keys_for_review"]))


if __name__ == "__main__":
    raise SystemExit(main())
