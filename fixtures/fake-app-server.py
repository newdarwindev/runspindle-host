"""A credential-free app-server fixture and independent OS wait observer."""

import json
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any


def send(frame: dict[str, Any]) -> None:
    print(json.dumps(frame), flush=True)


def app_server(root: Path, phase: str) -> None:
    signal.alarm(12)
    thread, turn = "fake-session-17", "fake-turn-81"
    results = {
        "initialize": {"userAgent": "fake/0.169.0"},
        "thread/start": {"thread": {"id": thread}},
        "turn/start": {"turn": {"id": turn}},
        "turn/interrupt": {},
    }
    final_method = "turn/interrupt" if phase == "initial" else "initialized"
    with (root / f"{phase}.requests").open("x", encoding="utf-8") as ledger:
        for line in sys.stdin:
            request = json.loads(line)
            ledger.write(line)
            ledger.flush()
            method = request["method"]
            if method == "turn/interrupt":
                send(
                    {
                        "method": "turn/completed",
                        "params": {
                            "threadId": thread,
                            "turn": {"id": "stale-turn", "status": "completed"},
                        },
                    }
                )
            if method != "initialized":
                send({"id": request["id"], "result": results[method]})
            if method == final_method:
                break
    while not (root / f"{phase}.release").exists():
        time.sleep(0.01)


def main() -> int:
    root, phase = Path(sys.argv[1]), sys.argv[2]
    if len(sys.argv) == 4:
        app_server(root, phase)
        return 0
    # The supervisor owns the fake's OS process handle. Host sees only stdio.
    process = subprocess.run(
        [sys.executable, "-I", "-B", "-u", __file__, str(root), phase, "peer"],
        check=False,
        timeout=15,
    )
    receipt = root / f"{phase}.exit"
    pending = receipt.with_suffix(".pending")
    pending.write_text(str(process.returncode), encoding="ascii")
    pending.replace(receipt)
    return process.returncode


if __name__ == "__main__":
    sys.exit(main())
