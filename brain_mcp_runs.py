"""Execute long Brain CLI commands outside the stdio connection and retain their receipts."""
import json
import os
from pathlib import Path
import re
import sqlite3
import subprocess
import sys
import tempfile
import threading
from uuid import uuid4

ROOT = Path(__file__).resolve().parent
RUNS = ROOT / ".brain_cli" / "mcp_runs"


def cli_command(args):
    return [sys.executable, str(ROOT / "brain_cli.py"), "--json", *args]


def decode_result(output, returncode, diagnostic=""):
    try:
        result = json.loads(output, parse_constant=lambda _: None)
    except ValueError:
        # Only expose the exception line. HTTP client tracebacks can contain bot tokens.
        lines = diagnostic.strip().splitlines()
        message = lines[-1] if lines else "No JSON response. Check the CLI configuration."
        raise ValueError(safe_message(message)) from None
    if returncode or not result["ok"]:
        errors = result.get("errors") or ["CLI command failed."]
        raise ValueError(safe_message(json.dumps(errors[:8], ensure_ascii=False)))
    return result


def safe_message(message):
    return re.sub(r"/bot[^/\s]+/", "/bot[redacted]/", message)[:1500]


def state(directory, **fields):
    tmp = directory / "state.tmp"
    tmp.write_text(json.dumps(fields, ensure_ascii=False), encoding="utf-8")
    tmp.replace(directory / "state.json")


def start(args):
    RUNS.mkdir(parents=True, exist_ok=True)
    directory = RUNS / uuid4().hex
    directory.mkdir(mode=0o700)
    state(directory, status="starting", command=" ".join(args[:2]))
    # Pass large or sensitive inputs on stdin, never on the supervisor command line.
    with tempfile.TemporaryFile(mode="w+", encoding="utf-8") as request:
        json.dump(args, request)
        request.seek(0)
        try:
            child = subprocess.Popen([sys.executable, __file__, directory.name], cwd=ROOT,
                                     stdin=request, stdout=subprocess.DEVNULL,
                                     stderr=subprocess.DEVNULL, start_new_session=True)
        except OSError as exc:
            state(directory, status="failed", command=" ".join(args[:2]), error=str(exc))
            raise
    threading.Thread(target=child.wait, daemon=True).start()
    return {"operation_id": directory.name, "status": "starting",
            "next_tool": "operations_status"}


def directory_for(operation_id):
    if not re.fullmatch(r"[a-f0-9]{32}", operation_id):
        raise ValueError("Use the operation_id returned by the start tool.")
    directory = RUNS / operation_id
    if not (directory / "state.json").is_file():
        raise ValueError("Unknown operation_id. Use the ID returned by the start tool.")
    return directory


def execute(directory, args):
    command = " ".join(args[:2])
    daemon = command in ("worker run", "telegram run")
    # One MCP polling service across all client processes; the worker also polls Telegram.
    lock = None
    try:
        state(directory, status="running", command=command, supervisor_pid=os.getpid())
        if daemon or command == "simulate run":
            resource = "poller" if daemon else args[2].removeprefix("--job-id=")
            lock = sqlite3.connect(RUNS / f"{resource}.lock", timeout=0)
            try:
                lock.execute("BEGIN EXCLUSIVE")
            except sqlite3.OperationalError:
                if not daemon:
                    raise ValueError("This job is already being run. Use simulations_inspect.") from None
                raise ValueError("Another MCP Telegram poller or worker is active. Check worker_status.") from None
        if daemon:
            from brain_worker import worker_status
            if worker_status()["running"]:
                raise ValueError("The Brain worker is already running and owns Telegram polling.")
        with (directory / "output.json").open("w") as out, (directory / "stderr.log").open("w") as err:
            with subprocess.Popen(cli_command(args), cwd=ROOT, stdin=subprocess.DEVNULL,
                                  stdout=out, stderr=err) as child:
                while True:
                    try:
                        code = child.wait(timeout=1)
                        break
                    except subprocess.TimeoutExpired:
                        if daemon and (directory / "stop").exists():
                            child.terminate()
                            code = child.wait()
                            state(directory, status="stopped", command=command)
                            return
        output = (directory / "output.json").read_text()
        if not (daemon and code == 0 and not output.strip()):
            with (directory / "stderr.log").open("rb") as log:
                log.seek(max(0, log.seek(0, 2) - 2048))
                result = decode_result(output, code, log.read().decode(errors="replace"))["data"]
                if command in ("simulate run", "evolution auto-run") and isinstance(result, dict):
                    if result.get("status") == "stopped":
                        return state(directory, status="stopped", command=command)
                    if result.get("status") == "login_expired":
                        raise ValueError(f"login_expired: {result.get('error') or 'Refresh login and retry.'}")
                if isinstance(result, dict) and result.get("status") == "failed":
                    raise ValueError(result.get("error") or result.get("message") or "Job failed. Inspect the job for details.")
        state(directory, status="done", command=command)
    except Exception as exc:
        state(directory, status="failed", command=command, error=safe_message(str(exc)))
    finally:
        if lock:
            lock.close()


if __name__ == "__main__":
    execute(directory_for(sys.argv[1]), json.load(sys.stdin))
