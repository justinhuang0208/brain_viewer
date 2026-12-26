"""Copy a stopped, trusted checkout into a new private home without loading pickles."""
import argparse
from contextlib import closing
import filecmp
import json
import os
from pathlib import Path
import shutil
import sqlite3
import tempfile

from .paths import HOME

FILES = ("credentials.json", "session.pkl", "login_time.pkl", "pending_session.pkl",
         "pending_persona.json", ".env")
DIRS = (".brain_cli", "data", "alphas", "templates", "operators", "datasets", "custom_datasets")


def _copy(src, dst):
    if src.is_symlink():
        raise ValueError(f"Remove symlinks before copying: {src}")
    if src.is_dir():
        dst.mkdir(mode=0o700)
        for child in src.iterdir():
            _copy(child, dst / child.name)
        return
    if not src.is_file():
        raise ValueError(f"Unsupported file: {src}")
    if src.name.endswith((".sqlite-wal", ".sqlite-shm", ".sqlite-journal")):
        raise ValueError(f"Close database connections and checkpoint SQLite first: {src}")
    if src.name.endswith(".lock") and ".brain_cli" in src.parts:
        return
    shutil.copyfile(src, dst)
    dst.chmod(0o600)
    if not filecmp.cmp(src, dst, shallow=False):
        raise ValueError(f"Failed to verify {src}")
    if src.suffix == ".sqlite":
        with closing(sqlite3.connect(dst.as_uri() + "?mode=ro", uri=True)) as db:
            if db.execute("PRAGMA quick_check").fetchall() != [("ok",)]:
                raise ValueError(f"Database check failed: {src}")


def _rebase(value, source, destination):
    if isinstance(value, dict):
        for key, item in value.items():
            if key in {"result_file", "credentials_path", "params_file", "meta_file"} and isinstance(item, str):
                path = Path(item)
                if path.is_relative_to(source):
                    relative = path.relative_to(source)
                    if relative.parts and relative.parts[0] in DIRS + FILES and ".." not in relative.parts:
                        value[key] = str(destination / relative)
            else:
                _rebase(item, source, destination)
    elif isinstance(value, list):
        for row in value:
            _rebase(row, source, destination)


def _original_root(source):
    marker = source / ".brain-viewer-backup.json"
    if marker.is_symlink():
        raise ValueError("Backup metadata cannot be a symlink.")
    if not marker.exists():
        return source
    data = json.loads(marker.read_text(encoding="utf-8"))
    if not isinstance(data, dict) or not isinstance(data.get("original_root"), str):
        raise ValueError("Invalid backup metadata.")
    original = Path(data["original_root"])
    if not original.is_absolute() or ".." in original.parts:
        raise ValueError("Invalid original root in backup metadata.")
    return original


def copy_home(source, destination, *, backup=False):
    source = source.expanduser().resolve(strict=True)
    if destination.is_symlink():
        raise ValueError("Choose a data directory without a symlink.")
    destination = destination.resolve()
    if source.is_relative_to(destination) or destination.is_relative_to(source):
        raise ValueError("Choose separate, non-nested source and destination directories.")
    if destination.exists() and any(destination.iterdir()):
        raise ValueError("Destination must be empty. Existing data will not be merged.")
    if (source / ".brain_cli/worker.json").exists():
        raise ValueError("Worker state present. Stop the old worker before migration.")
    original = _original_root(source)
    with tempfile.TemporaryDirectory(dir=destination.parent) as tmp:
        stage = Path(tmp) / "home"
        stage.mkdir(mode=0o700)
        for name in FILES + DIRS:
            item = source / name
            if item.exists() or item.is_symlink():
                if not item.is_symlink() and item.is_dir() != (name in DIRS):
                    raise ValueError(f"Unexpected file type: {item}")
                _copy(item, stage / name)
        if not any(stage.iterdir()):
            raise ValueError("No Brain Viewer files found.")
        state = stage / ".brain_cli"
        records = [*state.glob("jobs/*.json"), *state.glob("mcp_runs/*/state.json")]
        for record in records:
            data = json.loads(record.read_text(encoding="utf-8"))
            if data.get("status") in {"starting", "running", "pending", "preparing", "login_expired",
                                      "auth_waiting", "needs_reconcile", "queued"}:
                raise ValueError(f"Resolve outstanding jobs before migration: {record.name}")
        # Preserve original bytes and paths before rebasing records for the new home.
        snapshot = None
        if backup:
            with tempfile.TemporaryDirectory(dir=destination.parent) as scratch:
                saved = Path(scratch) / "original"
                _copy(stage, saved)
                marker = saved / ".brain-viewer-backup.json"
                marker.write_text(json.dumps({"original_root": str(original)}), encoding="utf-8")
                marker.chmod(0o600)
                snapshot = destination.parent / ("brain-viewer-backup-" + Path(scratch).name)
                saved.rename(snapshot)
            print(f"Verified private backup: {snapshot}", flush=True)
        for record in records:
            if record.parent == state / "jobs":
                data = json.loads(record.read_text(encoding="utf-8"))
                _rebase(data, original, destination)
                record.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
        # Same filesystem. POSIX rename fails if another process populated the destination.
        stage.rename(destination)
        return snapshot


def migrate(argv):
    parser = argparse.ArgumentParser(prog="brain-viewer migrate",
        description="Copy trusted local data into an empty BRAIN_VIEWER_HOME. Stop all clients first.")
    parser.add_argument("--from", dest="source", required=True, type=Path)
    parser.add_argument("--backup", action="store_true",
                        help="Keep a second verified private copy beside the destination before rewriting job paths.")
    args = parser.parse_args(argv)
    try:
        if Path(os.environ.get("BRAIN_VIEWER_HOME", Path.home() / ".brain-viewer")).expanduser().is_symlink():
            raise ValueError("Choose a data directory without a symlink.")
        copy_home(args.source, HOME, backup=args.backup)
    except (OSError, ValueError, sqlite3.Error) as exc:
        parser.error(str(exc))
    print(f"Copied and verified local data in {HOME}. The original files remain in place.")
