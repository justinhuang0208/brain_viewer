"""Separate executable code from private, persistent per-user state."""
import os
from pathlib import Path

CODE_ROOT = Path(__file__).resolve().parents[1]
HOME = Path(os.environ.get("BRAIN_VIEWER_HOME", Path.home() / ".brain-viewer")).expanduser()
if not HOME.is_absolute():
    raise ValueError("BRAIN_VIEWER_HOME must be an absolute path")
HOME = HOME.resolve()
HOME.mkdir(mode=0o700, parents=True, exist_ok=True)
