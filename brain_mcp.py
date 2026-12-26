"""Source checkout launcher. Keep existing data next to this script by default."""
import os
from pathlib import Path

if __name__ == "__main__":
    os.environ.setdefault("BRAIN_VIEWER_HOME", str(Path(__file__).resolve().parent))
    from brain_viewer.brain_mcp import main
    main()
