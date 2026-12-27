"""Allow ``python3 -m harness`` to run the same demo as ``main.py``."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from main import run_demo  # noqa: E402

if __name__ == "__main__":
    raise SystemExit(run_demo())
