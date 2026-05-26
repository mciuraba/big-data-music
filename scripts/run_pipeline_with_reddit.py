"""Run Reddit collection first, then the existing project pipeline.

This file does not replace src/run_pipeline.py. It is an optional wrapper, so the old
project can still run exactly as before.
"""
from pathlib import Path
import subprocess
import sys

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def run(command: list[str]) -> None:
    print("\n$ " + " ".join(command))
    subprocess.run(command, cwd=PROJECT_ROOT, check=True)


if __name__ == "__main__":
    run([sys.executable, "scripts/collect_reddit_title_mentions.py"])
    run([sys.executable, "src/run_pipeline.py"])
