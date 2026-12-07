#!/usr/bin/env bash
set -euo pipefail

python -m compileall -q scripts tests projects src
python -m ruff check .
python scripts/validate_project.py
python -m pytest -q
