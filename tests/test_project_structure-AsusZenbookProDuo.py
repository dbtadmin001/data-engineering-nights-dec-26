from pathlib import Path
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]


def test_project_validation_passes_for_registered_projects() -> None:
    result = subprocess.run(
        [sys.executable, "scripts/validate_project.py"], cwd=ROOT, capture_output=True, text=True, check=False
    )
    assert result.returncode == 0, result.stderr


def test_environment_files_exist() -> None:
    for name in ("dev.yml", "test.yml", "prod.yml"):
        assert (ROOT / "config" / "environments" / name).is_file()
