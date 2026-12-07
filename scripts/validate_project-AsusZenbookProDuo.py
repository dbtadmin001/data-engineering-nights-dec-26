"""Static validation for project configuration and repository delivery controls."""

from __future__ import annotations

from pathlib import Path
import sys

import yaml

ROOT = Path(__file__).resolve().parents[1]
REQUIRED_PROJECT_FILES = ("README.md", "config/project.yml", "contracts/schemas.yml")
REQUIRED_ENVIRONMENTS = ("dev.yml", "test.yml", "prod.yml")


def fail(message: str) -> None:
    print(f"ERROR: {message}", file=sys.stderr)


def read_yaml(path: Path) -> dict:
    try:
        content = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as exc:
        fail(f"invalid YAML: {path.relative_to(ROOT)}: {exc}")
        return {}
    return content if isinstance(content, dict) else {}


def validate_project(project_dir: Path) -> list[str]:
    errors: list[str] = []
    for relative_path in REQUIRED_PROJECT_FILES:
        if not (project_dir / relative_path).is_file():
            errors.append(f"missing {project_dir.relative_to(ROOT) / relative_path}")

    config_path = project_dir / "config/project.yml"
    if config_path.is_file():
        config = read_yaml(config_path)
        project = config.get("project", {})
        if project.get("name") != project_dir.name:
            errors.append(f"{config_path.relative_to(ROOT)}: project.name must equal directory name")
        if not project.get("owner"):
            errors.append(f"{config_path.relative_to(ROOT)}: project.owner is required")
        if project.get("data_classification") not in {"public", "internal", "confidential", "restricted"}:
            errors.append(f"{config_path.relative_to(ROOT)}: valid data_classification is required")

    contracts_path = project_dir / "contracts/schemas.yml"
    if contracts_path.is_file() and not read_yaml(contracts_path).get("datasets"):
        errors.append(f"{contracts_path.relative_to(ROOT)}: datasets is required")
    return errors


def main() -> int:
    errors: list[str] = []
    for name in REQUIRED_ENVIRONMENTS:
        path = ROOT / "config/environments" / name
        if not path.is_file():
            errors.append(f"missing {path.relative_to(ROOT)}")
        elif not read_yaml(path).get("environment"):
            errors.append(f"{path.relative_to(ROOT)}: environment is required")

    registry_path = ROOT / "config/project-registry.yml"
    registry = read_yaml(registry_path) if registry_path.is_file() else {}
    entries = registry.get("projects", [])
    if not isinstance(entries, list) or not entries:
        errors.append("config/project-registry.yml: at least one project is required")
        entries = []
    project_dirs: list[Path] = []
    for entry in entries:
        if not isinstance(entry, dict) or not entry.get("name"):
            errors.append("config/project-registry.yml: every project needs a name")
            continue
        if entry.get("status") != "active":
            continue
        project_dirs.append(ROOT / "projects" / entry["name"])
    if not project_dirs:
        errors.append("config/project-registry.yml: no active project found")
    for project_dir in project_dirs:
        if not project_dir.is_dir():
            errors.append(f"registered project directory is missing: {project_dir.relative_to(ROOT)}")
            continue
        errors.extend(validate_project(project_dir))

    for error in errors:
        fail(error)
    if errors:
        return 1
    print(f"Validated {len(project_dirs)} project(s) and {len(REQUIRED_ENVIRONMENTS)} environment(s).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
