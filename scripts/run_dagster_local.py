import os
import shutil
import subprocess
import sys
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[1]


def configure_environment(project_root: Path = PROJECT_ROOT) -> Path:
    project_root = Path(project_root).expanduser().resolve()
    load_dotenv(project_root / ".env", override=False)

    configured_home = os.path.expandvars(os.environ.get("DAGSTER_HOME", "").strip())
    dagster_home = Path(configured_home).expanduser() if configured_home else Path(".dagster_home")
    if not dagster_home.is_absolute():
        dagster_home = project_root / dagster_home
    dagster_home = dagster_home.resolve()
    dagster_home.mkdir(parents=True, exist_ok=True)
    os.environ["DAGSTER_HOME"] = str(dagster_home)

    instance_config = dagster_home / "dagster.yaml"
    if not instance_config.exists():
        shutil.copy2(project_root / "dagster.yaml", instance_config)

    return dagster_home


def main() -> int:
    configure_environment()
    return subprocess.call(
        [sys.executable, "-m", "dagster", "dev", "-w", "workspace.yaml"],
        cwd=PROJECT_ROOT,
    )


if __name__ == "__main__":
    raise SystemExit(main())
