import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from scripts.run_dagster_local import configure_environment


class DagsterLocalEnvironmentTests(unittest.TestCase):
    def setUp(self):
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.temporary_directory.cleanup)
        self.project_root = Path(self.temporary_directory.name) / "project"
        self.project_root.mkdir()
        (self.project_root / "dagster.yaml").write_text("test: true\n", encoding="utf-8")

    def test_relative_home_and_environment_values_load_from_dotenv(self):
        (self.project_root / ".env").write_text(
            "DAGSTER_HOME=./runtime/dagster\nDAGSTER_TEST_VALUE=loaded\n",
            encoding="utf-8",
        )

        with patch.dict(os.environ):
            os.environ.pop("DAGSTER_HOME", None)
            os.environ.pop("DAGSTER_TEST_VALUE", None)

            home = configure_environment(self.project_root)

            self.assertEqual(home, (self.project_root / "runtime" / "dagster").resolve())
            self.assertEqual(os.environ["DAGSTER_HOME"], str(home))
            self.assertEqual(os.environ["DAGSTER_TEST_VALUE"], "loaded")
            self.assertEqual((home / "dagster.yaml").read_text(encoding="utf-8"), "test: true\n")

    def test_home_directory_marker_is_expanded(self):
        user_home = self.project_root / "user-home"
        (self.project_root / ".env").write_text(
            "DAGSTER_HOME=~/dagster-state\n",
            encoding="utf-8",
        )

        with patch.dict(os.environ):
            os.environ.pop("DAGSTER_HOME", None)
            os.environ["HOME"] = str(user_home)
            os.environ["USERPROFILE"] = str(user_home)

            home = configure_environment(self.project_root)

        self.assertEqual(home, (user_home / "dagster-state").resolve())

    def test_environment_reference_in_home_path_is_expanded(self):
        state_root = self.project_root / "state-root"
        (self.project_root / ".env").write_text(
            "DAGSTER_HOME=$DAGSTER_TEST_ROOT/dagster-state\n",
            encoding="utf-8",
        )

        with patch.dict(os.environ):
            os.environ.pop("DAGSTER_HOME", None)
            os.environ["DAGSTER_TEST_ROOT"] = str(state_root)

            home = configure_environment(self.project_root)

        self.assertEqual(home, (state_root / "dagster-state").resolve())

    def test_process_environment_overrides_dotenv_and_relative_paths_use_project_root(self):
        (self.project_root / ".env").write_text(
            "DAGSTER_HOME=dotenv-home\n",
            encoding="utf-8",
        )

        with patch.dict(os.environ):
            os.environ["DAGSTER_HOME"] = "./process-home"

            home = configure_environment(self.project_root)

        self.assertEqual(home, (self.project_root / "process-home").resolve())


if __name__ == "__main__":
    unittest.main()
