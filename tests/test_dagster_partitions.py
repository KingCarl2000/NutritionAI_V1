import unittest

from dagster import AllPartitionMapping, AssetKey, IdentityPartitionMapping

from src.pipelines.dagster_defs.definitions import defs
from src.pipelines.dagster_defs.defs.calories_assets import PARTITIONS


class CaloriesPartitionDefinitionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.asset_graph = defs.resolve_asset_graph()
        cls.asset_specs = {spec.key: spec for spec in defs.resolve_all_asset_specs()}

    def test_executable_assets_share_one_partition_definition(self):
        asset_keys = (
            "calories_ingest",
            "eval_drift",
            "calories_validate",
            "calories_transform",
            "calories_train",
            "calories_package",
        )
        for key in asset_keys:
            with self.subTest(asset=key):
                self.assertEqual(self.asset_specs[AssetKey(key)].partitions_def, PARTITIONS)

        self.assertIsNone(self.asset_specs[AssetKey("calories_external_source")].partitions_def)
        job = defs.resolve_job_def("calories_ingest_and_drift_job")
        self.assertEqual(job.partitions_def, PARTITIONS)

    def test_asset_checks_match_the_partitions_of_their_assets(self):
        for checks_def in defs.asset_checks:
            for check_spec in checks_def.check_specs:
                with self.subTest(check=check_spec.name):
                    self.assertEqual(check_spec.partitions_def, PARTITIONS)
                    self.assertEqual(
                        check_spec.partitions_def,
                        self.asset_specs[check_spec.asset_key].partitions_def,
                    )

    def test_dependency_partition_mappings_are_explicit(self):
        self.assertIsInstance(
            self.asset_graph.get_partition_mapping(
                AssetKey("calories_ingest"),
                AssetKey("calories_external_source"),
            ),
            AllPartitionMapping,
        )

        partitioned_edges = (
            ("eval_drift", "calories_ingest"),
            ("calories_validate", "eval_drift"),
            ("calories_transform", "calories_validate"),
            ("calories_train", "calories_transform"),
            ("calories_package", "calories_train"),
        )
        for child, parent in partitioned_edges:
            with self.subTest(child=child, parent=parent):
                self.assertIsInstance(
                    self.asset_graph.get_partition_mapping(
                        AssetKey(child),
                        AssetKey(parent),
                    ),
                    IdentityPartitionMapping,
                )


if __name__ == "__main__":
    unittest.main()
