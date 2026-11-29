from pathlib import Path

import dagster as dg
import pydantic

from src.pipelines.dagster_defs.defs.calories_assets import (
    calories_ingest,
    calories_validate,
    calories_transform,
    calories_train,
    calories_package,
    eval_drift,
)


class CaloriesPipelineComponent(dg.Component, dg.Model, dg.Resolvable):
    pipeline_name: str = "calories_pred"
    enable_debug: bool = False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        return dg.Definitions(
            assets=[
                eval_drift,
                calories_ingest,
                calories_validate,
                calories_transform,
                calories_train,
                calories_package,
            ]
        )
