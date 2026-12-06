import dagster as dg

from src.pipelines.dagster_defs.defs.calories_assets import (
    calories_external_source,
    calories_ingest,
    calories_ingest_and_drift_job,
    calories_ingest_and_drift_schedule,
    calories_automation_sensor,
    calories_package,
    calories_train,
    calories_transform,
    calories_validate,
    eval_drift,
    nutrition_ai_run_failure_email,
    validate_calories_data,
    validate_packaged_calories_bento,
    validate_trained_calories_model,
    validate_transformed_calories,
)


class CaloriesPipelineComponent(dg.Component, dg.Model, dg.Resolvable):
    pipeline_name: str = "calories_pred"
    enable_debug: bool = False

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        return dg.Definitions(
            assets=[
                calories_external_source,
                eval_drift,
                calories_ingest,
                calories_validate,
                calories_transform,
                calories_train,
                calories_package,
            ],
            asset_checks=[
                validate_calories_data,
                validate_transformed_calories,
                validate_trained_calories_model,
                validate_packaged_calories_bento,
            ],
            jobs=[calories_ingest_and_drift_job],
            schedules=[calories_ingest_and_drift_schedule],
            sensors=[
                calories_automation_sensor,
                nutrition_ai_run_failure_email,
            ],
        )
