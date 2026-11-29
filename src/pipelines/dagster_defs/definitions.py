import dagster as dg
from pathlib import Path


defs = dg.load_from_defs_folder(
    path_within_project=Path("src/pipelines/dagster_defs"),
)