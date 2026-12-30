"""Config loading. One YAML file drives every path and threshold in the run."""
from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path

import yaml


@dataclass
class SparkConfig:
    app_name: str = "agri-market-pipeline"
    master: str = "local[2]"
    shuffle_partitions: int = 8


@dataclass
class QualityConfig:
    min_rows: int = 1
    min_states: int = 1
    max_quarantine_pct: float = 5.0
    fail_on_critical: bool = True


@dataclass
class PathsConfig:
    raw_glob: str = "data/raw/**/*.csv"
    reference_dir: str = "data/reference"
    warehouse: str = "data/warehouse"
    exports_dir: str = "exports"


@dataclass
class Config:
    spark: SparkConfig = field(default_factory=SparkConfig)
    quality: QualityConfig = field(default_factory=QualityConfig)
    paths: PathsConfig = field(default_factory=PathsConfig)

    @classmethod
    def load(cls, path: str | Path) -> "Config":
        raw = yaml.safe_load(Path(path).read_text()) or {}
        return cls(
            spark=SparkConfig(**raw.get("spark", {})),
            quality=QualityConfig(**raw.get("quality", {})),
            paths=PathsConfig(**raw.get("paths", {})),
        )

    # convenience accessors used by the pipeline steps
    def table_path(self, layer: str, table: str) -> str:
        return f"{self.paths.warehouse}/{layer}/{table}"

    def export_path(self, name: str) -> Path:
        p = Path(self.paths.exports_dir) / name
        return p
