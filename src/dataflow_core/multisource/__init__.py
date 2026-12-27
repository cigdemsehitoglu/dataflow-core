"""Multi-source integration pipeline support."""

from dataflow_core.multisource.config import MultiSourcePipelineConfig, load_multi_source_config
from dataflow_core.multisource.runner import run_multi_source_pipeline

__all__ = ["MultiSourcePipelineConfig", "load_multi_source_config", "run_multi_source_pipeline"]
