from pathlib import Path

import pytest

from dataflow_core.config import load_pipeline_config
from dataflow_core.exceptions import ConfigurationError
from dataflow_core.multisource.config import load_multi_source_config


@pytest.mark.parametrize(
    "loader,filename,document",
    [
        (
            load_pipeline_config,
            "pipeline.yml",
            "pipeline_id: first\npipeline_id: second\n",
        ),
        (
            load_multi_source_config,
            "multi-pipeline.yml",
            "pipeline_id: first\npipeline_id: second\n",
        ),
        (
            load_pipeline_config,
            "nested.yml",
            "pipeline_id: example\ncontract:\n  required_columns: [id]\n  required_columns: [name]\n",
        ),
    ],
)
def test_configuration_loaders_reject_duplicate_yaml_keys(
    tmp_path: Path,
    loader: object,
    filename: str,
    document: str,
) -> None:
    path = tmp_path / filename
    path.write_text(document, encoding="utf-8")

    with pytest.raises(ConfigurationError, match="duplicate key"):
        loader(path)  # type: ignore[operator]
