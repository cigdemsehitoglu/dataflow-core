from pathlib import Path

from dataflow_core.config import load_pipeline_config


def test_example_configuration_loads(project_root: Path) -> None:
    config = load_pipeline_config(project_root / "examples/pharma_sales/pipeline.yml")
    assert config.pipeline_id == "pharma.commercial.sales"
    assert config.input_path.is_absolute()
    assert config.dataset_id == "commercial_sales_monthly"


def test_configuration_rejects_invalid_regex(tmp_path: Path) -> None:
    import pytest
    from pydantic import ValidationError

    from dataflow_core.config import DataContract

    with pytest.raises(ValidationError):
        DataContract(column_rules={"product_id": {"regex": "["}})
