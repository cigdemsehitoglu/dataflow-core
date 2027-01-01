import pytest
from pydantic import ValidationError

from dataflow_core.multisource.config import ProductMatchRule


def test_product_match_rule_accepts_non_empty_column_names() -> None:
    rule = ProductMatchRule(source_column="product_code", master_column="product_id")

    assert rule.source_column == "product_code"
    assert rule.master_column == "product_id"


@pytest.mark.parametrize(
    "payload",
    [
        {"source_column": "", "master_column": "product_id"},
        {"source_column": "   ", "master_column": "product_id"},
        {"source_column": "product_code", "master_column": ""},
        {"source_column": "product_code", "master_column": "   "},
    ],
)
def test_product_match_rule_rejects_empty_column_names(payload: dict[str, str]) -> None:
    with pytest.raises(ValidationError, match="cannot be empty"):
        ProductMatchRule.model_validate(payload)
