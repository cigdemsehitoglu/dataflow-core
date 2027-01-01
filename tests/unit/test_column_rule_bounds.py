import math

import pytest
from pydantic import ValidationError

from dataflow_core.config import ColumnRule


@pytest.mark.parametrize("field", ["min_value", "max_value"])
@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf])
def test_column_rule_rejects_non_finite_numeric_bounds(field: str, value: float) -> None:
    with pytest.raises(ValidationError, match=f"{field} must be a finite number"):
        ColumnRule.model_validate({field: value})


def test_column_rule_accepts_finite_bounds() -> None:
    rule = ColumnRule(min_value=0, max_value=100)

    assert rule.min_value == 0
    assert rule.max_value == 100
