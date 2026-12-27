from dataflow_core.config import ColumnRule, DataContract
from dataflow_core.validation.engine import validate_records


def test_validation_accepts_valid_and_quarantines_invalid_rows() -> None:
    contract = DataContract(
        required_columns=["product_id", "units"],
        non_nullable_columns=["product_id", "units"],
        field_types={"product_id": "string", "units": "integer"},
        unique_by=["product_id"],
        column_rules={"units": ColumnRule(min_value=0)},
    )
    records = [
        {"product_id": "P-1", "units": "2"},
        {"product_id": "P-2", "units": "-1"},
        {"product_id": "P-1", "units": "4"},
    ]
    report, _ = validate_records(records, ["product_id", "units"], contract)
    assert report.input_rows == 3
    # Both P-1 rows are quarantined, even though one of them is otherwise valid.
    # The invalid P-2 row is quarantined for its negative units value.
    assert report.accepted_rows == 0
    assert report.rejected_rows == 3
    assert report.duplicate_rows == 2
    duplicate_errors = [
        error
        for rejected in report.rejected
        for error in rejected["_dataflow_errors"]
        if error["code"] == "DUPLICATE_KEY"
    ]
    assert len(duplicate_errors) == 2


def test_strict_contract_rejects_unknown_columns() -> None:
    contract = DataContract(
        allowed_columns=["product_id", "units"],
        required_columns=["product_id", "units"],
        allow_unknown_columns=False,
    )
    try:
        validate_records(
            [{"product_id": "P-1", "units": 1, "unexpected": "value"}],
            ["product_id", "units", "unexpected"],
            contract,
        )
    except ValueError as exc:
        assert "Unknown columns" in str(exc)
    else:
        raise AssertionError("Strict contract should reject unknown columns")
