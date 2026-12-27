from dataflow_core.engine.runner import _apply_mapping


def test_mapping_can_drop_unmapped_columns() -> None:
    records, columns = _apply_mapping(
        [{"Product Code": "p-1", "Ignore Me": "x"}],
        ["Product Code", "Ignore Me"],
        {"Product Code": "product_id"},
        False,
    )
    assert columns == ["product_id"]
    assert records == [{"product_id": "p-1"}]
