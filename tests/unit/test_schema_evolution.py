from __future__ import annotations

from src.ingestion.schema import _is_allowed_promotion, _normalize_type_name


def test_normalize_type_name_handles_common_aliases():
    assert _normalize_type_name("integer") == "int"
    assert _normalize_type_name("long") == "bigint"
    assert _normalize_type_name("string") == "string"


def test_allowed_promotion_matrix_has_expected_paths():
    assert _is_allowed_promotion("int", "bigint") is True
    assert _is_allowed_promotion("float", "double") is True
    assert _is_allowed_promotion("string", "double") is False
