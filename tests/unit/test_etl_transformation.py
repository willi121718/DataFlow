from decimal import Decimal, localcontext

import pytest

from dataflow.etl.extraction import SourceSale
from dataflow.etl.quality import profile
from dataflow.etl.transformation import transform


def sale(number: int, identifier: str, product: str, quantity: int, price: str) -> SourceSale:
    return SourceSale(number, identifier, product, quantity, Decimal(price))


def test_canonical_selection_is_deterministic_and_conflicts_stay_conflicts() -> None:
    records = [
        sale(5, "0007", "Kopi Bubuk", 3, "12.50"),
        sale(3, "0007", "Kopi Bubuk", 2, "12.500"),
        sale(7, "0011", "Kopi Bubuk", 1, "0.10"),
        sale(4, "0007", "Kopi Bubuk", 3, "12.50"),
        sale(2, " 0007 ", " Kopi   Bubuk ", 2, "12.50"),
        sale(6, "0010", "Teh", 3, "4.10"),
    ]
    outcomes = transform(records)
    assert outcomes == transform(list(reversed(records)))
    assert [(item.source_record, item.kind, item.canonical_source_record) for item in outcomes] == [
        (2, "processed", None),
        (3, "duplicate", 2),
        (4, "conflict", 2),
        (5, "conflict", 2),
        (6, "processed", None),
        (7, "processed", None),
    ]
    assert outcomes[0].transaction.transaction_id == "0007"
    assert outcomes[0].transaction.product == "Kopi Bubuk"
    assert outcomes[0].total_amount == Decimal("25.00")
    assert outcomes[2].total_amount is None

    quality = profile(
        outcomes, input_validated_records=6, ingestion_rejected_records=1, ingestion_total_records=7
    )
    assert quality.model_dump(mode="json") == {
        "ingestion_total_records": 7,
        "input_validated_records": 6,
        "ingestion_rejected_records": 1,
        "processed_records": 3,
        "duplicate_records": 1,
        "conflicting_records": 2,
        "total_quantity": 6,
        "total_revenue": "37.40",
        "unique_products": 2,
        "min_price": "0.10",
        "max_price": "12.50",
        "acceptance_rate": "50.00",
        "duplicate_rate": "16.67",
        "conflict_rate": "33.33",
    }


@pytest.mark.parametrize(
    ("product", "quantity", "price"),
    [("Teh", 2, "0.10"), ("Kopi", 3, "0.10"), ("Kopi", 2, "0.11")],
)
def test_any_business_payload_difference_is_a_conflict(
    product: str, quantity: int, price: str
) -> None:
    first = sale(2, "0007", "Kopi", 2, "0.10")
    second = sale(3, "0007", product, quantity, price)
    comparison = transform([first, second, sale(4, "7", "Kopi", 2, "0.10")])
    assert [row.kind for row in comparison] == ["processed", "conflict", "processed"]
    assert comparison[1].canonical_source_record == 2


def test_boundary_amount_and_aggregate_remain_exact_at_low_ambient_precision() -> None:
    with localcontext() as context:
        context.prec = 4
        outcomes = transform(
            [
                sale(2, "0007", "Kopi", 2_147_483_647, "9999999999.99"),
                sale(3, "0008", "Kopi", 2_147_483_647, "9999999999.99"),
            ]
        )
        quality = profile(
            outcomes,
            input_validated_records=2,
            ingestion_rejected_records=0,
            ingestion_total_records=2,
        )
    assert outcomes[0].total_amount == Decimal("21474836469978525163.53")
    assert quality.total_quantity == 4_294_967_294
    assert quality.total_revenue == Decimal("42949672939957050327.06")


def test_empty_quality_uses_a_zero_denominator_policy() -> None:
    quality = profile(
        [], input_validated_records=0, ingestion_rejected_records=3, ingestion_total_records=3
    )
    assert quality.processed_records == quality.unique_products == quality.total_quantity == 0
    assert quality.total_revenue == Decimal("0.00")
    assert quality.min_price is quality.max_price is None
    assert (
        quality.acceptance_rate
        == quality.duplicate_rate
        == quality.conflict_rate
        == Decimal("0.00")
    )
    assert quality.ingestion_rejected_records == quality.ingestion_total_records == 3


@pytest.mark.parametrize(("validated", "total"), [(1, 1), (0, 2)])
def test_quality_rejects_nonreconciling_input(validated: int, total: int) -> None:
    with pytest.raises(ValueError, match="reconcile"):
        profile(
            [],
            input_validated_records=validated,
            ingestion_rejected_records=1,
            ingestion_total_records=total,
        )
