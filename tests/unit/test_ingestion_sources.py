import asyncio
from decimal import Decimal
from io import BytesIO
from zipfile import ZipFile

import httpx
import pytest
from fastapi import Request
from openpyxl import Workbook

from dataflow.config import Settings
from dataflow.ingestion.files import parse_csv, parse_excel, read_upload
from dataflow.ingestion.records import DatasetError, SourceRecord, validate_records
from dataflow.ingestion.rest import fetch_api, parse_json

CSV_HEADER = b"transaction_id,product,quantity,price\n"
SAMPLE = {"transaction_id": "0007", "product": " Kopi \t Bubuk ", "quantity": "2", "price": "0.10"}


def xlsx_bytes(*rows: list[object]) -> bytes:
    output = BytesIO()
    workbook = Workbook()
    sheet = workbook.active
    sheet.append(list(SAMPLE))
    for row in rows:
        sheet.append(row)
    workbook.create_sheet("Ignored").append(["ignored"])
    workbook.save(output)
    return output.getvalue()


def test_csv_preserves_strings_bom_source_numbers_and_duplicates() -> None:
    data = b"\xef\xbb\xbf" + CSV_HEADER + b"0007,Kopi,2,0.10\n0007,Kopi,2,0.10\n0008,,1,3.00\n"
    result = validate_records(parse_csv(data, 10))
    assert result.total == 3
    assert [row.number for row in result.valid] == [2, 3]
    assert [row.transaction.transaction_id for row in result.valid] == ["0007", "0007"]
    assert result.valid[0].transaction.price == Decimal("0.10")
    assert result.rejected[0].number == 4
    assert result.rejected[0].payload["product"] == ""


@pytest.mark.parametrize(
    ("data", "code"),
    [
        (b"transaction_id,product,quantity\n0001,Kopi,1\n", "invalid_headers"),
        (b"transaction_id,product,price,price\n", "invalid_headers"),
        (CSV_HEADER, "empty_dataset"),
        (CSV_HEADER + b'0007,"Kopi,1,2.00\n', "malformed_csv"),
        (CSV_HEADER + b"0007,\xff,1,2.00\n", "malformed_csv"),
        (CSV_HEADER + b"0007,Kopi,1,1\n0008,Kopi,1,2\n", "record_limit"),
    ],
)
def test_csv_fatal_errors(data: bytes, code: str) -> None:
    with pytest.raises(DatasetError) as error:
        parse_csv(data, 1)
    assert error.value.code == code


@pytest.mark.parametrize(
    ("field", "value", "code"),
    [
        ("transaction_id", 7, "invalid_transaction_id"),
        ("product", "\x00", "invalid_product"),
        ("product", None, "invalid_product"),
        ("quantity", True, "invalid_quantity"),
        ("quantity", "1.5", "invalid_quantity"),
        ("quantity", "2147483648", "invalid_quantity"),
        ("quantity", 0, "invalid_quantity"),
        ("price", "-0.10", "invalid_price"),
        ("price", Decimal("Infinity"), "invalid_price"),
        ("price", Decimal("NaN"), "invalid_price"),
        ("price", Decimal("0.10000000000000001"), "invalid_price"),
        ("price", "10000000000.00", "invalid_price"),
    ],
)
def test_invalid_record_values(field: str, value: object, code: str) -> None:
    result = validate_records([SourceRecord(2, SAMPLE | {field: value})])
    assert result.total == 1
    assert result.rejected[0].code == code


def test_excel_first_sheet_native_money_and_rejected_formula() -> None:
    data = xlsx_bytes(["0007", "Kopi", 2, 0.10], ["0008", "=1+1", 2, 3])
    result = validate_records(parse_excel(data, 10, 1024 * 1024))
    assert result.valid[0].transaction.price == Decimal("0.10")
    assert result.valid[0].transaction.transaction_id == "0007"
    assert result.rejected[0].code == "excel_formula"
    assert result.rejected[0].payload["product"] == "=1+1"


def test_excel_retains_more_precision_than_native_float() -> None:
    original = xlsx_bytes(["0007", "Kopi", 2, 0.10])
    changed = BytesIO()
    with ZipFile(BytesIO(original)) as source, ZipFile(changed, "w") as target:
        for item in source.infolist():
            data = source.read(item)
            if item.filename == "xl/worksheets/sheet1.xml":
                assert b"<v>0.1</v>" in data
                data = data.replace(b"<v>0.1</v>", b"<v>0.10000000000000001</v>")
            target.writestr(item, data)
    result = validate_records(parse_excel(changed.getvalue(), 10, 1024 * 1024))
    assert result.rejected[0].code == "invalid_price"
    assert result.rejected[0].payload["price"] == "0.10000000000000001"


def test_excel_invalid_zip_expansion_and_record_limits() -> None:
    data = xlsx_bytes(["0007", "Kopi", 1, 1], ["0008", "Teh", 1, 1])
    for file, max_records, max_bytes, code in (
        (b"not excel", 10, 1000, "invalid_excel"),
        (data, 10, 100, "excel_expanded_limit"),
        (data, 1, 1024 * 1024, "record_limit"),
    ):
        with pytest.raises(DatasetError) as error:
            parse_excel(file, max_records, max_bytes)
        assert error.value.code == code


def test_json_exact_numbers_and_record_level_errors() -> None:
    data = (
        b'[{"transaction_id":"0007","product":"Kopi","quantity":2,"price":0.10},'
        b'{"transaction_id":"0008","product":"Teh","quantity":2,"price":0.10000000000000001},'
        b'{"transaction_id":"0009","product":"Teh","quantity":2,"price":NaN}]'
    )
    result = validate_records(parse_json(data, 10))
    assert result.valid[0].transaction.price == Decimal("0.10")
    assert [row.code for row in result.rejected] == ["invalid_price", "invalid_price"]
    assert result.rejected[0].payload["price"] == "0.10000000000000001"


@pytest.mark.parametrize("data", [b"[]", b"{}", b'[{"product":"Kopi"}]', b'[{"a":1,"a":2}]'])
def test_json_dataset_errors(data: bytes) -> None:
    with pytest.raises(DatasetError):
        parse_json(data, 10)


@pytest.mark.anyio
@pytest.mark.parametrize(
    "url",
    [
        "http://169.254.169.254/",
        "https://168.63.129.16/",
        "https://10.0.0.1/",
        "https://[::1]/",
        "https://localhost/",
        "http://127.0.0.1/",
        "https://1.1.1.1/?token=value",
    ],
)
async def test_unsafe_sources_are_not_contacted(url: str) -> None:
    def unexpected(_request):
        pytest.fail("The request should be refused before transport.")

    settings = Settings(ingestion_api_sources={"sales": url}, _env_file=None)
    with pytest.raises(DatasetError, match="allowed"):
        await fetch_api(settings, "sales", transport=httpx.MockTransport(unexpected))


@pytest.mark.anyio
async def test_api_timeout_status_redirect_and_size_limit() -> None:
    settings = Settings(
        ingestion_api_sources={"sales": "http://127.0.0.1:9000/sales.json"},
        ingestion_allow_loopback_sources=True,
        ingestion_api_timeout_seconds=0.05,
        ingestion_max_response_bytes=32,
        _env_file=None,
    )

    async def slow(_request):
        await asyncio.sleep(0.2)
        pytest.fail("Expected request timeout.")

    for handler, code in (
        (slow, "upstream_timeout"),
        (
            lambda _: httpx.Response(302, headers={"Location": "http://169.254.169.254/"}),
            "upstream_http_error",
        ),
        (lambda _: httpx.Response(500), "upstream_http_error"),
        (lambda _: httpx.Response(200, stream=httpx.ByteStream(b"x" * 33)), "response_limit"),
    ):
        with pytest.raises(DatasetError) as error:
            await fetch_api(settings, "sales", transport=httpx.MockTransport(handler))
        assert error.value.code == code

    with pytest.raises(DatasetError) as error:
        await fetch_api(settings, "missing", transport=httpx.MockTransport(slow))
    assert error.value.code == "source_not_allowed"


@pytest.mark.anyio
async def test_oversized_chunked_upload_stops_before_multipart_parsing() -> None:
    async def receive() -> dict:
        return {"type": "http.request", "body": b"x" * 65546, "more_body": True}

    request = Request(
        {"type": "http", "headers": [(b"content-type", b"multipart/form-data; boundary=test")]},
        receive,
    )
    with pytest.raises(DatasetError) as error:
        await read_upload(request, 8)
    assert error.value.code == "upload_limit"
