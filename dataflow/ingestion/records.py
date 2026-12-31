import json
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation, localcontext

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

FIELDS = ("transaction_id", "product", "quantity", "price")
MAX_QUANTITY = 2_147_483_647
MAX_PRICE = Decimal("9999999999.99")
CENT = Decimal("0.01")
NUMBER = re.compile(r"[+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?")


class DatasetError(Exception):
    def __init__(
        self, code: str, detail: str, status: int = 422, *, retryable: bool = False
    ) -> None:
        super().__init__(detail)
        self.code = code
        self.detail = detail
        self.status = status
        self.retryable = retryable


@dataclass(frozen=True)
class SourceRecord:
    number: int
    payload: object
    issue: DatasetError | None = None


def validate_header(cells: list[object]) -> list[str]:
    names = [cell.strip() if isinstance(cell, str) else "" for cell in cells]
    if len(names) != len(FIELDS) or set(names) != set(FIELDS):
        raise DatasetError(
            "invalid_headers", "Use each of the four sales column names exactly once."
        )
    return names


def check_record_limit(count: int, max_records: int) -> None:
    if count > max_records:
        raise DatasetError("record_limit", "The dataset exceeds the record limit.", 413)


def require_records(records: list[SourceRecord]) -> list[SourceRecord]:
    if not records:
        raise DatasetError("empty_dataset", "The source contains no records.")
    return records


def decimal_input(value: object) -> Decimal:
    if isinstance(value, bool) or not isinstance(value, (Decimal, int, str)):
        raise ValueError("Provide a number or its decimal text.")
    if isinstance(value, str):
        value = value.strip()
        if len(value) > 128 or NUMBER.fullmatch(value) is None:
            raise ValueError("Provide a number or its decimal text.")
    try:
        number = Decimal(value)
    except InvalidOperation:
        raise ValueError("Provide a finite decimal number.") from None
    if not number.is_finite():
        raise ValueError("Provide a finite decimal number.")
    return number


class Transaction(BaseModel):
    model_config = ConfigDict(extra="forbid", hide_input_in_errors=True)

    transaction_id: str = Field(max_length=128)
    product: str = Field(max_length=256)
    quantity: int
    price: Decimal

    @field_validator("transaction_id", "product", mode="before")
    @classmethod
    def normalize_text(cls, value: object) -> str:
        if not isinstance(value, str):
            raise ValueError("Provide a non-empty text value.")
        normalized = " ".join(value.split())
        if not normalized or "\0" in normalized:
            raise ValueError("Provide a non-empty text value without null characters.")
        try:
            normalized.encode("utf-8")
        except UnicodeError:
            raise ValueError("Provide valid Unicode text.") from None
        return normalized

    @field_validator("quantity", mode="before")
    @classmethod
    def normalize_quantity(cls, value: object) -> int:
        number = decimal_input(value)
        if not 0 < number <= MAX_QUANTITY or number != number.to_integral_value():
            raise ValueError("Use a positive integer up to 2147483647.")
        return int(number)

    @field_validator("price", mode="before")
    @classmethod
    def normalize_price(cls, value: object) -> Decimal:
        number = decimal_input(value)
        if not 0 < number <= MAX_PRICE:
            raise ValueError("Use a positive price up to 9999999999.99.")
        with localcontext() as context:
            context.prec = 16
            cents = number.quantize(CENT)
        if number != cents:
            raise ValueError("Use a price that can be represented exactly in cents.")
        return cents


@dataclass(frozen=True)
class ValidRecord:
    number: int
    transaction: Transaction


@dataclass(frozen=True)
class Rejection:
    number: int
    payload: object
    code: str
    detail: str


@dataclass
class ValidationResult:
    valid: list[ValidRecord]
    rejected: list[Rejection]

    @property
    def total(self) -> int:
        return len(self.valid) + len(self.rejected)


def safe_payload(value: object, depth: int = 0) -> object:
    if value is None or isinstance(value, (bool, int)):
        return value
    if depth >= 32 and isinstance(value, (dict, list)):
        return json.dumps(value, ensure_ascii=True, default=str)
    if isinstance(value, list):
        return [safe_payload(item, depth + 1) for item in value]
    if isinstance(value, dict):
        normalized = {
            safe_payload(str(key)): safe_payload(item, depth + 1) for key, item in value.items()
        }
        if len(normalized) != len(value):
            return json.dumps(value, ensure_ascii=True, default=str)
        return normalized
    return (
        str(value)
        .encode("utf-8", errors="backslashreplace")
        .decode("utf-8")
        .replace("\0", "\\u0000")
    )


def validate_records(rows: list[SourceRecord]) -> ValidationResult:
    result = ValidationResult([], [])
    for row in rows:
        if row.issue is not None:
            result.rejected.append(
                Rejection(row.number, safe_payload(row.payload), row.issue.code, row.issue.detail)
            )
            continue
        try:
            transaction = Transaction.model_validate(row.payload)
        except ValidationError as error:
            first = error.errors(include_input=False, include_context=False, include_url=False)[0]
            location = first["loc"]
            field = location[0] if location else None
            if first["type"] == "extra_forbidden":
                code, detail = "unexpected_fields", "The record contains unsupported fields."
            elif field in FIELDS:
                code = f"{'missing' if first['type'] == 'missing' else 'invalid'}_{field}"
                detail = f"{field}: {first['msg']}"
            else:
                code, detail = "invalid_record", "The record must be a sales object."
            result.rejected.append(Rejection(row.number, safe_payload(row.payload), code, detail))
        else:
            result.valid.append(ValidRecord(row.number, transaction))
    return result
