import csv
import json
from dataclasses import asdict, dataclass, field
from decimal import Decimal, InvalidOperation, localcontext
from pathlib import Path


INPUT_FIELDS = ('transaction_id', 'product', 'quantity', 'price')
CLEAN_FILE = 'clean.csv'
REJECTED_FILE = 'rejected.csv'
SUMMARY_FILE = 'summary.json'


@dataclass(frozen=True)
class Transaction:
    # The source record is for auditing and does not change transaction equality.
    source_row: int = field(compare=False)
    transaction_id: str
    product: str
    quantity: int
    price: Decimal


@dataclass
class RejectedRow:
    source_row: int
    raw_fields: list[str]
    reason: str
    status: str = 'rejected'
    reference_row: int | None = None


@dataclass
class Summary:
    rows_read: int
    valid_rows: int
    rejected_rows: int
    duplicate_rows: int
    total_revenue: Decimal


def parse_transaction(row: dict[str, str], source_row: int) -> Transaction:
    values = {name: row.get(name, '').strip() for name in INPUT_FIELDS}
    for name, value in values.items():
        if not value:
            raise ValueError(f'missing_{name}')

    quantity_text = values['quantity']
    try:
        quantity = int(quantity_text)
    except ValueError as error:
        raise ValueError('invalid_quantity') from error
    if '_' in quantity_text:
        raise ValueError('invalid_quantity')
    if quantity <= 0:
        raise ValueError('non_positive_quantity')

    price_text = values['price']
    try:
        price = Decimal(price_text)
    except InvalidOperation as error:
        raise ValueError('invalid_price') from error
    if not price.is_finite() or 'e' in price_text.lower() or '_' in price_text:
        raise ValueError('invalid_price')
    if price <= 0:
        raise ValueError('non_positive_price')

    product = ' '.join(values['product'].split())
    return Transaction(source_row, values['transaction_id'], product, quantity, price)


def read_transactions(input_path: Path) -> tuple[list[Transaction], list[RejectedRow]]:
    accepted: list[Transaction] = []
    rejected: list[RejectedRow] = []
    first_by_id: dict[str, int] = {}
    seen_versions: dict[Transaction, int] = {}

    with input_path.open(encoding='utf-8-sig', newline='') as input_file:
        reader = csv.reader(input_file, strict=True)
        source_row = 0
        try:
            header = [name.strip() for name in next(reader, [])]
            if len(header) != len(INPUT_FIELDS) or set(header) != set(INPUT_FIELDS):
                expected = ', '.join(INPUT_FIELDS)
                raise ValueError(f'CSV header must contain these columns exactly once: {expected}')

            source_row = 1
            for source_row, raw_fields in enumerate(reader, start=2):
                if len(raw_fields) > len(header):
                    rejected.append(RejectedRow(source_row, raw_fields, 'invalid_column_count'))
                    continue

                try:
                    transaction = parse_transaction(dict(zip(header, raw_fields)), source_row)
                except ValueError as error:
                    rejected.append(RejectedRow(source_row, raw_fields, str(error)))
                    continue

                same_version_row = seen_versions.get(transaction)
                if same_version_row is not None:
                    rejected.append(RejectedRow(
                        source_row, raw_fields, 'duplicate_transaction',
                        status='duplicate', reference_row=same_version_row,
                    ))
                    continue

                seen_versions[transaction] = source_row
                first_row = first_by_id.get(transaction.transaction_id)
                if first_row is not None:
                    rejected.append(RejectedRow(
                        source_row, raw_fields, 'transaction_id_conflict', reference_row=first_row,
                    ))
                    continue

                first_by_id[transaction.transaction_id] = source_row
                accepted.append(transaction)
        except csv.Error as error:
            raise ValueError(f'CSV record {source_row + 1}: {error}') from error

    return accepted, rejected


def money_text(amount: Decimal) -> str:
    whole, _, fraction = format(amount, 'f').partition('.')
    return f'{whole}.{fraction.ljust(2, "0")}'


def calculate_totals(transactions: list[Transaction]) -> tuple[list[Decimal], Decimal]:
    # Reserve enough precision for the largest product, fractional places, and sum.
    whole_digits = max(
        (max(0, item.price.adjusted() + 1) + len(str(item.quantity)) for item in transactions),
        default=1,
    )
    fraction_digits = max(
        (-int(item.price.as_tuple().exponent) for item in transactions), default=0,
    )
    with localcontext() as context:
        context.prec = max(context.prec, whole_digits + fraction_digits + len(str(len(transactions))))
        totals = [item.price * item.quantity for item in transactions]
        revenue = sum(totals, Decimal('0.00'))
    return totals, revenue


def run_pipeline(input_path: Path, output_dir: Path) -> Summary:
    clean_path = output_dir / CLEAN_FILE
    rejected_path = output_dir / REJECTED_FILE
    summary_path = output_dir / SUMMARY_FILE
    if any(path.resolve() == input_path.resolve() for path in (clean_path, rejected_path, summary_path)):
        raise ValueError('An output file would overwrite the input CSV')

    accepted, rejected = read_transactions(input_path)
    totals, revenue = calculate_totals(accepted)
    duplicates = sum(row.status == 'duplicate' for row in rejected)
    summary = Summary(len(accepted) + len(rejected), len(accepted), len(rejected) - duplicates,
                      duplicates, revenue)

    output_dir.mkdir(parents=True, exist_ok=True)
    with clean_path.open('w', encoding='utf-8', newline='') as clean_file:
        writer = csv.writer(clean_file, lineterminator='\n')
        writer.writerow(('source_row', *INPUT_FIELDS, 'total'))
        for item, total in zip(accepted, totals):
            writer.writerow((item.source_row, item.transaction_id, item.product, item.quantity,
                             money_text(item.price), money_text(total)))

    with rejected_path.open('w', encoding='utf-8', newline='') as rejected_file:
        writer = csv.writer(rejected_file, lineterminator='\n')
        writer.writerow(('source_row', 'status', 'reason', 'reference_row', 'raw_fields'))
        for row in rejected:
            writer.writerow((row.source_row, row.status, row.reason, row.reference_row,
                             json.dumps(row.raw_fields, ensure_ascii=False)))

    report = asdict(summary) | {'total_revenue': money_text(revenue)}
    summary_path.write_text(json.dumps(report, indent=2) + '\n', encoding='utf-8', newline='\n')
    return summary
