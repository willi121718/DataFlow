import csv
import json
import subprocess
import sys
import tempfile
import unittest
from decimal import Decimal
from pathlib import Path


PROJECT_ROOT = Path(__file__).resolve().parents[3]
SAMPLE = PROJECT_ROOT / 'learning' / 'mini_etl' / 'data' / 'sales.csv'
HEADER = 'transaction_id,product,quantity,price\n'


class TransactionTests(unittest.TestCase):
    def test_normalizes_text_and_parses_numbers(self) -> None:
        from learning.mini_etl.pipeline import parse_transaction

        transaction = parse_transaction(
            {'transaction_id': ' A ', 'product': ' Kopi\t Bubuk ',
             'quantity': ' 02 ', 'price': ' 0.10 '},
            source_row=7,
        )

        self.assertEqual(transaction.source_row, 7)
        self.assertEqual(transaction.transaction_id, 'A')
        self.assertEqual(transaction.product, 'Kopi Bubuk')
        self.assertEqual(transaction.quantity, 2)
        self.assertEqual(transaction.price, Decimal('0.10'))

    def test_reports_first_invalid_field(self) -> None:
        from learning.mini_etl.pipeline import parse_transaction

        valid = {'transaction_id': 'A', 'product': 'Kopi', 'quantity': '2', 'price': '1.50'}
        cases = [
            ('transaction_id', ' ', 'missing_transaction_id'),
            ('product', '\t', 'missing_product'),
            ('quantity', '', 'missing_quantity'),
            ('quantity', '1.5', 'invalid_quantity'),
            ('quantity', '-1', 'non_positive_quantity'),
            ('price', '', 'missing_price'),
            ('price', 'abc', 'invalid_price'),
            ('price', 'NaN', 'invalid_price'),
            ('price', 'Infinity', 'invalid_price'),
            ('price', '0.00', 'non_positive_price'),
        ]
        for field, value, reason in cases:
            with self.subTest(field=field, value=value):
                with self.assertRaisesRegex(ValueError, f'^{reason}$'):
                    parse_transaction(valid | {field: value}, source_row=2)


class PipelineTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.output = self.directory / 'output'

    def run_cli(self, source: Path, output: Path | None = None) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [sys.executable, '-B', '-m', 'learning.mini_etl', str(source), str(output or self.output)],
            cwd=PROJECT_ROOT, capture_output=True, text=True, encoding='utf-8', check=False,
        )

    def source_file(self, contents: str) -> Path:
        source = self.directory / 'input.csv'
        source.write_text(contents, encoding='utf-8')
        return source

    def read_csv(self, filename: str) -> list[dict[str, str]]:
        with (self.output / filename).open(encoding='utf-8', newline='') as file:
            return list(csv.DictReader(file))

    def read_summary(self) -> dict[str, int | str]:
        return json.loads((self.output / 'summary.json').read_text(encoding='utf-8'))

    def test_sample_produces_expected_outputs(self) -> None:
        result = self.run_cli(SAMPLE)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.read_summary(), {
            'rows_read': 16, 'valid_rows': 5, 'rejected_rows': 10,
            'duplicate_rows': 1, 'total_revenue': '39.95',
        })

        clean = self.read_csv('clean.csv')
        self.assertEqual([row['source_row'] for row in clean], ['2', '3', '14', '16', '17'])
        self.assertEqual([row['total'] for row in clean], ['25.00', '12.30', '2.25', '0.10', '0.30'])
        self.assertEqual(clean[0]['product'], 'Kopi Bubuk')
        self.assertEqual(clean[2]['product'], 'Roti, gandum')

        rejected = self.read_csv('rejected.csv')
        expected = [
            ('4', 'duplicate', 'duplicate_transaction', '2'),
            ('5', 'rejected', 'transaction_id_conflict', '2'),
            ('6', 'rejected', 'missing_product', ''),
            ('7', 'rejected', 'invalid_quantity', ''),
            ('8', 'rejected', 'non_positive_quantity', ''),
            ('9', 'rejected', 'invalid_price', ''),
            ('10', 'rejected', 'non_positive_price', ''),
            ('11', 'rejected', 'missing_transaction_id', ''),
            ('12', 'rejected', 'missing_price', ''),
            ('13', 'rejected', 'invalid_price', ''),
            ('15', 'rejected', 'missing_quantity', ''),
        ]
        self.assertEqual([
            (row['source_row'], row['status'], row['reason'], row['reference_row'])
            for row in rejected
        ], expected)
        self.assertCountEqual(
            [int(row['source_row']) for row in clean + rejected], range(2, 18),
        )

    def test_duplicate_can_reference_an_earlier_conflict(self) -> None:
        source = self.source_file(HEADER + 'A,Kopi,1,2.00\nA,Teh,1,3.00\nA,Teh,01,3.0\n')
        result = self.run_cli(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        rejected = self.read_csv('rejected.csv')
        self.assertEqual([row['status'] for row in rejected], ['rejected', 'duplicate'])
        self.assertEqual([row['reference_row'] for row in rejected], ['2', '3'])
        self.assertEqual(self.read_summary()['total_revenue'], '2.00')

    def test_preserves_raw_values_for_short_and_long_records(self) -> None:
        source = self.source_file(HEADER + 'A,Kopi,1\nB,Teh,1,3,extra\n\n')
        result = self.run_cli(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        rejected = self.read_csv('rejected.csv')
        self.assertEqual([row['reason'] for row in rejected], [
            'missing_price', 'invalid_column_count', 'missing_transaction_id',
        ])
        self.assertEqual([json.loads(row['raw_fields']) for row in rejected], [
            ['A', 'Kopi', '1'], ['B', 'Teh', '1', '3', 'extra'], [],
        ])

    def test_reads_reordered_columns_and_multiline_fields(self) -> None:
        source = self.source_file('\ufeffprice,product,quantity,transaction_id\n'
                                  '1.25,"Kopi\nBubuk",2,A\n1.00,Teh,1,B\n')
        result = self.run_cli(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        clean = self.read_csv('clean.csv')
        self.assertEqual([row['source_row'] for row in clean], ['2', '3'])
        self.assertEqual(clean[0]['product'], 'Kopi Bubuk')
        self.assertEqual(self.read_summary()['total_revenue'], '3.50')

    def test_calculates_revenue_beyond_default_decimal_precision(self) -> None:
        source = self.source_file(HEADER + 'A,Kopi,3,123456789012345678901234567890.01\n'
                                  'B,Teh,1,0.0001\n')
        result = self.run_cli(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.read_csv('clean.csv')[0]['total'], '370370367037037036703703703670.03')
        self.assertEqual(self.read_summary()['total_revenue'], '370370367037037036703703703670.0301')

    def test_reports_zero_rows_for_header_only_input(self) -> None:
        result = self.run_cli(self.source_file(HEADER))
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.read_summary(), {
            'rows_read': 0, 'valid_rows': 0, 'rejected_rows': 0,
            'duplicate_rows': 0, 'total_revenue': '0.00',
        })

    def test_rejects_missing_or_duplicate_headers(self) -> None:
        for header in ('transaction_id,product,quantity\n', 'transaction_id,product,price,price\n'):
            with self.subTest(header=header):
                result = self.run_cli(self.source_file(header))
                self.assertEqual(result.returncode, 1)
                self.assertIn('CSV header', result.stderr)
                self.assertFalse(self.output.exists())

    def test_reports_invalid_csv_syntax_before_writing_outputs(self) -> None:
        source = self.source_file(HEADER + 'A,Kopi,1,2\nB,"unclosed,1,2\n')
        result = self.run_cli(source)
        self.assertEqual(result.returncode, 1)
        self.assertIn('CSV record 3', result.stderr)
        self.assertFalse(self.output.exists())

    def test_refuses_to_overwrite_input_with_an_output(self) -> None:
        self.output.mkdir()
        source = self.output / 'clean.csv'
        contents = HEADER + 'A,Kopi,1,2\n'
        source.write_text(contents, encoding='utf-8')
        result = self.run_cli(source)
        self.assertEqual(result.returncode, 1)
        self.assertIn('overwrite the input', result.stderr)
        self.assertEqual(source.read_text(encoding='utf-8'), contents)

    def test_repeated_run_produces_identical_files(self) -> None:
        first = self.run_cli(SAMPLE)
        self.assertEqual(first.returncode, 0, first.stderr)
        second_output = self.directory / 'second'
        second = self.run_cli(SAMPLE, second_output)
        self.assertEqual(second.returncode, 0, second.stderr)
        for filename in ('clean.csv', 'rejected.csv', 'summary.json'):
            with self.subTest(filename=filename):
                self.assertEqual(
                    (self.output / filename).read_bytes(), (second_output / filename).read_bytes(),
                )
