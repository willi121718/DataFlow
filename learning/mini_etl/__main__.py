import argparse
import sys
from pathlib import Path

from .pipeline import run_pipeline


def main() -> int:
    parser = argparse.ArgumentParser(description='Clean and summarize sales transactions.')
    parser.add_argument('input_csv', type=Path, help='Path to the input CSV')
    parser.add_argument('output_dir', type=Path, help='Directory for CSV and summary outputs')
    arguments = parser.parse_args()

    try:
        summary = run_pipeline(arguments.input_csv, arguments.output_dir)
    except (OSError, ValueError) as error:
        print(f'Mini ETL: {error}', file=sys.stderr)
        return 1

    print(f'Processed {summary.rows_read} records. Report: {arguments.output_dir / "summary.json"}')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
