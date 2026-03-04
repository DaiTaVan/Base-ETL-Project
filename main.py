#!/usr/bin/env python3
"""
CLI entry point để chạy ETL pipeline trực tiếp (không cần Airflow).

Usage:
    python main.py --pipeline csv_to_csv
    python main.py --pipeline api_to_postgres --run-id my_custom_run
    python main.py --config config/pipelines/users_pipeline.yaml
"""

import argparse
import sys
import os
from datetime import datetime

# Thêm project root vào path
sys.path.insert(0, os.path.dirname(__file__))

from etl.utils.logging_setup import setup_logging


def run_csv_demo():
    """Demo pipeline: sinh dữ liệu mẫu → CSV → transform → CSV."""
    import csv
    import tempfile

    from etl.base import ETLContext, ETLPipeline
    from etl.extractors.extractors import CSVExtractor
    from etl.transformers.transformers import (
        CleanTransformer, FilterTransformer,
        MetadataTransformer, TypeCastTransformer,
    )
    from etl.loaders.loaders import CSVLoader, ConsoleLoader

    # Tạo file CSV mẫu
    sample_data = [
        ["name", "age", "email", "salary", "status"],
        ["  Alice Smith  ", "28", "alice@example.com", "75000.50", "active"],
        ["Bob Jones", "17", "bob@example.com", "25000", "active"],
        ["Charlie Brown", "35", "charlie@example.com", "95000", "inactive"],
        ["Diana Prince", "42", "diana@example.com", "120000.75", "active"],
        ["Eve Wilson", "", "", "50000", "active"],
    ]

    with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False, newline="") as f:
        writer = csv.writer(f)
        writer.writerows(sample_data)
        input_path = f.name

    output_path = "/tmp/etl_demo_output.csv"

    pipeline = ETLPipeline(
        name="demo_csv_pipeline",
        extractor=CSVExtractor({"file_path": input_path}),
        transformers=[
            CleanTransformer({
                "strip_strings": True,
                "remove_empty_rows": False,
                "fill_null": {"status": "unknown"},
            }),
            TypeCastTransformer({
                "casts": {"age": "int", "salary": "float"},
                "on_error": "null",
            }),
            FilterTransformer({
                "conditions": [
                    {"field": "age", "op": "not_null"},
                    {"field": "age", "op": "gte", "value": 18},
                    {"field": "email", "op": "not_null"},
                ]
            }),
            MetadataTransformer({"extra_fields": {"demo": True}}),
        ],
        loader=ConsoleLoader({"max_rows": 10}),
    )

    ctx = ETLContext(
        run_id=f"demo_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}",
        pipeline_name="demo_csv_pipeline",
    )

    results = pipeline.run(context=ctx)

    print("\n📊 Pipeline Summary:")
    for step, result in results.items():
        status = "✅" if result.success else "❌"
        print(f"  {status} {step}: {result.records_processed} records in {result.duration_seconds:.3f}s")

    os.unlink(input_path)
    return all(r.success for r in results.values())


def main():
    parser = argparse.ArgumentParser(
        description="ETL Pipeline Runner",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Examples:
  python main.py --demo                          # Chạy demo nhanh
  python main.py --pipeline csv_to_csv           # Chạy pipeline có sẵn
  python main.py --config config/p.yaml          # Chạy từ YAML config
        """,
    )
    parser.add_argument("--demo", action="store_true", help="Chạy demo pipeline")
    parser.add_argument("--pipeline", help="Tên pipeline để chạy")
    parser.add_argument("--config", help="Đường dẫn YAML config file")
    parser.add_argument("--run-id", help="Custom run ID")
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    parser.add_argument("--log-file", help="Đường dẫn file log")

    args = parser.parse_args()

    setup_logging(level=args.log_level, log_file=args.log_file)

    if args.demo or (not args.pipeline and not args.config):
        print("🚀 Chạy ETL Demo Pipeline...\n")
        success = run_csv_demo()
        sys.exit(0 if success else 1)

    print(f"Pipeline: {args.pipeline}")
    print("Tính năng chạy pipeline từ tên hoặc YAML config")
    print("có thể mở rộng theo nhu cầu của dự án.")


if __name__ == "__main__":
    main()
