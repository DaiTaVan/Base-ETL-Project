"""
Các Loader cụ thể: CSV, PostgreSQL (upsert), S3, REST API.
"""

import csv
import json
import os
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Optional

from etl.base import BaseLoader, ETLContext


# ─────────────────────────────────────────────
# CSV Loader
# ─────────────────────────────────────────────
class CSVLoader(BaseLoader):
    """
    Ghi dữ liệu ra file CSV.

    Config:
        output_path (str): Đường dẫn file output.
        mode (str): 'write' | 'append'. Mặc định 'write'.
        delimiter (str): Ký tự phân tách. Mặc định ','.
        encoding (str): Encoding. Mặc định 'utf-8'.
        add_timestamp_suffix (bool): Thêm timestamp vào tên file. Mặc định False.
    """

    def validate_config(self) -> bool:
        return "output_path" in self.config

    def load(self, data: List[Dict], context: ETLContext) -> int:
        output_path = self.config["output_path"]
        mode = self.config.get("mode", "write")
        delimiter = self.config.get("delimiter", ",")
        encoding = self.config.get("encoding", "utf-8")

        if self.config.get("add_timestamp_suffix"):
            stem = Path(output_path).stem
            suffix = Path(output_path).suffix
            ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
            output_path = str(Path(output_path).with_name(f"{stem}_{ts}{suffix}"))

        Path(output_path).parent.mkdir(parents=True, exist_ok=True)

        if not data:
            self.logger.warning("No data to write")
            return 0

        write_mode = "a" if mode == "append" else "w"
        fieldnames = list(data[0].keys())

        with open(output_path, write_mode, newline="", encoding=encoding) as f:
            writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter=delimiter)
            if write_mode == "w":
                writer.writeheader()
            writer.writerows(data)

        self.logger.info(f"CSV written: {output_path} ({len(data)} rows)")
        return len(data)


# ─────────────────────────────────────────────
# JSON Loader
# ─────────────────────────────────────────────
class JSONLoader(BaseLoader):
    """
    Ghi dữ liệu ra file JSON hoặc JSONL.

    Config:
        output_path (str): Đường dẫn file output.
        jsonl (bool): Ghi dạng JSON Lines. Mặc định False.
        indent (int): Indent cho JSON pretty print. Mặc định 2.
    """

    def load(self, data: List[Dict], context: ETLContext) -> int:
        output_path = self.config["output_path"]
        is_jsonl = self.config.get("jsonl", False)
        indent = self.config.get("indent", 2)

        Path(output_path).parent.mkdir(parents=True, exist_ok=True)

        def _default(obj):
            if hasattr(obj, "isoformat"):
                return obj.isoformat()
            return str(obj)

        with open(output_path, "w", encoding="utf-8") as f:
            if is_jsonl:
                for row in data:
                    f.write(json.dumps(row, default=_default) + "\n")
            else:
                json.dump(data, f, indent=indent, default=_default, ensure_ascii=False)

        self.logger.info(f"JSON written: {output_path} ({len(data)} records)")
        return len(data)


# ─────────────────────────────────────────────
# PostgreSQL Loader
# ─────────────────────────────────────────────
class PostgreSQLLoader(BaseLoader):
    """
    Ghi dữ liệu vào PostgreSQL với hỗ trợ INSERT / UPSERT.

    Config:
        connection_string (str): PostgreSQL connection string.
        table (str): Tên bảng đích.
        schema (str): Schema. Mặc định 'public'.
        mode (str): 'insert' | 'upsert' | 'truncate_insert'. Mặc định 'insert'.
        conflict_columns (list): Columns dùng để detect conflict khi UPSERT.
        update_columns (list): Columns cần update khi conflict (None = update all).
        batch_size (int): Số row mỗi batch INSERT. Mặc định 500.
        create_table_if_not_exists (bool): Mặc định False.
    """

    def validate_config(self) -> bool:
        return "connection_string" in self.config and "table" in self.config

    def pre_load(self, context: ETLContext):
        if self.config.get("mode") == "truncate_insert":
            try:
                import psycopg2
                table = self.config.get("schema", "public") + "." + self.config["table"]
                with psycopg2.connect(self.config["connection_string"]) as conn:
                    with conn.cursor() as cur:
                        self.logger.info(f"Truncating table {table}")
                        cur.execute(f"TRUNCATE TABLE {table}")
                    conn.commit()
            except Exception as e:
                self.logger.error(f"Truncate failed: {e}")
                raise

    def load(self, data: List[Dict], context: ETLContext) -> int:
        try:
            import psycopg2
            import psycopg2.extras
        except ImportError:
            raise ImportError("psycopg2 chưa được cài. Chạy: pip install psycopg2-binary")

        if not data:
            return 0

        table = f"{self.config.get('schema', 'public')}.{self.config['table']}"
        mode = self.config.get("mode", "insert")
        batch_size = self.config.get("batch_size", 500)
        columns = list(data[0].keys())

        # Build SQL
        cols_str = ", ".join(f'"{c}"' for c in columns)
        placeholders = ", ".join(["%s"] * len(columns))

        if mode == "upsert":
            conflict_cols = self.config.get("conflict_columns", [])
            update_cols = self.config.get("update_columns") or [c for c in columns if c not in conflict_cols]
            conflict_str = ", ".join(f'"{c}"' for c in conflict_cols)
            update_str = ", ".join(f'"{c}" = EXCLUDED."{c}"' for c in update_cols)
            sql = (
                f'INSERT INTO {table} ({cols_str}) VALUES ({placeholders}) '
                f'ON CONFLICT ({conflict_str}) DO UPDATE SET {update_str}'
            )
        else:
            sql = f'INSERT INTO {table} ({cols_str}) VALUES ({placeholders})'

        total = 0
        with psycopg2.connect(self.config["connection_string"]) as conn:
            with conn.cursor() as cur:
                for i in range(0, len(data), batch_size):
                    batch = data[i: i + batch_size]
                    rows = [tuple(row[c] for c in columns) for row in batch]
                    psycopg2.extras.execute_batch(cur, sql, rows)
                    total += len(batch)
                    self.logger.debug(f"Inserted batch {i // batch_size + 1}: {total} rows so far")
            conn.commit()

        self.logger.info(f"PostgreSQL load complete: {total} rows → {table}")
        return total


# ─────────────────────────────────────────────
# S3 Loader
# ─────────────────────────────────────────────
class S3Loader(BaseLoader):
    """
    Upload file lên S3.

    Config:
        bucket (str): S3 bucket name.
        key_prefix (str): Tiền tố đường dẫn S3.
        file_format (str): 'csv' | 'json' | 'jsonl'. Mặc định 'csv'.
        add_timestamp (bool): Thêm timestamp vào tên file. Mặc định True.
        aws_access_key_id / aws_secret_access_key / region_name (optional)
    """

    def load(self, data: List[Dict], context: ETLContext) -> int:
        try:
            import boto3
        except ImportError:
            raise ImportError("boto3 chưa được cài. Chạy: pip install boto3")

        import io

        if not data:
            return 0

        bucket = self.config["bucket"]
        prefix = self.config.get("key_prefix", "etl-output/")
        file_format = self.config.get("file_format", "csv")
        add_ts = self.config.get("add_timestamp", True)
        ts = datetime.utcnow().strftime("%Y%m%d_%H%M%S") if add_ts else ""
        filename = f"{context.pipeline_name}_{ts}.{file_format}"
        key = prefix.rstrip("/") + "/" + filename

        # Serialize
        if file_format == "csv":
            buffer = io.StringIO()
            writer = csv.DictWriter(buffer, fieldnames=list(data[0].keys()))
            writer.writeheader()
            writer.writerows(data)
            body = buffer.getvalue().encode("utf-8")
            content_type = "text/csv"
        elif file_format == "jsonl":
            body = "\n".join(json.dumps(row) for row in data).encode("utf-8")
            content_type = "application/x-ndjson"
        else:
            body = json.dumps(data, ensure_ascii=False).encode("utf-8")
            content_type = "application/json"

        session_kwargs = {k: self.config[k] for k in
                         ["aws_access_key_id", "aws_secret_access_key", "region_name"]
                         if k in self.config}
        s3 = boto3.client("s3", **session_kwargs)
        s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType=content_type)

        self.logger.info(f"S3 upload complete: s3://{bucket}/{key} ({len(data)} records)")
        return len(data)


# ─────────────────────────────────────────────
# Console / Debug Loader
# ─────────────────────────────────────────────
class ConsoleLoader(BaseLoader):
    """
    In dữ liệu ra console. Dùng để debug.

    Config:
        max_rows (int): Số rows tối đa in ra. Mặc định 10.
        pretty (bool): Pretty print JSON. Mặc định True.
    """

    def load(self, data: List[Dict], context: ETLContext) -> int:
        max_rows = self.config.get("max_rows", 10)
        pretty = self.config.get("pretty", True)
        indent = 2 if pretty else None

        print(f"\n{'='*60}")
        print(f"Pipeline: {context.pipeline_name} | Run ID: {context.run_id}")
        print(f"Total records: {len(data)}")
        print(f"{'='*60}")

        for i, row in enumerate(data[:max_rows]):
            print(f"[{i+1}] {json.dumps(row, indent=indent, default=str, ensure_ascii=False)}")

        if len(data) > max_rows:
            print(f"... (showing {max_rows} of {len(data)} records)")
        print(f"{'='*60}\n")
        return len(data)
