"""
Các Extractor cụ thể: CSV, PostgreSQL, REST API, S3.
"""

import csv
import json
import os
from pathlib import Path
from typing import Any, Dict, Iterator, List, Optional

import requests

from etl.base import BaseExtractor, ETLContext


# ─────────────────────────────────────────────
# CSV Extractor
# ─────────────────────────────────────────────
class CSVExtractor(BaseExtractor):
    """
    Đọc dữ liệu từ file CSV.

    Config:
        file_path (str): Đường dẫn tới file CSV.
        delimiter (str): Ký tự phân tách cột. Mặc định ','.
        encoding (str): Encoding. Mặc định 'utf-8'.
        skip_header (bool): Bỏ qua dòng header. Mặc định True.
    """

    def validate_config(self) -> bool:
        return "file_path" in self.config

    def extract(self, context: ETLContext) -> List[Dict[str, Any]]:
        file_path = self.config["file_path"]
        delimiter = self.config.get("delimiter", ",")
        encoding = self.config.get("encoding", "utf-8")

        self.logger.info(f"Reading CSV: {file_path}")
        records = []
        with open(file_path, newline="", encoding=encoding) as f:
            reader = csv.DictReader(f, delimiter=delimiter)
            for row in reader:
                records.append(dict(row))
        self.logger.info(f"CSV loaded: {len(records)} rows")
        return records


# ─────────────────────────────────────────────
# JSON File Extractor
# ─────────────────────────────────────────────
class JSONExtractor(BaseExtractor):
    """
    Đọc dữ liệu từ file JSON hoặc JSONL.

    Config:
        file_path (str): Đường dẫn tới file.
        jsonl (bool): True nếu là JSON Lines format. Mặc định False.
    """

    def validate_config(self) -> bool:
        return "file_path" in self.config

    def extract(self, context: ETLContext) -> List[Dict[str, Any]]:
        file_path = self.config["file_path"]
        is_jsonl = self.config.get("jsonl", False)

        self.logger.info(f"Reading JSON{'L' if is_jsonl else ''}: {file_path}")
        records = []
        with open(file_path, encoding="utf-8") as f:
            if is_jsonl:
                for line in f:
                    line = line.strip()
                    if line:
                        records.append(json.loads(line))
            else:
                data = json.load(f)
                records = data if isinstance(data, list) else [data]
        self.logger.info(f"JSON loaded: {len(records)} records")
        return records


# ─────────────────────────────────────────────
# REST API Extractor
# ─────────────────────────────────────────────
class RESTAPIExtractor(BaseExtractor):
    """
    Lấy dữ liệu từ REST API với hỗ trợ phân trang.

    Config:
        base_url (str): URL gốc.
        endpoint (str): Đường dẫn endpoint.
        method (str): HTTP method. Mặc định 'GET'.
        headers (dict): HTTP headers.
        params (dict): Query parameters.
        auth (tuple): (username, password) cho Basic Auth.
        bearer_token (str): Bearer token.
        pagination (dict): Cấu hình phân trang.
            type: 'page' | 'cursor' | 'offset'
            page_param: tên query param trang (default 'page')
            size_param: tên query param số bản ghi (default 'page_size')
            page_size: số bản ghi mỗi trang (default 100)
            data_key: key chứa list trong response (default 'data')
            next_key: key chứa con trỏ trang tiếp (cho cursor)
        timeout (int): Timeout giây. Mặc định 30.
        max_pages (int): Giới hạn trang tối đa. Mặc định 100.
    """

    def validate_config(self) -> bool:
        return "base_url" in self.config and "endpoint" in self.config

    def _build_session(self) -> requests.Session:
        session = requests.Session()
        if headers := self.config.get("headers"):
            session.headers.update(headers)
        if token := self.config.get("bearer_token"):
            session.headers["Authorization"] = f"Bearer {token}"
        if auth := self.config.get("auth"):
            session.auth = tuple(auth)
        return session

    def extract(self, context: ETLContext) -> List[Dict[str, Any]]:
        url = self.config["base_url"].rstrip("/") + "/" + self.config["endpoint"].lstrip("/")
        method = self.config.get("method", "GET").upper()
        params = dict(self.config.get("params", {}))
        timeout = self.config.get("timeout", 30)
        pagination = self.config.get("pagination")
        max_pages = self.config.get("max_pages", 100)

        session = self._build_session()
        all_records = []

        if not pagination:
            resp = session.request(method, url, params=params, timeout=timeout)
            resp.raise_for_status()
            data = resp.json()
            return data if isinstance(data, list) else [data]

        # Phân trang
        pag_type = pagination.get("type", "page")
        data_key = pagination.get("data_key", "data")
        page = 1
        cursor = None

        for page_num in range(1, max_pages + 1):
            if pag_type == "page":
                params[pagination.get("page_param", "page")] = page_num
                params[pagination.get("size_param", "page_size")] = pagination.get("page_size", 100)
            elif pag_type == "offset":
                params[pagination.get("offset_param", "offset")] = (page_num - 1) * pagination.get("page_size", 100)
                params[pagination.get("size_param", "limit")] = pagination.get("page_size", 100)
            elif pag_type == "cursor":
                if cursor:
                    params[pagination.get("cursor_param", "cursor")] = cursor

            resp = session.request(method, url, params=params, timeout=timeout)
            resp.raise_for_status()
            body = resp.json()

            page_data = body.get(data_key, body) if isinstance(body, dict) else body
            if not page_data:
                break

            all_records.extend(page_data if isinstance(page_data, list) else [page_data])
            self.logger.debug(f"Page {page_num}: +{len(page_data)} records (total: {len(all_records)})")

            # Kiểm tra trang tiếp theo
            if pag_type == "cursor":
                cursor = body.get(pagination.get("next_key", "next_cursor"))
                if not cursor:
                    break
            elif len(page_data) < pagination.get("page_size", 100):
                break

        self.logger.info(f"API extraction complete: {len(all_records)} total records")
        return all_records


# ─────────────────────────────────────────────
# PostgreSQL Extractor
# ─────────────────────────────────────────────
class PostgreSQLExtractor(BaseExtractor):
    """
    Truy vấn dữ liệu từ PostgreSQL.

    Config:
        connection_string (str): PostgreSQL connection string.
            Ví dụ: postgresql://user:pass@host:5432/dbname
        query (str): Câu SQL cần chạy.
        query_params (list/tuple): Parameters cho query.
        batch_size (int): Số hàng fetch mỗi lần. Mặc định 1000.
    """

    def validate_config(self) -> bool:
        return "connection_string" in self.config and "query" in self.config

    def extract(self, context: ETLContext) -> List[Dict[str, Any]]:
        try:
            import psycopg2
            import psycopg2.extras
        except ImportError:
            raise ImportError("psycopg2 chưa được cài. Chạy: pip install psycopg2-binary")

        conn_str = self.config["connection_string"]
        query = self.config["query"]
        query_params = self.config.get("query_params", None)
        batch_size = self.config.get("batch_size", 1000)

        self.logger.info(f"Connecting to PostgreSQL...")
        records = []
        with psycopg2.connect(conn_str) as conn:
            with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
                cur.execute(query, query_params)
                while True:
                    batch = cur.fetchmany(batch_size)
                    if not batch:
                        break
                    records.extend([dict(row) for row in batch])
                    self.logger.debug(f"Fetched {len(records)} rows so far...")

        self.logger.info(f"PostgreSQL extraction complete: {len(records)} rows")
        return records


# ─────────────────────────────────────────────
# S3 Extractor
# ─────────────────────────────────────────────
class S3Extractor(BaseExtractor):
    """
    Đọc file từ AWS S3.

    Config:
        bucket (str): Tên S3 bucket.
        key (str): S3 object key (đường dẫn file).
        file_format (str): 'csv' | 'json' | 'jsonl'. Mặc định 'csv'.
        aws_access_key_id (str): Nếu không dùng IAM role.
        aws_secret_access_key (str): Nếu không dùng IAM role.
        region_name (str): AWS region.
    """

    def validate_config(self) -> bool:
        return "bucket" in self.config and "key" in self.config

    def extract(self, context: ETLContext) -> List[Dict[str, Any]]:
        try:
            import boto3
        except ImportError:
            raise ImportError("boto3 chưa được cài. Chạy: pip install boto3")

        import io

        session_kwargs = {}
        if self.config.get("aws_access_key_id"):
            session_kwargs["aws_access_key_id"] = self.config["aws_access_key_id"]
            session_kwargs["aws_secret_access_key"] = self.config["aws_secret_access_key"]
        if self.config.get("region_name"):
            session_kwargs["region_name"] = self.config["region_name"]

        s3 = boto3.client("s3", **session_kwargs)
        bucket = self.config["bucket"]
        key = self.config["key"]
        file_format = self.config.get("file_format", "csv")

        self.logger.info(f"Downloading s3://{bucket}/{key}")
        response = s3.get_object(Bucket=bucket, Key=key)
        content = response["Body"].read().decode("utf-8")

        if file_format == "csv":
            reader = csv.DictReader(io.StringIO(content))
            return [dict(row) for row in reader]
        elif file_format == "jsonl":
            return [json.loads(line) for line in content.splitlines() if line.strip()]
        elif file_format == "json":
            data = json.loads(content)
            return data if isinstance(data, list) else [data]
        else:
            raise ValueError(f"Unsupported file_format: {file_format}")
