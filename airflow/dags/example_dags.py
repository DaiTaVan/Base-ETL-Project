"""
Ví dụ DAGs sử dụng ETL framework.
File này đặt trong thư mục dags/ của Airflow.
"""

from datetime import datetime

# ─────────────────────────────────────────────
# DAG 1: CSV → Transform → CSV (đơn giản)
# ─────────────────────────────────────────────

def create_csv_pipeline():
    """Pipeline đọc CSV, làm sạch, ghi ra CSV mới."""
    import sys
    sys.path.insert(0, "/opt/etl")  # Điều chỉnh theo môi trường của bạn

    from etl.extractors.extractors import CSVExtractor
    from etl.transformers.transformers import (
        CleanTransformer, TypeCastTransformer,
        FilterTransformer, MetadataTransformer
    )
    from etl.loaders.loaders import CSVLoader
    from etl.base import ETLPipeline

    return ETLPipeline(
        name="csv_to_csv_pipeline",
        extractor=CSVExtractor(config={
            "file_path": "/data/raw/users.csv",
            "delimiter": ",",
        }),
        transformers=[
            CleanTransformer(config={
                "strip_strings": True,
                "lowercase_keys": True,
                "remove_empty_rows": True,
                "fill_null": {"country": "unknown"},
                "drop_fields": ["internal_notes"],
            }),
            TypeCastTransformer(config={
                "casts": {
                    "age": "int",
                    "salary": "float",
                    "created_at": "datetime:%Y-%m-%d",
                    "is_active": "bool",
                },
                "on_error": "null",
            }),
            FilterTransformer(config={
                "conditions": [
                    {"field": "age", "op": "gte", "value": 18},
                    {"field": "email", "op": "not_null"},
                ]
            }),
            MetadataTransformer(config={
                "add_ingested_at": True,
                "add_run_id": True,
                "extra_fields": {"source": "users_csv"},
            }),
        ],
        loader=CSVLoader(config={
            "output_path": "/data/processed/users_clean.csv",
            "mode": "write",
        }),
    )


try:
    from airflow.dag_factory import create_etl_dag  # type: ignore

    dag_csv_pipeline = create_etl_dag(
        dag_id="csv_etl_pipeline",
        pipeline_factory=create_csv_pipeline,
        schedule_interval="0 2 * * *",  # 02:00 AM mỗi ngày
        start_date=datetime(2024, 1, 1),
        description="ETL từ CSV thô → làm sạch → CSV sạch",
        tags=["etl", "csv", "daily"],
        catchup=False,
    )
except ImportError:
    pass  # Không có Airflow trong môi trường dev


# ─────────────────────────────────────────────
# DAG 2: REST API → PostgreSQL
# ─────────────────────────────────────────────

def create_api_to_postgres_pipeline():
    """Pipeline lấy data từ API, upsert vào PostgreSQL."""
    import sys
    sys.path.insert(0, "/opt/etl")

    from etl.extractors.extractors import RESTAPIExtractor
    from etl.transformers.transformers import (
        FieldMappingTransformer, CleanTransformer,
        TypeCastTransformer, MetadataTransformer
    )
    from etl.loaders.loaders import PostgreSQLLoader
    from etl.base import ETLPipeline

    return ETLPipeline(
        name="api_to_postgres_pipeline",
        extractor=RESTAPIExtractor(config={
            "base_url": "https://api.example.com",
            "endpoint": "/v1/orders",
            "bearer_token": "{{ var.value.api_bearer_token }}",  # Airflow Variable
            "pagination": {
                "type": "page",
                "page_param": "page",
                "size_param": "per_page",
                "page_size": 200,
                "data_key": "orders",
            },
            "max_pages": 50,
        }),
        transformers=[
            FieldMappingTransformer(config={
                "mapping": {
                    "order_id": "id",
                    "customer_id": "customer_id",
                    "order_amount": "amount",
                    "order_status": "status",
                    "ordered_at": "created_at",
                },
                "keep_unmapped": False,
            }),
            CleanTransformer(config={
                "strip_strings": True,
                "fill_null": {"status": "pending"},
            }),
            TypeCastTransformer(config={
                "casts": {
                    "amount": "float",
                    "created_at": "datetime:%Y-%m-%dT%H:%M:%SZ",
                }
            }),
            MetadataTransformer(config={
                "add_ingested_at": True,
                "extra_fields": {"source_system": "orders_api"},
            }),
        ],
        loader=PostgreSQLLoader(config={
            "connection_string": "{{ var.value.postgres_conn_string }}",
            "table": "orders",
            "schema": "staging",
            "mode": "upsert",
            "conflict_columns": ["id"],
            "batch_size": 500,
        }),
    )


try:
    from airflow.dag_factory import create_etl_dag  # type: ignore

    dag_api_pipeline = create_etl_dag(
        dag_id="api_to_postgres_pipeline",
        pipeline_factory=create_api_to_postgres_pipeline,
        schedule_interval="0 */4 * * *",  # Mỗi 4 tiếng
        start_date=datetime(2024, 1, 1),
        description="Lấy orders từ REST API → upsert vào PostgreSQL",
        tags=["etl", "api", "postgres"],
        catchup=False,
        default_args={"retries": 3},
    )
except ImportError:
    pass


# ─────────────────────────────────────────────
# DAG 3: Multi-step tasks (mỗi bước là 1 task Airflow)
# ─────────────────────────────────────────────

try:
    from airflow.dag_factory import create_etl_dag_with_steps  # type: ignore
    from etl.extractors.extractors import CSVExtractor
    from etl.transformers.transformers import CleanTransformer, FilterTransformer
    from etl.loaders.loaders import ConsoleLoader

    dag_multistep = create_etl_dag_with_steps(
        dag_id="multistep_etl_pipeline",
        extractor_factory=lambda: CSVExtractor({"file_path": "/data/raw/sample.csv"}),
        transformer_factories=[
            lambda: CleanTransformer({"strip_strings": True}),
            lambda: FilterTransformer({"conditions": [{"field": "status", "op": "eq", "value": "active"}]}),
        ],
        loader_factory=lambda: ConsoleLoader({"max_rows": 5}),
        schedule_interval="@weekly",
        start_date=datetime(2024, 1, 1),
        tags=["etl", "demo"],
    )
except ImportError:
    pass
