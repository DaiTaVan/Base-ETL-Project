# 🔄 ETL Base Project

Dự án ETL base được thiết kế theo kiến trúc **module hóa**, hỗ trợ chạy độc lập hoặc tích hợp với **Apache Airflow**.

---

## 📁 Cấu trúc dự án

```
etl_project/
│
├── etl/                          # Core ETL framework
│   ├── base.py                   # Base classes: BaseExtractor, BaseTransformer, BaseLoader, ETLPipeline
│   ├── extractors/
│   │   └── extractors.py         # CSVExtractor, JSONExtractor, RESTAPIExtractor, PostgreSQLExtractor, S3Extractor
│   ├── transformers/
│   │   └── transformers.py       # CleanTransformer, FieldMappingTransformer, TypeCastTransformer, FilterTransformer, ...
│   ├── loaders/
│   │   └── loaders.py            # CSVLoader, JSONLoader, PostgreSQLLoader, S3Loader, ConsoleLoader
│   └── utils/
│       └── logging_setup.py      # Logging configuration
│
├── airflow/                      # Airflow integration
│   ├── dag_factory.py            # DAG factory functions
│   └── dags/
│       └── example_dags.py       # Ví dụ các DAG
│
├── config/
│   ├── config_loader.py          # Load YAML config + env vars
│   └── pipelines/
│       └── users_pipeline.yaml   # Ví dụ config pipeline
│
├── tests/
│   └── test_etl.py               # Unit tests
│
├── docker/
│   └── docker-compose.yml        # Airflow + PostgreSQL stack
│
├── scripts/
│   └── init_db.sql               # Khởi tạo database schema
│
├── data/
│   ├── raw/                      # Dữ liệu đầu vào thô
│   ├── processed/                # Dữ liệu đã xử lý
│   └── archive/                  # Lưu trữ
│
├── main.py                       # CLI entry point
└── requirements.txt
```

---

## 🚀 Khởi động nhanh

### 1. Cài đặt

```bash
python -m venv venv
source venv/bin/activate          # Windows: venv\Scripts\activate
pip install -r requirements.txt
```

### 2. Chạy demo ngay

```bash
python main.py --demo
```

### 3. Viết pipeline của bạn

```python
from etl.base import ETLPipeline, ETLContext
from etl.extractors.extractors import CSVExtractor
from etl.transformers.transformers import CleanTransformer, FilterTransformer, TypeCastTransformer
from etl.loaders.loaders import PostgreSQLLoader

pipeline = ETLPipeline(
    name="my_pipeline",
    extractor=CSVExtractor({"file_path": "data/raw/users.csv"}),
    transformers=[
        CleanTransformer({"strip_strings": True, "remove_empty_rows": True}),
        TypeCastTransformer({"casts": {"age": "int", "salary": "float"}}),
        FilterTransformer({"conditions": [{"field": "age", "op": "gte", "value": 18}]}),
    ],
    loader=PostgreSQLLoader({
        "connection_string": "postgresql://user:pass@localhost:5432/mydb",
        "table": "users",
        "schema": "staging",
        "mode": "upsert",
        "conflict_columns": ["email"],
    }),
)

results = pipeline.run()
```

---

## 🧩 Các thành phần chính

### Extractors

| Class | Mô tả |
|---|---|
| `CSVExtractor` | Đọc file CSV |
| `JSONExtractor` | Đọc file JSON / JSON Lines |
| `RESTAPIExtractor` | Gọi REST API với phân trang |
| `PostgreSQLExtractor` | Truy vấn PostgreSQL |
| `S3Extractor` | Đọc file từ AWS S3 |

### Transformers (có thể xếp chuỗi)

| Class | Mô tả |
|---|---|
| `CleanTransformer` | Trim string, drop empty rows, fill null |
| `FieldMappingTransformer` | Đổi tên field |
| `TypeCastTransformer` | Chuyển đổi kiểu dữ liệu |
| `FilterTransformer` | Lọc records theo điều kiện |
| `MetadataTransformer` | Thêm `_ingested_at`, `_run_id`, ... |
| `FunctionTransformer` | Áp dụng hàm Python tuỳ chỉnh |

### Loaders

| Class | Mô tả |
|---|---|
| `CSVLoader` | Ghi ra CSV |
| `JSONLoader` | Ghi ra JSON / JSONL |
| `PostgreSQLLoader` | INSERT / UPSERT vào PostgreSQL |
| `S3Loader` | Upload lên AWS S3 |
| `ConsoleLoader` | In ra console (debug) |

---

## ✈️ Tích hợp Airflow

### Cách 1: Một task duy nhất (đơn giản)

```python
# airflow/dags/my_dag.py
from airflow.dag_factory import create_etl_dag

dag = create_etl_dag(
    dag_id="my_etl_pipeline",
    pipeline_factory=create_my_pipeline,    # Callable trả về ETLPipeline
    schedule_interval="0 2 * * *",          # Mỗi ngày 2AM
    tags=["etl", "production"],
)
```

### Cách 2: Mỗi bước E/T/L là 1 Airflow Task riêng

```python
from airflow.dag_factory import create_etl_dag_with_steps

dag = create_etl_dag_with_steps(
    dag_id="my_pipeline_multistep",
    extractor_factory=lambda: CSVExtractor(...),
    transformer_factories=[
        lambda: CleanTransformer(...),
        lambda: FilterTransformer(...),
    ],
    loader_factory=lambda: PostgreSQLLoader(...),
    schedule_interval="@daily",
)
```

Airflow sẽ tạo graph:
```
extract → transform_0 → transform_1 → load
```

### Khởi chạy Airflow với Docker

```bash
cd docker/
docker-compose up -d

# Truy cập UI: http://localhost:8080
# Username: admin | Password: admin
```

---

## 🔧 Mở rộng framework

### Tạo Extractor mới

```python
from etl.base import BaseExtractor, ETLContext

class MyAPIExtractor(BaseExtractor):
    def extract(self, context: ETLContext):
        # Logic lấy dữ liệu của bạn
        return [{"id": 1, "name": "Alice"}]
```

### Tạo Transformer mới

```python
from etl.base import BaseTransformer, ETLContext

class MyTransformer(BaseTransformer):
    def transform(self, data, context: ETLContext):
        # Logic biến đổi của bạn
        return [row for row in data if row.get("valid")]
```

### Tạo Loader mới

```python
from etl.base import BaseLoader, ETLContext

class MyLoader(BaseLoader):
    def load(self, data, context: ETLContext) -> int:
        # Logic ghi dữ liệu của bạn
        for row in data:
            print(row)
        return len(data)
```

---

## 🧪 Chạy Tests

```bash
pytest tests/ -v
pytest tests/ -v --cov=etl --cov-report=html
```

---

## ⚙️ Environment Variables

| Variable | Mô tả |
|---|---|
| `ETL_ENV` | Môi trường: `development` / `production` |
| `POSTGRES_CONN` | PostgreSQL connection string |
| `AWS_ACCESS_KEY_ID` | AWS credentials (hoặc dùng IAM role) |
| `AWS_SECRET_ACCESS_KEY` | AWS credentials |
| `API_BEARER_TOKEN` | API authentication token |

Dùng file `.env`:

```bash
cp .env.example .env
# Chỉnh sửa .env theo môi trường của bạn
```

---

## 📊 Kiến trúc

```
┌────────────────────────────────────────────────────────┐
│                    ETL Pipeline                        │
│                                                        │
│  ┌─────────────┐   ┌──────────────────┐   ┌────────┐  │
│  │  Extractor  │──▶│  Transformer(s)  │──▶│ Loader │  │
│  │             │   │  (chained)       │   │        │  │
│  │ CSV / API / │   │ Clean / Cast /   │   │ DB /   │  │
│  │ DB / S3 ... │   │ Filter / Map ... │   │ S3 ... │  │
│  └─────────────┘   └──────────────────┘   └────────┘  │
│                                                        │
│                    ETLContext (run_id, params, ...)     │
└────────────────────────────────────────────────────────┘
                           │
              ┌────────────▼─────────────┐
              │    Apache Airflow        │
              │                          │
              │  DAG: extract → transform│
              │        → load            │
              │                          │
              │  Schedule / Retry /      │
              │  Monitoring / Alerting   │
              └──────────────────────────┘
```
