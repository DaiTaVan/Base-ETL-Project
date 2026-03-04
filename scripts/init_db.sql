-- scripts/init_db.sql
-- Khởi tạo schema và bảng mẫu cho ETL target database

CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;

-- Bảng staging nhận data thô từ ETL
CREATE TABLE IF NOT EXISTS staging.users (
    id              SERIAL PRIMARY KEY,
    name            VARCHAR(255),
    email           VARCHAR(255) UNIQUE,
    age             INTEGER,
    salary          NUMERIC(12, 2),
    country         VARCHAR(100),
    status          VARCHAR(50),
    is_active       BOOLEAN,
    created_at      TIMESTAMP,
    _ingested_at    TIMESTAMP DEFAULT NOW(),
    _run_id         VARCHAR(100),
    _pipeline       VARCHAR(100),
    source_system   VARCHAR(100)
);

CREATE TABLE IF NOT EXISTS staging.orders (
    id              VARCHAR(100) PRIMARY KEY,
    customer_id     VARCHAR(100),
    amount          NUMERIC(12, 2),
    status          VARCHAR(50),
    created_at      TIMESTAMP,
    _ingested_at    TIMESTAMP DEFAULT NOW(),
    _run_id         VARCHAR(100),
    _pipeline       VARCHAR(100),
    source_system   VARCHAR(100)
);

-- Bảng warehouse (dữ liệu đã xử lý)
CREATE TABLE IF NOT EXISTS warehouse.users (
    id              INTEGER PRIMARY KEY,
    name            VARCHAR(255) NOT NULL,
    email           VARCHAR(255) UNIQUE NOT NULL,
    age             INTEGER,
    country         VARCHAR(100),
    status          VARCHAR(50),
    loaded_at       TIMESTAMP DEFAULT NOW()
);

-- ETL run log
CREATE TABLE IF NOT EXISTS staging.etl_run_log (
    id              SERIAL PRIMARY KEY,
    run_id          VARCHAR(100) NOT NULL,
    pipeline_name   VARCHAR(100) NOT NULL,
    step            VARCHAR(100),
    status          VARCHAR(20),  -- 'success' | 'failed'
    records_in      INTEGER,
    records_out     INTEGER,
    duration_sec    NUMERIC(10, 3),
    error_message   TEXT,
    executed_at     TIMESTAMP DEFAULT NOW()
);

-- Index thường dùng
CREATE INDEX IF NOT EXISTS idx_users_email ON staging.users(email);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON staging.orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_etl_log_run ON staging.etl_run_log(run_id);
