CREATE DATABASE IF NOT EXISTS dwh;

-- 1. Staging table for incoming orders (auto-deduplication via ReplacingMergeTree)
CREATE TABLE IF NOT EXISTS dwh.stg_orders
(
    order_id    UInt64,
    user_id     UInt64,
    amount      Decimal(10, 2),
    created_at  DateTime,
    updated_at  DateTime DEFAULT now()
)
ENGINE = ReplacingMergeTree(updated_at)
PRIMARY KEY (order_id)
ORDER BY (order_id);

-- 2. DWH Dimensional table for users (SCD Type 2 history tracking)
CREATE TABLE IF NOT EXISTS dwh.dim_users_scd2
(
    user_id     UInt64,
    name        String,
    city        String,
    valid_from  DateTime,
    valid_to    Nullable(DateTime),
    is_current  UInt8
)
ENGINE = ReplacingMergeTree()
PRIMARY KEY (user_id, valid_from)
ORDER BY (user_id, valid_from);