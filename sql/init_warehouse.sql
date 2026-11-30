-- PostgreSQL star schema for the engine sensor data product (idempotent)
CREATE SCHEMA IF NOT EXISTS dwh;

CREATE TABLE IF NOT EXISTS dwh.dim_engine (
    engine_key       INT PRIMARY KEY,
    unit_id          INT NOT NULL UNIQUE,
    total_cycles     INT NOT NULL,
    first_batch_date DATE,
    last_batch_date  DATE
);

CREATE TABLE IF NOT EXISTS dwh.dim_sensor (
    sensor_key  INT PRIMARY KEY,
    sensor_id   INT NOT NULL UNIQUE,
    sensor_name TEXT NOT NULL,
    symbol      TEXT,
    description TEXT,
    unit        TEXT
);

CREATE TABLE IF NOT EXISTS dwh.dim_date (
    date_key    INT PRIMARY KEY,
    full_date   DATE NOT NULL,
    year        INT, month INT, day INT, day_of_week INT,
    is_weekend  BOOLEAN
);

CREATE TABLE IF NOT EXISTS dwh.fact_engine_cycle (
    reading_id BIGINT PRIMARY KEY,
    engine_key INT NOT NULL REFERENCES dwh.dim_engine(engine_key),
    date_key   INT NOT NULL REFERENCES dwh.dim_date(date_key),
    cycle      INT NOT NULL,
    op_setting_1 DOUBLE PRECISION,
    op_setting_2 DOUBLE PRECISION,
    op_setting_3 DOUBLE PRECISION,
    sensor_1 DOUBLE PRECISION,
    sensor_2 DOUBLE PRECISION,
    sensor_3 DOUBLE PRECISION,
    sensor_4 DOUBLE PRECISION,
    sensor_5 DOUBLE PRECISION,
    sensor_6 DOUBLE PRECISION,
    sensor_7 DOUBLE PRECISION,
    sensor_8 DOUBLE PRECISION,
    sensor_9 DOUBLE PRECISION,
    sensor_10 DOUBLE PRECISION,
    sensor_11 DOUBLE PRECISION,
    sensor_12 DOUBLE PRECISION,
    sensor_13 DOUBLE PRECISION,
    sensor_14 DOUBLE PRECISION,
    sensor_15 DOUBLE PRECISION,
    sensor_16 DOUBLE PRECISION,
    sensor_17 DOUBLE PRECISION,
    sensor_18 DOUBLE PRECISION,
    sensor_19 DOUBLE PRECISION,
    sensor_20 DOUBLE PRECISION,
    sensor_21 DOUBLE PRECISION,
    rul        INT,
    cycle_pct  DOUBLE PRECISION,
    life_stage TEXT,
    batch_id   TEXT
);
CREATE INDEX IF NOT EXISTS ix_fact_engine_cycle ON dwh.fact_engine_cycle (engine_key, cycle);
CREATE INDEX IF NOT EXISTS ix_fact_date ON dwh.fact_engine_cycle (date_key);

CREATE TABLE IF NOT EXISTS dwh.agg_engine_summary (
    engine_key INT PRIMARY KEY REFERENCES dwh.dim_engine(engine_key),
    total_cycles INT,
    avg_op_setting_1 DOUBLE PRECISION,
    avg_op_setting_2 DOUBLE PRECISION,
    avg_op_setting_3 DOUBLE PRECISION,
    avg_sensor_2 DOUBLE PRECISION,
    avg_sensor_3 DOUBLE PRECISION,
    avg_sensor_4 DOUBLE PRECISION,
    avg_sensor_7 DOUBLE PRECISION,
    avg_sensor_8 DOUBLE PRECISION,
    avg_sensor_9 DOUBLE PRECISION,
    avg_sensor_11 DOUBLE PRECISION,
    avg_sensor_12 DOUBLE PRECISION,
    avg_sensor_13 DOUBLE PRECISION,
    avg_sensor_14 DOUBLE PRECISION,
    avg_sensor_15 DOUBLE PRECISION,
    avg_sensor_17 DOUBLE PRECISION,
    avg_sensor_20 DOUBLE PRECISION,
    avg_sensor_21 DOUBLE PRECISION,
    last_batch_date DATE
);

CREATE TABLE IF NOT EXISTS dwh.dq_check_result (
    id BIGSERIAL PRIMARY KEY,
    batch_id TEXT, generated_at TIMESTAMPTZ, check_name TEXT, layer TEXT, dimension TEXT,
    severity TEXT, passed BOOLEAN, observed TEXT, threshold TEXT
);

CREATE TABLE IF NOT EXISTS dwh.pipeline_run_log (
    id BIGSERIAL PRIMARY KEY,
    batch_id TEXT, loaded_at TIMESTAMPTZ DEFAULT now(), table_name TEXT, row_count BIGINT
);

CREATE OR REPLACE VIEW dwh.vw_engine_health AS
SELECT e.unit_id, f.cycle, d.full_date AS batch_date, f.rul, f.life_stage, f.cycle_pct,
       f.sensor_2, f.sensor_3, f.sensor_4, f.sensor_7, f.sensor_11, f.sensor_12, f.sensor_15, f.sensor_20, f.sensor_21
FROM dwh.fact_engine_cycle f
JOIN dwh.dim_engine e USING (engine_key)
JOIN dwh.dim_date d USING (date_key);

CREATE OR REPLACE VIEW dwh.vw_latest_engine_status AS
SELECT DISTINCT ON (e.unit_id) e.unit_id, f.cycle AS last_cycle, f.rul, f.life_stage, f.sensor_3, f.sensor_4, f.sensor_11
FROM dwh.fact_engine_cycle f JOIN dwh.dim_engine e USING (engine_key)
ORDER BY e.unit_id, f.cycle DESC;
