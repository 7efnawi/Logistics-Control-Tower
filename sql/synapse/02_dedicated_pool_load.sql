-- =============================================================================
-- Synapse Dedicated SQL Pool (lct_dw, DW100c): Idempotent Warehouse Load
-- Storage Account: adlslogisticsdepi19 (ADLS Gen2, France Central)
-- Caller: Airflow Daily DAG (airflow/dags/daily_dag.py -> load_facts_to_dedicated_pool)
--
-- Seam & Safety:
--   1. Ensures `raw` schema & target tables exist (matching dbt `lct_raw` source).
--   2. Loads Parquet via COPY INTO into a staging table first so any read error
--      never leaves `raw.daily_shipment_facts` empty.
--   3. Uses HASH(shipment_id) + CLUSTERED COLUMNSTORE INDEX on facts, and
--      REPLICATE on small dimension tables (carriers, ports) to eliminate shuffles.
--
-- Note: Synapse Dedicated SQL Pool COPY INTO supports PARQUET, CSV, and ORC
-- (not JSON), so Role 3 exports gold/daily_shipment_facts (and dim tables) as Parquet.
-- =============================================================================

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'raw')
BEGIN
    EXEC('CREATE SCHEMA raw');
END;
GO

-- -----------------------------------------------------------------------------
-- 1. Master Dimensions (REPLICATE for fast broadcast joins)
-- -----------------------------------------------------------------------------
IF OBJECT_ID('raw.carriers', 'U') IS NULL
BEGIN
    CREATE TABLE raw.carriers (
        carrier_id NVARCHAR(32) NOT NULL,
        name       NVARCHAR(128) NOT NULL
    )
    WITH (
        DISTRIBUTION = REPLICATE,
        HEAP
    );
END;
GO

IF OBJECT_ID('raw.ports', 'U') IS NULL
BEGIN
    CREATE TABLE raw.ports (
        port_id NVARCHAR(32) NOT NULL,
        name    NVARCHAR(128) NOT NULL,
        country NVARCHAR(16) NULL,
        lat     FLOAT NULL,
        lon     FLOAT NULL
    )
    WITH (
        DISTRIBUTION = REPLICATE,
        HEAP
    );
END;
GO

-- -----------------------------------------------------------------------------
-- 2. Daily Shipment Facts (HASH distributed on shipment_id)
-- -----------------------------------------------------------------------------
IF OBJECT_ID('raw.daily_shipment_facts', 'U') IS NULL
BEGIN
    CREATE TABLE raw.daily_shipment_facts (
        shipment_id         NVARCHAR(64) NOT NULL,
        fact_date           DATE NOT NULL,
        carrier_id          NVARCHAR(32) NOT NULL,
        origin_port_id      NVARCHAR(32) NOT NULL,
        origin              NVARCHAR(128) NULL,
        destination         NVARCHAR(128) NULL,
        lane                NVARCHAR(256) NULL,
        pickup_time         DATETIME2(6) NULL,
        promised_date       DATETIME2(6) NULL,
        picked_up_at        DATETIME2(6) NULL,
        at_port_at          DATETIME2(6) NULL,
        customs_at          DATETIME2(6) NULL,
        out_for_delivery_at DATETIME2(6) NULL,
        delivered_at        DATETIME2(6) NULL,
        current_status      NVARCHAR(64) NULL,
        is_delivered        INT NOT NULL
    )
    WITH (
        DISTRIBUTION = HASH(shipment_id),
        CLUSTERED COLUMNSTORE INDEX
    );
END;
GO

-- -----------------------------------------------------------------------------
-- 3. Idempotent Staging-Swap Load for daily_shipment_facts
-- -----------------------------------------------------------------------------
IF OBJECT_ID('raw.daily_shipment_facts_stg', 'U') IS NOT NULL
    DROP TABLE raw.daily_shipment_facts_stg;
GO

CREATE TABLE raw.daily_shipment_facts_stg (
    shipment_id         NVARCHAR(64) NOT NULL,
    fact_date           DATE NOT NULL,
    carrier_id          NVARCHAR(32) NOT NULL,
    origin_port_id      NVARCHAR(32) NOT NULL,
    origin              NVARCHAR(128) NULL,
    destination         NVARCHAR(128) NULL,
    lane                NVARCHAR(256) NULL,
    pickup_time         DATETIME2(6) NULL,
    promised_date       DATETIME2(6) NULL,
    picked_up_at        DATETIME2(6) NULL,
    at_port_at          DATETIME2(6) NULL,
    customs_at          DATETIME2(6) NULL,
    out_for_delivery_at DATETIME2(6) NULL,
    delivered_at        DATETIME2(6) NULL,
    current_status      NVARCHAR(64) NULL,
    is_delivered        INT NOT NULL
)
WITH (
    DISTRIBUTION = ROUND_ROBIN,
    HEAP
);
GO

COPY INTO raw.daily_shipment_facts_stg
FROM 'https://adlslogisticsdepi19.dfs.core.windows.net/gold/daily_shipment_facts/*.parquet'
WITH (
    FILE_TYPE = 'PARQUET',
    CREDENTIAL = (IDENTITY = 'Managed Identity')
);
GO

-- Use DELETE inside the explicit transaction because Synapse Dedicated SQL Pool
-- disallows TRUNCATE TABLE inside BEGIN TRANSACTION ... COMMIT TRANSACTION.
BEGIN TRANSACTION;
    DELETE FROM raw.daily_shipment_facts;
    INSERT INTO raw.daily_shipment_facts
    SELECT * FROM raw.daily_shipment_facts_stg;
COMMIT TRANSACTION;
GO

DROP TABLE raw.daily_shipment_facts_stg;
GO

-- -----------------------------------------------------------------------------
-- 4. Idempotent Staging-Swap Load for Dimension Tables (carriers & ports)
-- -----------------------------------------------------------------------------
IF OBJECT_ID('raw.carriers_stg', 'U') IS NOT NULL
    DROP TABLE raw.carriers_stg;
GO

CREATE TABLE raw.carriers_stg (
    carrier_id NVARCHAR(32) NOT NULL,
    name       NVARCHAR(128) NOT NULL
)
WITH (
    DISTRIBUTION = ROUND_ROBIN,
    HEAP
);
GO

COPY INTO raw.carriers_stg
FROM 'https://adlslogisticsdepi19.dfs.core.windows.net/gold/dim_carriers/*.parquet'
WITH (
    FILE_TYPE = 'PARQUET',
    CREDENTIAL = (IDENTITY = 'Managed Identity')
);
GO

IF NOT EXISTS (SELECT 1 FROM raw.carriers_stg)
    THROW 50001, 'Staging table raw.carriers_stg is empty; aborting dimension swap to preserve raw.carriers.', 1;

BEGIN TRANSACTION;
    DELETE FROM raw.carriers;
    INSERT INTO raw.carriers
    SELECT * FROM raw.carriers_stg;
COMMIT TRANSACTION;
GO

DROP TABLE raw.carriers_stg;
GO

IF OBJECT_ID('raw.ports_stg', 'U') IS NOT NULL
    DROP TABLE raw.ports_stg;
GO

CREATE TABLE raw.ports_stg (
    port_id NVARCHAR(32) NOT NULL,
    name    NVARCHAR(128) NOT NULL,
    country NVARCHAR(16) NULL,
    lat     FLOAT NULL,
    lon     FLOAT NULL
)
WITH (
    DISTRIBUTION = ROUND_ROBIN,
    HEAP
);
GO

COPY INTO raw.ports_stg
FROM 'https://adlslogisticsdepi19.dfs.core.windows.net/gold/dim_ports/*.parquet'
WITH (
    FILE_TYPE = 'PARQUET',
    CREDENTIAL = (IDENTITY = 'Managed Identity')
);
GO

IF NOT EXISTS (SELECT 1 FROM raw.ports_stg)
    THROW 50002, 'Staging table raw.ports_stg is empty; aborting dimension swap to preserve raw.ports.', 1;

BEGIN TRANSACTION;
    DELETE FROM raw.ports;
    INSERT INTO raw.ports
    SELECT * FROM raw.ports_stg;
COMMIT TRANSACTION;
GO

DROP TABLE raw.ports_stg;
GO
