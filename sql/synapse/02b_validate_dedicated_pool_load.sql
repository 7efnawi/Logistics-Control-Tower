-- =============================================================================
-- Synapse Dedicated SQL Pool (lct_dw, DW100c): Post-Load Validation Script
-- Prerequisite: Resume lct_dw and run sql/synapse/02_dedicated_pool_load.sql.
-- Cost Rule: Pause lct_dw immediately after validation (unless running dbt next).
-- =============================================================================

-- 1. Verify target tables exist and staging table was dropped cleanly
SELECT
    s.name AS schema_name,
    t.name AS table_name,
    t.modify_date
FROM sys.tables AS t
JOIN sys.schemas AS s ON t.schema_id = s.schema_id
WHERE s.name = 'raw'
  AND t.name IN (
      'carriers',
      'ports',
      'daily_shipment_facts',
      'daily_shipment_facts_stg'
  )
ORDER BY t.name;
GO

-- 2. Verify row counts across raw.* tables
SELECT 'raw.carriers'             AS table_name, COUNT(*) AS row_count FROM raw.carriers
UNION ALL
SELECT 'raw.ports'                AS table_name, COUNT(*) AS row_count FROM raw.ports
UNION ALL
SELECT 'raw.daily_shipment_facts' AS table_name, COUNT(*) AS row_count FROM raw.daily_shipment_facts;
GO

-- 3. Uniqueness, NULLs, and domain checks on raw.daily_shipment_facts
SELECT
    COUNT(*)                                                                  AS total_rows,
    COUNT(DISTINCT shipment_id)                                               AS distinct_shipments,
    SUM(CASE WHEN shipment_id IS NULL THEN 1 ELSE 0 END)                      AS null_shipment_id,
    SUM(CASE WHEN fact_date IS NULL THEN 1 ELSE 0 END)                        AS null_fact_date,
    SUM(CASE WHEN carrier_id IS NULL THEN 1 ELSE 0 END)                       AS null_carrier_id,
    SUM(CASE WHEN origin_port_id IS NULL THEN 1 ELSE 0 END)                   AS null_origin_port_id,
    SUM(CASE WHEN is_delivered NOT IN (0, 1) OR is_delivered IS NULL THEN 1 ELSE 0 END) AS invalid_is_delivered
FROM raw.daily_shipment_facts;
GO

-- 4. Referential integrity checks against raw.carriers and raw.ports
SELECT
    SUM(CASE WHEN c.carrier_id IS NULL THEN 1 ELSE 0 END) AS orphan_carrier_rows,
    SUM(CASE WHEN p.port_id IS NULL THEN 1 ELSE 0 END)    AS orphan_port_rows
FROM raw.daily_shipment_facts AS f
LEFT JOIN raw.carriers AS c ON f.carrier_id = c.carrier_id
LEFT JOIN raw.ports    AS p ON f.origin_port_id = p.port_id;
GO

-- 5. Date coverage check (verify >= 3 months history for carrier scorecards)
SELECT
    MIN(fact_date) AS min_fact_date,
    MAX(fact_date) AS max_fact_date,
    COUNT(DISTINCT CONVERT(CHAR(7), fact_date, 120)) AS distinct_months
FROM raw.daily_shipment_facts;
GO
