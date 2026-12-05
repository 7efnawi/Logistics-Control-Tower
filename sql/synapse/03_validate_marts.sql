-- =============================================================================
-- Synapse Dedicated SQL Pool (lct_dw, DW100c): Post-dbt Marts Validation
-- Prerequisite: Run `dbt build --target synapse --exclude-resource-type unit_test`.
-- Cost Rule: Pause lct_dw immediately after verifying these results.
-- =============================================================================

-- 1. Verify all 4 KPI Marts exist in `marts` schema
SELECT
    s.name AS schema_name,
    t.name AS table_name,
    t.modify_date
FROM sys.tables AS t
JOIN sys.schemas AS s ON t.schema_id = s.schema_id
WHERE s.name = 'marts'
  AND t.name IN (
      'mart_on_time_delivery',
      'mart_port_dwell_time',
      'mart_customs_time',
      'mart_carrier_scorecards'
  )
ORDER BY t.name;
GO

-- 2. Verify non-empty row counts across all 4 Marts
SELECT 'marts.mart_on_time_delivery'   AS mart_name, COUNT(*) AS row_count FROM marts.mart_on_time_delivery
UNION ALL
SELECT 'marts.mart_port_dwell_time'    AS mart_name, COUNT(*) AS row_count FROM marts.mart_port_dwell_time
UNION ALL
SELECT 'marts.mart_customs_time'       AS mart_name, COUNT(*) AS row_count FROM marts.mart_customs_time
UNION ALL
SELECT 'marts.mart_carrier_scorecards' AS mart_name, COUNT(*) AS row_count FROM marts.mart_carrier_scorecards;
GO

-- 3. KPI sanity checks: On-Time Delivery % bounds [0, 100] & >= 3 months in scorecards
SELECT
    COUNT(*) AS months_count,
    MIN(on_time_delivery_pct) AS min_otd_pct,
    MAX(on_time_delivery_pct) AS max_otd_pct
FROM marts.mart_on_time_delivery;
GO

SELECT
    COUNT(DISTINCT scorecard_month) AS scorecard_months_count,
    COUNT(DISTINCT carrier_id)      AS carriers_count,
    COUNT(DISTINCT lane)            AS lanes_count
FROM marts.mart_carrier_scorecards;
GO
