-- =============================================================================
-- Synapse Serverless SQL Pool (Built-in): Smoke-Test & Seam Validation
-- Prerequisite: Run sql/synapse/01_serverless_views.sql after Role 2 writes
--               Delta tables to adlslogisticsdepi19/silver/*.
-- Cost: Built-in Serverless SQL ($0 idle). Metadata & TOP 5 checks are small,
--       while COUNT(*) and exception-count aggregate checks scan data columns;
--       scan cost depends on Delta data volume.
-- =============================================================================

USE lct_live;
GO

-- 1. Verify all 3 live views exist in lct_live
SELECT
    s.name AS schema_name,
    v.name AS view_name,
    v.modify_date
FROM sys.views AS v
JOIN sys.schemas AS s ON v.schema_id = s.schema_id
WHERE s.name = 'dbo'
  AND v.name IN (
      'vw_shipment_status_live',
      'vw_last_ping_live',
      'vw_shipment_events_live'
  )
ORDER BY v.name;
GO

-- 2. Verify Delta readability & row counts
SELECT 'vw_shipment_status_live' AS view_name, COUNT(*) AS row_count FROM dbo.vw_shipment_status_live
UNION ALL
SELECT 'vw_last_ping_live'       AS view_name, COUNT(*) AS row_count FROM dbo.vw_last_ping_live
UNION ALL
SELECT 'vw_shipment_events_live' AS view_name, COUNT(*) AS row_count FROM dbo.vw_shipment_events_live;
GO

-- 3. Sample rows (schema & value sanity check)
SELECT TOP 5 * FROM dbo.vw_shipment_status_live;
SELECT TOP 5 * FROM dbo.vw_last_ping_live;
SELECT TOP 5 * FROM dbo.vw_shipment_events_live;
GO

-- 4. Role 5 Seam Dry-Run: verify exception columns (status, event_time, ping_time)
-- Note: Uses live SYSUTCDATETIME() with exact DATEADD cutoffs; if smoke-testing
-- replayed/sample simulator rows, substitute the replay reference clock.
SELECT COUNT(*) AS stuck_over_48h_count
FROM dbo.vw_shipment_status_live
WHERE status <> 'delivered'
  AND CAST(event_time AS DATETIME2) < DATEADD(HOUR, -48, SYSUTCDATETIME());
GO

SELECT COUNT(*) AS silent_over_6h_count
FROM dbo.vw_last_ping_live AS p
JOIN dbo.vw_shipment_status_live AS s
  ON p.shipment_id = s.shipment_id
WHERE s.status <> 'delivered'
  AND CAST(p.ping_time AS DATETIME2) < DATEADD(HOUR, -6, SYSUTCDATETIME());
GO
