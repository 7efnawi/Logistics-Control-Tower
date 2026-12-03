-- =============================================================================
-- Synapse Serverless SQL Pool (Built-in): Live Views over Silver Delta Tables
-- Storage Account: adlslogisticsdepi19 (ADLS Gen2, France Central)
-- Consumer: Role 5 (sql/exception_report.sql) & live operational dashboards
--
-- Locality Seam: Downstream queries select from these views rather than raw
-- OPENROWSET ADLS paths, so path/partition changes stay isolated here.
--
-- First-time database setup (run once in master / Built-in Serverless SQL):
--   CREATE DATABASE lct_live;
--   GO
-- =============================================================================

USE lct_live;
GO

-- Live shipment status view (1 row per shipment_id, updated by Spark Streaming)
CREATE OR ALTER VIEW dbo.vw_shipment_status_live AS
SELECT *
FROM OPENROWSET(
    BULK 'https://adlslogisticsdepi19.dfs.core.windows.net/silver/shipment_status/',
    FORMAT = 'DELTA'
) AS rows;
GO

-- Live last GPS ping view (used for silent > 6h exception detection)
CREATE OR ALTER VIEW dbo.vw_last_ping_live AS
SELECT *
FROM OPENROWSET(
    BULK 'https://adlslogisticsdepi19.dfs.core.windows.net/silver/last_ping/',
    FORMAT = 'DELTA'
) AS rows;
GO

-- Live deduplicated shipment events log (append/merge log from Spark Streaming)
CREATE OR ALTER VIEW dbo.vw_shipment_events_live AS
SELECT *
FROM OPENROWSET(
    BULK 'https://adlslogisticsdepi19.dfs.core.windows.net/silver/shipment_events/',
    FORMAT = 'DELTA'
) AS rows;
GO
