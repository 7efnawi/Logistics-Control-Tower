-- =============================================================================
-- Synapse Serverless SQL Pool (lct_live): Hourly Exception Report (Role 5)
-- Views Consumed: dbo.vw_shipment_status_live, dbo.vw_last_ping_live
-- Rules (active shipments only; delivered excluded):
--   1. At Risk: at_risk = 1 OR ETA > promised_date
--   2. Stuck:   event_time < DATEADD(HOUR, -48, @ref_time)
--   3. Silent:  last_ping_time < DATEADD(HOUR, -6, @ref_time)
--               OR (last_ping_time IS NULL AND event_time < DATEADD(HOUR, -6, @ref_time))
--
-- Reference Clock (@ref_time):
--   Live production: SYSUTCDATETIME()
--   Sample / replay backfill validation: replace @ref_time with the batch max clock, e.g.:
--     SELECT @ref_time = MAX(CAST(event_time AS DATETIME2)) FROM dbo.vw_shipment_status_live;
-- =============================================================================

USE lct_live;
GO

DECLARE @ref_time DATETIME2 = SYSUTCDATETIME();

-- -----------------------------------------------------------------------------
-- 1. Detailed Exception Shipments (at_risk / stuck / silent)
-- -----------------------------------------------------------------------------
;WITH latest_ping AS (
    -- Defensive 1-row-per-shipment aggregate over vw_last_ping_live
    SELECT
        shipment_id,
        MAX(CAST(ping_time AS DATETIME2)) AS last_ping_time
    FROM dbo.vw_last_ping_live
    GROUP BY shipment_id
),
status_base AS (
    SELECT
        s.shipment_id,
        s.status,
        CAST(s.event_time AS DATETIME2) AS event_time,
        CAST(s.promised_date AS DATETIME2) AS promised_date,
        CAST(s.ETA AS DATETIME2) AS ETA,
        s.at_risk
    FROM dbo.vw_shipment_status_live AS s
    WHERE COALESCE(s.status, '') <> 'delivered'
),
shipment_data AS (
    SELECT
        s.shipment_id,
        s.status,
        s.event_time,
        s.promised_date,
        s.ETA,
        p.last_ping_time,
        @ref_time AS ref_time,
        CASE
            WHEN s.at_risk = 1
              OR (
                    s.ETA IS NOT NULL
                AND s.promised_date IS NOT NULL
                AND s.ETA > s.promised_date
              )
            THEN 1
            ELSE 0
        END AS is_at_risk,
        CASE
            WHEN s.event_time IS NOT NULL
             AND s.event_time < DATEADD(HOUR, -48, @ref_time)
            THEN 1
            ELSE 0
        END AS is_stuck,
        CASE
            WHEN (
                    p.last_ping_time IS NULL
                AND s.event_time IS NOT NULL
                AND s.event_time < DATEADD(HOUR, -6, @ref_time)
            )
              OR (
                    p.last_ping_time IS NOT NULL
                AND p.last_ping_time < DATEADD(HOUR, -6, @ref_time)
            )
            THEN 1
            ELSE 0
        END AS is_silent
    FROM status_base AS s
    LEFT JOIN latest_ping AS p
        ON s.shipment_id = p.shipment_id
),
exception_details AS (
    SELECT
        *,
        CASE
            WHEN event_time IS NULL OR ref_time < event_time THEN NULL
            ELSE CAST(
                DATEDIFF(SECOND, event_time, ref_time) / 3600.0
                AS DECIMAL(12, 2)
            )
        END AS hours_in_status,
        CASE
            WHEN last_ping_time IS NULL OR ref_time < last_ping_time THEN NULL
            ELSE CAST(
                DATEDIFF(SECOND, last_ping_time, ref_time) / 3600.0
                AS DECIMAL(12, 2)
            )
        END AS hours_since_ping
    FROM shipment_data
    WHERE is_at_risk = 1
       OR is_stuck = 1
       OR is_silent = 1
)
SELECT
    shipment_id,
    status,
    event_time,
    promised_date,
    ETA,
    last_ping_time,
    hours_in_status,
    hours_since_ping,
    is_at_risk,
    is_stuck,
    is_silent
FROM exception_details
ORDER BY
    is_stuck DESC,
    is_silent DESC,
    is_at_risk DESC,
    hours_in_status DESC;

-- -----------------------------------------------------------------------------
-- 2. Summary Exception Counts (mirrors exact classification predicates above)
-- -----------------------------------------------------------------------------
;WITH latest_ping AS (
    SELECT
        shipment_id,
        MAX(CAST(ping_time AS DATETIME2)) AS last_ping_time
    FROM dbo.vw_last_ping_live
    GROUP BY shipment_id
),
status_base AS (
    SELECT
        s.shipment_id,
        CAST(s.event_time AS DATETIME2) AS event_time,
        CAST(s.promised_date AS DATETIME2) AS promised_date,
        CAST(s.ETA AS DATETIME2) AS ETA,
        s.at_risk
    FROM dbo.vw_shipment_status_live AS s
    WHERE COALESCE(s.status, '') <> 'delivered'
),
shipment_data AS (
    SELECT
        s.shipment_id,
        CASE
            WHEN s.at_risk = 1
              OR (
                    s.ETA IS NOT NULL
                AND s.promised_date IS NOT NULL
                AND s.ETA > s.promised_date
              )
            THEN 1
            ELSE 0
        END AS is_at_risk,
        CASE
            WHEN s.event_time IS NOT NULL
             AND s.event_time < DATEADD(HOUR, -48, @ref_time)
            THEN 1
            ELSE 0
        END AS is_stuck,
        CASE
            WHEN (
                    p.last_ping_time IS NULL
                AND s.event_time IS NOT NULL
                AND s.event_time < DATEADD(HOUR, -6, @ref_time)
            )
              OR (
                    p.last_ping_time IS NOT NULL
                AND p.last_ping_time < DATEADD(HOUR, -6, @ref_time)
            )
            THEN 1
            ELSE 0
        END AS is_silent
    FROM status_base AS s
    LEFT JOIN latest_ping AS p
        ON s.shipment_id = p.shipment_id
)
SELECT
    COALESCE(SUM(is_at_risk), 0) AS at_risk_count,
    COALESCE(SUM(is_stuck), 0) AS stuck_count,
    COALESCE(SUM(is_silent), 0) AS silent_count,
    COALESCE(
        SUM(
            CASE
                WHEN is_at_risk = 1
                  OR is_stuck = 1
                  OR is_silent = 1
                THEN 1
                ELSE 0
            END
        ),
        0
    ) AS total_exceptions
FROM shipment_data;
GO
